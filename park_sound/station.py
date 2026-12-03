"""Independent simulated sound station process.

Each station owns a durable local outbox.  A sample is committed to
``station-state.json`` before delivery is attempted.  The sender uses bounded
exponential backoff, idempotent record ids and batch acknowledgement; restarting
the process reloads every unacknowledged record and resumes transmission.

The local control HTTP API is used by the scenario runner to emulate sensor
commits, temporary link loss and (through process supervision) crash/restart.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from .model import (
    STATION_IDS,
    ProtocolError,
    make_observation,
    same_fact,
    utc_now_iso,
    validate_observation,
    validate_station_id,
)
from .protocol import ApiError, get_json, post_json, request_json
from .store import AtomicJsonStore, write_json_atomic

LOGGER = logging.getLogger("park_sound.station")

WIRE_FIELDS = (
    "record_id",
    "station",
    "minute",
    "second",
    "kind",
    "db",
    "source",
    "evidence_id",
)


def wire_record(record: dict[str, Any]) -> dict[str, Any]:
    return {key: record[key] for key in WIRE_FIELDS if key in record and record[key] is not None}


class StationAgent:
    def __init__(
        self,
        *,
        station_id: str,
        server_url: str,
        state_dir: str | Path,
        poll_interval: float = 0.05,
        batch_size: int = 100,
        request_timeout: float = 3.0,
        retry_base: float = 0.05,
        retry_cap: float = 1.0,
        schedule_interval: float = 0.5,
    ):
        self.station_id = validate_station_id(station_id)
        self.server_url = server_url.rstrip("/")
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.state_dir / "station-state.json"
        self.store = AtomicJsonStore(self.state_path)
        self.state: dict[str, Any] = self.store.load(None) or {
            "schema": "park-sound/station-state/1",
            "station_id": self.station_id,
            "records": {},
        }
        self.state.setdefault("station_id", self.station_id)
        self.state.setdefault("records", {})
        if self.state["station_id"] != self.station_id:
            raise ProtocolError("state directory belongs to another station")

        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.link_up = True
        self.poll_interval = float(poll_interval)
        self.batch_size = int(batch_size)
        self.request_timeout = float(request_timeout)
        self.retry_base = float(retry_base)
        self.retry_cap = float(retry_cap)
        self.schedule_interval = float(schedule_interval)
        self.failures = 0
        self.next_send_at = 0.0
        self.schedule_view: dict[str, Any] | None = None
        self.logger = logging.getLogger(f"park_sound.station.{self.station_id}")

    def persist_locked(self) -> None:
        self.store.save(self.state)

    # ------------------------------------------------------------ local writes
    def commit_records(self, raw_records: list[dict[str, Any]]) -> dict[str, Any]:
        if not isinstance(raw_records, list) or not raw_records:
            raise ProtocolError("records must be a non-empty list")
        committed: list[dict[str, Any]] = []
        with self.lock:
            for raw in raw_records:
                obs = validate_observation(raw, default_station=self.station_id)
                rid = obs["record_id"]
                existing = self.state["records"].get(rid)
                if existing is not None:
                    if not same_fact(existing, obs):
                        raise ProtocolError(f"conflicting local fact for {rid}", 409)
                    committed.append(wire_record(existing))
                    continue
                record = {
                    **obs,
                    "delivery": "pending",
                    "attempts": 0,
                    "committed_at": time.time(),
                    "committed_iso": utc_now_iso(),
                    "acked_at": None,
                }
                self.state["records"][rid] = record
                committed.append(wire_record(record))
            self.persist_locked()
        self.logger.info("durable commit %d record(s); pending outbox now has %d",
                         len(committed), self.pending_count())
        return {"ok": True, "committed": len(committed), "records": committed}

    def set_link(self, up: bool) -> dict[str, Any]:
        with self.lock:
            self.link_up = bool(up)
            if self.link_up:
                # A recovered link should retry immediately rather than waiting
                # for the old backoff deadline.
                self.next_send_at = 0.0
                self.failures = 0
        self.logger.warning("uplink %s", "UP" if up else "DOWN (local outbox retained)")
        return {"ok": True, "link_up": self.link_up}

    def pending_records_locked(self) -> list[dict[str, Any]]:
        pending = [
            record
            for record in self.state["records"].values()
            if record.get("delivery") == "pending"
        ]
        pending.sort(key=lambda r: (int(r["minute"]), int(r["second"]), float(r.get("committed_at", 0))))
        return pending

    def pending_count(self) -> int:
        with self.lock:
            return len(self.pending_records_locked())

    def control_state(self) -> dict[str, Any]:
        with self.lock:
            pending = self.pending_records_locked()
            records = list(self.state["records"].values())
            return {
                "ok": True,
                "station_id": self.station_id,
                "link_up": self.link_up,
                "pending_count": len(pending),
                "acked_count": sum(1 for r in records if r.get("delivery") == "acked"),
                "rejected_count": sum(1 for r in records if r.get("delivery") == "rejected"),
                "failures": self.failures,
                "schedule": self.schedule_view,
                "pending": [wire_record(r) for r in pending],
            }

    def export_pending(self) -> dict[str, Any]:
        with self.lock:
            pending = self.pending_records_locked()
            return {
                "schema": "park-sound/station-outbox-export/1",
                "station_id": self.station_id,
                "exported_at": utc_now_iso(),
                "pending_complete": True,
                "pending_records": [wire_record(r) for r in pending],
            }

    # ----------------------------------------------------------------- loops
    def run_sender(self) -> None:
        self.logger.info("sender started for server %s", self.server_url)
        while not self.stop_event.wait(self.poll_interval):
            if not self.link_up:
                continue
            now = time.monotonic()
            if now < self.next_send_at:
                continue
            try:
                self._send_once()
            except Exception:  # noqa: BLE001 - loop must survive transient errors
                self.logger.exception("sender iteration failed")
                self._schedule_backoff()

    def _send_once(self) -> None:
        with self.lock:
            pending = self.pending_records_locked()[: self.batch_size]
        if not pending:
            self.failures = 0
            self.next_send_at = 0.0
            return

        payload = {"station_id": self.station_id, "records": [wire_record(r) for r in pending]}
        try:
            response = post_json(
                self.server_url, "/v1/records", payload, timeout=self.request_timeout
            )
        except ApiError as exc:
            self.logger.warning("upload failed (%s); records remain durable", exc)
            self._schedule_backoff()
            return

        results = {item.get("record_id"): item for item in response.get("results", [])}
        acked: list[str] = []
        rejected: list[str] = []
        for record in pending:
            rid = record["record_id"]
            result = results.get(rid)
            if result is not None and result.get("ok") and result.get("status") in (
                "accepted",
                "duplicate",
            ):
                acked.append(rid)
            else:
                rejected.append(rid)
                self.logger.error("server rejected %s: %s", rid, result)

        with self.lock:
            for rid in acked:
                stored = self.state["records"][rid]
                stored["delivery"] = "acked"
                stored["acked_at"] = time.time()
            for rid in rejected:
                stored = self.state["records"][rid]
                stored["attempts"] = int(stored.get("attempts", 0)) + 1
                # Protocol-level rejection is not a transport failure; retain it
                # for inspection instead of hot-looping.
                stored["delivery"] = "rejected"
            self.persist_locked()

        if not rejected:
            self.failures = 0
            self.next_send_at = 0.0
            if acked:
                self.logger.info("acked %d record(s)", len(acked))
        else:
            self._schedule_backoff()

    def _schedule_backoff(self) -> None:
        self.failures += 1
        delay = min(
            self.retry_cap,
            self.retry_base * (2 ** min(self.failures - 1, 8)),
        )
        self.next_send_at = time.monotonic() + delay
        self.logger.info("retry backoff %.3fs (failure %d)", delay, self.failures)

    def run_schedule_poller(self) -> None:
        while not self.stop_event.wait(self.schedule_interval):
            if not self.link_up:
                continue
            try:
                view = get_json(
                    self.server_url,
                    "/v1/schedule",
                    timeout=max(1.0, self.request_timeout),
                    query={"station": self.station_id},
                )
                self.schedule_view = view
                write_json_atomic(self.state_dir / "schedule-view.json", view)
                directives = view.get("directives", [])
                if directives:
                    latest = max(directives, key=lambda d: int(d["effective_minute"]))
                    self.logger.info(
                        "service coverage view: latest effective minute=%s stations=%s",
                        latest.get("effective_minute"), ",".join(latest.get("stations", [])),
                    )
            except ApiError as exc:
                self.logger.debug("schedule poll failed: %s", exc)
            except Exception:  # noqa: BLE001
                self.logger.exception("schedule poll failed")

    def request_stop(self) -> None:
        self.stop_event.set()

    def run_generator(
        self,
        *,
        start_minute: int = 0,
        minutes: int = 1,
        second_delay: float = 1.0,
        script: dict[str, Any] | None = None,
    ) -> None:
        """Generate one whole-second fact per second in a bounded minute range.

        The default value sequence is deterministic and station-specific.  A
        script may override ``"minute:second"`` with an integer dB value or
        ``null`` (explicit vacancy), and may list ``empties`` coordinates.
        The generated fact is durably committed through the same outbox path
        used by control-driven sensor events.
        """
        script = script or {}
        overrides = script.get("overrides", {})
        if not isinstance(overrides, dict):
            raise ProtocolError("generator script overrides must be an object")
        empties_raw = script.get("empties", [])
        empties = {tuple(item) for item in empties_raw} if isinstance(empties_raw, list) else set()
        station_index = STATION_IDS.index(self.station_id)

        self.logger.info(
            "autonomous generator started: minutes=%s..%s delay=%.3fs",
            start_minute,
            start_minute + minutes - 1,
            second_delay,
        )
        for minute in range(start_minute, start_minute + minutes):
            for second in range(60):
                if self.stop_event.is_set():
                    return
                key = f"{minute}:{second}"
                if (minute, second) in empties or key in overrides and overrides[key] is None:
                    observation = make_observation(self.station_id, minute, second, "empty")
                elif key in overrides:
                    observation = make_observation(
                        self.station_id, minute, second, "value", int(overrides[key])
                    )
                else:
                    db = 40 + ((station_index * 13 + minute * 7 + second * 3) % 50)
                    observation = make_observation(self.station_id, minute, second, "value", db)
                self.commit_records([observation])
                if self.stop_event.wait(max(0.0, float(second_delay))):
                    return
        self.logger.info("autonomous generator finished its bounded range")


def build_control_handler(agent: StationAgent) -> type[BaseHTTPRequestHandler]:
    class ControlHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            agent.logger.debug("control %s - %s", self.address_string(), fmt % args)

        def _json(self, obj: Any, status: int = 200) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length else b""
            if not raw:
                return {}
            value = json.loads(raw.decode("utf-8"))
            if not isinstance(value, dict):
                raise ProtocolError("body must be an object")
            return value

        def do_GET(self) -> None:  # noqa: N802
            try:
                path = self.path.split("?", 1)[0].rstrip("/") or "/"
                if path == "/control/health":
                    self._json({"ok": True, "station_id": agent.station_id, "time": utc_now_iso()})
                elif path == "/control/state":
                    self._json(agent.control_state())
                elif path == "/control/export-pending":
                    self._json(agent.export_pending())
                else:
                    self._json({"error": "not found", "path": path}, 404)
            except Exception as exc:  # noqa: BLE001
                self._json({"error": str(exc)}, 500)

        def do_POST(self) -> None:  # noqa: N802
            try:
                path = self.path.split("?", 1)[0].rstrip("/") or "/"
                body = self._body()
                if path == "/control/commit":
                    records = body.get("records")
                    if records is None and isinstance(body.get("record"), dict):
                        records = [body["record"]]
                    self._json(agent.commit_records(records or []), 201)
                elif path == "/control/disconnect":
                    self._json(agent.set_link(False))
                elif path == "/control/connect":
                    self._json(agent.set_link(True))
                elif path == "/control/shutdown":
                    self._json({"ok": True})
                    agent.request_stop()
                    threading.Thread(target=self.server.shutdown, daemon=True).start()
                else:
                    self._json({"error": "not found", "path": path}, 404)
            except ProtocolError as exc:
                self._json({"error": str(exc)}, exc.status)
            except Exception as exc:  # noqa: BLE001
                agent.logger.exception("control request failed")
                self._json({"error": str(exc)}, 500)

    return ControlHandler


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Independent park sound station process")
    parser.add_argument("--id", required=True, choices=STATION_IDS)
    parser.add_argument("--server", required=True, help="Base URL of collection server")
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--control-host", default="127.0.0.1")
    parser.add_argument("--control-port", type=int, default=0)
    parser.add_argument("--poll-interval", type=float, default=0.05)
    parser.add_argument("--batch-size", type=int, default=100)
    parser.add_argument("--request-timeout", type=float, default=3.0)
    parser.add_argument("--retry-base", type=float, default=0.05)
    parser.add_argument("--retry-cap", type=float, default=1.0)
    parser.add_argument("--schedule-interval", type=float, default=0.5)
    parser.add_argument(
        "--generate",
        action="store_true",
        help="run the built-in whole-second simulator for a bounded minute range",
    )
    parser.add_argument("--start-minute", type=int, default=0)
    parser.add_argument("--minutes", type=int, default=1, help="number of natural minutes to generate")
    parser.add_argument(
        "--second-delay",
        type=float,
        default=1.0,
        help="delay between simulated seconds; 1.0 is real-time, smaller accelerates tests",
    )
    parser.add_argument("--generator-script", default=None, help="optional JSON overrides/empties")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    if not 1 <= args.minutes <= 120:
        parser.error("--minutes must be between 1 and 120 for a bounded simulation range")
    generator_script: dict[str, Any] | None = None
    if args.generator_script:
        generator_script = json.loads(Path(args.generator_script).read_text(encoding="utf-8"))

    agent = StationAgent(
        station_id=args.id,
        server_url=args.server,
        state_dir=args.state_dir,
        poll_interval=args.poll_interval,
        batch_size=args.batch_size,
        request_timeout=args.request_timeout,
        retry_base=args.retry_base,
        retry_cap=args.retry_cap,
        schedule_interval=args.schedule_interval,
    )
    handler = build_control_handler(agent)
    control_httpd = ThreadingHTTPServer((args.control_host, args.control_port), handler)
    actual_port = int(control_httpd.server_address[1])
    endpoint = {
        "host": args.control_host,
        "port": actual_port,
        "pid": __import__("os").getpid(),
        "url": f"http://{args.control_host}:{actual_port}",
    }
    write_json_atomic(Path(args.state_dir) / "control-endpoint.json", endpoint)

    control_thread = threading.Thread(target=control_httpd.serve_forever, name=f"control-{args.id}", daemon=True)
    control_thread.start()
    schedule_thread = threading.Thread(target=agent.run_schedule_poller, name=f"schedule-{args.id}", daemon=True)
    schedule_thread.start()
    generator_thread: threading.Thread | None = None
    if args.generate:
        generator_thread = threading.Thread(
            target=agent.run_generator,
            name=f"generator-{args.id}",
            kwargs={
                "start_minute": args.start_minute,
                "minutes": args.minutes,
                "second_delay": args.second_delay,
                "script": generator_script,
            },
            daemon=True,
        )
        generator_thread.start()

    def handle_signal(signum: int, frame: Any) -> None:  # noqa: ARG001
        agent.request_stop()
        threading.Thread(target=control_httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    agent.logger.info("station %s control endpoint %s", args.id, endpoint["url"])
    try:
        agent.run_sender()
    finally:
        agent.stop_event.set()
        control_httpd.shutdown()
        control_httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
