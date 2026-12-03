"""Park trial console: an independent, offline-capable simulated mixing console.

Each console is its own OS process with:

* its own durable state directory and control HTTP port;
* a **durable test clock** (``POST /control/clock``) that only moves forward and
  survives a restart, so it can be stepped independently of the server;
* the locally cached park minute from the last successful server poll;
* every authorization it has ever been handed, every local trial record and
  the original receipt of every ``operation_id``.

The console can run fully detached: authorization acceptance, local trial
recording and local return keep working while the uplink is down.  One trial is
exactly one durable simulated playback record with a console-unique operation
id; replays of the same id with the same content return the original receipt
and changed content under the same id is rejected.

Park minute while offline
-------------------------
The console tracks the park minute from ``GET /health`` (``park_minute``).
When the uplink is lost it continues from *the latest cached value plus the
console test-clock seconds elapsed since that poll*, so detaching from the
server does not stop the local clock.  The test clock is the deterministic
replacement for real time in tests and rehearsals.
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from .model import ProtocolError, utc_now_iso, validate_minute
from .protocol import ApiError, get_json, post_json
from .store import AtomicJsonStore, write_json_atomic
from .trial import (
    canonical_grant_content,
    content_digest,
    validate_count,
    validate_trial_id,
    validate_used_units,
)

LOGGER = logging.getLogger("park_sound.console")
CONSOLE_STATE_VERSION = "park-sound/console-state/1"


class SimulatedConsole:
    """Durable trial state for one simulated console."""

    def __init__(
        self,
        *,
        console_id: str,
        server_url: str,
        state_dir: str | Path,
        uplink_interval: float = 1.0,
        request_timeout: float = 3.0,
        initial_test_clock: int = 0,
        auto_report: bool = True,
    ):
        self.console_id = validate_trial_id(console_id, "console_id")
        self.server_url = server_url.rstrip("/")
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.store = AtomicJsonStore(self.state_dir / "console-state.json")
        self.state: dict[str, Any] = self.store.load(None) or {}
        if not self.state:
            self.state = {
                "schema": CONSOLE_STATE_VERSION,
                "console_id": self.console_id,
                "test_clock": {"minute": int(initial_test_clock), "updated_at": utc_now_iso()},
                "cached_park_minute": None,
                "cached_at_test_minute": None,
                "link_up": True,
                "authorizations": {},
                "trials": {},
                "operations": {},
            }
        self.state.setdefault("console_id", self.console_id)
        if str(self.state["console_id"]) != self.console_id:
            raise ProtocolError("state directory belongs to another console")
        self.state.setdefault("test_clock", {"minute": int(initial_test_clock), "updated_at": utc_now_iso()})
        self.state.setdefault("cached_park_minute", None)
        self.state.setdefault("cached_at_test_minute", None)
        self.state.setdefault("link_up", True)
        self.state.setdefault("authorizations", {})
        self.state.setdefault("trials", {})
        self.state.setdefault("operations", {})

        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.uplink_interval = float(uplink_interval)
        self.request_timeout = float(request_timeout)
        self.auto_report = bool(auto_report)
        self.logger = logging.getLogger(f"park_sound.console.{self.console_id}")

    # ------------------------------------------------------------- persistence
    def _persist_locked(self) -> None:
        self.store.save(self.state)

    # ------------------------------------------------------------------- clock
    def test_clock_minute(self) -> int:
        with self.lock:
            return int(self.state["test_clock"]["minute"])

    def set_test_clock(self, minute: int) -> dict[str, Any]:
        """Advance the independent test clock; it can never move backwards."""
        minute = validate_minute(minute, "minute")
        with self.lock:
            current = int(self.state["test_clock"]["minute"])
            if minute < current:
                raise ProtocolError(
                    f"test clock cannot move backwards (current={current}, requested={minute})",
                    409,
                )
            self.state["test_clock"]["minute"] = minute
            self.state["test_clock"]["updated_at"] = utc_now_iso()
            self._persist_locked()
            return {"ok": True, "minute": minute}

    def current_park_minute(self) -> int:
        """The best-known park minute, valid even while offline.

        Online: use the cached authoritative value.  Offline: extrapolate from
        the cached value with the console test clock's elapsed minutes.  This
        stays correct as long as the park's own logical clock does not advance
        differently during the outage.  Note that when a control poll happens at
        a later test-minute, the cache resets its reference minute, so later
        extrapolation starts from the fresh authoritative value.
        """
        with self.lock:
            clock = int(self.state["test_clock"]["minute"])
            cached = self.state.get("cached_park_minute")
            cached_at = self.state.get("cached_at_test_minute")
            if cached is None:
                return clock
            if cached_at is None:
                return int(cached)
            return int(cached) + max(0, clock - int(cached_at))

    def _cache_park_minute_locked(self, park_minute: int) -> None:
        self.state["cached_park_minute"] = int(park_minute)
        self.state["cached_at_test_minute"] = int(self.state["test_clock"]["minute"])

    # ------------------------------------------------------------------ uplink
    def set_link(self, up: bool) -> dict[str, Any]:
        with self.lock:
            self.state["link_up"] = bool(up)
            self._persist_locked()
        self.logger.warning("uplink %s", "UP" if up else "DOWN (offline trials continue)")
        return {"ok": True, "link_up": bool(up), "console_id": self.console_id}

    def poll_server(self) -> dict[str, Any]:
        """Refresh the cached park minute; harmless when the link is down."""
        with self.lock:
            if not bool(self.state.get("link_up", True)):
                return {"ok": False, "reason": "link_down"}
        try:
            health = get_json(self.server_url, "/health", timeout=self.request_timeout)
        except ApiError as exc:
            self.logger.info("server poll failed: %s", exc)
            return {"ok": False, "reason": f"connection failed: {exc}"}
        with self.lock:
            # The server's logical clock is the authority.  Cache it next to the
            # console's own test minute so an outage can extrapolate.
            if isinstance(health.get("park_minute"), int):
                self._cache_park_minute_locked(int(health["park_minute"]))
            self._persist_locked()
            return {"ok": True, "park_minute": self.current_park_minute()}

    # ------------------------------------------------------- local authorization
    def receive_authorization(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Adopt a grant receipt that was issued for this console.

        A grant whose local copy was already returned (or whose trials are
        exhausted) is *not* resurrected: a late delivery of an old message can
        never restore usage.
        """
        if not isinstance(payload, dict):
            raise ProtocolError("authorization must be a JSON object")
        request_id = validate_trial_id(
            payload.get("request_id")
            or payload.get("authorization_id")
            or payload.get("id"),
            "request_id",
        )
        content = {
            "request_id": request_id,
            "permit_id": validate_trial_id(payload.get("permit_id"), "permit_id"),
            "console_id": self.console_id,
            "count": validate_count(payload.get("count")),
        }
        valid_minute = validate_minute(payload.get("valid_minute"), "valid_minute")
        digest = content_digest(canonical_grant_content(**content))
        content["valid_minute"] = valid_minute
        with self.lock:
            existing = self.state["authorizations"].get(request_id)
            if existing is not None:
                if existing.get("content_sha256") == digest:
                    return {
                        "ok": True,
                        "restored": existing.get("local_status") != "returned"
                        and int(existing["used"]) < int(existing["count"]),
                        "authorization": self._authorization_view_locked(existing),
                    }
                raise ProtocolError(
                    f"local request id {request_id!r} already holds different content",
                    409,
                    code="AUTHORIZATION_CONTENT_CONFLICT",
                )
            authorization = {
                "request_id": content["request_id"],
                "permit_id": content["permit_id"],
                "console_id": content["console_id"],
                "count": content["count"],
                "valid_minute": valid_minute,
                "content_sha256": digest,
                "used": 0,
                "local_status": "active",
                "received_at": utc_now_iso(),
                "returned_at": None,
                "first_return": None,
                "reported_used": 0,
            }
            self.state["authorizations"][request_id] = authorization
            self._persist_locked()
            self.logger.info("authorization %s adopted for minute %s", request_id, content["valid_minute"])
            return {
                "ok": True,
                "restored": True,
                "authorization": self._authorization_view_locked(authorization),
            }

    def _authorization_view_locked(self, authorization: dict[str, Any]) -> dict[str, Any]:
        count = int(authorization["count"])
        used = int(authorization["used"])
        return {
            "request_id": str(authorization["request_id"]),
            "permit_id": str(authorization["permit_id"]),
            "console_id": self.console_id,
            "count": count,
            "valid_minute": int(authorization["valid_minute"]),
            "used": used,
            "remaining_units": 0 if authorization["local_status"] == "returned" else count - used,
            "local_status": str(authorization["local_status"]),
            "return_confirmed": bool(authorization.get("return_confirmed", False)),
            "received_at": authorization.get("received_at"),
            "returned_at": authorization.get("returned_at"),
            "first_return": authorization.get("first_return"),
        }

    def fetch_authorization(self, request_id: str) -> dict[str, Any]:
        """Pull a grant receipt from the server and adopt it.

        This is the normal path for a message delivered late (for example after
        the console reconnects).  Adoption is idempotent, and an already
        returned authorization is never restored.
        """
        request_id = validate_trial_id(request_id, "request_id")
        with self.lock:
            if not bool(self.state.get("link_up", True)):
                raise ProtocolError("console uplink is down; cannot fetch from the server", 409)
        try:
            grant = get_json(
                self.server_url,
                f"/v1/trials/grants/{request_id}",
                timeout=self.request_timeout,
            )
        except ApiError as exc:
            if exc.status == 404:
                raise ProtocolError(f"server has no trial grant {request_id!r}", 404)
            raise ProtocolError(f"fetching trial grant failed: {exc}", 409)
        result = self.receive_authorization(grant)
        result["server_grant"] = grant
        return result

    # ----------------------------------------------------------- local trials
    def trial(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Record one durable simulated playback under a console-unique id.

        Successful only on this console, only during the authorization's valid
        minute, only while it is still active and has remaining trials.  Reusing
        an operation id with the same content replays the original receipt even
        after its grant was returned or exhausted.
        """
        if not isinstance(payload, dict):
            raise ProtocolError("trial request must be a JSON object")
        operation_id = validate_trial_id(
            payload.get("operation_id") or payload.get("operation") or payload.get("id"),
            "operation_id",
        )
        request_id = validate_trial_id(
            payload.get("request_id") or payload.get("authorization_id"), "request_id"
        )
        level_db = payload.get("level_db", payload.get("db", 0))
        if isinstance(level_db, bool) or not isinstance(level_db, int):
            raise ProtocolError("level_db must be an integer decibel level")
        note = str(payload.get("note", ""))
        content = {
            "operation_id": operation_id,
            "request_id": request_id,
            "console_id": self.console_id,
            "level_db": int(level_db),
            "note": note,
        }
        digest = content_digest(content)

        with self.lock:
            existing = self.state["operations"].get(operation_id)
            if existing is not None:
                if existing.get("content_sha256") == digest:
                    return {
                        "ok": True,
                        "replayed": True,
                        "receipt": dict(self.state["trials"][existing["receipt_id"]]),
                    }
                raise ProtocolError(
                    f"operation id {operation_id!r} was already used with different "
                    "content; start a new trial with a new operation id",
                    409,
                    code="OPERATION_CONFLICT",
                )

            authorization = self.state["authorizations"].get(request_id)
            if authorization is None:
                raise ProtocolError(f"console {self.console_id!r} has no authorization {request_id!r}", 404)
            if authorization["local_status"] == "returned":
                # A returned authorization is dead even for an id replay: the
                # return is the terminal state and must not be resurrected.
                raise ProtocolError(
                    f"authorization {request_id!r} was already returned on this console",
                    409,
                    code="AUTHORIZATION_RETURNED",
                )
            park_minute = self.current_park_minute()
            if park_minute != int(authorization["valid_minute"]):
                raise ProtocolError(
                    f"authorization {request_id!r} is valid only during park minute "
                    f"{authorization['valid_minute']} (local park minute is {park_minute})",
                    409,
                    code="AUTHORIZATION_MINUTE_MISMATCH",
                )
            if int(authorization["used"]) >= int(authorization["count"]):
                raise ProtocolError(
                    f"authorization {request_id!r} has no trial remaining "
                    f"({authorization['used']}/{authorization['count']} used)",
                    409,
                    code="AUTHORIZATION_EXHAUSTED",
                )

            trial_number = int(authorization["used"]) + 1
            receipt = {
                "schema": "park-sound/trial-receipt/1",
                "operation_id": operation_id,
                "trial_id": f"{self.console_id}:{operation_id}",
                "console_id": self.console_id,
                "request_id": request_id,
                "permit_id": str(authorization["permit_id"]),
                "valid_minute": int(authorization["valid_minute"]),
                "trial_number": trial_number,
                "playback": {
                    "kind": "simulated_playback",
                    "level_db": int(level_db),
                    "note": note,
                    "park_minute": park_minute,
                },
                "status": "played",
                "played_at": utc_now_iso(),
            }
            authorization["used"] = trial_number
            self.state["operations"][operation_id] = {
                "operation_id": operation_id,
                "request_id": request_id,
                "content_sha256": digest,
                "receipt_id": operation_id,
                "recorded_at": receipt["played_at"],
            }
            self.state["trials"][operation_id] = receipt
            self._persist_locked()
            self.logger.info(
                "trial %s played on console %s (%d/%d)",
                operation_id, self.console_id, trial_number, authorization["count"],
            )
            return {"ok": True, "replayed": False, "receipt": dict(receipt)}

    # ------------------------------------------------------------ local return
    def return_authorization(self, request_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Stop local usage immediately; repeat returns replay the first receipt.

        A return is legal during the valid minute, after it passed, or while
        offline.  The first local return freezes its result.  An online console
        additionally forwards it to the server, but a failed uplink never blocks
        the local return.
        """
        request_id = validate_trial_id(request_id, "request_id")
        with self.lock:
            authorization = self.state["authorizations"].get(request_id)
            if authorization is None:
                raise ProtocolError(f"console {self.console_id!r} has no authorization {request_id!r}", 404)
            if authorization["local_status"] == "returned":
                return {"ok": True, "replayed": True, "first_return": dict(authorization["first_return"])}

            used = int(authorization["used"])
            first_return = {
                "returned_at": utc_now_iso(),
                "console_id": self.console_id,
                "request_id": request_id,
                "count": int(authorization["count"]),
                "used_units": used,
                "released_units": int(authorization["count"]) - used,
                "returned_after_valid_minute": self.current_park_minute()
                > int(authorization["valid_minute"]),
            }
            authorization["local_status"] = "returned"
            authorization["returned_at"] = first_return["returned_at"]
            authorization["first_return"] = first_return
            authorization["return_confirmed"] = False
            self._persist_locked()
        self.logger.info("authorization %s returned locally, used=%d", request_id, used)
        # Best-effort server confirmation; the local return is already durable
        # and authoritative for the console.  If the uplink is down the
        # confirmation is retried by the uplink loop once it recovers.
        forwarded = self._send_return_to_server(request_id, used)
        return {"ok": True, "replayed": False, "first_return": first_return, "server": forwarded}

    def _flush_pending_returns_locked(self) -> list[str]:
        """Send any local returns not yet confirmed by the server.

        Called from the uplink loop, so a return performed offline eventually
        reaches the server with its exact unreported usage count.
        """
        confirmed: list[str] = []
        for authorization in self.state["authorizations"].values():
            if authorization["local_status"] != "returned":
                continue
            if bool(authorization.get("return_confirmed")):
                continue
            request_id = str(authorization["request_id"])
            used = int(authorization["first_return"]["used_units"])
            try:
                response = post_json(
                    self.server_url,
                    "/v1/trials/returns",
                    {"request_id": request_id, "console_id": self.console_id, "used_units": used},
                    timeout=self.request_timeout,
                )
            except ApiError as exc:
                self.logger.info("return %s still unconfirmed: %s", request_id, exc)
                continue
            authorization["return_confirmed"] = True
            authorization["server_return"] = response
            confirmed.append(request_id)
        if confirmed:
            self._persist_locked()
        return confirmed

    def return_local_only(self, request_id: str) -> dict[str, Any]:
        with self.lock:
            authorization = self.state["authorizations"].get(request_id)
            if authorization is None:
                raise ProtocolError(f"console {self.console_id!r} has no authorization {request_id!r}", 404)
            return dict(authorization.get("first_return") or {})

    # ------------------------------------------------------------ server sync
    def _send_return_to_server(self, request_id: str, used: int) -> dict[str, Any] | None:
        with self.lock:
            if not bool(self.state.get("link_up", True)):
                return None
        try:
            return post_json(
                self.server_url,
                "/v1/trials/returns",
                {"request_id": request_id, "console_id": self.console_id, "used_units": used},
                timeout=self.request_timeout,
            )
        except ApiError as exc:
            self.logger.info("return of %s not confirmed (will retry on report): %s", request_id, exc)
            return None

    def report_all(self) -> dict[str, Any]:
        """Report every active authorization's local usage to the server.

        Offline console retains its trial records and reports later; the server
        merges reports with max(), so a repeated or delayed report is harmless.
        """
        with self.lock:
            if not bool(self.state.get("link_up", True)):
                return {"ok": False, "reason": "link_down", "reported": []}
            rows = [
                (str(item["request_id"]), int(item["used"]), str(item["local_status"]))
                for item in self.state["authorizations"].values()
            ]
        reported: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        for request_id, used, local_status in rows:
            if local_status == "returned":
                continue
            if used <= 0:
                continue
            try:
                response = post_json(
                    self.server_url,
                    "/v1/trials/reports",
                    {"request_id": request_id, "console_id": self.console_id, "used_units": used},
                    timeout=self.request_timeout,
                )
            except ApiError as exc:
                errors.append({"request_id": request_id, "error": str(exc)})
                continue
            with self.lock:
                authorization = self.state["authorizations"].get(request_id)
                if authorization is not None:
                    authorization["reported_used"] = max(
                        int(authorization.get("reported_used", 0)), used
                    )
            reported.append(
                {
                    "request_id": request_id,
                    "used_units": used,
                    "server_confirmed_used": response.get("confirmed_used"),
                }
            )
        if reported:
            with self.lock:
                self._persist_locked()
        with self.lock:
            flushed_returns = self._flush_pending_returns_locked()
        return {
            "ok": not errors,
            "reported": reported,
            "errors": errors,
            "returned_confirmed": flushed_returns,
        }

    # ----------------------------------------------------------------- status
    def control_state(self) -> dict[str, Any]:
        with self.lock:
            return {
                "ok": True,
                "console_id": self.console_id,
                "link_up": bool(self.state.get("link_up", True)),
                "test_clock_minute": int(self.state["test_clock"]["minute"]),
                "park_minute": self.current_park_minute(),
                "cached_park_minute": self.state.get("cached_park_minute"),
                "authorizations": [
                    self._authorization_view_locked(item)
                    for item in self.state["authorizations"].values()
                ],
                "trials": [dict(item) for item in self.state["trials"].values()],
                "operation_count": len(self.state["operations"]),
            }

    def export_state(self) -> dict[str, Any]:
        with self.lock:
            return json.loads(json.dumps(self.state))

    # ------------------------------------------------------------------ loops
    def run_uplink(self) -> None:
        while not self.stop_event.wait(self.uplink_interval):
            try:
                if not bool(self.state.get("link_up", True)):
                    continue
                self.poll_server()
                if self.auto_report:
                    self.report_all()
                else:
                    with self.lock:
                        self._flush_pending_returns_locked()
            except Exception:  # noqa: BLE001
                self.logger.exception("uplink loop failed")

    def request_stop(self) -> None:
        self.stop_event.set()


def build_control_handler(console: SimulatedConsole) -> type[BaseHTTPRequestHandler]:
    class ConsoleControlHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            LOGGER.debug("%s - %s", console.console_id, fmt % args)

        def _json(self, obj: Any, status: int = 200) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _body(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length else b""
            if not raw:
                return {}
            value = json.loads(raw.decode("utf-8"))
            if not isinstance(value, dict):
                raise ProtocolError("body must be a JSON object")
            return value

        def do_GET(self) -> None:  # noqa: N802
            try:
                path = self.path.split("?", 1)[0].rstrip("/") or "/"
                if path == "/control/health":
                    self._json(
                        {
                            "ok": True,
                            "console_id": console.console_id,
                            "time": utc_now_iso(),
                            "park_minute": console.current_park_minute(),
                        }
                    )
                elif path == "/control/state":
                    self._json(console.control_state())
                elif path == "/control/export":
                    self._json(console.export_state())
                elif path == "/control/clock":
                    self._json({"ok": True, "minute": console.test_clock_minute()})
                else:
                    self._json({"error": "not found", "path": path}, 404)
            except Exception as exc:  # noqa: BLE001
                self._json({"error": str(exc)}, 500)

        def do_POST(self) -> None:  # noqa: N802
            try:
                path = self.path.split("?", 1)[0].rstrip("/") or "/"
                body = self._body()
                if path == "/control/clock":
                    self._json(console.set_test_clock(body.get("minute")))
                elif path == "/control/connect":
                    self._json(console.set_link(True))
                elif path == "/control/disconnect":
                    self._json(console.set_link(False))
                elif path == "/control/poll":
                    self._json(console.poll_server())
                elif path == "/control/authorization":
                    self._json(console.receive_authorization(body))
                elif path == "/control/fetch":
                    self._json(console.fetch_authorization(body.get("request_id")))
                elif path == "/control/trial":
                    self._json(console.trial(body), 201)
                elif path == "/control/return":
                    self._json(
                        console.return_authorization(
                            str(body.get("request_id") or body.get("authorization_id") or ""),
                            body,
                        )
                    )
                elif path == "/control/report":
                    self._json(console.report_all())
                elif path == "/control/shutdown":
                    self._json({"ok": True})
                    console.request_stop()
                    threading.Thread(target=self.server.shutdown, daemon=True).start()
                else:
                    self._json({"error": "not found", "path": path}, 404)
            except ProtocolError as exc:
                payload: dict[str, Any] = {"error": str(exc)}
                if getattr(exc, "code", None):
                    payload["code"] = exc.code
                self._json(payload, exc.status)
            except Exception:  # noqa: BLE001
                LOGGER.exception("console control request failed")
                self._json({"error": "internal console error"}, 500)

    return ConsoleControlHandler


def write_console_endpoint(state_dir: Path, host: str, port: int) -> str:
    endpoint = {
        "host": host,
        "port": int(port),
        "pid": __import__("os").getpid(),
        "url": f"http://{host}:{port}",
    }
    write_json_atomic(state_dir / "console-endpoint.json", endpoint)
    return str(endpoint["url"])


def _cli(argv: list[str] | None) -> int:
    """Small direct CLI that loads the console state without a running control port."""
    parser = argparse.ArgumentParser(prog="park-sound-console", description="Drive an offline-capable trial console")
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--server", default="http://127.0.0.1:8765")
    parser.add_argument("--request-timeout", type=float, default=3.0)
    sub = parser.add_subparsers(dest="command", required=True)

    p_clock = sub.add_parser("clock", help="advance the console test clock (never backwards)")
    p_clock.add_argument("--minute", type=int, required=True)

    p_grant = sub.add_parser("grant", help="adopt a grant receipt issued for this console")
    p_grant.add_argument("--request-id", required=True)
    p_grant.add_argument("--permit-id", required=True)
    p_grant.add_argument("--count", type=int, required=True)
    p_grant.add_argument("--valid-minute", type=int, required=True)

    p_trial = sub.add_parser("trial", help="record one simulated playback under a unique operation id")
    p_trial.add_argument("--operation-id", required=True)
    p_trial.add_argument("--request-id", required=True)
    p_trial.add_argument("--level-db", type=int, default=0)
    p_trial.add_argument("--note", default="")

    p_return = sub.add_parser("return", help="return an authorization locally (works offline)")
    p_return.add_argument("--request-id", required=True)

    sub.add_parser("report", help="report local usage and pending returns to the server")
    sub.add_parser("state", help="show local console state")

    args = parser.parse_args(argv)
    console = SimulatedConsole(
        console_id=args.state_dir.rstrip("/").rsplit("/", 1)[-1] or "console",
        server_url=args.server,
        state_dir=args.state_dir,
        request_timeout=args.request_timeout,
        auto_report=False,
    )
    try:
        if args.command == "clock":
            result = console.set_test_clock(args.minute)
        elif args.command == "grant":
            result = console.receive_authorization(
                {
                    "request_id": args.request_id,
                    "permit_id": args.permit_id,
                    "count": args.count,
                    "valid_minute": args.valid_minute,
                }
            )
        elif args.command == "trial":
            result = console.trial(
                {
                    "operation_id": args.operation_id,
                    "request_id": args.request_id,
                    "level_db": args.level_db,
                    "note": args.note,
                }
            )
        elif args.command == "return":
            result = console.return_authorization(args.request_id)
        elif args.command == "report":
            result = console.report_all()
        else:
            result = console.control_state()
    except ProtocolError as exc:
        payload: dict[str, Any] = {"error": str(exc)}
        if exc.code:
            payload["code"] = exc.code
        print(json.dumps(payload, ensure_ascii=False, indent=2))
        return 1
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))
    return 0


def main(argv: list[str] | None = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    if "--console-id" not in argv and "--state-dir" in argv:
        # Direct one-shot operation mode, e.g. for field scripts.
        return _cli(argv)
    parser = argparse.ArgumentParser(description="Independent offline-capable trial console")
    parser.add_argument("--console-id", required=True)
    parser.add_argument("--server", required=True, help="Trial server base URL")
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--control-host", default="127.0.0.1")
    parser.add_argument("--control-port", type=int, default=0)
    parser.add_argument("--uplink-interval", type=float, default=1.0)
    parser.add_argument("--request-timeout", type=float, default=3.0)
    parser.add_argument("--initial-test-clock", type=int, default=0)
    parser.add_argument("--no-auto-report", action="store_true")
    parser.add_argument("--start-offline", action="store_true")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )

    console = SimulatedConsole(
        console_id=args.console_id,
        server_url=args.server,
        state_dir=args.state_dir,
        uplink_interval=args.uplink_interval,
        request_timeout=args.request_timeout,
        initial_test_clock=args.initial_test_clock,
        auto_report=not args.no_auto_report,
    )
    if args.start_offline:
        with console.lock:
            console.state["link_up"] = False
            console._persist_locked()

    handler = build_control_handler(console)
    control_httpd = ThreadingHTTPServer((args.control_host, args.control_port), handler)
    actual_port = int(control_httpd.server_address[1])
    url = write_console_endpoint(Path(args.state_dir), args.control_host, actual_port)

    control_thread = threading.Thread(
        target=control_httpd.serve_forever, name=f"console-control-{console.console_id}", daemon=True
    )
    control_thread.start()
    uplink_thread = threading.Thread(
        target=console.run_uplink, name=f"console-uplink-{console.console_id}", daemon=True
    )
    uplink_thread.start()

    def handle_signal(signum: int, frame: Any) -> None:  # noqa: ARG001
        console.request_stop()
        threading.Thread(target=control_httpd.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)
    LOGGER.info(
        "console %s control endpoint %s (server %s)",
        console.console_id, url, console.server_url,
    )
    try:
        while not console.stop_event.wait(0.2):
            pass
    finally:
        console.request_stop()
        control_httpd.shutdown()
        control_httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
