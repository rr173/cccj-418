"""End-to-end, multi-process reproduction of the park sound specification.

The runner starts the real server process and three real station processes
(one per station id).  It drives them over HTTP/control endpoints and verifies
the difficult ordering/isolation rules from the problem statement:

* A,B cover minute 0; B,C cover explicit future minute 1;
* A's durably persisted but unsent second-59 value 9 is retransmitted after a
  disconnect/recovery and wins over B's 4;
* in the no-pending branch, the isolated A second becomes a bounded-evidence
  vacancy and the result is B's 4;
* a complete station outbox export registered as custody evidence adopts 9
  while A remains offline;
* killing and restarting a station process resumes its durable outbox.

Run:  python -m park_sound.demo --case all
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .model import final_second, make_observation
from .protocol import ApiError, get_json, post_json

WORKSPACE = Path(__file__).resolve().parent.parent
STATION_IDS = ("A", "B", "C")


# ---------------------------------------------------------------------------
# Process supervision
# ---------------------------------------------------------------------------


@dataclass
class ProcessHandle:
    name: str
    popen: subprocess.Popen[bytes]
    log_path: Path
    log_file: Any = None

    def stop(self, timeout: float = 8.0) -> None:
        if self.popen.poll() is None:
            self.popen.terminate()
            try:
                self.popen.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.popen.kill()
                self.popen.wait(timeout=timeout)
        if self.log_file is not None:
            try:
                self.log_file.close()
            except OSError:
                pass
            self.log_file = None

    def kill(self) -> None:
        if self.popen.poll() is None:
            self.popen.kill()
            self.popen.wait(timeout=8)
        if self.log_file is not None:
            try:
                self.log_file.close()
            except OSError:
                pass
            self.log_file = None


@dataclass
class System:
    root: Path
    server: ProcessHandle
    server_url: str
    stations: dict[str, ProcessHandle]
    control_urls: dict[str, str]

    def control(self, station: str) -> str:
        return self.control_urls[station]

    def close(self) -> None:
        for handle in self.stations.values():
            handle.stop()
        self.server.stop()

    def __enter__(self) -> "System":
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()


def _environment() -> dict[str, str]:
    env = os.environ.copy()
    existing = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = str(WORKSPACE) + (os.pathsep + existing if existing else "")
    env["PYTHONUNBUFFERED"] = "1"
    return env


def _spawn(name: str, command: list[str], log_path: Path) -> ProcessHandle:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_file = log_path.open("wb")
    process = subprocess.Popen(
        command,
        cwd=str(WORKSPACE),
        stdout=log_file,
        stderr=subprocess.STDOUT,
        env=_environment(),
    )
    return ProcessHandle(name=name, popen=process, log_path=log_path, log_file=log_file)


def _log_tail(path: Path, bytes_count: int = 6000) -> str:
    try:
        raw = path.read_bytes()[-bytes_count:]
        return raw.decode("utf-8", errors="replace")
    except OSError:
        return "<log unavailable>"


def wait_endpoint_file(path: Path, process: ProcessHandle, timeout: float = 12.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        if path.exists():
            try:
                return json.loads(path.read_text(encoding="utf-8"))
            except json.JSONDecodeError as exc:
                last_error = exc
        if process.popen.poll() is not None:
            raise RuntimeError(
                f"{process.name} exited with code {process.popen.returncode}; "
                f"log tail:\n{_log_tail(process.log_path)}"
            )
        time.sleep(0.02)
    raise TimeoutError(f"timed out waiting for endpoint file {path}; last={last_error}")


def wait_url_ok(url: str, path: str, timeout: float = 12.0) -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            result = get_json(url, path, timeout=1.5)
            if isinstance(result, dict) and result.get("ok") is True:
                return
        except ApiError as exc:
            last_error = exc
        time.sleep(0.03)
    raise TimeoutError(f"service {url}{path} not ready: {last_error}")


def start_server(root: Path, isolation_wait: float) -> tuple[ProcessHandle, str]:
    log_path = root / "logs" / "server.log"
    command = [
        sys.executable,
        "-m",
        "park_sound.server",
        "--host",
        "127.0.0.1",
        "--port",
        "0",
        "--data-dir",
        str(root / "server"),
        "--initial-coverage",
        "A,B",
        "--initial-minute",
        "0",
        "--isolation-wait-seconds",
        str(isolation_wait),
        "--tick",
        "0.05",
    ]
    server = _spawn("server", command, log_path)
    try:
        endpoint = wait_endpoint_file(root / "server" / "endpoint.json", server)
        url = str(endpoint["url"])
        wait_url_ok(url, "/health")
    except Exception:
        server.stop()
        raise
    return server, url


def start_station(
    root: Path,
    station_id: str,
    server_url: str,
    *,
    log_suffix: str = "",
    extra_args: list[str] | None = None,
) -> tuple[ProcessHandle, str]:
    state_dir = root / station_id
    endpoint_path = state_dir / "control-endpoint.json"
    # A restart reuses the state directory but must not hand the supervisor the
    # previous process's port from a stale endpoint file.
    endpoint_path.unlink(missing_ok=True)
    log_path = root / "logs" / f"station-{station_id}{log_suffix}.log"
    command = [
        sys.executable,
        "-m",
        "park_sound.station",
        "--id",
        station_id,
        "--server",
        server_url,
        "--state-dir",
        str(state_dir),
        "--control-host",
        "127.0.0.1",
        "--control-port",
        "0",
        "--poll-interval",
        "0.02",
        "--batch-size",
        "100",
        "--request-timeout",
        "3",
        "--retry-base",
        "0.03",
        "--retry-cap",
        "0.5",
        "--schedule-interval",
        "0.2",
    ]
    if extra_args:
        command.extend(extra_args)
    station = _spawn(f"station-{station_id}{log_suffix}", command, log_path)
    try:
        endpoint = wait_endpoint_file(endpoint_path, station)
        control_url = str(endpoint["url"])
        wait_url_ok(control_url, "/control/health")
    except Exception:
        station.stop()
        raise
    return station, control_url


def start_system(
    root: str | Path,
    *,
    isolation_wait: float = 2.0,
    station_extra_args: list[str] | None = None,
) -> System:
    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)
    server, server_url = start_server(root, isolation_wait)
    stations: dict[str, ProcessHandle] = {}
    controls: dict[str, str] = {}
    try:
        for sid in STATION_IDS:
            handle, control_url = start_station(
                root, sid, server_url, extra_args=station_extra_args
            )
            stations[sid] = handle
            controls[sid] = control_url
    except Exception:
        for handle in stations.values():
            handle.stop()
        server.stop()
        raise
    return System(root=root, server=server, server_url=server_url, stations=stations, control_urls=controls)


# ---------------------------------------------------------------------------
# Scenario helpers
# ---------------------------------------------------------------------------


def minute_records(
    station: str,
    minute: int,
    *,
    value: int | None = None,
    value_fn: Callable[[int], int] | None = None,
    overrides: dict[int, int | None] | None = None,
    empties: tuple[int, ...] = (),
) -> list[dict[str, Any]]:
    overrides = overrides or {}
    records: list[dict[str, Any]] = []
    for second in range(60):
        if second in empties or overrides.get(second, "__missing__") is None and second in overrides:
            records.append(make_observation(station, minute, second, "empty"))
            continue
        if second in overrides:
            db = overrides[second]
            if db is None:
                records.append(make_observation(station, minute, second, "empty"))
            else:
                records.append(make_observation(station, minute, second, "value", int(db)))
        elif value_fn is not None:
            records.append(make_observation(station, minute, second, "value", int(value_fn(second))))
        else:
            db = 40 + (second % 17) if value is None else int(value)
            records.append(make_observation(station, minute, second, "value", db))
    return records


def wait_until(predicate: Callable[[], bool], *, timeout: float = 10.0, message: str = "condition") -> None:
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except Exception as exc:  # noqa: BLE001 - polling helpers may race startup
            last_error = exc
        time.sleep(0.03)
    raise AssertionError(f"timed out waiting for {message}; last_error={last_error!r}")


def get_announcement_or_none(server_url: str, minute: int) -> dict[str, Any] | None:
    try:
        return get_json(server_url, f"/v1/announcements/{minute}", timeout=2.0)
    except ApiError as exc:
        if exc.status == 404:
            return None
        raise


def wait_final(server_url: str, minute: int, *, timeout: float = 12.0) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        announcement = get_announcement_or_none(server_url, minute)
        if announcement is not None:
            return announcement
        time.sleep(0.03)
    raise AssertionError(f"final announcement for minute {minute} was not published")


def final_minutes_on_disk(root: Path) -> list[int]:
    path = root / "server" / "final-announcements.jsonl"
    if not path.exists():
        return []
    minutes: list[int] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            minutes.append(int(json.loads(line)["minute"]))
    return minutes


def issue_rotation(system: System) -> dict[str, Any]:
    return post_json(
        system.server_url,
        "/v1/admin/schedule",
        {
            "effective_minute": 1,
            "stations": ["B", "C"],
            "note": "minute 0: A,B; explicit future minute 1: B,C",
        },
        timeout=5.0,
    )


def prepare_common_minutes(system: System, *, b0_sec59: int = 4) -> None:
    """Deliver all complete facts except A:0:59 in the pending branch."""
    post_json(
        system.control("A"),
        "/control/commit",
        {"records": [make_observation("A", 0, s, "value", 50 + (s % 10)) for s in range(59)]},
        timeout=5.0,
    )
    b0 = minute_records("B", 0, value=45, overrides={59: b0_sec59})
    post_json(system.control("B"), "/control/commit", {"records": b0}, timeout=5.0)
    wait_until(
        lambda: get_json(system.control("A"), "/control/state", timeout=2.0)["pending_count"] == 0,
        message="A seconds 0..58 acknowledged",
    )
    wait_until(
        lambda: get_json(system.control("B"), "/control/state", timeout=2.0)["pending_count"] == 0,
        message="B minute 0 acknowledged",
    )

    issue_rotation(system)

    b1 = minute_records("B", 1, value=35, overrides={59: 41})
    c1 = minute_records("C", 1, value=36, overrides={59: 42})
    post_json(system.control("B"), "/control/commit", {"records": b1}, timeout=5.0)
    post_json(system.control("C"), "/control/commit", {"records": c1}, timeout=5.0)
    wait_until(
        lambda: get_json(system.server_url, "/v1/minutes/1", timeout=2.0)["ready"] is True,
        timeout=10,
        message="minute 1 fully collected and ready",
    )


def assert_ordered_pair(system: System) -> tuple[dict[str, Any], dict[str, Any]]:
    ann0 = wait_final(system.server_url, 0)
    ann1 = wait_final(system.server_url, 1)
    on_disk = final_minutes_on_disk(system.root)
    assert on_disk == [0, 1], f"final log order/count was {on_disk}"
    assert ann0["sequence"] == 1 and ann1["sequence"] == 2
    assert ann0["coverage_stations"] == ["A", "B"]
    assert ann1["coverage_stations"] == ["B", "C"]
    assert len(ann0["seconds"]) == 60 and len(ann1["seconds"]) == 60
    count_m0 = sum(1 for m in on_disk if m == 0)
    assert count_m0 == 1
    return ann0, ann1


# ---------------------------------------------------------------------------
# Cases
# ---------------------------------------------------------------------------


def run_retransmit_case(root: Path) -> dict[str, Any]:
    with start_system(root, isolation_wait=3.0) as system:
        prepare_common_minutes(system)

        snap0 = get_json(system.server_url, "/v1/minutes/0", timeout=2.0)
        sec59 = next(item for item in snap0["seconds"] if item["second"] == 59)
        assert sec59["state"] == "pending" and sec59["missing"] == ["A"], sec59
        b_report = next(r for r in sec59["reports"] if r["station"] == "B")
        assert b_report["kind"] == "value" and b_report["db"] == 4

        # Minute 1 is ready, but minute 0 is undetermined: it must not finalize.
        time.sleep(0.25)
        assert get_json(system.server_url, "/v1/announcements", timeout=2.0)["announcements"] == []

        # A is isolated/disconnected after its earlier facts were delivered.
        # Its sec 59=9 is durably committed in the station outbox but unsent.
        post_json(system.control("A"), "/control/disconnect", {})
        post_json(
            system.control("A"),
            "/control/commit",
            {"records": [make_observation("A", 0, 59, "value", 9)]},
            timeout=5.0,
        )
        wait_until(
            lambda: get_json(system.control("A"), "/control/state", timeout=2.0)["pending_count"] == 1,
            message="A sec59=9 durable and pending",
        )

        evidence = post_json(
            system.server_url,
            "/v1/admin/isolation",
            {
                "station_id": "A",
                "interval": {
                    "start_minute": 0,
                    "start_second": 0,
                    "end_minute": 0,
                    "end_second": 59,
                },
                "wait_seconds": 3.0,
                "reason": "A quarantined; only pre-isolation outbox retransmission may arrive",
            },
            timeout=5.0,
        )
        evidence_id = evidence["evidence"]["evidence_id"]

        # Existing fact is still in flight/retry state: no final yet.
        time.sleep(0.25)
        assert get_announcement_or_none(system.server_url, 0) is None

        # Recover A's uplink and let bounded exponential-backoff retransmission
        # deliver the durable record.
        post_json(system.control("A"), "/control/connect", {})
        ann0, ann1 = assert_ordered_pair(system)
        sec59_final = final_second(ann0, 59)
        assert sec59_final["state"] == "value", sec59_final
        assert sec59_final["value"] == 9, sec59_final
        assert sec59_final["winner"] == ["A"], sec59_final
        reports = {r["station"]: r for r in sec59_final["reports"]}
        assert reports["A"]["db"] == 9 and reports["B"]["db"] == 4

        return {
            "case": "retransmit-pending-9-wins",
            "root": str(root),
            "evidence_id": evidence_id,
            "minute0_sec59": sec59_final,
            "final_order": final_minutes_on_disk(root),
        }


def run_no_pending_case(root: Path) -> dict[str, Any]:
    with start_system(root, isolation_wait=0.8) as system:
        prepare_common_minutes(system, b0_sec59=4)

        # A has already delivered seconds 0..58, but there is deliberately no
        # A:0:59 fact anywhere in its durable outbox.
        post_json(system.control("A"), "/control/disconnect", {})
        control_state = get_json(system.control("A"), "/control/state", timeout=2.0)
        assert control_state["pending_count"] == 0
        assert all(r["second"] != 59 for r in control_state["pending"])

        time.sleep(0.2)
        assert get_json(system.server_url, "/v1/announcements", timeout=2.0)["announcements"] == []

        evidence = post_json(
            system.server_url,
            "/v1/admin/isolation",
            {
                "station_id": "A",
                "interval": {
                    "start_minute": 0,
                    "start_second": 0,
                    "end_minute": 0,
                    "end_second": 59,
                },
                "wait_seconds": 0.8,
                "reason": "A permanently unable to first-submit; no pending sec59 export",
            },
            timeout=5.0,
        )
        evidence_id = evidence["evidence"]["evidence_id"]

        ann0, ann1 = assert_ordered_pair(system)
        sec59 = final_second(ann0, 59)
        assert sec59["state"] == "value", sec59
        assert sec59["value"] == 4, sec59
        assert sec59["winner"] == ["B"], sec59
        reports = {r["station"]: r for r in sec59["reports"]}
        assert reports["B"]["kind"] == "value" and reports["B"]["db"] == 4
        assert reports["A"]["kind"] == "empty"
        assert reports["A"]["source"] == "isolation_evidence"
        assert reports["A"]["evidence_id"] == evidence_id

        return {
            "case": "no-pending-isolation-vacancy-b-wins-4",
            "root": str(root),
            "evidence_id": evidence_id,
            "minute0_sec59": sec59,
            "final_order": final_minutes_on_disk(root),
        }


def run_custody_case(root: Path) -> dict[str, Any]:
    with start_system(root, isolation_wait=10.0) as system:
        prepare_common_minutes(system)

        post_json(system.control("A"), "/control/disconnect", {})
        post_json(
            system.control("A"),
            "/control/commit",
            {"records": [make_observation("A", 0, 59, "value", 9)]},
            timeout=5.0,
        )
        wait_until(
            lambda: get_json(system.control("A"), "/control/state", timeout=2.0)["pending_count"] == 1,
            message="A59 in local durable outbox",
        )

        # Administrator obtains a reliable durable export from the isolated
        # station and registers it together with isolation evidence.
        export = get_json(system.control("A"), "/control/export-pending", timeout=2.0)
        assert len(export["pending_records"]) == 1
        assert export["pending_records"][0]["db"] == 9

        evidence = post_json(
            system.server_url,
            "/v1/admin/isolation",
            {
                "station_id": "A",
                "interval": {
                    "start_minute": 0,
                    "start_second": 0,
                    "end_minute": 0,
                    "end_second": 59,
                },
                "wait_seconds": 10.0,
                "reason": "reliable station outbox custody snapshot",
                "pending_records": export["pending_records"],
                "pending_complete": True,
            },
            timeout=5.0,
        )
        evidence_id = evidence["evidence"]["evidence_id"]

        # A remains network-isolated; the custody evidence itself supplies 9.
        state_a = get_json(system.control("A"), "/control/state", timeout=2.0)
        assert state_a["link_up"] is False

        ann0, ann1 = assert_ordered_pair(system)
        sec59 = final_second(ann0, 59)
        assert sec59["state"] == "value" and sec59["value"] == 9, sec59
        assert sec59["winner"] == ["A"]
        reports = {r["station"]: r for r in sec59["reports"]}
        assert reports["A"]["source"] == "custody_evidence"
        assert reports["A"]["evidence_id"] == evidence_id

        return {
            "case": "custody-export-adopts-pending-9",
            "root": str(root),
            "evidence_id": evidence_id,
            "minute0_sec59": sec59,
            "final_order": final_minutes_on_disk(root),
        }


def run_restart_case(root: Path) -> dict[str, Any]:
    with start_system(root, isolation_wait=2.0) as system:
        # B is fully delivered.
        b0 = minute_records("B", 0, value=1)
        post_json(system.control("B"), "/control/commit", {"records": b0}, timeout=5.0)
        wait_until(
            lambda: get_json(system.control("B"), "/control/state", timeout=2.0)["pending_count"] == 0,
            message="B acknowledged",
        )

        # A accumulates a full durable outbox while its uplink is down.
        post_json(system.control("A"), "/control/disconnect", {})
        a0 = minute_records("A", 0, value=10, overrides={59: 99})
        post_json(system.control("A"), "/control/commit", {"records": a0}, timeout=5.0)
        wait_until(
            lambda: get_json(system.control("A"), "/control/state", timeout=2.0)["pending_count"] == 60,
            message="all 60 A records durable before crash",
        )

        old_a = system.stations["A"]
        old_control = system.control_urls["A"]
        old_a.kill()  # SIGKILL: simulate process crash, not graceful shutdown

        new_a, new_control = start_station(root, "A", system.server_url, log_suffix="-restart")
        system.stations["A"] = new_a
        system.control_urls["A"] = new_control

        # Restarted process reloads state and resumes the outbox without any
        # scenario call to re-commit the samples.
        wait_until(
            lambda: get_json(new_control, "/control/state", timeout=2.0)["pending_count"] == 0,
            timeout=12,
            message="restarted A drains durable outbox",
        )
        ann0 = wait_final(system.server_url, 0, timeout=12)
        sec59 = final_second(ann0, 59)
        assert sec59["state"] == "value" and sec59["value"] == 99, sec59
        assert sec59["winner"] == ["A"]

        return {
            "case": "station-crash-restart-retransmit",
            "root": str(root),
            "old_control_url": old_control,
            "new_control_url": new_control,
            "minute0_sec59": sec59,
            "final_order": final_minutes_on_disk(root),
        }


def run_autonomous_case(root: Path) -> dict[str, Any]:
    """Three station processes generate their own accelerated whole-second data."""
    generator_args = [
        "--generate",
        "--start-minute",
        "0",
        "--minutes",
        "2",
        "--second-delay",
        "0.01",
    ]
    with start_system(root, isolation_wait=1.0, station_extra_args=generator_args) as system:
        # Service-issued rotation is effective at the explicit future minute 1.
        issue_rotation(system)

        ann0 = wait_final(system.server_url, 0, timeout=25.0)
        ann1 = wait_final(system.server_url, 1, timeout=25.0)
        assert final_minutes_on_disk(root) == [0, 1]
        assert ann0["coverage_stations"] == ["A", "B"]
        assert ann1["coverage_stations"] == ["B", "C"]
        assert all(item["state"] == "value" for item in ann0["seconds"])
        assert all(item["state"] == "value" for item in ann1["seconds"])

        for sid in STATION_IDS:
            wait_until(
                lambda sid=sid: get_json(system.control(sid), "/control/state", timeout=2.0)[
                    "pending_count"
                ]
                == 0,
                timeout=15,
                message=f"autonomous station {sid} drains outbox",
            )

        return {
            "case": "three-autonomous-stations-two-minutes",
            "root": str(root),
            "final_order": final_minutes_on_disk(root),
            "minute0_sec0": final_second(ann0, 0),
            "minute1_sec59": final_second(ann1, 59),
        }


def run_permit_case(root: Path) -> dict[str, Any]:
    """Event permit business over real server processes (no stations needed).

    Drives the new account/permit HTTP API end to end: quota registration with
    idempotent replay and content conflict, permit approval with global
    reservation feasibility, overlap rejection, cancellation cutoff driven by
    the logical clock, deterministic threshold/lexicographic settlement from
    final announcements, a released tail minute that is never billed, and a
    server process restart proving durable exactly-once write-offs.
    """
    server, url = start_server(root, isolation_wait=1.0)
    restarted = False
    try:
        # Minute 0 finalizes first and establishes last_announced_minute = 0.
        post_json(
            url,
            "/v1/records",
            {"records": minute_records("A", 0, value=40) + minute_records("B", 0, value=40)},
            timeout=5.0,
        )
        wait_final(url, 0, timeout=12.0)

        # Sponsor accounts: a has a tiny quota, b carries the bulk.
        acc_a = post_json(url, "/v1/admin/accounts", {"account_id": "acct-a", "quota": 10})
        acc_b = post_json(url, "/v1/admin/accounts", {"account_id": "acct-b", "quota": 240})
        assert acc_a["account_id"] == "acct-a" and acc_a["available"] == 10

        # Same number + same content replays the original object.
        acc_a_replay = post_json(
            url, "/v1/admin/accounts", {"account_id": "acct-a", "quota": 10}
        )
        assert acc_a_replay["registered_at"] == acc_a["registered_at"]
        # Changed content under the same number is rejected.
        try:
            post_json(url, "/v1/admin/accounts", {"account_id": "acct-a", "quota": 999})
            raise AssertionError("account quota change must be rejected")
        except ApiError as exc:
            assert exc.status == 409, exc

        permit_payload = {
            "permit_id": "PERMIT-DEMO-1",
            "start_minute": 2,
            "end_minute": 6,  # half-open: minutes 2,3,4,5
            "threshold_db": 60,
            "account_ids": ["acct-b", "acct-a"],  # wire order is unordered
        }
        permit = post_json(url, "/v1/admin/permits", permit_payload, timeout=5.0)
        assert permit["status"] == "approved"
        assert permit["account_ids"] == ["acct-a", "acct-b"]
        assert permit["summary"]["pending_minutes"] == 4

        permit_replay = post_json(url, "/v1/admin/permits", permit_payload, timeout=5.0)
        assert permit_replay["created_at"] == permit["created_at"]
        try:
            post_json(
                url,
                "/v1/admin/permits",
                {**permit_payload, "threshold_db": 61},
                timeout=5.0,
            )
            raise AssertionError("permit content reuse with changed threshold must be rejected")
        except ApiError as exc:
            assert exc.status == 409, exc

        # Overlapping second permit is forbidden while the first is binding.
        try:
            post_json(
                url,
                "/v1/admin/permits",
                {
                    "permit_id": "PERMIT-DEMO-OVERLAP",
                    "start_minute": 3,
                    "end_minute": 5,
                    "threshold_db": 60,
                    "account_ids": ["acct-a"],
                },
                timeout=5.0,
            )
            raise AssertionError("overlapping permit must be rejected")
        except ApiError as exc:
            assert exc.status == 409 and exc.body.get("code") == "PERMIT_OVERLAP", exc

        # Logical clock advances to 4 while announcements only reach minute 0.
        post_json(url, "/v1/admin/clock", {"minute": 4}, timeout=5.0)
        cancelled = post_json(
            url,
            f"/v1/admin/permits/PERMIT-DEMO-1/cancel",
            {"reason": "rain delay; event ends after minute 4"},
            timeout=5.0,
        )
        # K = max(C=4, L=0) = 4 -> cancellation effective minute 5 releases m5.
        assert cancelled["cancel"]["effective_minute"] == 5, cancelled["cancel"]
        assert cancelled["released_minutes"] == [5], cancelled["released_minutes"]
        assert [m["minute"] for m in cancelled["pending_minutes"]] == [2, 3, 4]
        # Repeated cancel returns the frozen cutoff without expanding the interval.
        cancelled_again = post_json(
            url, f"/v1/admin/permits/PERMIT-DEMO-1/cancel", {"reason": "repeat"}
        )
        assert cancelled_again["cancel"]["effective_minute"] == 5
        assert cancelled_again["cancel"]["reason"] == "rain delay; event ends after minute 4"

        # Build the announcement stream: m1 is a bridge; m2 has 11 chargeable
        # seconds (0..9 at 70, sec10 exactly 60, sec11 at 59 below threshold);
        # m3/m4 are fully loud (60 each); m5 is loud too but released.
        records = minute_records("A", 1, value=10) + minute_records("B", 1, value=10)
        overrides = {second: 70 for second in range(10)}
        overrides[10] = 60
        overrides[11] = 59
        m2 = minute_records("A", 2, value=30, overrides=overrides)
        m2 += minute_records("B", 2, value=30, overrides=overrides)
        records += m2
        for minute in (3, 4, 5):
            records += minute_records("A", minute, value=80)
            records += minute_records("B", minute, value=80)
        post_json(url, "/v1/records", {"records": records}, timeout=10.0)

        # The publisher is contiguous; waiting for minute 5 means 1..5 announced
        # and the settlement hook has written off minutes 2,3,4.
        wait_final(url, 5, timeout=20.0)
        wait_until(
            lambda: get_json(url, "/v1/permits/PERMIT-DEMO-1", timeout=2.0)[
                "summary"
            ]["settled_minutes"]
            == 3,
            timeout=15.0,
            message="permit minutes 2,3,4 settled",
        )

        settled_permit = get_json(url, "/v1/permits/PERMIT-DEMO-1", timeout=2.0)
        settled = {item["minute"]: item for item in settled_permit["settled_minutes"]}
        assert sorted(settled) == [2, 3, 4], settled.keys()
        assert settled[2]["charge_count"] == 11
        assert settled[2]["deductions_by_account"] == {"acct-a": 10, "acct-b": 1}
        assert [
            (row["second"], row["account_id"]) for row in settled[2]["charges"]
        ] == [(second, "acct-a") for second in range(10)] + [(10, "acct-b")]
        assert settled[3]["deductions_by_account"] == {"acct-b": 60}
        assert settled[4]["deductions_by_account"] == {"acct-b": 60}
        assert settled_permit["released_minutes"] == [5]
        assert settled_permit["summary"]["deductions_by_account"] == {
            "acct-a": 10,
            "acct-b": 121,
        }
        assert settled_permit["summary"]["total_deducted"] == 131

        alpha_view = get_json(url, "/v1/accounts/acct-a", timeout=2.0)
        beta_view = get_json(url, "/v1/accounts/acct-b", timeout=2.0)
        assert alpha_view["deducted"] == 10 and alpha_view["available"] == 0
        assert beta_view["deducted"] == 121 and beta_view["available"] == 119
        assert alpha_view["charge_count"] == 10 and beta_view["charge_count"] == 121

        # Restart the real server process against the same data directory.
        server.stop()
        server = None  # type: ignore[assignment]
        endpoint = root / "server" / "endpoint.json"
        endpoint.unlink(missing_ok=True)
        server2, url2 = start_server(root, isolation_wait=1.0)
        restarted = True
        try:
            wait_url_ok(url2, "/health", timeout=12.0)
            restarted_permit = get_json(url2, "/v1/permits/PERMIT-DEMO-1", timeout=3.0)
            assert restarted_permit["summary"]["total_deducted"] == 131
            assert restarted_permit["summary"]["deductions_by_account"] == {
                "acct-a": 10,
                "acct-b": 121,
            }
            assert len(restarted_permit["settled_minutes"]) == 3
            alpha2 = get_json(url2, "/v1/accounts/acct-a", timeout=3.0)
            beta2 = get_json(url2, "/v1/accounts/acct-b", timeout=3.0)
            assert alpha2["deducted"] == 10 and beta2["deducted"] == 121
            assert alpha2["charge_count"] == 10 and beta2["charge_count"] == 121
            # Final log on disk still has exactly one announcement per minute.
            assert final_minutes_on_disk(root) == [0, 1, 2, 3, 4, 5]
        finally:
            server2.stop()

        return {
            "case": "event-permit-quota-settlement-cancel-restart",
            "root": str(root),
            "permit_id": "PERMIT-DEMO-1",
            "settled_minutes": [2, 3, 4],
            "released_minutes": [5],
            "deductions_by_account": {"acct-a": 10, "acct-b": 121},
            "total_deducted": 131,
            "restart_no_double_charge": True,
        }
    finally:
        if server is not None:
            server.stop()


CASES: dict[str, Callable[[Path], dict[str, Any]]] = {
    "autonomous": run_autonomous_case,
    "retransmit": run_retransmit_case,
    "no-pending": run_no_pending_case,
    "custody": run_custody_case,
    "restart": run_restart_case,
    "permit": run_permit_case,
}


def run_case(case: str, root: str | Path | None = None) -> dict[str, Any]:
    if case not in CASES:
        raise ValueError(f"unknown case {case!r}; choose from {sorted(CASES)}")
    case_root = Path(root) if root is not None else Path(tempfile.mkdtemp(prefix=f"park-sound-{case}-"))
    case_root.mkdir(parents=True, exist_ok=True)
    result = CASES[case](case_root)
    print(f"[demo] PASS {case}: {json.dumps(result, ensure_ascii=False, indent=2)}", flush=True)
    return result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run park sound multi-process scenarios")
    parser.add_argument(
        "--case",
        choices=["all", *CASES.keys()],
        default="retransmit",
        help="scenario to run (default: retransmit example)",
    )
    parser.add_argument("--root", default=None, help="directory for logs/state (default: temporary)")
    args = parser.parse_args(argv)

    try:
        if args.case == "all":
            parent = Path(args.root) if args.root else Path(tempfile.mkdtemp(prefix="park-sound-all-"))
            parent.mkdir(parents=True, exist_ok=True)
            results = [
                run_case(name, parent / name)
                for name in ("autonomous", "retransmit", "no-pending", "custody", "restart", "permit")
            ]
            print("[demo] ALL CASES PASSED")
            print(json.dumps(results, ensure_ascii=False, indent=2))
        else:
            run_case(args.case, args.root)
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"[demo] FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
