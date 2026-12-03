"""Park sound collection and ordered announcement server.

The server is the single authority for:

* append-only coverage directives with explicit effective minute;
* idempotent station observations and durable server-side state;
* administrator isolation evidence and bounded reconciliation;
* per-second aggregation against the minute's frozen coverage set;
* contiguous, exactly-once final announcements in minute order.

Station processes may send in any network order and may retry.  The server
never finalizes a minute while one of its required stations/seconds is still
unknown, and a ready later minute cannot overtake an earlier blocked minute.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import signal
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from .model import (
    SCHEMA_VERSION,
    ProtocolError,
    build_final_announcement,
    build_minute_snapshot,
    iter_interval_slots,
    make_directive,
    make_observation,
    resolve_coverage,
    utc_now_iso,
    validate_interval,
    validate_minute,
    validate_observation,
    validate_station_id,
)
from .store import append_jsonl, read_jsonl, write_json_atomic

LOGGER = logging.getLogger("park_sound.server")

DASHBOARD_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>公园声音观测 · 临时状态</title>
<style>
:root { color-scheme: dark; }
body { margin:0; font-family: system-ui, -apple-system, "Noto Sans CJK SC", sans-serif; background:#101418; color:#e8eef2; }
header { padding:18px 24px; border-bottom:1px solid #26313a; display:flex; gap:16px; align-items:baseline; flex-wrap:wrap; }
h1 { font-size:20px; margin:0; }
.muted { color:#93a4b1; font-size:13px; }
main { padding:18px 24px; display:grid; gap:18px; }
.card { background:#171d23; border:1px solid #2a3540; border-radius:12px; padding:16px; }
.card h2 { margin:0 0 4px; font-size:16px; }
.meta { color:#9fb1bf; font-size:13px; margin-bottom:12px; }
.grid { display:grid; grid-template-columns: repeat(20, minmax(34px,1fr)); gap:4px; }
.cell { border-radius:6px; padding:5px 2px; text-align:center; font-size:11px; border:1px solid transparent; min-height:34px; }
.cell small { display:block; opacity:.75; font-size:9px; }
.value { background:#173f2c; border-color:#276b49; }
.empty { background:#3a3320; border-color:#75622c; }
.pending { background:#3d2026; border-color:#7a3542; animation:pulse 1.2s infinite; }
.no_coverage { background:#242a31; }
.final-badge { display:inline-block; padding:2px 8px; border-radius:999px; background:#1f4d7a; color:#dceeff; font-size:12px; margin-left:8px; }
.interim-badge { display:inline-block; padding:2px 8px; border-radius:999px; background:#4a3a16; color:#ffe6a8; font-size:12px; margin-left:8px; }
@keyframes pulse { 50% { opacity:.55; } }
a { color:#8cc8ff; }
</style>
</head>
<body>
<header>
  <h1>公园声音观测</h1>
  <span class="muted">临时状态每 0.5 秒刷新；最终公告按分钟连续发布</span>
  <span class="muted" id="updated"></span>
</header>
<main id="minutes">加载中…</main>
<script>
function cls(s) { return s === 'value' ? 'value' : s === 'empty' ? 'empty' : s === 'pending' ? 'pending' : 'no_coverage'; }
function label(it) {
  if (it.state === 'value') return it.value;
  if (it.state === 'empty') return '空';
  if (it.state === 'pending') return '?';
  return '—';
}
async function refresh() {
  try {
    const data = await fetch('/v1/minutes', {cache:'no-store'}).then(r => r.json());
    const root = document.getElementById('minutes');
    root.innerHTML = '';
    for (const m of data.minutes) {
      const card = document.createElement('section'); card.className = 'card';
      const badge = m.final ? '<span class="final-badge">最终 #'+m.final.sequence+'</span>'
        : '<span class="interim-badge">临时</span>';
      card.innerHTML = '<h2>分钟 '+m.minute+badge+'</h2>' +
        '<div class="meta">覆盖站：'+(m.coverage_stations||[]).join('、')+
        '；就绪：'+(m.ready?'是':'否')+'</div>';
      const grid = document.createElement('div'); grid.className='grid';
      for (const s of m.seconds) {
        const d = document.createElement('div'); d.className='cell '+cls(s.state);
        d.title = '第'+s.second+'秒: '+JSON.stringify(s.reports||[]);
        d.innerHTML = '<small>'+s.second+'</small>'+label(s);
        grid.appendChild(d);
      }
      card.appendChild(grid); root.appendChild(card);
    }
    document.getElementById('updated').textContent = '更新于 '+new Date().toLocaleTimeString();
  } catch (e) {
    document.getElementById('minutes').textContent = '无法连接服务：' + e;
  }
}
refresh(); setInterval(refresh, 500);
</script>
</body>
</html>
"""


class ServerRuntime:
    def __init__(
        self,
        data_dir: str | Path,
        *,
        initial_coverage: tuple[str, ...] = ("A", "B"),
        initial_minute: int = 0,
        isolation_wait_seconds: float = 2.0,
        tick_seconds: float = 0.05,
        announce_stdout: bool = True,
    ):
        self.data_dir = Path(data_dir)
        self.interim_dir = self.data_dir / "interim"
        self.final_dir = self.data_dir / "final"
        self.evidence_log = self.data_dir / "evidence.jsonl"
        self.final_log = self.data_dir / "final-announcements.jsonl"
        self.interim_log = self.data_dir / "interim-announcements.jsonl"
        self.state_path = self.data_dir / "server-state.json"
        self.interim_dir.mkdir(parents=True, exist_ok=True)
        self.final_dir.mkdir(parents=True, exist_ok=True)

        self.initial_minute = validate_minute(initial_minute, "initial_minute")
        self.isolation_wait_seconds = float(isolation_wait_seconds)
        self.tick_seconds = float(tick_seconds)
        self.announce_stdout = announce_stdout

        self.store = AtomicJsonStoreAdapter(self.state_path)
        self.state: dict[str, Any] = self.store.load(None) or {
            "schema": SCHEMA_VERSION,
            "current_minute": self.initial_minute,
            "publication_cursor": self.initial_minute,
            "directives": [],
            "records": {},
            "evidence": [],
            "cases": [],
        }
        self.state.setdefault("current_minute", self.initial_minute)
        self.state.setdefault("publication_cursor", self.initial_minute)
        self.state.setdefault("directives", [])
        self.state.setdefault("records", {})
        self.state.setdefault("evidence", [])
        self.state.setdefault("cases", [])

        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self._publisher: threading.Thread | None = None
        self.finals: dict[int, dict[str, Any]] = {}
        self._replay_final_log()
        self._ensure_initial_directive(tuple(initial_coverage))

    # ------------------------------------------------------------------ setup
    def _replay_final_log(self) -> None:
        for announcement in read_jsonl(self.final_log):
            minute = int(announcement["minute"])
            self.finals[minute] = announcement
        if self.finals:
            # The publisher only emits contiguous minutes.  Replay makes the
            # restarted server unable to announce an old minute twice.
            self.state["publication_cursor"] = max(self.finals) + 1

    def _ensure_initial_directive(self, initial_coverage: tuple[str, ...]) -> None:
        if self.state["directives"]:
            return
        directive = make_directive(
            self.initial_minute,
            initial_coverage,
            directive_id=f"coverage-initial-{self.initial_minute}",
            note="server bootstrap coverage",
        )
        self.state["directives"].append(directive)
        self._persist_locked()

    def start(self) -> None:
        self._publisher = threading.Thread(
            target=self._publish_loop, name="minute-publisher", daemon=True
        )
        self._publisher.start()
        LOGGER.info("server runtime started in %s", self.data_dir)

    def stop(self) -> None:
        self.stop_event.set()
        if self._publisher is not None:
            self._publisher.join(timeout=2.0)

    # ------------------------------------------------------------- persistence
    def _persist_locked(self) -> None:
        write_json_atomic(self.state_path, self.state)

    def _write_interim_locked(self, minute: int) -> dict[str, Any]:
        waiting = [
            case
            for case in self.state["cases"]
            if case.get("status") == "waiting"
        ]
        snapshot = build_minute_snapshot(
            minute,
            self.state["directives"],
            self.state["records"],
            waiting_evidence=waiting,
        )
        write_json_atomic(self.interim_dir / f"minute-{minute}.json", snapshot)
        # Every computed snapshot is also an append-only temporary announcement.
        # The latest file is convenient for dashboards; the JSONL is an audit
        # stream and is distinct from the exactly-once final log.
        append_jsonl(self.interim_log, snapshot)
        return snapshot

    def _write_final_files_locked(self, announcement: dict[str, Any]) -> None:
        minute = int(announcement["minute"])
        write_json_atomic(self.final_dir / f"minute-{minute}.json", announcement)

    # -------------------------------------------------------------- operations
    def health(self) -> dict[str, Any]:
        with self.lock:
            return {
                "ok": True,
                "schema": SCHEMA_VERSION,
                "time": utc_now_iso(),
                "current_minute": self.state["current_minute"],
                "cursor": self.state["publication_cursor"],
                "final_minutes": sorted(self.finals),
            }

    def list_schedule(self, station: str | None = None) -> dict[str, Any]:
        with self.lock:
            directives = list(self.state["directives"])
            if station is not None:
                station = validate_station_id(station)
                directives = [d for d in directives if station in d["stations"]]
            return {
                "schema": SCHEMA_VERSION,
                "current_minute": self.state["current_minute"],
                "directives": directives,
            }

    def add_schedule(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            effective = validate_minute(payload.get("effective_minute"), "effective_minute")
            stations = payload.get("stations")
            if not isinstance(stations, list):
                raise ProtocolError("stations must be a list")
            station_list = []
            for item in stations:
                sid = validate_station_id(item)
                if sid in station_list:
                    raise ProtocolError(f"duplicate station {sid}")
                station_list.append(sid)
            if not station_list:
                raise ProtocolError("coverage set must not be empty")
            if any(int(d["effective_minute"]) == effective for d in self.state["directives"]):
                raise ProtocolError(
                    f"a coverage directive already exists for minute {effective}", 409
                )
            if effective <= int(self.state["current_minute"]):
                raise ProtocolError(
                    "coverage changes must take effect at an explicit future minute "
                    f"(effective={effective}, current={self.state['current_minute']})",
                    409,
                )
            directive = make_directive(
                effective,
                station_list,
                directive_id=payload.get("id") or f"coverage-{effective}-{uuid.uuid4().hex[:8]}",
                note=str(payload.get("note", "")),
            )
            self.state["directives"].append(directive)
            self.state["directives"].sort(key=lambda d: int(d["effective_minute"]))
            self._persist_locked()
            LOGGER.info(
                "coverage directive %s effective minute %s: %s",
                directive["id"], effective, ",".join(station_list),
            )
            return directive

    def advance_clock(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            minute = validate_minute(payload.get("minute"), "minute")
            if minute < int(self.state["current_minute"]):
                raise ProtocolError("logical clock cannot move backwards", 409)
            self.state["current_minute"] = minute
            self._persist_locked()
            return {"current_minute": minute}

    def ingest_records(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise ProtocolError("request body must be a JSON object")
        raw_records = payload.get("records")
        if raw_records is None and isinstance(payload.get("record"), dict):
            raw_records = [payload["record"]]
        if not isinstance(raw_records, list) or not raw_records:
            raise ProtocolError("records must be a non-empty list")

        default_station = payload.get("station_id")
        results: list[dict[str, Any]] = []
        touched_minutes: set[int] = set()
        accepted = duplicate = conflict = invalid = 0

        with self.lock:
            for raw in raw_records:
                raw_id = raw.get("record_id") if isinstance(raw, dict) else None
                try:
                    obs = validate_observation(raw, default_station=default_station)
                except ProtocolError as exc:
                    invalid += 1
                    results.append(
                        {
                            "record_id": raw_id or "unknown",
                            "ok": False,
                            "status": "invalid",
                            "error": str(exc),
                        }
                    )
                    continue

                rid = obs["record_id"]
                existing = self.state["records"].get(rid)
                if existing is not None:
                    if self._same_fact(existing, obs):
                        duplicate += 1
                        results.append({"record_id": rid, "ok": True, "status": "duplicate"})
                    else:
                        conflict += 1
                        results.append(
                            {
                                "record_id": rid,
                                "ok": False,
                                "status": "conflict",
                                "error": "same station/second has a different fact",
                                "existing": {
                                    "kind": existing.get("kind"),
                                    "db": existing.get("db"),
                                },
                            }
                        )
                    continue

                obs["received_at"] = time.time()
                self.state["records"][rid] = obs
                accepted += 1
                touched_minutes.add(int(obs["minute"]))
                results.append({"record_id": rid, "ok": True, "status": "accepted"})

            if accepted or duplicate:
                self._persist_locked()
            for minute in sorted(touched_minutes):
                self._write_interim_locked(minute)

        return {
            "ok": invalid == 0 and conflict == 0,
            "accepted": accepted,
            "duplicate": duplicate,
            "conflict": conflict,
            "invalid": invalid,
            "results": results,
        }

    @staticmethod
    def _same_fact(a: dict[str, Any], b: dict[str, Any]) -> bool:
        return (
            a.get("station") == b.get("station")
            and int(a.get("minute", -1)) == int(b.get("minute", -2))
            and int(a.get("second", -1)) == int(b.get("second", -2))
            and a.get("kind") == b.get("kind")
            and a.get("db") == b.get("db")
        )

    def register_isolation(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise ProtocolError("evidence must be a JSON object")
        with self.lock:
            station = validate_station_id(payload.get("station_id"))
            interval = validate_interval(payload.get("interval") or {})
            wait_seconds = float(payload.get("wait_seconds", self.isolation_wait_seconds))
            if not 0.0 <= wait_seconds <= 3600.0:
                raise ProtocolError("wait_seconds must be between 0 and 3600")

            evidence_id = str(payload.get("evidence_id") or f"EV-{uuid.uuid4().hex[:12]}")
            if any(e.get("evidence_id") == evidence_id for e in self.state["evidence"]):
                raise ProtocolError(f"evidence id {evidence_id} already registered", 409)

            pending_raw = payload.get("pending_records", [])
            if pending_raw is None:
                pending_raw = []
            if not isinstance(pending_raw, list):
                raise ProtocolError("pending_records must be a list")

            adopted_ids: list[str] = []
            for raw in pending_raw:
                obs = validate_observation(raw)
                if obs["station"] != station:
                    raise ProtocolError("pending record station does not match evidence station")
                if not self._in_interval(interval, obs["minute"], obs["second"]):
                    raise ProtocolError("pending record is outside the evidence interval")
                rid = obs["record_id"]
                existing = self.state["records"].get(rid)
                if existing is None:
                    obs["source"] = "custody_evidence"
                    obs["evidence_id"] = evidence_id
                    obs["received_at"] = time.time()
                    self.state["records"][rid] = obs
                elif not self._same_fact(existing, obs):
                    raise ProtocolError(f"pending record {rid} conflicts with stored fact", 409)
                adopted_ids.append(rid)

            evidence_body = {
                "evidence_id": evidence_id,
                "station_id": station,
                "interval": interval,
                "reason": str(payload.get("reason", "administrator registered isolation evidence")),
                "registrar": str(payload.get("registrar", "admin-cli")),
                "registered_at": utc_now_iso(),
                "wait_seconds": wait_seconds,
                "pending_complete": bool(payload.get("pending_complete", False)),
                "pending_record_ids": adopted_ids,
            }
            evidence_body["content_sha256"] = hashlib.sha256(
                json.dumps(evidence_body, sort_keys=True, ensure_ascii=False).encode("utf-8")
            ).hexdigest()
            self.state["evidence"].append(evidence_body)
            append_jsonl(self.evidence_log, evidence_body)

            case = {
                "evidence_id": evidence_id,
                "station_id": station,
                "interval": interval,
                "status": "waiting",
                "registered_at": evidence_body["registered_at"],
                "deadline_at": time.time() + wait_seconds,
                "wait_seconds": wait_seconds,
                "pending_record_ids": adopted_ids,
                "close_reason": None,
                "closed_at": None,
            }
            self.state["cases"].append(case)

            if evidence_body["pending_complete"]:
                # A durable export is the complete set of pre-isolation records
                # still in the station outbox.  Adopt those values and treat
                # every other slot in the bounded interval as a valid vacancy.
                self._close_case_locked(case, "custody_snapshot_complete")
            elif wait_seconds <= 0:
                self._close_case_locked(case, "reconciliation_deadline")

            self._persist_locked()
            for minute in {m for m, _ in iter_interval_slots(interval)}:
                self._write_interim_locked(minute)

            LOGGER.warning(
                "isolation evidence %s for %s interval %s; adopted=%d; case=%s",
                evidence_id, station, interval, len(adopted_ids), case["status"],
            )
            return {"evidence": evidence_body, "case": dict(case)}

    def close_reconciliation(self, evidence_id: str, reason: str = "administrator_close") -> dict[str, Any]:
        with self.lock:
            case = self._find_case_locked(evidence_id)
            self._close_case_locked(case, reason)
            self._persist_locked()
            for minute in {m for m, _ in iter_interval_slots(case["interval"])}:
                self._write_interim_locked(minute)
            return dict(case)

    def list_evidence(self) -> dict[str, Any]:
        with self.lock:
            return {"evidence": list(self.state["evidence"]), "cases": list(self.state["cases"])}

    # ------------------------------------------------------------------ views
    def minute_numbers_locked(self) -> list[int]:
        numbers = {
            int(self.state["publication_cursor"]),
            int(self.state["current_minute"]),
        }
        for obs in self.state["records"].values():
            numbers.add(int(obs["minute"]))
        for case in self.state["cases"]:
            numbers.add(int(case["interval"]["start_minute"]))
            numbers.add(int(case["interval"]["end_minute"]))
        for minute in self.finals:
            numbers.add(minute)
        return sorted(numbers)

    def minute_view(self, minute: int) -> dict[str, Any]:
        minute = validate_minute(minute, "minute")
        with self.lock:
            snapshot = build_minute_snapshot(
                minute,
                self.state["directives"],
                self.state["records"],
                waiting_evidence=self.state["cases"],
            )
            final = self.finals.get(minute)
            return {
                **snapshot,
                "final": None if final is None else {
                    "announcement_id": final["announcement_id"],
                    "sequence": final["sequence"],
                    "published_at": final["published_at"],
                },
                "announcement": final,
            }

    def list_minutes(self) -> dict[str, Any]:
        with self.lock:
            minutes = []
            for minute in self.minute_numbers_locked():
                snapshot = build_minute_snapshot(
                    minute,
                    self.state["directives"],
                    self.state["records"],
                    waiting_evidence=self.state["cases"],
                )
                final = self.finals.get(minute)
                minutes.append(
                    {
                        **snapshot,
                        "final": None if final is None else {
                            "announcement_id": final["announcement_id"],
                            "sequence": final["sequence"],
                            "published_at": final["published_at"],
                        },
                    }
                )
            return {"schema": SCHEMA_VERSION, "minutes": minutes}

    def list_announcements(self) -> dict[str, Any]:
        with self.lock:
            return {"announcements": [self.finals[m] for m in sorted(self.finals)]}

    def list_interim_announcements(self) -> dict[str, Any]:
        with self.lock:
            return {"announcements": read_jsonl(self.interim_log)}

    def get_announcement(self, minute: int) -> dict[str, Any] | None:
        with self.lock:
            return self.finals.get(validate_minute(minute, "minute"))

    # ------------------------------------------------------------- publication
    def _find_case_locked(self, evidence_id: str) -> dict[str, Any]:
        for case in self.state["cases"]:
            if case["evidence_id"] == evidence_id:
                return case
        raise ProtocolError(f"unknown evidence/case {evidence_id}", 404)

    @staticmethod
    def _in_interval(interval: Mapping[str, int], minute: int, second: int) -> bool:
        return (
            (int(interval["start_minute"]), int(interval["start_second"]))
            <= (minute, second)
            <= (int(interval["end_minute"]), int(interval["end_second"]))
        )

    def _close_case_locked(self, case: dict[str, Any], reason: str) -> None:
        if case.get("status") == "closed":
            return
        case["status"] = "closed"
        case["close_reason"] = reason
        case["closed_at"] = utc_now_iso()
        station = str(case["station_id"])
        for minute, second in iter_interval_slots(case["interval"]):
            rid = f"{station}:{minute}:{second:02d}"
            if rid in self.state["records"]:
                continue
            obs = make_observation(
                station,
                minute,
                second,
                "empty",
                source="isolation_evidence",
                evidence_id=case["evidence_id"],
            )
            obs["received_at"] = time.time()
            obs["isolation_default"] = True
            self.state["records"][rid] = obs
        LOGGER.warning("reconciliation case %s closed via %s", case["evidence_id"], reason)

    def _publish_loop(self) -> None:
        while not self.stop_event.wait(self.tick_seconds):
            try:
                self._tick()
            except Exception:  # noqa: BLE001 - publisher must survive handler bugs
                LOGGER.exception("publisher tick failed")

    def _tick(self) -> None:
        with self.lock:
            now = time.time()
            changed = False
            for case in self.state["cases"]:
                if case.get("status") == "waiting" and now >= float(case["deadline_at"]):
                    self._close_case_locked(case, "reconciliation_deadline")
                    changed = True
            if changed:
                self._persist_locked()
                for case in self.state["cases"]:
                    if case.get("status") == "closed" and case.get("close_reason") == "reconciliation_deadline":
                        for minute in {m for m, _ in iter_interval_slots(case["interval"])}:
                            self._write_interim_locked(minute)

            self._publish_next_locked()

    def _publish_next_locked(self) -> None:
        minute = int(self.state["publication_cursor"])
        existing = self.finals.get(minute)
        if existing is not None:
            self.state["publication_cursor"] = minute + 1
            self._persist_locked()
            return

        required = resolve_coverage(self.state["directives"], minute)
        if required is None:
            # The cursor points before any applicable directive.  Do not invent
            # a contract or skip the minute.
            return

        try:
            announcement = build_final_announcement(
                minute,
                self.state["directives"],
                self.state["records"],
                sequence=len(self.finals) + 1,
            )
        except ProtocolError:
            return

        # The lock and single publisher thread make this check sufficient; the
        # log append is the durable external announcement boundary.
        if minute in self.finals:
            return
        append_jsonl(self.final_log, announcement)
        self.finals[minute] = announcement
        self.state["publication_cursor"] = minute + 1
        self._persist_locked()
        self._write_final_files_locked(announcement)
        self._write_interim_locked(minute)

        if self.announce_stdout:
            value_seconds = sum(1 for s in announcement["seconds"] if s["state"] == "value")
            empty_seconds = sum(1 for s in announcement["seconds"] if s["state"] == "empty")
            print(
                f"[server] FINAL_ANNOUNCEMENT sequence={announcement['sequence']} "
                f"minute={minute} coverage={','.join(required)} "
                f"value_seconds={value_seconds} empty_seconds={empty_seconds} "
                f"announcement_id={announcement['announcement_id']}",
                flush=True,
            )
            print(
                "[server] FINAL_JSON " + json.dumps(announcement, ensure_ascii=False, sort_keys=True),
                flush=True,
            )
        LOGGER.info("published final minute %s as sequence %s", minute, announcement["sequence"])


class AtomicJsonStoreAdapter:
    """Small adapter avoiding a circular import at module load."""

    def __init__(self, path: Path):
        from .store import AtomicJsonStore

        self._store = AtomicJsonStore(path)

    def load(self, default: Any) -> Any:
        return self._store.load(default)

    def save(self, value: Any) -> None:
        self._store.save(value)


def build_handler(runtime: ServerRuntime) -> type[BaseHTTPRequestHandler]:
    class ParkHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            LOGGER.debug("%s - %s", self.address_string(), fmt % args)

        def _send_json(self, obj: Any, status: int = 200) -> None:
            body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def _send_html(self, html: str, status: int = 200) -> None:
            body = html.encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _read_json(self) -> dict[str, Any]:
            length = int(self.headers.get("Content-Length", "0") or 0)
            raw = self.rfile.read(length) if length > 0 else b""
            if not raw:
                return {}
            try:
                value = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError as exc:
                raise ProtocolError(f"invalid JSON body: {exc}") from exc
            if not isinstance(value, dict):
                raise ProtocolError("JSON body must be an object")
            return value

        def _path(self) -> str:
            from urllib.parse import urlparse

            return urlparse(self.path).path.rstrip("/") or "/"

        def do_GET(self) -> None:  # noqa: N802
            try:
                path = self._path()
                if path == "/health":
                    self._send_json(runtime.health())
                elif path == "/":
                    self._send_html(DASHBOARD_HTML)
                elif path == "/v1/schedule":
                    from urllib.parse import parse_qs, urlparse

                    query = parse_qs(urlparse(self.path).query)
                    station = query.get("station", [None])[0]
                    self._send_json(runtime.list_schedule(station))
                elif path == "/v1/minutes":
                    self._send_json(runtime.list_minutes())
                elif path.startswith("/v1/minutes/"):
                    minute = int(path.rsplit("/", 1)[1])
                    self._send_json(runtime.minute_view(minute))
                elif path == "/v1/announcements":
                    self._send_json(runtime.list_announcements())
                elif path == "/v1/interim-announcements":
                    self._send_json(runtime.list_interim_announcements())
                elif path.startswith("/v1/announcements/"):
                    minute = int(path.rsplit("/", 1)[1])
                    announcement = runtime.get_announcement(minute)
                    if announcement is None:
                        self._send_json({"error": f"final announcement for minute {minute} is not published"}, 404)
                    else:
                        self._send_json(announcement)
                elif path == "/v1/evidence":
                    self._send_json(runtime.list_evidence())
                else:
                    self._send_json({"error": "not found", "path": path}, 404)
            except ProtocolError as exc:
                self._send_json({"error": str(exc)}, exc.status)
            except (ValueError, KeyError) as exc:
                self._send_json({"error": f"invalid route parameter: {exc}"}, 400)
            except Exception:  # noqa: BLE001
                LOGGER.exception("GET failed")
                self._send_json({"error": "internal server error"}, 500)

        def do_POST(self) -> None:  # noqa: N802
            try:
                path = self._path()
                payload = self._read_json()
                if path == "/v1/records":
                    self._send_json(runtime.ingest_records(payload))
                elif path == "/v1/admin/schedule":
                    self._send_json(runtime.add_schedule(payload), 201)
                elif path == "/v1/admin/clock":
                    self._send_json(runtime.advance_clock(payload))
                elif path == "/v1/admin/isolation":
                    self._send_json(runtime.register_isolation(payload), 201)
                elif path.startswith("/v1/admin/reconcile/") and path.endswith("/close"):
                    evidence_id = path.split("/")[4]
                    reason = str(payload.get("reason", "administrator_close"))
                    self._send_json(runtime.close_reconciliation(evidence_id, reason))
                else:
                    self._send_json({"error": "not found", "path": path}, 404)
            except ProtocolError as exc:
                self._send_json({"error": str(exc)}, exc.status)
            except Exception:  # noqa: BLE001
                LOGGER.exception("POST failed")
                self._send_json({"error": "internal server error"}, 500)

    return ParkHandler


def write_endpoint_file(data_dir: Path, host: str, port: int) -> None:
    write_json_atomic(
        data_dir / "endpoint.json",
        {"host": host, "port": port, "pid": os.getpid(), "url": f"http://{host}:{port}"},
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Park sound collection server")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--initial-coverage", default="A,B")
    parser.add_argument("--initial-minute", type=int, default=0)
    parser.add_argument("--isolation-wait-seconds", type=float, default=2.0)
    parser.add_argument("--tick", type=float, default=0.05)
    parser.add_argument("--quiet-stdout", action="store_true", help="do not print final JSON to stdout")
    parser.add_argument("--log-level", default="INFO")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    initial = tuple(s.strip() for s in args.initial_coverage.split(",") if s.strip())
    runtime = ServerRuntime(
        args.data_dir,
        initial_coverage=initial,
        initial_minute=args.initial_minute,
        isolation_wait_seconds=args.isolation_wait_seconds,
        tick_seconds=args.tick,
        announce_stdout=not args.quiet_stdout,
    )
    handler = build_handler(runtime)
    httpd = ThreadingHTTPServer((args.host, args.port), handler)
    actual_port = int(httpd.server_address[1])
    write_endpoint_file(Path(args.data_dir), args.host, actual_port)
    runtime.start()
    LOGGER.info("park sound server listening on http://%s:%s", args.host, actual_port)

    def shutdown(signum: int, frame: Any) -> None:  # noqa: ARG001
        LOGGER.info("received signal %s, shutting down", signum)
        threading.Thread(target=httpd.shutdown, daemon=True).start()
        runtime.stop_event.set()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    try:
        httpd.serve_forever(poll_interval=0.2)
    finally:
        runtime.stop()
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
