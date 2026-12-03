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
from .permit import (
    RESERVE_UNITS_PER_MINUTE,
    assign_minute_charges,
    chargeable_seconds,
    first_present,
    parse_permit_request,
    pending_minute_count,
    permit_live_end,
    reservation_feasible,
    validate_business_id,
    validate_quota,
)
from .patrol import PatrolService
from .store import append_jsonl, read_jsonl, write_json_atomic
from .trial import (
    allocation_accounting,
    allocation_view,
    canonical_grant_content,
    content_digest as trial_content_digest,
    grant_view,
    validate_count,
    validate_total_trials,
    validate_trial_id,
    validate_used_units,
)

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
        self.permit_log = self.data_dir / "permit-events.jsonl"
        self.trial_log = self.data_dir / "trial-events.jsonl"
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
            "accounts": {},
            "permits": {},
            "charge_ledger": [],
            "trial_allocations": {},
        }
        self.state.setdefault("current_minute", self.initial_minute)
        self.state.setdefault("publication_cursor", self.initial_minute)
        self.state.setdefault("directives", [])
        self.state.setdefault("records", {})
        self.state.setdefault("evidence", [])
        self.state.setdefault("cases", [])
        self.state.setdefault("accounts", {})
        self.state.setdefault("permits", {})
        self.state.setdefault("charge_ledger", [])
        self.state.setdefault("trial_allocations", {})

        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self._publisher: threading.Thread | None = None
        self.finals: dict[int, dict[str, Any]] = {}
        self._replay_final_log()
        # Patrol inspection read model over the immutable final announcements.
        # It owns its own durable files but runs under this runtime's lock and
        # only ever reads finals, so calibration can never alter published
        # announcements or permit settlement.
        self.patrol = PatrolService(self.data_dir, lambda: self.finals)
        self._ensure_initial_directive(tuple(initial_coverage))
        # Recover permit write-offs for announcements replayed from the final
        # log so a restart can neither miss nor double-charge a minute.
        recovered = self._settle_due_permits_locked()
        if recovered:
            self._persist_locked()
            LOGGER.warning(
                "recovered %d settled permit minute(s) after restart", len(recovered)
            )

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
                "last_announced_minute": (max(self.finals) if self.finals else None),
                "final_minutes": sorted(self.finals),
                "accounts": len(self.state["accounts"]),
                "permits": len(self.state["permits"]),
                "trial_allocations": len(self.state["trial_allocations"]),
                "calibrations": len(self.patrol.state["calibrations"]),
                "patrol_claims": len(self.patrol.state["claims"]),
                # The authoritative park minute a console caches.  Consoles that
                # later go offline extrapolate from this value with their own
                # monotonic test clock.
                "park_minute": int(self.state["current_minute"]),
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

    # ==============================================================
    # Activity sound-use permits: sponsor accounts, reservations,
    # deterministic settlement from final announcements, cancellation.
    # ==============================================================

    def last_announced_minute_locked(self) -> int | None:
        """The greatest minute with a readable final announcement.

        Publication is contiguous, so ``max(finals)`` is exactly the last
        announced minute; replay restores the same set after a restart.
        """
        return max(self.finals) if self.finals else None

    def _clock_cutoff_locked(self) -> int:
        """K = max(current logical minute, last announced minute)."""
        current = int(self.state["current_minute"])
        announced = self.last_announced_minute_locked()
        return max(current, announced if announced is not None else current)

    # ---------------------------------------------------------- sponsor accounts
    def register_account(self, payload: dict[str, Any]) -> tuple[dict[str, Any], int]:
        """Register a non-negative quota under a unique account number.

        Same number + same canonical content replays the original object
        (HTTP 200); reusing the number with changed content is a conflict.
        """
        if not isinstance(payload, dict):
            raise ProtocolError("account registration must be a JSON object")
        with self.lock:
            self._sync_settlements_locked()

            account_id = validate_business_id(
                first_present(
                    payload,
                    ("account_id", "account_number", "account", "id"),
                ),
                "account_id",
            )
            quota = validate_quota(
                first_present(
                    payload,
                    ("quota", "quota_units", "credit", "balance", "amount"),
                )
            )
            canonical = {"account_id": account_id, "quota": quota}
            digest = hashlib.sha256(
                json.dumps(canonical, ensure_ascii=False, sort_keys=True).encode("utf-8")
            ).hexdigest()

            existing = self.state["accounts"].get(account_id)
            if existing is not None:
                if existing.get("content_sha256") == digest:
                    return self.account_view(existing), 200
                raise ProtocolError(
                    f"account number {account_id!r} is already registered with "
                    f"quota {existing.get('quota')}; reusing it with different "
                    "content is rejected",
                    409,
                    code="ACCOUNT_CONTENT_CONFLICT",
                )

            record = {
                "account_id": account_id,
                "quota": quota,
                "deducted": 0,
                "registered_at": utc_now_iso(),
                "content_sha256": digest,
            }
            self.state["accounts"][account_id] = record
            append_jsonl(
                self.permit_log,
                {
                    "event": "account_registered",
                    "account_id": account_id,
                    "quota": quota,
                    "registered_at": record["registered_at"],
                },
            )
            self._persist_locked()
            LOGGER.info("sponsor account %s registered with quota %s", account_id, quota)
            return self.account_view(record), 201

    def account_view(self, account: dict[str, Any]) -> dict[str, Any]:
        """Derived read model: quota, actual deductions and per-permit split."""
        account_id = str(account["account_id"])
        charges = [
            dict(row)
            for row in self.state["charge_ledger"]
            if row.get("account_id") == account_id
        ]
        by_permit: dict[str, dict[str, Any]] = {}
        for row in charges:
            bucket = by_permit.setdefault(
                str(row["permit_id"]),
                {"permit_id": str(row["permit_id"]), "deducted": 0, "charge_seconds": 0},
            )
            bucket["deducted"] += int(row.get("units", 1))
            bucket["charge_seconds"] += 1
        deducted = int(account.get("deducted", 0))
        quota = int(account["quota"])
        return {
            "account_id": account_id,
            "quota": quota,
            "deducted": deducted,
            "available": quota - deducted,
            "registered_at": account.get("registered_at"),
            "charge_count": len(charges),
            "by_permit": [by_permit[key] for key in sorted(by_permit)],
            "charges": charges,
        }

    def list_accounts(self) -> dict[str, Any]:
        with self.lock:
            self._sync_settlements_locked()
            accounts = [
                self.account_view(self.state["accounts"][aid])
                for aid in sorted(self.state["accounts"])
            ]
            return {
                "schema": SCHEMA_VERSION,
                "current_minute": self.state["current_minute"],
                "last_announced_minute": self.last_announced_minute_locked(),
                "accounts": accounts,
            }

    def get_account(self, account_id: str) -> dict[str, Any]:
        account_id = validate_business_id(account_id, "account_id")
        with self.lock:
            self._sync_settlements_locked()
            account = self.state["accounts"].get(account_id)
            if account is None:
                raise ProtocolError(f"unknown sponsor account {account_id!r}", 404)
            return self.account_view(account)

    # ------------------------------------------------------------- permit apply
    def apply_permit(self, payload: dict[str, Any]) -> tuple[dict[str, Any], int]:
        """Validate, globally check reservation feasibility and approve."""
        if not isinstance(payload, dict):
            raise ProtocolError("permit application must be a JSON object")
        request = parse_permit_request(payload)
        permit_id = request["permit_id"]

        with self.lock:
            # Any final announcement already readable must be written off before
            # the new application's capacity decision.
            self._sync_settlements_locked()

            existing = self.state["permits"].get(permit_id)
            if existing is not None:
                if existing.get("content_sha256") == request["content_sha256"]:
                    # Successful application redelivered with identical content:
                    # return the original permit resource without re-approving.
                    return self.permit_view(existing), 200
                raise ProtocolError(
                    f"permit number {permit_id!r} was already used with different "
                    "content; reusing the number with changed content is rejected",
                    409,
                    code="PERMIT_CONTENT_CONFLICT",
                )

            for account_id in request["account_ids"]:
                if account_id not in self.state["accounts"]:
                    raise ProtocolError(
                        f"fundable account {account_id!r} is not registered; "
                        "register the account before applying for a permit",
                        400,
                        code="UNKNOWN_ACCOUNT",
                    )

            current_minute = int(self.state["current_minute"])
            announced_minute = self.last_announced_minute_locked()
            start = request["start_minute"]
            if start <= current_minute:
                raise ProtocolError(
                    f"permit start_minute {start} must be strictly later than the "
                    f"service current logical minute {current_minute}",
                    409,
                    code="START_NOT_FUTURE",
                )
            if announced_minute is not None and start <= announced_minute:
                raise ProtocolError(
                    f"permit start_minute {start} must be strictly later than the "
                    f"last announced minute {announced_minute}",
                    409,
                    code="START_BEFORE_LAST_ANNOUNCED",
                )

            # At most one binding event permit at any minute: the new half-open
            # interval must not overlap the currently binding interval of any
            # other permit (cancellation has already shrunk its tail).
            for other in self.state["permits"].values():
                other_start = int(other["start_minute"])
                other_end = permit_live_end(other)
                if start < other_end and other_start < request["end_minute"]:
                    raise ProtocolError(
                        f"permit {permit_id!r} interval "
                        f"[{start}, {request['end_minute']}) overlaps the binding "
                        f"interval [{other_start}, {other_end}) of permit "
                        f"{other['permit_id']!r}; only one active event permit is "
                        "allowed at a time",
                        409,
                        code="PERMIT_OVERLAP",
                    )

            # Global simultaneous-reservation check.  Settled deductions are
            # fixed capacity usage; every pending minute (new and existing,
            # including cancelled permits' retained minutes) needs 60 units
            # from its own permit's allowed accounts.  Existing reservations
            # are re-solved together, so they may freely switch accounts.
            demands: list[tuple[int, list[str]]] = []
            for other in self.state["permits"].values():
                pending = pending_minute_count(other)
                if pending:
                    demands.append(
                        (RESERVE_UNITS_PER_MINUTE * pending, list(other["account_ids"]))
                    )
            new_minutes = request["end_minute"] - request["start_minute"]
            demands.append(
                (RESERVE_UNITS_PER_MINUTE * new_minutes, request["account_ids"])
            )
            capacities = {
                account_id: int(account["quota"]) - int(account.get("deducted", 0))
                for account_id, account in self.state["accounts"].items()
            }
            if not reservation_feasible(demands, capacities):
                required = sum(units for units, _ in demands)
                raise ProtocolError(
                    "permit cannot be approved: after settled deductions the "
                    "registered accounts cannot simultaneously reserve "
                    f"{required} units for all pending permit minutes "
                    f"(new permit needs {RESERVE_UNITS_PER_MINUTE * new_minutes})",
                    409,
                    code="INSUFFICIENT_RESERVATION",
                )

            now = utc_now_iso()
            permit = {
                "permit_id": permit_id,
                "start_minute": start,
                "end_minute": request["end_minute"],
                "threshold_db": request["threshold_db"],
                "account_ids": request["account_ids"],
                "content_sha256": request["content_sha256"],
                "created_at": now,
                "cancel": None,
                "minutes": {
                    str(minute): {"minute": minute, "state": "pending"}
                    for minute in range(start, request["end_minute"])
                },
            }
            self.state["permits"][permit_id] = permit
            append_jsonl(
                self.permit_log,
                {
                    "event": "permit_applied",
                    "permit_id": permit_id,
                    "start_minute": start,
                    "end_minute": request["end_minute"],
                    "threshold_db": request["threshold_db"],
                    "account_ids": request["account_ids"],
                    "reserved_units": RESERVE_UNITS_PER_MINUTE * new_minutes,
                    "created_at": now,
                },
            )
            self._persist_locked()
            LOGGER.info(
                "permit %s approved interval=[%s,%s) threshold=%s accounts=%s",
                permit_id, start, request["end_minute"],
                request["threshold_db"], ",".join(request["account_ids"]),
            )
            return self.permit_view(permit), 201

    # ----------------------------------------------------------------- cancel
    def cancel_permit(self, permit_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        permit_id = validate_business_id(permit_id, "permit_id")
        payload = payload if isinstance(payload, dict) else {}
        with self.lock:
            self._sync_settlements_locked()
            permit = self.state["permits"].get(permit_id)
            if permit is None:
                raise ProtocolError(f"unknown permit {permit_id!r}", 404)

            if permit.get("cancel") is not None:
                # Repeated cancellation must not move the cutoff or restore the
                # released interval: return the original cancellation result.
                return self.permit_view(permit)

            cutoff = self._clock_cutoff_locked()
            effective_minute = cutoff + 1
            cancel_record = {
                "cancelled_at": utc_now_iso(),
                "reason": str(payload.get("reason", "administrator cancellation")),
                "current_minute": int(self.state["current_minute"]),
                "last_announced_minute": self.last_announced_minute_locked(),
                "effective_minute": effective_minute,
            }
            released: list[int] = []
            for minute in range(int(permit["start_minute"]), int(permit["end_minute"])):
                entry = permit["minutes"][str(minute)]
                if minute >= effective_minute and entry.get("state") == "pending":
                    entry["state"] = "released"
                    entry["released_at"] = cancel_record["cancelled_at"]
                    released.append(minute)
            cancel_record["released_minutes"] = released
            permit["cancel"] = cancel_record

            append_jsonl(
                self.permit_log,
                {"event": "permit_cancelled", "permit_id": permit_id, **cancel_record},
            )
            self._persist_locked()
            LOGGER.info(
                "permit %s cancelled; cutoff minute=%s effective=%s released=%s",
                permit_id, cutoff, effective_minute, released,
            )
            return self.permit_view(permit)

    # ------------------------------------------------------------- permit views
    def permit_view(self, permit: dict[str, Any]) -> dict[str, Any]:
        start = int(permit["start_minute"])
        end = int(permit["end_minute"])
        entries = [permit["minutes"][str(m)] for m in range(start, end)]
        pending_minutes = [
            {"minute": int(entry["minute"]), "reserved_units": RESERVE_UNITS_PER_MINUTE}
            for entry in entries
            if entry.get("state") == "pending"
        ]
        released_minutes = [
            int(entry["minute"]) for entry in entries if entry.get("state") == "released"
        ]
        settled_minutes: list[dict[str, Any]] = []
        totals_by_account: dict[str, int] = {}
        total_deducted = 0
        total_charged_seconds = 0
        for entry in entries:
            if entry.get("state") != "settled":
                continue
            by_account = {
                str(account): int(units)
                for account, units in (entry.get("deductions_by_account") or {}).items()
            }
            for account, units in by_account.items():
                totals_by_account[account] = totals_by_account.get(account, 0) + units
                total_deducted += units
            total_charged_seconds += int(entry.get("charge_count", len(entry.get("charges", []))))
            settled_minutes.append(
                {
                    "minute": int(entry["minute"]),
                    "state": "settled",
                    "settled_at": entry.get("settled_at"),
                    "announcement_sequence": entry.get("announcement_sequence"),
                    "charge_count": int(entry.get("charge_count", len(entry.get("charges", [])))),
                    "deductions_by_account": dict(sorted(by_account.items())),
                    "charges": list(entry.get("charges", [])),
                }
            )
        settled_minutes.sort(key=lambda item: item["minute"])

        cancel = permit.get("cancel")
        if cancel is not None:
            status = "cancelled"
        elif pending_minutes or released_minutes:
            # Released minutes only exist after cancellation; without cancel every
            # non-settled entry is pending.
            status = "approved" if pending_minutes else "completed"
        else:
            status = "completed"

        return {
            "schema": SCHEMA_VERSION,
            "permit_id": str(permit["permit_id"]),
            "status": status,
            "start_minute": start,
            "end_minute": end,
            "interval": [start, end],
            "threshold_db": int(permit["threshold_db"]),
            "account_ids": list(permit["account_ids"]),
            "created_at": permit.get("created_at"),
            "cancel": cancel,
            "summary": {
                "total_minutes": end - start,
                "pending_minutes": len(pending_minutes),
                "settled_minutes": len(settled_minutes),
                "released_minutes": len(released_minutes),
                "charged_seconds": total_charged_seconds,
                "total_deducted": total_deducted,
                "deductions_by_account": dict(sorted(totals_by_account.items())),
            },
            "pending_minutes": pending_minutes,
            "settled_minutes": settled_minutes,
            "released_minutes": released_minutes,
        }

    def list_permits(self) -> dict[str, Any]:
        with self.lock:
            self._sync_settlements_locked()
            views = [self.permit_view(permit) for permit in self.state["permits"].values()]
            views.sort(key=lambda view: (view["start_minute"], view["end_minute"], view["permit_id"]))
            return {
                "schema": SCHEMA_VERSION,
                "current_minute": self.state["current_minute"],
                "last_announced_minute": self.last_announced_minute_locked(),
                "permits": views,
            }

    def get_permit(self, permit_id: str) -> dict[str, Any]:
        permit_id = validate_business_id(permit_id, "permit_id")
        with self.lock:
            self._sync_settlements_locked()
            permit = self.state["permits"].get(permit_id)
            if permit is None:
                raise ProtocolError(f"unknown permit {permit_id!r}", 404)
            return self.permit_view(permit)

    # ----------------------------------------------------- settlement machinery
    def _sync_settlements_locked(self) -> int:
        """Settle every due pending minute; persist is the caller's job.

        Returns the number of minutes newly settled.  Public operations call
        this before reading/deciding so that a final announcement which is
        already readable is always counted, even if the publisher thread has
        not ticked since it became visible.
        """
        settled = self._settle_due_permits_locked()
        if settled:
            self._persist_locked()
        return len(settled)

    def _settle_due_permits_locked(self) -> list[dict[str, Any]]:
        """Settle all pending permit minutes whose final announcement exists.

        Minutes in a cancelled permit's released tail stay untouched even when
        their announcement later arrives.  Settlement is keyed by
        ``(permit_id, minute)`` and persisted in server-state.json, so replay
        after restart never double-charges.
        """
        summaries: list[dict[str, Any]] = []
        for permit in self.state["permits"].values():
            start = int(permit["start_minute"])
            end = int(permit["end_minute"])
            for minute in range(start, end):
                entry = permit["minutes"].get(str(minute))
                if not isinstance(entry, dict) or entry.get("state") != "pending":
                    continue
                announcement = self.finals.get(minute)
                if announcement is None:
                    continue
                summaries.append(self._settle_permit_minute_locked(permit, minute, announcement))
        return summaries

    def _settle_permit_minute_locked(
        self,
        permit: dict[str, Any],
        minute: int,
        announcement: dict[str, Any],
    ) -> dict[str, Any]:
        charge_rows = chargeable_seconds(announcement, int(permit["threshold_db"]))

        # Every other pending minute (other permits and later minutes of this
        # same permit) still needs its full 60-unit reservation while this
        # minute's actual charges are being booked one second at a time.
        other_demands: list[tuple[int, list[str]]] = []
        for other in self.state["permits"].values():
            for entry in other["minutes"].values():
                if not isinstance(entry, dict) or entry.get("state") != "pending":
                    continue
                if other is permit and int(entry.get("minute", -1)) == minute:
                    continue
                other_demands.append(
                    (RESERVE_UNITS_PER_MINUTE, list(other["account_ids"]))
                )

        quotas = {
            account_id: int(account["quota"])
            for account_id, account in self.state["accounts"].items()
        }
        deducted = {
            account_id: int(account.get("deducted", 0))
            for account_id, account in self.state["accounts"].items()
        }
        assignments = assign_minute_charges(
            charge_seconds=charge_rows,
            account_ids=list(permit["account_ids"]),
            quotas=quotas,
            deducted=deducted,
            other_demands=other_demands,
        )

        settled_at = utc_now_iso()
        by_account: dict[str, int] = {}
        for assignment in assignments:
            account_id = assignment["account_id"]
            account = self.state["accounts"][account_id]
            account["deducted"] = int(account.get("deducted", 0)) + 1
            by_account[account_id] = by_account.get(account_id, 0) + 1
            charge_id = (
                f"charge:{permit['permit_id']}:{minute}:{assignment['second']:02d}"
            )
            self.state["charge_ledger"].append(
                {
                    "charge_id": charge_id,
                    "permit_id": str(permit["permit_id"]),
                    "minute": minute,
                    "second": int(assignment["second"]),
                    "account_id": account_id,
                    "units": 1,
                    "db": int(assignment["db"]),
                    "threshold_db": int(permit["threshold_db"]),
                    "announcement_sequence": announcement.get("sequence"),
                    "settled_at": settled_at,
                }
            )

        entry = permit["minutes"][str(minute)]
        entry["state"] = "settled"
        entry["settled_at"] = settled_at
        entry["announcement_sequence"] = announcement.get("sequence")
        entry["charges"] = assignments
        entry["charge_count"] = len(assignments)
        entry["deductions_by_account"] = dict(sorted(by_account.items()))

        summary = {
            "event": "minute_settled",
            "permit_id": str(permit["permit_id"]),
            "minute": minute,
            "charge_count": len(assignments),
            "deductions_by_account": dict(sorted(by_account.items())),
            "settled_at": settled_at,
        }
        append_jsonl(self.permit_log, summary)
        LOGGER.info(
            "permit %s minute %s settled: %d charge second(s), by account=%s",
            permit["permit_id"], minute, len(assignments), by_account,
        )
        return summary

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

    # ==============================================================
    # Event trials (试音): an administrator-set total count per permit,
    # staff grants to a named console at the current logical minute,
    # offline console usage reports and confirmed returns.
    #
    # Trial counts are a budget independent from sponsor quotas and
    # announcement write-offs: no account, permit minute or charge row is
    # ever touched here.
    # ==============================================================

    def _permit_binding_locked(self, permit_id: str) -> dict[str, Any]:
        """Return the existing permit; trial grants need a live binding interval."""
        permit = self.state["permits"].get(permit_id)
        if permit is None:
            raise ProtocolError(f"unknown permit {permit_id!r}; set up the permit first", 404)
        return permit

    def _permit_binding_interval_locked(self, permit: dict[str, Any]) -> tuple[int, int]:
        # ``permit_live_end`` already shrinks the interval at the cancellation
        # effective minute while never growing past the approved end.
        return int(permit["start_minute"]), permit_live_end(permit)

    def allocate_trials(self, payload: dict[str, Any]) -> tuple[dict[str, Any], int]:
        """Set the event's non-negative integer trial total exactly once.

        Same permit + same total replays the original allocation (200).  A
        different total, or any further change, is rejected with 409: the
        approved total is fixed for the event.
        """
        if not isinstance(payload, dict):
            raise ProtocolError("trial allocation must be a JSON object")
        permit_id = validate_trial_id(
            first_present(payload, ("permit_id", "license_id", "id")), "permit_id"
        )
        total = validate_total_trials(
            first_present(payload, ("total_trials", "total", "count", "trials"))
        )
        with self.lock:
            permit = self._permit_binding_locked(permit_id)
            # Keep the permit's own activity boundary in the response: trial
            # counts only make sense while the event exists.
            start, end = self._permit_binding_interval_locked(permit)
            existing = self.state["trial_allocations"].get(permit_id)
            if existing is not None:
                if int(existing["total_trials"]) == total:
                    return allocation_view(existing, int(self.state["current_minute"])), 200
                raise ProtocolError(
                    f"permit {permit_id!r} already has a fixed trial total of "
                    f"{existing['total_trials']}; the count cannot be changed",
                    409,
                    code="TRIAL_QUOTA_CONFLICT",
                )

            allocation = {
                "permit_id": permit_id,
                "total_trials": total,
                "created_at": utc_now_iso(),
                "created_at_epoch": time.time(),
                "permit_start_minute": start,
                "permit_end_minute": end,
                "authorizations": {},
            }
            self.state["trial_allocations"][permit_id] = allocation
            append_jsonl(
                self.trial_log,
                {
                    "event": "trial_allocated",
                    "permit_id": permit_id,
                    "total_trials": total,
                    "created_at": allocation["created_at"],
                },
            )
            self._persist_locked()
            LOGGER.info("permit %s trial total set to %s", permit_id, total)
            return allocation_view(allocation, int(self.state["current_minute"])), 201

    def list_trial_allocations(self) -> dict[str, Any]:
        with self.lock:
            current = int(self.state["current_minute"])
            allocations = [
                allocation_view(allocation, current)
                for allocation in sorted(
                    self.state["trial_allocations"].values(),
                    key=lambda item: str(item["permit_id"]),
                )
            ]
            return {
                "schema": SCHEMA_VERSION,
                "current_minute": current,
                "last_announced_minute": self.last_announced_minute_locked(),
                "allocations": allocations,
            }

    def get_trial_allocation(self, permit_id: str) -> dict[str, Any]:
        permit_id = validate_trial_id(permit_id, "permit_id")
        with self.lock:
            allocation = self.state["trial_allocations"].get(permit_id)
            if allocation is None:
                raise ProtocolError(f"no trial allocation for permit {permit_id!r}", 404)
            return allocation_view(allocation, int(self.state["current_minute"]))

    # --------------------------------------------------------------- granting
    def grant_trials(self, payload: dict[str, Any]) -> tuple[dict[str, Any], int]:
        """Issue an authorization to one console at the current logical minute.

        The grant is only legal while the service's current logical minute sits
        inside the permit's still binding half-open interval.  The single valid
        minute is exactly that current minute.
        """
        if not isinstance(payload, dict):
            raise ProtocolError("trial grant must be a JSON object")
        request_id = validate_trial_id(
            first_present(payload, ("request_id", "request", "grant_id")), "request_id"
        )
        permit_id = validate_trial_id(
            first_present(payload, ("permit_id", "license_id", "permit")), "permit_id"
        )
        console_id = validate_trial_id(
            first_present(payload, ("console_id", "console", "station")), "console_id"
        )
        count = validate_count(first_present(payload, ("count", "units", "trials")))

        with self.lock:
            content = canonical_grant_content(
                request_id=request_id,
                permit_id=permit_id,
                console_id=console_id,
                count=count,
            )
            digest = trial_content_digest(content)
            allocation = self.state["trial_allocations"].get(permit_id)
            current = int(self.state["current_minute"])

            # Redelivery of an already-issued request replays its original
            # authorization even if its minute has long passed or it was
            # returned: a late grant message must never restore usage.
            for authorization in (allocation or {}).get("authorizations", {}).values():
                if authorization.get("request_id") == request_id:
                    if authorization.get("grant_sha256") == digest:
                        return grant_view(allocation, authorization, current), 200
                    raise ProtocolError(
                        f"request id {request_id!r} was already used with different "
                        "content; reusing it with changed content is rejected",
                        409,
                        code="GRANT_CONTENT_CONFLICT",
                    )

            if allocation is None:
                raise ProtocolError(
                    f"permit {permit_id!r} has no trial allocation yet",
                    409,
                    code="TRIAL_QUOTA_NOT_SET",
                )
            permit = self._permit_binding_locked(permit_id)
            start, end = self._permit_binding_interval_locked(permit)
            if not (start <= current < end):
                raise ProtocolError(
                    f"trial grants are only issued while the service current "
                    f"logical minute {current} is inside the binding permit "
                    f"interval [{start}, {end})",
                    409,
                    code="GRANT_NOT_CURRENT_MINUTE",
                )
            accounting = allocation_accounting(allocation)
            if count > accounting["available"]:
                raise ProtocolError(
                    f"cannot grant {count} trial(s): only {accounting['available']} "
                    f"of {accounting['total_trials']} remain grantable "
                    f"(confirmed_used={accounting['confirmed_used']}, "
                    f"held={accounting['held']})",
                    409,
                    code="INSUFFICIENT_TRIAL_QUOTA",
                )

            authorization_id = payload.get("authorization_id") or f"AUTH-{request_id}"
            authorization_id = validate_trial_id(authorization_id, "authorization_id")
            if any(
                str(item["authorization_id"]) == authorization_id
                for item in allocation["authorizations"].values()
            ):
                raise ProtocolError(
                    f"authorization id {authorization_id!r} already exists", 409
                )
            authorization = {
                "authorization_id": authorization_id,
                "request_id": request_id,
                "permit_id": permit_id,
                "console_id": console_id,
                "count": count,
                "valid_minute": current,
                "status": "active",
                "returned": False,
                "used": 0,
                "reported_used": 0,
                "grant_sha256": digest,
                "grant_content": content,
                "created_at": utc_now_iso(),
                "created_at_epoch": time.time(),
                "reported_at": None,
                "returned_at": None,
                "first_return": None,
            }
            allocation["authorizations"][authorization_id] = authorization
            append_jsonl(
                self.trial_log,
                {
                    "event": "trial_granted",
                    "authorization_id": authorization_id,
                    "request_id": request_id,
                    "permit_id": permit_id,
                    "console_id": console_id,
                    "count": count,
                    "valid_minute": current,
                    "created_at": authorization["created_at"],
                },
            )
            self._persist_locked()
            LOGGER.info(
                "trial grant %s request=%s console=%s count=%s valid_minute=%s",
                authorization_id, request_id, console_id, count, current,
            )
            return grant_view(allocation, authorization, current), 201

    def list_trial_grants(self, permit_id: str | None = None) -> dict[str, Any]:
        with self.lock:
            current = int(self.state["current_minute"])
            rows: list[dict[str, Any]] = []
            for allocation in self.state["trial_allocations"].values():
                if permit_id is not None and str(allocation["permit_id"]) != permit_id:
                    continue
                for authorization in allocation["authorizations"].values():
                    rows.append(grant_view(allocation, authorization, current))
            rows.sort(key=lambda row: (int(row["valid_minute"]), str(row["request_id"])))
            return {"schema": SCHEMA_VERSION, "grants": rows}

    def get_trial_grant(self, request_id: str) -> dict[str, Any]:
        request_id = validate_trial_id(request_id, "request_id")
        with self.lock:
            current = int(self.state["current_minute"])
            for allocation in self.state["trial_allocations"].values():
                for authorization in allocation["authorizations"].values():
                    if str(authorization["request_id"]) == request_id:
                        return grant_view(allocation, authorization, current)
            raise ProtocolError(f"unknown trial grant request {request_id!r}", 404)

    # ------------------------------------------------- uses and confirmed returns
    def report_trial_usage(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Merge a console's offline usage report into confirmed usage.

        Reports may repeat, arrive late or out of order.  Confirmed usage never
        decreases and never exceeds the authorization's count, so a duplicated
        or delayed message is harmless.
        """
        if not isinstance(payload, dict):
            raise ProtocolError("trial usage report must be a JSON object")
        request_id = validate_trial_id(
            first_present(payload, ("request_id", "request", "authorization_id")),
            "request_id",
        )
        used = validate_used_units(
            first_present(payload, ("used_units", "used", "used_count"))
        )
        console_id = first_present(payload, ("console_id", "console"))
        if console_id is not None:
            console_id = validate_trial_id(console_id, "console_id")

        with self.lock:
            allocation, authorization = self._find_grant_locked(request_id)
            if console_id is not None and str(authorization["console_id"]) != console_id:
                raise ProtocolError(
                    f"authorization {request_id!r} belongs to console "
                    f"{authorization['console_id']!r}, not {console_id!r}",
                    409,
                    code="WRONG_CONSOLE",
                )
            if authorization.get("status") == "returned" or authorization.get("returned"):
                # Usage after a confirmed return cannot change the settled count;
                # repeating it is an accepted no-op rather than a resurrection.
                return grant_view(allocation, authorization, int(self.state["current_minute"]))

            used = min(used, int(authorization["count"]))
            confirmed = int(authorization.get("used", 0))
            if used < confirmed:
                raise ProtocolError(
                    f"usage report for {request_id!r} would lower confirmed usage "
                    f"from {confirmed} to {used}; confirmed usage cannot decrease",
                    409,
                    code="USAGE_DECREASE",
                )
            if used != confirmed:
                authorization["used"] = used
                authorization["reported_used"] = used
                authorization["reported_at"] = utc_now_iso()
                append_jsonl(
                    self.trial_log,
                    {
                        "event": "trial_usage_reported",
                        "authorization_id": authorization["authorization_id"],
                        "request_id": request_id,
                        "used_units": used,
                        "reported_at": authorization["reported_at"],
                    },
                )
            self._persist_locked()
            return grant_view(allocation, authorization, int(self.state["current_minute"]))

    def return_trial_grant(self, request_id: str, payload: dict[str, Any] | None = None) -> dict[str, Any]:
        """Confirm a return: settle unreported usage and release the unused part.

        A return may arrive after the valid minute or while the console is
        offline.  It settles exactly once: the first confirmed return freezes
        its result, and every later return message replays that frozen result
        without touching counters again.
        """
        request_id = validate_trial_id(request_id, "request_id")
        payload = payload if isinstance(payload, dict) else {}
        used_units = payload.get("used_units")
        if used_units is not None:
            used_units = validate_used_units(used_units)
        console_id = payload.get("console_id")
        if console_id is not None:
            console_id = validate_trial_id(console_id, "console_id")

        with self.lock:
            current = int(self.state["current_minute"])
            allocation, authorization = self._find_grant_locked(request_id)
            if console_id is not None and str(authorization["console_id"]) != console_id:
                raise ProtocolError(
                    f"authorization {request_id!r} belongs to console "
                    f"{authorization['console_id']!r}, not {console_id!r}",
                    409,
                    code="WRONG_CONSOLE",
                )
            if authorization.get("status") == "returned" or authorization.get("returned"):
                # Repeating the return must release nothing twice and must
                # return the first stored result.
                return grant_view(allocation, authorization, current)

            confirmed = int(authorization.get("used", 0))
            # Unreported usage carried by the offline console's return message
            # counts too, but confirmed usage never shrinks.
            settled_used = max(confirmed, used_units if used_units is not None else 0)
            settled_used = min(settled_used, int(authorization["count"]))
            released = int(authorization["count"]) - settled_used
            authorization["used"] = settled_used
            authorization["status"] = "returned"
            authorization["returned"] = True
            authorization["returned_at"] = utc_now_iso()
            first_return = {
                "returned_at": authorization["returned_at"],
                "console_id": str(authorization["console_id"]),
                "settled_used_units": settled_used,
                "released_units": released,
                "confirmed_used_before": confirmed,
                "reported_used_units": int(authorization.get("reported_used", 0)),
                "returned_after_valid_minute": current > int(authorization["valid_minute"]),
            }
            authorization["first_return"] = first_return
            append_jsonl(
                self.trial_log,
                {
                    "event": "trial_grant_returned",
                    "authorization_id": authorization["authorization_id"],
                    "request_id": request_id,
                    "settled_used_units": settled_used,
                    "released_units": released,
                    "returned_at": authorization["returned_at"],
                },
            )
            self._persist_locked()
            LOGGER.info(
                "trial return %s settled_used=%s released=%s",
                request_id, settled_used, released,
            )
            return grant_view(allocation, authorization, current)

    def _find_grant_locked(
        self, request_id: str
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        for allocation in self.state["trial_allocations"].values():
            for authorization in allocation["authorizations"].values():
                if str(authorization["request_id"]) == request_id:
                    return allocation, authorization
        raise ProtocolError(f"unknown trial grant request {request_id!r}", 404)



    def patrol_register_calibration(self, payload: dict[str, Any]) -> tuple[dict[str, Any], int]:
        with self.lock:
            return self.patrol.register_calibration(payload)

    def patrol_withdraw_calibration(
        self, calibration_id: str, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        with self.lock:
            return self.patrol.withdraw_calibration(calibration_id, payload)

    def patrol_list_calibrations(self) -> dict[str, Any]:
        with self.lock:
            return self.patrol.list_calibrations()

    def patrol_get_calibration(self, calibration_id: str) -> dict[str, Any]:
        with self.lock:
            return self.patrol.get_calibration(calibration_id)

    def patrol_query_alerts(self, payload: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            return self.patrol.query_alerts(payload)

    def patrol_claim(self, payload: dict[str, Any]) -> tuple[dict[str, Any], int]:
        with self.lock:
            return self.patrol.claim(payload)

    def patrol_return_claim(
        self, claim_id: str, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        with self.lock:
            return self.patrol.return_claim(claim_id, payload)

    def patrol_list_claims(self) -> dict[str, Any]:
        with self.lock:
            return self.patrol.list_claims()

    def patrol_get_claim(self, claim_id: str) -> dict[str, Any]:
        with self.lock:
            return self.patrol.get_claim(claim_id)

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
        # Settle any permit minutes whose final is now readable (including this
        # minute) before the single atomic state save, so announcement and
        # write-off share one serialized, durable state transition.
        self._settle_due_permits_locked()
        # Materialize the patrol read model for this exact announcement in the
        # same serialized transition, so the first reader of the final sees a
        # consistent patrol state.
        self.patrol.on_minutes_announced([minute])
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

        @staticmethod
        def _unquote_segment(segment: str) -> str:
            from urllib.parse import unquote

            return unquote(segment)

        def _send_error(self, exc: ProtocolError) -> None:
            body: dict[str, Any] = {"error": str(exc)}
            if getattr(exc, "code", None):
                body["code"] = exc.code
            self._send_json(body, exc.status)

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
                elif path == "/v1/accounts":
                    self._send_json(runtime.list_accounts())
                elif path.startswith("/v1/accounts/"):
                    account_id = self._unquote_segment(path.rsplit("/", 1)[1])
                    self._send_json(runtime.get_account(account_id))
                elif path == "/v1/permits":
                    self._send_json(runtime.list_permits())
                elif path.startswith("/v1/permits/"):
                    permit_id = self._unquote_segment(path.rsplit("/", 1)[1])
                    self._send_json(runtime.get_permit(permit_id))
                elif path == "/v1/trials/allocations":
                    self._send_json(runtime.list_trial_allocations())
                elif path.startswith("/v1/trials/allocations/"):
                    permit_id = self._unquote_segment(path.rsplit("/", 1)[1])
                    self._send_json(runtime.get_trial_allocation(permit_id))
                elif path == "/v1/trials/grants":
                    from urllib.parse import parse_qs, urlparse

                    query = parse_qs(urlparse(self.path).query)
                    permit_id = query.get("permit_id", [None])[0]
                    self._send_json(runtime.list_trial_grants(permit_id))
                elif path.startswith("/v1/trials/grants/"):
                    request_id = self._unquote_segment(path.rsplit("/", 1)[1])
                    self._send_json(runtime.get_trial_grant(request_id))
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
                elif path == "/v1/patrol/calibrations":
                    self._send_json(runtime.patrol_list_calibrations())
                elif path.startswith("/v1/patrol/calibrations/"):
                    calibration_id = self._unquote_segment(path.rsplit("/", 1)[1])
                    self._send_json(runtime.patrol_get_calibration(calibration_id))
                elif path == "/v1/patrol/claims":
                    self._send_json(runtime.patrol_list_claims())
                elif path.startswith("/v1/patrol/claims/"):
                    claim_id = self._unquote_segment(path.rsplit("/", 1)[1])
                    self._send_json(runtime.patrol_get_claim(claim_id))
                elif path == "/v1/patrol/alerts":
                    from urllib.parse import parse_qs, urlparse

                    query = parse_qs(urlparse(self.path).query)

                    def one(name: str) -> Any:
                        values = query.get(name)
                        return values[0] if values else None

                    try:
                        interval = {
                            "start_minute": int(one("start_minute")),
                            "start_second": int(one("start_second") or 0),
                            "end_minute": int(one("end_minute")),
                            "end_second": int(one("end_second") or 0),
                        }
                    except (TypeError, ValueError) as exc:
                        raise ProtocolError(f"invalid alert query endpoint: {exc}") from exc
                    self._send_json(runtime.patrol_query_alerts({"interval": interval}))
                else:
                    self._send_json({"error": "not found", "path": path}, 404)
            except ProtocolError as exc:
                self._send_error(exc)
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
                elif path == "/v1/admin/accounts":
                    view, status = runtime.register_account(payload)
                    self._send_json(view, status)
                elif path == "/v1/admin/permits":
                    view, status = runtime.apply_permit(payload)
                    self._send_json(view, status)
                elif path.startswith("/v1/admin/permits/") and path.endswith("/cancel"):
                    permit_id = self._unquote_segment(path.split("/")[4])
                    self._send_json(runtime.cancel_permit(permit_id, payload))
                elif path == "/v1/admin/trials/allocations":
                    view, status = runtime.allocate_trials(payload)
                    self._send_json(view, status)
                elif path == "/v1/trials/grants":
                    view, status = runtime.grant_trials(payload)
                    self._send_json(view, status)
                elif path == "/v1/trials/reports":
                    self._send_json(runtime.report_trial_usage(payload))
                elif path == "/v1/trials/returns":
                    request_id = validate_trial_id(payload.get("request_id"), "request_id")
                    self._send_json(runtime.return_trial_grant(request_id, payload))
                elif path == "/v1/admin/isolation":
                    self._send_json(runtime.register_isolation(payload), 201)
                elif path.startswith("/v1/admin/reconcile/") and path.endswith("/close"):
                    evidence_id = path.split("/")[4]
                    reason = str(payload.get("reason", "administrator_close"))
                    self._send_json(runtime.close_reconciliation(evidence_id, reason))
                elif path == "/v1/patrol/calibrations":
                    view, status = runtime.patrol_register_calibration(payload)
                    self._send_json(view, status)
                elif path.startswith("/v1/patrol/calibrations/") and path.endswith("/withdraw"):
                    calibration_id = self._unquote_segment(path.split("/")[4])
                    self._send_json(runtime.patrol_withdraw_calibration(calibration_id, payload))
                elif path == "/v1/patrol/alerts":
                    self._send_json(runtime.patrol_query_alerts(payload))
                elif path == "/v1/patrol/claims":
                    view, status = runtime.patrol_claim(payload)
                    self._send_json(view, status)
                elif path.startswith("/v1/patrol/claims/") and path.endswith("/return"):
                    claim_id = self._unquote_segment(path.split("/")[4])
                    self._send_json(runtime.patrol_return_claim(claim_id, payload))
                else:
                    self._send_json({"error": "not found", "path": path}, 404)
            except ProtocolError as exc:
                self._send_error(exc)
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
