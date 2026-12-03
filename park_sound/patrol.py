"""Patrol inspection support on top of the final announcement service.

The patrol domain is a *read model over immutable final announcements* plus
its own durable work state.  Calibration never rewrites an announcement and
never feeds permit settlement: the published ``db`` values stay untouched and
only this module derives adjusted values for inspection work.

Rules encoded here (see docs/PATROL_API.md for the HTTP contract):

* a calibration sheet has a unique id, one station, a half-open minute
  interval ``[start_minute, end_minute)`` whose minutes are all finally
  announced, and an integer dB correction; sheets may be withdrawn once;
* for a valued reading, the adjusted value is the original value plus the
  correction of the still-active, most recently registered sheet covering
  that station and minute; without a sheet the original value is used and
  vacancies stay vacant;
* every announced second is re-derived over the covering stations' adjusted
  readings: maximum adjusted value, keeping every tied station; consecutive
  seconds at or above :data:`ALERT_THRESHOLD_DB` form alerts and may span
  minute boundaries;
* an inspector claims a continuous, currently-alert, still-pending time range
  under a unique claim id (overlapping claims are allowed); returning the
  claim counts a second as completed only when, from claim time to return
  time, the second has stayed alert with an unchanged value and max-station
  set and is still pending;
* a completed second loses its coverage as soon as it stops alerting or its
  value/max-station set changes, even if the original evidence is later
  restored -- the second must be inspected again; a moved alert boundary does
  not disturb seconds whose evidence is unchanged;
* every mutating id is idempotent: replaying the same id with the same
  content returns the original result, reusing it with changed content is a
  conflict, and repeating a withdrawal/return replays the first outcome.
"""

from __future__ import annotations

import hashlib
import json
import threading
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

from .model import (
    ProtocolError,
    SCHEMA_VERSION,
    SECONDS,
    utc_now_iso,
    validate_station_id,
)
from .permit import validate_business_id
from .store import append_jsonl, write_json_atomic

ALERT_THRESHOLD_DB = 70
MAX_PATROL_SPAN_MINUTES = 24 * 60
PATROL_STATE_VERSION = "park-sound-patrol/1"


# ---------------------------------------------------------------------------
# Time helpers: every wire interval is half-open and named with integer
# minute/second endpoints; internally a second is addressed by one integer.
# ---------------------------------------------------------------------------


def validate_second_inclusive(value: Any, field: str) -> int:
    """Validate a half-open interval endpoint second (0..59 inclusive)."""
    if isinstance(value, bool) or not isinstance(value, int) or value not in SECONDS:
        raise ProtocolError(f"{field} must be an integer second in 0..59")
    return value


def validate_half_open_interval(raw: Mapping[str, Any] | None) -> dict[str, int]:
    """Validate ``{start_minute, start_second, end_minute, end_second}``.

    The interval is half-open: it starts at the first endpoint and excludes
    the second endpoint.  Minute-only intervals default to ``[m, m+60s)``.
    """
    if not isinstance(raw, Mapping):
        raise ProtocolError("interval must be a JSON object")
    start_minute = raw.get("start_minute")
    end_minute = raw.get("end_minute")
    if isinstance(start_minute, bool) or not isinstance(start_minute, int):
        raise ProtocolError("start_minute must be an integer minute ordinal")
    if isinstance(end_minute, bool) or not isinstance(end_minute, int):
        raise ProtocolError("end_minute must be an integer minute ordinal")
    start_second = validate_second_inclusive(raw.get("start_second", 0), "start_second")
    end_second = validate_second_inclusive(raw.get("end_second", 0), "end_second")
    if (start_minute, start_second) >= (end_minute, end_second):
        raise ProtocolError(
            "half-open interval start must be strictly before its exclusive end"
        )
    span_seconds = (end_minute - start_minute) * 60 + (end_second - start_second)
    if span_seconds > MAX_PATROL_SPAN_MINUTES * 60:
        raise ProtocolError("patrol interval is too large; it must be bounded")
    return {
        "start_minute": start_minute,
        "start_second": start_second,
        "end_minute": end_minute,
        "end_second": end_second,
    }


def interval_to_range(interval: Mapping[str, int]) -> range:
    start = int(interval["start_minute"]) * 60 + int(interval["start_second"])
    end = int(interval["end_minute"]) * 60 + int(interval["end_second"])
    return range(start, end)


def point_to_time(index: int) -> dict[str, int]:
    minute, second = divmod(int(index), 60)
    return {"minute": minute, "second": second}


def range_to_interval(start: int, end: int) -> dict[str, int]:
    if end <= start:
        raise ProtocolError("internal: empty range cannot become an interval")
    start_point = point_to_time(start)
    end_point = point_to_time(end)
    return {
        "start_minute": start_point["minute"],
        "start_second": start_point["second"],
        "end_minute": end_point["minute"],
        "end_second": end_point["second"],
    }


def coalesce(indices: Sequence[int]) -> list[dict[str, int]]:
    """Turn sorted second indices into merged half-open second segments."""
    ordered = sorted(set(int(i) for i in indices))
    segments: list[dict[str, int]] = []
    for index in ordered:
        if segments and segments[-1]["_end"] == index:
            segments[-1]["_end"] = index + 1
        else:
            segments.append({"_start": index, "_end": index + 1})
    result = []
    for segment in segments:
        result.append(range_to_interval(segment["_start"], segment["_end"]))
    return result


# ---------------------------------------------------------------------------
# Pure derivation rules
# ---------------------------------------------------------------------------


def adjusted_station_value(
    original: int | None,
    corrections: Mapping[str, int],
    station: str,
) -> int | None:
    """Apply the resolved per-station correction; vacancies stay vacant."""
    if original is None:
        return None
    return int(original) + int(corrections.get(station, 0))


def derive_second(
    minute: int,
    second: int,
    announcement_second: Mapping[str, Any],
    corrections: Mapping[str, int],
) -> dict[str, Any]:
    """Derive the patrol evidence of one announced second.

    ``announcement_second`` is one element of a final announcement's
    ``seconds`` array (``state`` value/empty, per-station ``reports``).
    """
    adjusted: dict[str, int] = {}
    for report in announcement_second.get("reports", ()):
        if report.get("kind") != "value":
            continue
        station = str(report["station"])
        value = adjusted_station_value(report.get("db"), corrections, station)
        if value is not None:
            adjusted[station] = value

    if adjusted:
        maximum = max(adjusted.values())
        winners = sorted(station for station, value in adjusted.items() if value == maximum)
        return {
            "minute": minute,
            "second": second,
            "has_value": True,
            "value": maximum,
            "stations": winners,
            "alert": maximum >= ALERT_THRESHOLD_DB,
            "station_values": [
                {"station": station, "db": adjusted[station]}
                for station in sorted(adjusted)
            ],
        }
    return {
        "minute": minute,
        "second": second,
        "has_value": False,
        "value": None,
        "stations": [],
        "alert": False,
        "station_values": [],
    }


def fingerprint(evidence: Mapping[str, Any]) -> str:
    """Stable identity of the evidence a completion depends on."""
    canonical = json.dumps(
        {
            "alert": bool(evidence["alert"]),
            "value": evidence["value"],
            "stations": list(evidence["stations"]),
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def content_digest(content: Mapping[str, Any]) -> str:
    canonical = json.dumps(content, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# Durable patrol service
# ---------------------------------------------------------------------------


class PatrolService:
    """Durable calibration/alert/claim work state for one server runtime.

    The owning :class:`~park_sound.server.ServerRuntime` calls
    :meth:`on_minutes_announced` while holding its own global lock whenever a
    final announcement becomes readable.  Every public method assumes that
    same lock is held; an internal guard lock keeps standalone use safe as
    well.  State lives in ``patrol-state.json`` (atomic replace) with an
    append-only ``patrol-events.jsonl`` audit trail, so a restart can resume
    existing inspections and replay every original receipt.
    """

    def __init__(self, data_dir: str | Path, finals_provider: Callable[[], Mapping[int, dict]]):
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.data_dir / "patrol-state.json"
        self.event_log = self.data_dir / "patrol-events.jsonl"
        # Returns the runtime's replay-built ``{minute: final announcement}``.
        self._finals_provider = finals_provider
        self._guard = threading.RLock()
        if self.state_path.exists():
            with self.state_path.open("r", encoding="utf-8") as handle:
                self.state = json.load(handle)
        else:
            self.state = {
                "schema": PATROL_STATE_VERSION,
                "sequence": 0,
                "calibrations": {},
                "claims": {},
                "seconds": {},
            }
        self.state.setdefault("schema", PATROL_STATE_VERSION)
        self.state.setdefault("sequence", 0)
        self.state.setdefault("calibrations", {})
        self.state.setdefault("claims", {})
        self.state.setdefault("seconds", {})

    # ------------------------------------------------------------- persistence
    def _persist_locked(self) -> None:
        write_json_atomic(self.state_path, self.state)

    def _audit_locked(self, event: dict[str, Any]) -> None:
        event = {"at": utc_now_iso(), **event}
        append_jsonl(self.event_log, event)

    def _next_sequence_locked(self) -> int:
        self.state["sequence"] = int(self.state["sequence"]) + 1
        return int(self.state["sequence"])

    # ------------------------------------------------------------ announcement
    def on_minutes_announced(self, minutes: Sequence[int]) -> None:
        """Materialize patrol seconds for newly readable final announcements."""
        with self._guard:
            self._recompute_locked({int(m) for m in minutes})
            self._persist_locked()

    def _require_announced_locked(self, minutes: Sequence[int]) -> None:
        finals = self._finals_provider()
        missing = sorted({int(m) for m in minutes if int(m) not in finals})
        if missing:
            raise ProtocolError(
                f"minutes are not finally announced yet: {missing}",
                409,
                code="MINUTE_NOT_ANNOUNCED",
            )

    # ------------------------------------------------------------- recompute
    def _active_calibrations_locked(self, minute: int) -> list[dict[str, Any]]:
        sheets = []
        for sheet in self.state["calibrations"].values():
            if sheet["status"] != "active":
                continue
            if int(sheet["start_minute"]) <= minute < int(sheet["end_minute"]):
                sheets.append(sheet)
        return sheets

    def _corrections_locked(
        self, minute: int, cache: dict[int, dict[str, int]]
    ) -> dict[str, int]:
        if minute in cache:
            return cache[minute]
        # Most recently registered active sheet wins per station; sequence
        # numbers are unique and reflect registration order.
        latest: dict[str, dict[str, Any]] = {}
        for sheet in self._active_calibrations_locked(minute):
            station = str(sheet["station"])
            current = latest.get(station)
            if current is None or int(sheet["sequence"]) > int(current["sequence"]):
                latest[station] = sheet
        corrections = {station: int(sheet["correction_db"]) for station, sheet in latest.items()}
        cache[minute] = corrections
        return corrections

    def _recompute_locked(self, minutes: set[int]) -> None:
        finals = self._finals_provider()
        correction_cache: dict[int, dict[str, int]] = {}
        for minute in sorted(minutes):
            announcement = finals.get(int(minute))
            if announcement is None:
                # The minute was withdrawn from the read model only if its
                # announcement disappeared; finals are immutable, so this only
                # guards against stale callers.
                continue
            corrections = self._corrections_locked(minute, correction_cache)
            for entry in announcement["seconds"]:
                second = int(entry["second"])
                evidence = derive_second(minute, second, entry, corrections)
                index = minute * 60 + second
                key = str(index)
                digest = fingerprint(evidence)
                row = self.state["seconds"].get(key)
                if row is None:
                    version = 1
                elif row["fingerprint"] != digest:
                    version = int(row["version"]) + 1
                else:
                    version = int(row["version"])
                self.state["seconds"][key] = {
                    "index": index,
                    "minute": minute,
                    "second": second,
                    "value": evidence["value"],
                    "stations": list(evidence["stations"]),
                    "alert": bool(evidence["alert"]),
                    "fingerprint": digest,
                    "version": version,
                    "station_values": evidence["station_values"],
                }
                # A completion covers the second only while its evidence stays
                # exactly the evidence that was inspected.  Any change --
                # including alert -> not alert or a later restoration of the
                # same value -- leaves the historical completion lapsed.
                if row is not None and row["fingerprint"] != digest:
                    for completion in self.state["claims"].values():
                        for covered in completion.get("completions", ()):
                            if (
                                int(covered["index"]) == index
                                and covered.get("lapsed_at") is None
                            ):
                                covered["lapsed_at"] = utc_now_iso()
                                covered["lapsed_version"] = version

    def _row_locked(self, index: int) -> dict[str, Any]:
        row = self.state["seconds"].get(str(int(index)))
        if row is None:
            point = point_to_time(index)
            raise ProtocolError(
                f"second {point['minute']}:{point['second']:02d} is not announced",
                409,
                code="SECOND_NOT_ANNOUNCED",
            )
        return row

    def _is_pending_locked(self, index: int) -> bool:
        row = self._row_locked(index)
        if not bool(row["alert"]):
            return False
        for claim in self.state["claims"].values():
            for covered in claim.get("completions", ()):
                if int(covered["index"]) == int(index) and covered.get("lapsed_at") is None:
                    return False
        return True

    # --------------------------------------------------------- calibrations
    def calibration_view(self, sheet: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "schema": SCHEMA_VERSION,
            "calibration_id": str(sheet["calibration_id"]),
            "station": str(sheet["station"]),
            "start_minute": int(sheet["start_minute"]),
            "end_minute": int(sheet["end_minute"]),
            "interval": {
                "start_minute": int(sheet["start_minute"]),
                "start_second": 0,
                "end_minute": int(sheet["end_minute"]),
                "end_second": 0,
            },
            "correction_db": int(sheet["correction_db"]),
            "status": str(sheet["status"]),
            "sequence": int(sheet["sequence"]),
            "registered_at": sheet.get("registered_at"),
            "withdrawn_at": sheet.get("withdrawn_at"),
            "content_sha256": sheet.get("content_sha256"),
        }

    def register_calibration(self, payload: Mapping[str, Any]) -> tuple[dict[str, Any], int]:
        if not isinstance(payload, Mapping):
            raise ProtocolError("calibration request must be a JSON object")
        with self._guard:
            calibration_id = validate_business_id(
                payload.get("calibration_id") or payload.get("id"), "calibration_id"
            )
            station = str(payload.get("station") or payload.get("station_id") or "")
            station = validate_station_id(station)
            if isinstance(payload.get("correction_db"), bool) or not isinstance(
                payload.get("correction_db"), int
            ):
                raise ProtocolError("correction_db must be an integer decibel correction")
            correction_db = int(payload["correction_db"])

            interval_raw = payload.get("interval")
            if interval_raw is not None:
                interval = validate_half_open_interval(interval_raw)
                if (
                    interval["start_second"] != 0
                    or interval["end_second"] != 0
                ):
                    raise ProtocolError(
                        "calibration intervals are minute-aligned half-open ranges "
                        "(start_second=0, end_second=0)"
                    )
                start_minute = interval["start_minute"]
                end_minute = interval["end_minute"]
            else:
                start_minute = payload.get("start_minute")
                end_minute = payload.get("end_minute")
                if isinstance(start_minute, bool) or not isinstance(start_minute, int):
                    raise ProtocolError("start_minute must be an integer minute ordinal")
                if isinstance(end_minute, bool) or not isinstance(end_minute, int):
                    raise ProtocolError("end_minute must be an integer minute ordinal")
                if end_minute <= start_minute:
                    raise ProtocolError(
                        "half-open minute interval start must be strictly before its end"
                    )
                if (end_minute - start_minute) > MAX_PATROL_SPAN_MINUTES:
                    raise ProtocolError("calibration interval is too large; it must be bounded")
            minutes = list(range(start_minute, end_minute))
            self._require_announced_locked(minutes)

            content = {
                "calibration_id": calibration_id,
                "station": station,
                "start_minute": start_minute,
                "end_minute": end_minute,
                "correction_db": correction_db,
            }
            digest = content_digest(content)

            existing = self.state["calibrations"].get(calibration_id)
            if existing is not None:
                if existing.get("content_sha256") == digest:
                    return self.calibration_view(existing), 200
                raise ProtocolError(
                    f"calibration id {calibration_id!r} was already used with different "
                    "content; changed requests need a new id",
                    409,
                    code="CALIBRATION_CONTENT_CONFLICT",
                )

            sequence = self._next_sequence_locked()
            sheet = {
                "calibration_id": calibration_id,
                "station": station,
                "start_minute": start_minute,
                "end_minute": end_minute,
                "correction_db": correction_db,
                "status": "active",
                "sequence": sequence,
                "registered_at": utc_now_iso(),
                "withdrawn_at": None,
                "content_sha256": digest,
            }
            self.state["calibrations"][calibration_id] = sheet
            self._recompute_locked(set(minutes))
            self._audit_locked(
                {
                    "event": "calibration_registered",
                    "calibration_id": calibration_id,
                    "station": station,
                    "start_minute": start_minute,
                    "end_minute": end_minute,
                    "correction_db": correction_db,
                    "sequence": sequence,
                }
            )
            self._persist_locked()
            return self.calibration_view(sheet), 201

    def withdraw_calibration(self, calibration_id: str, payload: Mapping[str, Any] | None = None) -> dict[str, Any]:
        calibration_id = validate_business_id(calibration_id, "calibration_id")
        with self._guard:
            sheet = self.state["calibrations"].get(calibration_id)
            if sheet is None:
                raise ProtocolError(f"unknown calibration id {calibration_id!r}", 404)
            if sheet["status"] != "active":
                # Repeated withdrawal freezes the first outcome.
                return self.calibration_view(sheet)
            sheet["status"] = "withdrawn"
            sheet["withdrawn_at"] = utc_now_iso()
            affected = set(range(int(sheet["start_minute"]), int(sheet["end_minute"])))
            self._recompute_locked(affected)
            self._audit_locked(
                {
                    "event": "calibration_withdrawn",
                    "calibration_id": calibration_id,
                    "withdrawn_at": sheet["withdrawn_at"],
                    "reason": str((payload or {}).get("reason", "calibrator withdrawal")),
                }
            )
            self._persist_locked()
            return self.calibration_view(sheet)

    def list_calibrations(self) -> dict[str, Any]:
        with self._guard:
            sheets = [
                self.calibration_view(sheet)
                for sheet in sorted(
                    self.state["calibrations"].values(),
                    key=lambda item: int(item["sequence"]),
                )
            ]
            return {"schema": SCHEMA_VERSION, "calibrations": sheets}

    def get_calibration(self, calibration_id: str) -> dict[str, Any]:
        calibration_id = validate_business_id(calibration_id, "calibration_id")
        with self._guard:
            sheet = self.state["calibrations"].get(calibration_id)
            if sheet is None:
                raise ProtocolError(f"unknown calibration id {calibration_id!r}", 404)
            return self.calibration_view(sheet)

    # -------------------------------------------------------------- alert view
    def _evidence_view_locked(self, index: int) -> dict[str, Any]:
        row = self._row_locked(index)
        point = point_to_time(index)
        return {
            "minute": point["minute"],
            "second": point["second"],
            "value": row["value"],
            "max_stations": list(row["stations"]),
            "alert": bool(row["alert"]),
            "station_values": list(row.get("station_values", ())),
        }

    def query_alerts(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, Mapping):
            raise ProtocolError("alert query must be a JSON object")
        with self._guard:
            interval = validate_half_open_interval(payload.get("interval") or payload)
            span = interval_to_range(interval)
            announced = set(self.state["seconds"])
            unknown = [i for i in span if str(i) not in announced]
            if unknown:
                point = point_to_time(unknown[0])
                raise ProtocolError(
                    f"query interval covers unannounced second {point['minute']}:"
                    f"{point['second']:02d}",
                    409,
                    code="SECOND_NOT_ANNOUNCED",
                )

            alert_indices = [i for i in span if bool(self.state["seconds"][str(i)]["alert"])]
            alert_set = set(alert_indices)
            fragments: list[dict[str, Any]] = []
            for index in alert_indices:
                if fragments and fragments[-1]["_end"] == index:
                    fragments[-1]["_end"] = index + 1
                else:
                    fragments.append({"_start": index, "_end": index + 1})

            fragment_views = []
            for fragment in fragments:
                start, end = fragment["_start"], fragment["_end"]
                seconds = [self._evidence_view_locked(i) for i in range(start, end)]
                pending = [i for i in range(start, end) if self._is_pending_locked(i)]
                fragment_views.append(
                    {
                        "interval": range_to_interval(start, end),
                        "seconds": seconds,
                        "pending_segments": coalesce(pending),
                    }
                )

            pending_in_query = [i for i in span if self._is_pending_locked(i)]
            return {
                "schema": SCHEMA_VERSION,
                "query_interval": interval,
                "threshold_db": ALERT_THRESHOLD_DB,
                "alert_fragments": fragment_views,
                "pending_segments": coalesce(pending_in_query),
            }

    # ------------------------------------------------------------------ claims
    def claim_view(self, claim: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "schema": SCHEMA_VERSION,
            "claim_id": str(claim["claim_id"]),
            "interval": dict(claim["interval"]),
            "status": str(claim["status"]),
            "created_at": claim.get("created_at"),
            "returned_at": claim.get("returned_at"),
            "snapshot": dict(claim["snapshot"]),
            "first_return": claim.get("first_return"),
            "content_sha256": claim.get("content_sha256"),
        }

    def _claim_content(self, claim_id: str, interval: Mapping[str, int]) -> dict[str, Any]:
        return {
            "claim_id": claim_id,
            "start_minute": int(interval["start_minute"]),
            "start_second": int(interval["start_second"]),
            "end_minute": int(interval["end_minute"]),
            "end_second": int(interval["end_second"]),
        }

    def claim(self, payload: Mapping[str, Any]) -> tuple[dict[str, Any], int]:
        if not isinstance(payload, Mapping):
            raise ProtocolError("claim request must be a JSON object")
        with self._guard:
            claim_id = validate_business_id(
                payload.get("claim_id") or payload.get("id"), "claim_id"
            )
            interval = validate_half_open_interval(payload.get("interval") or payload)
            content = self._claim_content(claim_id, interval)
            digest = content_digest(content)

            existing = self.state["claims"].get(claim_id)
            if existing is not None:
                if existing.get("content_sha256") == digest:
                    return self.claim_view(existing), 200
                raise ProtocolError(
                    f"claim id {claim_id!r} was already used with different content; "
                    "changed requests need a new id",
                    409,
                    code="CLAIM_CONTENT_CONFLICT",
                )

            span = interval_to_range(interval)
            # A claim is accepted only for work that still exists right now:
            # every covered second must be announced, alerting and pending.
            for index in span:
                row = self.state["seconds"].get(str(index))
                if row is None:
                    point = point_to_time(index)
                    raise ProtocolError(
                        f"cannot claim unannounced second {point['minute']}:"
                        f"{point['second']:02d}",
                        409,
                        code="SECOND_NOT_ANNOUNCED",
                    )
                if not bool(row["alert"]):
                    point = point_to_time(index)
                    raise ProtocolError(
                        f"second {point['minute']}:{point['second']:02d} is not in alert; "
                        "claims only cover alerting seconds",
                        409,
                        code="SECOND_NOT_ALERT",
                    )
                if not self._is_pending_locked(index):
                    point = point_to_time(index)
                    raise ProtocolError(
                        f"second {point['minute']}:{point['second']:02d} is already "
                        "covered by an active inspection completion",
                        409,
                        code="SECOND_NOT_PENDING",
                    )

            seconds = []
            for index in span:
                row = self.state["seconds"][str(index)]
                seconds.append(
                    {
                        "index": index,
                        "version": int(row["version"]),
                        "value": row["value"],
                        "max_stations": list(row["stations"]),
                    }
                )
            record = {
                "claim_id": claim_id,
                "interval": dict(interval),
                "status": "claimed",
                "created_at": utc_now_iso(),
                "returned_at": None,
                "content_sha256": digest,
                "snapshot": {
                    "threshold_db": ALERT_THRESHOLD_DB,
                    "seconds": [
                        {
                            **point_to_time(item["index"]),
                            "value": item["value"],
                            "max_stations": item["max_stations"],
                        }
                        for item in seconds
                    ],
                },
                # Claimed seconds carry the evidence version captured at claim
                # time.  A later return compares against the current version.
                "claimed_seconds": seconds,
                "completions": [],
                "first_return": None,
            }
            self.state["claims"][claim_id] = record
            self._audit_locked(
                {
                    "event": "claim_created",
                    "claim_id": claim_id,
                    "interval": interval,
                    "seconds": len(seconds),
                }
            )
            self._persist_locked()
            return self.claim_view(record), 201

    def return_claim(self, claim_id: str, payload: Mapping[str, Any] | None = None) -> dict[str, Any]:
        claim_id = validate_business_id(claim_id, "claim_id")
        with self._guard:
            claim = self.state["claims"].get(claim_id)
            if claim is None:
                raise ProtocolError(f"unknown claim id {claim_id!r}", 404)
            if claim.get("first_return") is not None:
                # Repeating a return always yields the first stored result.
                return self.claim_view(claim)

            counted: list[int] = []
            not_counted: list[int] = []
            reasons: list[dict[str, Any]] = []
            for item in claim["claimed_seconds"]:
                index = int(item["index"])
                row = self.state["seconds"].get(str(index))
                point = point_to_time(index)
                if row is None:  # immutable finals make this defensive only
                    not_counted.append(index)
                    reasons.append({**point, "reason": "second_no_longer_announced"})
                    continue
                unchanged = (
                    int(row["version"]) == int(item["version"])
                    and bool(row["alert"])
                    and row["value"] == item["value"]
                    and list(row["stations"]) == list(item["max_stations"])
                )
                if unchanged and self._is_pending_locked(index):
                    counted.append(index)
                else:
                    not_counted.append(index)
                    if not bool(row["alert"]):
                        reason = "no_longer_alert"
                    elif (
                        row["value"] != item["value"]
                        or list(row["stations"]) != list(item["max_stations"])
                    ):
                        reason = "evidence_changed"
                    elif int(row["version"]) != int(item["version"]):
                        reason = "evidence_changed"
                    else:
                        reason = "already_completed"
                    reasons.append({**point, "reason": reason})

            now = utc_now_iso()
            completions = []
            for index in counted:
                row = self.state["seconds"][str(index)]
                completions.append(
                    {
                        "index": index,
                        "claim_id": claim_id,
                        "completed_at": now,
                        "evidence_version": int(row["version"]),
                        "fingerprint": row["fingerprint"],
                        "lapsed_at": None,
                        "lapsed_version": None,
                    }
                )
            claim["completions"] = completions
            claim["status"] = "returned"
            claim["returned_at"] = now
            first_return = {
                "returned_at": now,
                "inspector": str((payload or {}).get("inspector", "patrol")),
                "counted_segments": coalesce(counted),
                "not_counted_segments": coalesce(not_counted),
                "not_counted_reasons": reasons,
                "counted_seconds": len(counted),
                "not_counted_seconds": len(not_counted),
            }
            claim["first_return"] = first_return
            self._audit_locked(
                {
                    "event": "claim_returned",
                    "claim_id": claim_id,
                    "counted_seconds": len(counted),
                    "not_counted_seconds": len(not_counted),
                }
            )
            self._persist_locked()
            return self.claim_view(claim)

    def list_claims(self) -> dict[str, Any]:
        with self._guard:
            claims = [
                self.claim_view(claim)
                for claim in sorted(
                    self.state["claims"].values(),
                    key=lambda item: str(item["created_at"]) + str(item["claim_id"]),
                )
            ]
            return {"schema": SCHEMA_VERSION, "claims": claims}

    def get_claim(self, claim_id: str) -> dict[str, Any]:
        claim_id = validate_business_id(claim_id, "claim_id")
        with self._guard:
            claim = self.state["claims"].get(claim_id)
            if claim is None:
                raise ProtocolError(f"unknown claim id {claim_id!r}", 404)
            return self.claim_view(claim)
