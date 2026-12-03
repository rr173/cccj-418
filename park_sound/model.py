"""Core domain model for the park sound observation system.

The module is deliberately framework-free and deterministic.  It contains the
rules that are easy to get wrong in a distributed implementation:

* a coverage directive is resolved by its explicit effective minute and never
  rewritten for older minutes;
* a station/second fact is uniquely keyed, so network reordering cannot affect
  aggregation;
* a second is final only when every station in that minute's coverage set has
  either an integer value or an explicit/evidence-backed vacancy;
* when any value exists, the conclusion is the maximum value.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
from typing import Any, Iterable, Mapping, Sequence

STATION_IDS: tuple[str, ...] = ("A", "B", "C")
SECONDS: tuple[int, ...] = tuple(range(60))
SCHEMA_VERSION = "park-sound/1"

# Decibel values are integers in the domain.  The wide bound only rejects
# obviously malformed transport data; it does not impose an acoustic range.
MIN_DB = -1000
MAX_DB = 1000
MAX_EVIDENCE_SPAN_MINUTES = 24 * 60


class ProtocolError(ValueError):
    """A request or persisted domain object violates the protocol."""

    def __init__(self, message: str, status: int = 400, code: str | None = None):
        super().__init__(message)
        self.status = status
        self.code = code


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat()


def validate_station_id(value: Any) -> str:
    if not isinstance(value, str) or value not in STATION_IDS:
        raise ProtocolError(f"unknown station id: {value!r}")
    return value


def validate_minute(value: Any, field: str = "minute") -> int:
    # bool is a subclass of int but is not a meaningful minute ordinal.
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError(f"{field} must be an integer minute ordinal")
    if value < -MAX_EVIDENCE_SPAN_MINUTES or value > 10_000_000:
        raise ProtocolError(f"{field} is outside the supported bounded range")
    return value


def validate_second(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value not in SECONDS:
        raise ProtocolError("second must be an integer in 0..59")
    return value


def validate_db(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError("decibel value must be an integer (not a float or bool)")
    if not MIN_DB <= value <= MAX_DB:
        raise ProtocolError(f"decibel value outside supported range {MIN_DB}..{MAX_DB}")
    return value


def observation_id(station: str, minute: int, second: int) -> str:
    return f"{station}:{minute}:{second:02d}"


def make_observation(
    station: str,
    minute: int,
    second: int,
    kind: str,
    db: int | None = None,
    *,
    record_id: str | None = None,
    source: str = "station",
    evidence_id: str | None = None,
) -> dict[str, Any]:
    station = validate_station_id(station)
    minute = validate_minute(minute)
    second = validate_second(second)
    if kind not in ("value", "empty"):
        raise ProtocolError("observation kind must be 'value' or 'empty'")
    if kind == "value":
        db = validate_db(db)
    elif db is not None:
        # Explicit vacancy must not carry a hidden numeric conclusion.
        raise ProtocolError("an explicit empty observation must not include db")

    obs: dict[str, Any] = {
        "record_id": record_id or observation_id(station, minute, second),
        "station": station,
        "minute": minute,
        "second": second,
        "kind": kind,
        "db": db,
        "source": source,
    }
    if evidence_id is not None:
        obs["evidence_id"] = evidence_id
    return obs


def validate_observation(raw: Mapping[str, Any], *, default_station: str | None = None) -> dict[str, Any]:
    """Validate a wire/persisted observation and return a canonical copy."""
    if not isinstance(raw, Mapping):
        raise ProtocolError("observation must be a JSON object")
    station = raw.get("station", default_station)
    if station is None:
        raise ProtocolError("observation.station is required")
    station = validate_station_id(station)
    minute = validate_minute(raw.get("minute"))
    second = validate_second(raw.get("second"))
    kind = raw.get("kind")
    if kind not in ("value", "empty"):
        # Compatibility with a compact form {"db": 42} / {"empty": true}.
        if "db" in raw and raw.get("db") is not None:
            kind = "value"
        elif raw.get("empty") is True or raw.get("status") == "empty":
            kind = "empty"
        else:
            raise ProtocolError("observation.kind must be 'value' or 'empty'")

    db = raw.get("db")
    if kind == "value":
        db = validate_db(db)
    else:
        db = None

    canonical = make_observation(
        station,
        minute,
        second,
        kind,
        db,
        record_id=raw.get("record_id") or observation_id(station, minute, second),
        source=str(raw.get("source", "station")),
        evidence_id=raw.get("evidence_id"),
    )
    # A caller may supply a deterministic id that disagrees with coordinates.
    expected_id = observation_id(station, minute, second)
    if canonical["record_id"] != expected_id:
        raise ProtocolError(
            f"record_id {canonical['record_id']!r} does not match coordinates {expected_id!r}"
        )
    return canonical


def same_fact(a: Mapping[str, Any], b: Mapping[str, Any]) -> bool:
    return (
        a.get("record_id") == b.get("record_id")
        and a.get("station") == b.get("station")
        and a.get("minute") == b.get("minute")
        and a.get("second") == b.get("second")
        and a.get("kind") == b.get("kind")
        and a.get("db") == b.get("db")
    )


def validate_interval(raw: Mapping[str, Any]) -> dict[str, int]:
    if not isinstance(raw, Mapping):
        raise ProtocolError("interval must be an object")
    sm = validate_minute(raw.get("start_minute"), "start_minute")
    em = validate_minute(raw.get("end_minute"), "end_minute")
    ss = validate_second(raw.get("start_second", 0))
    es = validate_second(raw.get("end_second", 59))
    if (sm, ss) > (em, es):
        raise ProtocolError("isolation interval start must not be after end")
    slot_count = (em - sm) * 60 + (es - ss) + 1
    if slot_count > MAX_EVIDENCE_SPAN_MINUTES * 60:
        raise ProtocolError("isolation interval is too large; it must be bounded")
    return {
        "start_minute": sm,
        "start_second": ss,
        "end_minute": em,
        "end_second": es,
    }


def iter_interval_slots(interval: Mapping[str, int]) -> Iterable[tuple[int, int]]:
    sm = int(interval["start_minute"])
    em = int(interval["end_minute"])
    ss = int(interval["start_second"])
    es = int(interval["end_second"])
    for minute in range(sm, em + 1):
        start_second = ss if minute == sm else 0
        end_second = es if minute == em else 59
        for second in range(start_second, end_second + 1):
            yield minute, second


def interval_contains(interval: Mapping[str, int], minute: int, second: int) -> bool:
    return (int(interval["start_minute"]), int(interval["start_second"])) <= (minute, second) <= (
        int(interval["end_minute"]),
        int(interval["end_second"]),
    )


def validate_coverage_stations(value: Any) -> list[str]:
    if not isinstance(value, list) or not value:
        raise ProtocolError("coverage.stations must be a non-empty list")
    stations: list[str] = []
    for item in value:
        sid = validate_station_id(item)
        if sid in stations:
            raise ProtocolError(f"duplicate coverage station {sid}")
        stations.append(sid)
    return stations


def make_directive(
    effective_minute: int,
    stations: Iterable[str],
    *,
    directive_id: str | None = None,
    issued_at: str | None = None,
    note: str = "",
) -> dict[str, Any]:
    effective_minute = validate_minute(effective_minute, "effective_minute")
    station_list = validate_coverage_stations(list(stations))
    return {
        "id": directive_id or f"cov-{effective_minute}-{''.join(station_list)}",
        "effective_minute": effective_minute,
        "stations": station_list,
        "issued_at": issued_at or utc_now_iso(),
        "note": note,
    }


def resolve_coverage(directives: Iterable[Mapping[str, Any]], minute: int) -> list[str] | None:
    """Return the immutable coverage contract applicable to ``minute``.

    A directive effective at minute e applies at e and later minutes until a
    newer directive.  Because older directives remain in the append-only list,
    removing a station from a later minute cannot change an old minute.
    """
    applicable = [
        d for d in directives if int(d["effective_minute"]) <= int(minute)
    ]
    if not applicable:
        return None
    latest = max(applicable, key=lambda d: int(d["effective_minute"]))
    return list(latest["stations"])


def observations_for_slot(
    records: Mapping[str, Mapping[str, Any]], minute: int, second: int
) -> dict[str, Mapping[str, Any]]:
    result: dict[str, Mapping[str, Any]] = {}
    for obs in records.values():
        if int(obs.get("minute", -1)) == minute and int(obs.get("second", -1)) == second:
            result[str(obs["station"])] = obs
    return result


def evaluate_second(
    minute: int,
    second: int,
    required_stations: Sequence[str] | None,
    records: Mapping[str, Mapping[str, Any]],
) -> dict[str, Any]:
    """Evaluate one second against the minute's fixed coverage set."""
    if required_stations is None:
        return {
            "second": second,
            "state": "no_coverage",
            "value": None,
            "missing": [],
            "reports": [],
            "value_sources": [],
            "winner": [],
            "ready": False,
        }

    by_station = observations_for_slot(records, minute, second)
    missing = [sid for sid in required_stations if sid not in by_station]
    reports = []
    value_sources: list[str] = []
    values: list[int] = []

    for sid in required_stations:
        obs = by_station.get(sid)
        if obs is None:
            continue
        report = {
            "station": sid,
            "kind": obs.get("kind"),
            "db": obs.get("db"),
            "source": obs.get("source", "station"),
            "record_id": obs.get("record_id"),
        }
        if obs.get("evidence_id"):
            report["evidence_id"] = obs["evidence_id"]
        reports.append(report)
        if obs.get("kind") == "value":
            value_sources.append(sid)
            values.append(int(obs["db"]))

    if missing:
        return {
            "second": second,
            "state": "pending",
            "value": None,
            "missing": missing,
            "reports": reports,
            "value_sources": value_sources,
            "winner": [],
            "ready": False,
        }

    if values:
        maximum = max(values)
        winners = [
            r["station"]
            for r in reports
            if r["kind"] == "value" and int(r["db"]) == maximum
        ]
        return {
            "second": second,
            "state": "value",
            "value": maximum,
            "missing": [],
            "reports": reports,
            "value_sources": value_sources,
            "winner": winners,
            "ready": True,
        }

    return {
        "second": second,
        "state": "empty",
        "value": None,
        "missing": [],
        "reports": reports,
        "value_sources": [],
        "winner": [],
        "ready": True,
    }


def build_minute_snapshot(
    minute: int,
    directives: Iterable[Mapping[str, Any]],
    records: Mapping[str, Mapping[str, Any]],
    *,
    waiting_evidence: Iterable[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    required = resolve_coverage(directives, minute)
    seconds = [evaluate_second(minute, s, required, records) for s in SECONDS]
    ready = required is not None and all(item["ready"] for item in seconds)
    return {
        "schema": SCHEMA_VERSION,
        "type": "interim",
        "minute": minute,
        "coverage_stations": required,
        "generated_at": utc_now_iso(),
        "ready": ready,
        "waiting_evidence": [
            {
                "evidence_id": case.get("evidence_id"),
                "station_id": case.get("station_id"),
                "status": case.get("status"),
                "deadline_at": case.get("deadline_at"),
            }
            for case in waiting_evidence
            if interval_contains(case["interval"], minute, 0) or interval_contains(case["interval"], minute, 59)
        ],
        "seconds": seconds,
    }


def build_final_announcement(
    minute: int,
    directives: Iterable[Mapping[str, Any]],
    records: Mapping[str, Mapping[str, Any]],
    *,
    sequence: int,
    announcement_id: str | None = None,
    published_at: str | None = None,
) -> dict[str, Any]:
    snapshot = build_minute_snapshot(minute, directives, records)
    if snapshot["coverage_stations"] is None:
        raise ProtocolError(f"no coverage contract resolves for minute {minute}")
    if not snapshot["ready"]:
        pending = [
            {"second": item["second"], "missing": item["missing"]}
            for item in snapshot["seconds"]
            if item["state"] == "pending"
        ]
        raise ProtocolError(f"minute {minute} is not fully determined: {pending[:5]}")

    published = published_at or utc_now_iso()
    conclusions = []
    for item in snapshot["seconds"]:
        conclusions.append(
            {
                "second": item["second"],
                "state": item["state"],
                "value": item["value"],
                "winner": item["winner"],
                "reports": deepcopy(item["reports"]),
            }
        )

    return {
        "schema": SCHEMA_VERSION,
        "type": "final",
        "announcement_id": announcement_id or f"final-{minute}-{published}",
        "sequence": sequence,
        "minute": minute,
        "published_at": published,
        "coverage_stations": snapshot["coverage_stations"],
        "seconds": conclusions,
    }


def final_second(announcement: Mapping[str, Any], second: int) -> Mapping[str, Any]:
    for item in announcement["seconds"]:
        if int(item["second"]) == second:
            return item
    raise KeyError(second)
