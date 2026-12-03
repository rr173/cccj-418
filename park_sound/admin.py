"""Command-line administrator for the park sound server.

Examples:

  python -m park_sound.admin health
  python -m park_sound.admin schedule --effective-minute 1 --stations B,C \
      --note "coverage rotates after minute 0"
  python -m park_sound.admin isolate --station A \
      --start-minute 0 --start-second 0 --end-minute 0 --end-second 59 \
      --wait-seconds 2 --pending-file /tmp/park/A/control-export.json
  python -m park_sound.admin announcements
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from .protocol import ApiError, get_json, post_json


DEFAULT_SERVER = "http://127.0.0.1:8765"


def print_json(value: Any) -> None:
    print(json.dumps(value, ensure_ascii=False, indent=2, sort_keys=True))


def stations_list(value: str) -> list[str]:
    return [item.strip() for item in value.split(",") if item.strip()]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="park-sound-admin", description="Manage park sound collection")
    parser.add_argument("--server", default=__import__("os").environ.get("PARK_SOUND_SERVER", DEFAULT_SERVER))
    parser.add_argument("--timeout", type=float, default=5.0)
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("health")

    p_sched = sub.add_parser("schedule", help="issue a coverage change effective at a future minute")
    p_sched.add_argument("--effective-minute", type=int, required=True)
    p_sched.add_argument("--stations", type=stations_list, required=True)
    p_sched.add_argument("--note", default="")
    p_sched.add_argument("--id", default=None)

    p_clock = sub.add_parser("clock", help="advance the server's logical minute clock")
    p_clock.add_argument("--minute", type=int, required=True)

    p_iso = sub.add_parser("isolate", help="register reliable isolation evidence")
    p_iso.add_argument("--station", required=True, choices=("A", "B", "C"))
    p_iso.add_argument("--start-minute", type=int, required=True)
    p_iso.add_argument("--start-second", type=int, default=0)
    p_iso.add_argument("--end-minute", type=int, required=True)
    p_iso.add_argument("--end-second", type=int, default=59)
    p_iso.add_argument("--wait-seconds", type=float, default=2.0)
    p_iso.add_argument("--reason", default="administrator registered isolation evidence")
    p_iso.add_argument("--evidence-id", default=None)
    p_iso.add_argument("--pending-file", help="station outbox export JSON with pending_records")
    p_iso.add_argument("--pending-complete", action="store_true", help="the export is the complete pending set")

    sub.add_parser("evidence")

    p_close = sub.add_parser("close-evidence", help="close reconciliation early and apply vacancies")
    p_close.add_argument("evidence_id")
    p_close.add_argument("--reason", default="administrator_close")

    p_minutes = sub.add_parser("minutes", help="show interim/final minute state")
    p_minutes.add_argument("--minute", type=int)

    p_ann = sub.add_parser("announcements", help="show published final announcements")
    p_ann.add_argument("--minute", type=int)

    sub.add_parser("interim", help="show append-only interim announcement snapshots")

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    server = args.server.rstrip("/")
    try:
        if args.command == "health":
            print_json(get_json(server, "/health", timeout=args.timeout))
        elif args.command == "schedule":
            payload = {
                "effective_minute": args.effective_minute,
                "stations": args.stations,
                "note": args.note,
            }
            if args.id:
                payload["id"] = args.id
            print_json(post_json(server, "/v1/admin/schedule", payload, timeout=args.timeout))
        elif args.command == "clock":
            print_json(post_json(server, "/v1/admin/clock", {"minute": args.minute}, timeout=args.timeout))
        elif args.command == "isolate":
            payload: dict[str, Any] = {
                "station_id": args.station,
                "interval": {
                    "start_minute": args.start_minute,
                    "start_second": args.start_second,
                    "end_minute": args.end_minute,
                    "end_second": args.end_second,
                },
                "wait_seconds": args.wait_seconds,
                "reason": args.reason,
            }
            if args.evidence_id:
                payload["evidence_id"] = args.evidence_id
            if args.pending_file:
                export = json.loads(Path(args.pending_file).read_text(encoding="utf-8"))
                payload["pending_records"] = export.get("pending_records", [])
                if args.pending_complete or export.get("pending_complete"):
                    payload["pending_complete"] = True
            elif args.pending_complete:
                payload["pending_complete"] = True
            print_json(post_json(server, "/v1/admin/isolation", payload, timeout=args.timeout))
        elif args.command == "evidence":
            print_json(get_json(server, "/v1/evidence", timeout=args.timeout))
        elif args.command == "close-evidence":
            print_json(
                post_json(
                    server,
                    f"/v1/admin/reconcile/{args.evidence_id}/close",
                    {"reason": args.reason},
                    timeout=args.timeout,
                )
            )
        elif args.command == "minutes":
            if args.minute is None:
                print_json(get_json(server, "/v1/minutes", timeout=args.timeout))
            else:
                print_json(get_json(server, f"/v1/minutes/{args.minute}", timeout=args.timeout))
        elif args.command == "announcements":
            if args.minute is None:
                print_json(get_json(server, "/v1/announcements", timeout=args.timeout))
            else:
                print_json(get_json(server, f"/v1/announcements/{args.minute}", timeout=args.timeout))
        elif args.command == "interim":
            print_json(get_json(server, "/v1/interim-announcements", timeout=args.timeout))
        return 0
    except ApiError as exc:
        print(f"admin error: {exc}", file=sys.stderr)
        if exc.body is not None:
            print(json.dumps(exc.body, ensure_ascii=False, indent=2), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
