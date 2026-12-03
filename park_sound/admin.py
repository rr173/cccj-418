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

    # ------------------------------------------------------- event sound permits
    p_acc = sub.add_parser("account-register", help="register a sponsor account with a non-negative quota")
    p_acc.add_argument("--account-id", required=True)
    p_acc.add_argument("--quota", type=int, required=True, help="non-negative integer quota units")

    p_accounts = sub.add_parser("accounts", help="list sponsor accounts or show one account's actual deductions")
    p_accounts.add_argument("--account-id", default=None)

    p_apply = sub.add_parser("permit-apply", help="apply for an activity sound-use permit")
    p_apply.add_argument("--permit-id", required=True)
    p_apply.add_argument("--start-minute", type=int, required=True, help="half-open interval start (exclusive-boundary minute)")
    p_apply.add_argument("--end-minute", type=int, required=True, help="half-open interval end (exclusive)")
    p_apply.add_argument("--threshold-db", type=int, required=True, help="integer dB threshold; value seconds at/above charge")
    p_apply.add_argument("--accounts", type=stations_list, required=True, help="comma-separated registered account numbers")

    p_permits = sub.add_parser("permits", help="list permits or show one permit with pending/settled minutes")
    p_permits.add_argument("--permit-id", default=None)

    p_cancel = sub.add_parser("permit-cancel", help="cancel a permit; cutoff is max(logical minute, last announced)+1")
    p_cancel.add_argument("permit_id")
    p_cancel.add_argument("--reason", default="administrator cancel")

    # -------------------------------------------------------------- event trials
    p_trial_alloc = sub.add_parser(
        "trial-allocate", help="set the event's non-negative integer trial total (once per permit)"
    )
    p_trial_alloc.add_argument("--permit-id", required=True)
    p_trial_alloc.add_argument("--total", type=int, required=True, help="non-negative integer total trial count")

    p_trial_alloc_view = sub.add_parser(
        "trial-allocation", help="show one permit's trial counters and authorizations"
    )
    p_trial_alloc_view.add_argument("--permit-id", required=True)

    sub.add_parser("trial-allocations", help="list every permit's trial allocation")

    p_trial_grant = sub.add_parser(
        "trial-grant", help="grant some trials to a console at the current logical minute"
    )
    p_trial_grant.add_argument("--request-id", required=True)
    p_trial_grant.add_argument("--permit-id", required=True)
    p_trial_grant.add_argument("--console", required=True, dest="console_id")
    p_trial_grant.add_argument("--count", type=int, required=True)

    p_trial_grants = sub.add_parser("trial-grants", help="list trial grants")
    p_trial_grants.add_argument("--permit-id", default=None)

    p_trial_show = sub.add_parser("trial-grant-show", help="show one trial grant by request id")
    p_trial_show.add_argument("--request-id", required=True)

    p_trial_report = sub.add_parser("trial-report", help="report a console's used trials to the server")
    p_trial_report.add_argument("--request-id", required=True)
    p_trial_report.add_argument("--console", required=True, dest="console_id")
    p_trial_report.add_argument("--used", type=int, required=True)

    p_trial_return = sub.add_parser("trial-return", help="confirm a trial grant's return on the server")
    p_trial_return.add_argument("--request-id", required=True)
    p_trial_return.add_argument("--console", default=None, dest="console_id")
    p_trial_return.add_argument("--used", type=int, default=None)

    # ------------------------------------------------------------- patrol work
    p_cal = sub.add_parser("calibration-register", help="register a patrol calibration sheet over announced minutes")
    p_cal.add_argument("--calibration-id", required=True)
    p_cal.add_argument("--station", required=True, choices=("A", "B", "C"))
    p_cal.add_argument("--start-minute", type=int, required=True)
    p_cal.add_argument("--end-minute", type=int, required=True)
    p_cal.add_argument("--correction-db", type=int, required=True)

    p_withdraw = sub.add_parser("calibration-withdraw", help="withdraw a calibration sheet (repeat returns the first result)")
    p_withdraw.add_argument("calibration_id")
    p_withdraw.add_argument("--reason", default="calibrator withdrawal")

    sub.add_parser("calibrations", help="list patrol calibration sheets")

    p_cal_get = sub.add_parser("calibration", help="show one calibration sheet")
    p_cal_get.add_argument("calibration_id")

    p_alerts = sub.add_parser("alerts", help="query calibrated alert fragments over a half-open second interval")
    p_alerts.add_argument("--start-minute", type=int, required=True)
    p_alerts.add_argument("--start-second", type=int, default=0)
    p_alerts.add_argument("--end-minute", type=int, required=True)
    p_alerts.add_argument("--end-second", type=int, default=0)

    p_claim = sub.add_parser("claim", help="claim a continuous alerting pending interval for inspection")
    p_claim.add_argument("--claim-id", required=True)
    p_claim.add_argument("--start-minute", type=int, required=True)
    p_claim.add_argument("--start-second", type=int, default=0)
    p_claim.add_argument("--end-minute", type=int, required=True)
    p_claim.add_argument("--end-second", type=int, default=0)

    p_return = sub.add_parser("claim-return", help="return a claim; counted/not-counted segments are frozen on first return")
    p_return.add_argument("claim_id")
    p_return.add_argument("--inspector", default="patrol")

    sub.add_parser("claims", help="list patrol claims")

    p_claim_get = sub.add_parser("claim-show", help="show one claim with its original content and first return")
    p_claim_get.add_argument("claim_id")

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
        elif args.command == "account-register":
            payload = {"account_id": args.account_id, "quota": args.quota}
            print_json(
                post_json(server, "/v1/admin/accounts", payload, timeout=args.timeout)
            )
        elif args.command == "accounts":
            if args.account_id is None:
                print_json(get_json(server, "/v1/accounts", timeout=args.timeout))
            else:
                print_json(
                    get_json(
                        server,
                        f"/v1/accounts/{args.account_id}",
                        timeout=args.timeout,
                    )
                )
        elif args.command == "permit-apply":
            payload = {
                "permit_id": args.permit_id,
                "start_minute": args.start_minute,
                "end_minute": args.end_minute,
                "threshold_db": args.threshold_db,
                "account_ids": args.accounts,
            }
            print_json(
                post_json(server, "/v1/admin/permits", payload, timeout=args.timeout)
            )
        elif args.command == "permits":
            if args.permit_id is None:
                print_json(get_json(server, "/v1/permits", timeout=args.timeout))
            else:
                print_json(
                    get_json(
                        server,
                        f"/v1/permits/{args.permit_id}",
                        timeout=args.timeout,
                    )
                )
        elif args.command == "permit-cancel":
            print_json(
                post_json(
                    server,
                    f"/v1/admin/permits/{args.permit_id}/cancel",
                    {"reason": args.reason},
                    timeout=args.timeout,
                )
            )
        elif args.command == "trial-allocate":
            print_json(
                post_json(
                    server,
                    "/v1/admin/trials/allocations",
                    {"permit_id": args.permit_id, "total_trials": args.total},
                    timeout=args.timeout,
                )
            )
        elif args.command == "trial-allocation":
            print_json(
                get_json(
                    server,
                    f"/v1/trials/allocations/{args.permit_id}",
                    timeout=args.timeout,
                )
            )
        elif args.command == "trial-allocations":
            print_json(get_json(server, "/v1/trials/allocations", timeout=args.timeout))
        elif args.command == "trial-grant":
            print_json(
                post_json(
                    server,
                    "/v1/trials/grants",
                    {
                        "request_id": args.request_id,
                        "permit_id": args.permit_id,
                        "console_id": args.console_id,
                        "count": args.count,
                    },
                    timeout=args.timeout,
                )
            )
        elif args.command == "trial-grants":
            print_json(
                get_json(
                    server,
                    "/v1/trials/grants",
                    timeout=args.timeout,
                    query={"permit_id": args.permit_id},
                )
            )
        elif args.command == "trial-grant-show":
            print_json(
                get_json(server, f"/v1/trials/grants/{args.request_id}", timeout=args.timeout)
            )
        elif args.command == "trial-report":
            print_json(
                post_json(
                    server,
                    "/v1/trials/reports",
                    {
                        "request_id": args.request_id,
                        "console_id": args.console_id,
                        "used_units": args.used,
                    },
                    timeout=args.timeout,
                )
            )
        elif args.command == "trial-return":
            payload: dict[str, Any] = {"request_id": args.request_id}
            if args.console_id is not None:
                payload["console_id"] = args.console_id
            if args.used is not None:
                payload["used_units"] = args.used
            print_json(post_json(server, "/v1/trials/returns", payload, timeout=args.timeout))
        elif args.command == "calibration-register":
            print_json(
                post_json(
                    server,
                    "/v1/patrol/calibrations",
                    {
                        "calibration_id": args.calibration_id,
                        "station": args.station,
                        "start_minute": args.start_minute,
                        "end_minute": args.end_minute,
                        "correction_db": args.correction_db,
                    },
                    timeout=args.timeout,
                )
            )
        elif args.command == "calibration-withdraw":
            print_json(
                post_json(
                    server,
                    f"/v1/patrol/calibrations/{args.calibration_id}/withdraw",
                    {"reason": args.reason},
                    timeout=args.timeout,
                )
            )
        elif args.command == "calibrations":
            print_json(get_json(server, "/v1/patrol/calibrations", timeout=args.timeout))
        elif args.command == "calibration":
            print_json(
                get_json(
                    server,
                    f"/v1/patrol/calibrations/{args.calibration_id}",
                    timeout=args.timeout,
                )
            )
        elif args.command == "alerts":
            print_json(
                post_json(
                    server,
                    "/v1/patrol/alerts",
                    {
                        "interval": {
                            "start_minute": args.start_minute,
                            "start_second": args.start_second,
                            "end_minute": args.end_minute,
                            "end_second": args.end_second,
                        }
                    },
                    timeout=args.timeout,
                )
            )
        elif args.command == "claim":
            print_json(
                post_json(
                    server,
                    "/v1/patrol/claims",
                    {
                        "claim_id": args.claim_id,
                        "interval": {
                            "start_minute": args.start_minute,
                            "start_second": args.start_second,
                            "end_minute": args.end_minute,
                            "end_second": args.end_second,
                        },
                    },
                    timeout=args.timeout,
                )
            )
        elif args.command == "claim-return":
            print_json(
                post_json(
                    server,
                    f"/v1/patrol/claims/{args.claim_id}/return",
                    {"inspector": args.inspector},
                    timeout=args.timeout,
                )
            )
        elif args.command == "claims":
            print_json(get_json(server, "/v1/patrol/claims", timeout=args.timeout))
        elif args.command == "claim-show":
            print_json(
                get_json(
                    server,
                    f"/v1/patrol/claims/{args.claim_id}",
                    timeout=args.timeout,
                )
            )
        return 0
    except ApiError as exc:
        print(f"admin error: {exc}", file=sys.stderr)
        if exc.body is not None:
            print(json.dumps(exc.body, ensure_ascii=False, indent=2), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
