"""Event trial (试音) allocations: offline console authorizations and exact usage.

This module is framework-free and deterministic.  It encodes the business
rules layered on top of an existing activity sound-use permit:

* an administrator sets a non-negative integer **total trial count** once for an
  existing permit (one event = one permit); the amount never changes afterwards;
* staff with a unique **request id** take some of those trials to one named
  **console**.  A grant is only issued while the service's current logical
  minute lies inside the permit's still binding interval, and its single valid
  minute is exactly that current minute; the authorization works only on that
  minute and only on that console;
* an issued authorization keeps reserving ``count`` trials until the server
  confirms its **return** -- even after it expires or the console stays offline;
* a console records every simulated trial durably under a console-unique
  **operation id**; replays return the original receipt and changed content under
  the same id is rejected;
* usage and return messages may be duplicated, delayed or reordered.  Confirmed
  usage only grows, and a return releases only the genuinely unused part exactly
  once.  Usage that happened before the return but was never reported is
  included in the return settlement.

The accounting identity maintained here for every allocation is::

    available = total - confirmed_used - held
    held      = sum over active authorizations of (count - used)
    confirmed_used = sum over all authorizations of used

so ``available >= 0`` holds for every well-formed message sequence.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any, Iterable, Mapping

from .model import ProtocolError

MAX_TRIAL_TOTAL = 10**9
ID_MAX_LEN = 128


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------


def validate_trial_id(value: Any, field: str) -> str:
    """Validate a unique console/request/authorization/operation identifier."""
    if isinstance(value, bool) or not isinstance(value, str):
        raise ProtocolError(f"{field} must be a non-empty string identifier")
    if not value or len(value) > ID_MAX_LEN:
        raise ProtocolError(f"{field} must be 1..{ID_MAX_LEN} characters long")
    if "/" in value or any(ord(ch) < 32 for ch in value):
        raise ProtocolError(f"{field} contains unsupported path/control characters")
    return value


def validate_total_trials(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError("total_trials must be a non-negative integer (not a float or bool)")
    if value < 0:
        raise ProtocolError("total_trials must be a non-negative integer")
    if value > MAX_TRIAL_TOTAL:
        raise ProtocolError(f"total_trials is outside the supported range (max {MAX_TRIAL_TOTAL})")
    return value


def validate_count(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError("count must be a positive integer (not a float or bool)")
    if value < 1:
        raise ProtocolError("count must be a positive integer")
    if value > MAX_TRIAL_TOTAL:
        raise ProtocolError(f"count is outside the supported range (max {MAX_TRIAL_TOTAL})")
    return value


def validate_used_units(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError("used_units must be a non-negative integer (not a float or bool)")
    if value < 0:
        raise ProtocolError("used_units must be a non-negative integer")
    if value > MAX_TRIAL_TOTAL:
        raise ProtocolError("used_units is outside the supported range")
    return value


def canonical_grant_content(
    *, request_id: str, permit_id: str, console_id: str, count: int
) -> dict[str, Any]:
    """Identity of a grant request.

    The valid minute is deliberately **not** part of the identity: a grant
    message redelivered later (possibly after that minute has passed) must
    replay the original authorization rather than issue a new one.
    """
    return {
        "request_id": request_id,
        "permit_id": permit_id,
        "console_id": console_id,
        "count": int(count),
    }


def content_digest(content: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(content, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
            "utf-8"
        )
    ).hexdigest()


def first_present(raw: Mapping[str, Any], keys: Iterable[str]) -> Any:
    for key in keys:
        if key in raw and raw[key] is not None:
            return raw[key]
    return None


# ---------------------------------------------------------------------------
# Pure accounting
# ---------------------------------------------------------------------------


def allocation_accounting(allocation: Mapping[str, Any]) -> dict[str, Any]:
    """Derive total / confirmed usage / held / still grantable for an allocation."""
    total = int(allocation["total_trials"])
    confirmed_used = 0
    held = 0
    for authorization in allocation.get("authorizations", {}).values():
        used = int(authorization.get("used", 0))
        confirmed_used += used
        if authorization.get("status") == "active" and not authorization.get("returned"):
            held += int(authorization["count"]) - used
    return {
        "total_trials": total,
        "confirmed_used": confirmed_used,
        "held": held,
        "available": total - confirmed_used - held,
    }


def authorization_is_expired(
    authorization: Mapping[str, Any], current_minute: int | None
) -> bool:
    """An authorization is usable only during its single valid minute."""
    if current_minute is None:
        return True
    return int(current_minute) != int(authorization["valid_minute"])


def authorization_view(
    allocation: Mapping[str, Any],
    authorization: Mapping[str, Any],
    current_minute: int | None,
) -> dict[str, Any]:
    used = int(authorization.get("used", 0))
    count = int(authorization["count"])
    returned = authorization.get("status") == "returned" or bool(
        authorization.get("returned")
    )
    return {
        "authorization_id": str(authorization["authorization_id"]),
        "request_id": str(authorization["request_id"]),
        "permit_id": str(authorization["permit_id"]),
        "console_id": str(authorization["console_id"]),
        "count": count,
        "valid_minute": int(authorization["valid_minute"]),
        "status": "returned" if returned else "active",
        "expired": authorization_is_expired(authorization, current_minute),
        "returned": returned,
        "used_confirmed": used,
        "remaining_units": 0 if returned else count - used,
        "created_at": authorization.get("created_at"),
        "reported_at": authorization.get("reported_at"),
        "returned_at": authorization.get("returned_at"),
        "first_return": authorization.get("first_return"),
    }


def allocation_view(
    allocation: Mapping[str, Any], current_minute: int | None
) -> dict[str, Any]:
    accounting = allocation_accounting(allocation)
    authorizations = [
        authorization_view(allocation, item, current_minute)
        for item in sorted(
            allocation.get("authorizations", {}).values(),
            key=lambda item: (int(item.get("created_at_epoch", 0)), str(item["authorization_id"])),
        )
    ]
    return {
        "permit_id": str(allocation["permit_id"]),
        **accounting,
        "created_at": allocation.get("created_at"),
        "authorizations": authorizations,
    }


def grant_view(
    allocation: Mapping[str, Any],
    authorization: Mapping[str, Any],
    current_minute: int | None,
) -> dict[str, Any]:
    """The grant receipt: authorization plus the allocation counters it moved."""
    view = authorization_view(allocation, authorization, current_minute)
    return {
        "schema": "park-sound/trial/1",
        "request_id": view["request_id"],
        "authorization_id": view["authorization_id"],
        "permit_id": view["permit_id"],
        "console_id": view["console_id"],
        "count": view["count"],
        "valid_minute": view["valid_minute"],
        "status": view["status"],
        "expired": view["expired"],
        "returned": view["returned"],
        "confirmed_used": view["used_confirmed"],
        "remaining_units": view["remaining_units"],
        "created_at": view["created_at"],
        "returned_at": view["returned_at"],
        "first_return": view["first_return"],
        "allocation": allocation_accounting(allocation),
    }
