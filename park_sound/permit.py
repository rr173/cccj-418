"""Activity sound-use permits: quota reservations, feasibility and booking.

This module is framework-free and deterministic.  It encodes the business
rules added to the park sound observation service:

* an administrator registers non-negative integer sponsor quotas under unique
  account numbers;
* a permit covers a half-open integer-minute interval ``[start, end)`` with an
  integer decibel threshold and a set of already-registered fundable accounts;
* every still-unsettled permit minute must be covered by a reservation of
  :data:`RESERVE_UNITS_PER_MINUTE` (= 60, one unit per possible second);
* approval is a global feasibility problem over **all** unsettled permit
  minutes of the new permit and every existing permit: settled deductions are
  fixed, while unsettled reservations may move between the accounts a permit
  is allowed to use;
* when a minute's final announcement becomes readable, each value second at or
  above the threshold books exactly one unit; charge seconds are handled in
  second order and each is assigned to the lexicographically first fundable
  account whose choice still leaves a feasible reservation for this minute's
  remaining charge seconds and every other pending permit minute.

The max-flow feasibility check is the single source of truth for "can the
reservations be satisfied simultaneously".  It is used both at approval time
and inside the deterministic settlement greedy choice.
"""

from __future__ import annotations

import hashlib
import json
from collections import deque
from typing import Any, Mapping, Sequence

from .model import ProtocolError, validate_db, validate_minute

RESERVE_UNITS_PER_MINUTE = 60
MAX_PERMIT_SPAN_MINUTES = 24 * 60 * 30  # 30 days, generous for an event permit
MAX_ACCOUNT_QUOTA = 10**12
ID_MAX_LEN = 128


# ---------------------------------------------------------------------------
# Validation and canonical identity
# ---------------------------------------------------------------------------


def validate_business_id(value: Any, field: str) -> str:
    """Validate a unique account/permit number used in lexicographic ordering."""
    if isinstance(value, bool) or not isinstance(value, str):
        raise ProtocolError(f"{field} must be a non-empty string identifier")
    if not value or len(value) > ID_MAX_LEN:
        raise ProtocolError(f"{field} must be 1..{ID_MAX_LEN} characters long")
    if "/" in value or any(ord(ch) < 32 for ch in value):
        raise ProtocolError(f"{field} contains unsupported path/control characters")
    return value


def validate_quota(value: Any) -> int:
    # bool is a subclass of int but is not a quota amount.
    if isinstance(value, bool) or not isinstance(value, int):
        raise ProtocolError("quota must be a non-negative integer (not a float or bool)")
    if value < 0:
        raise ProtocolError("quota must be a non-negative integer")
    if value > MAX_ACCOUNT_QUOTA:
        raise ProtocolError(f"quota is outside the supported range (max {MAX_ACCOUNT_QUOTA})")
    return value


def canonical_permit_content(
    *,
    permit_id: str,
    start_minute: int,
    end_minute: int,
    threshold_db: int,
    account_ids: Sequence[str],
) -> dict[str, Any]:
    return {
        "permit_id": permit_id,
        "start_minute": int(start_minute),
        "end_minute": int(end_minute),
        "threshold_db": int(threshold_db),
        # The account set is unordered on the wire; identity/content equality
        # and lexicographic booking both use the sorted canonical form.
        "account_ids": sorted(str(a) for a in account_ids),
    }


def content_digest(canonical: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(canonical, ensure_ascii=False, sort_keys=True).encode("utf-8")
    ).hexdigest()


def first_present(raw: Mapping[str, Any], keys: Sequence[str]) -> Any:
    """Return the first present, non-None value among ``keys`` (alias tolerance)."""
    for key in keys:
        if key in raw and raw[key] is not None:
            return raw[key]
    return None


def parse_permit_request(raw: Any) -> dict[str, Any]:
    """Validate a wire application and return its canonical stored form."""
    if not isinstance(raw, Mapping):
        raise ProtocolError("permit application must be a JSON object")

    permit_id = validate_business_id(
        first_present(
            raw, ("permit_id", "license_id", "permit_no", "permit_number", "id")
        ),
        "permit_id",
    )
    start_minute = validate_minute(
        first_present(raw, ("start_minute", "start", "begin_minute", "start_at_minute")),
        "start_minute",
    )
    end_minute = validate_minute(
        first_present(raw, ("end_minute", "end", "finish_minute", "end_at_minute")),
        "end_minute",
    )
    # Half-open interval [start, end): at least one whole minute.
    if end_minute <= start_minute:
        raise ProtocolError(
            "permit interval is half-open [start_minute, end_minute); "
            "end_minute must be strictly greater than start_minute"
        )
    if end_minute - start_minute > MAX_PERMIT_SPAN_MINUTES:
        raise ProtocolError(
            f"permit interval span must not exceed {MAX_PERMIT_SPAN_MINUTES} minutes"
        )

    threshold_db = validate_db(
        first_present(raw, ("threshold_db", "threshold", "db_threshold", "min_db"))
    )

    raw_accounts = first_present(raw, ("account_ids", "accounts", "sponsor_accounts", "account_numbers"))
    if not isinstance(raw_accounts, list) or not raw_accounts:
        raise ProtocolError(
            "account_ids must be a non-empty list of already-registered account numbers"
        )
    account_ids: list[str] = []
    for item in raw_accounts:
        account_id = validate_business_id(item, "account_id")
        if account_id not in account_ids:
            account_ids.append(account_id)
    account_ids.sort()

    canonical = canonical_permit_content(
        permit_id=permit_id,
        start_minute=start_minute,
        end_minute=end_minute,
        threshold_db=threshold_db,
        account_ids=account_ids,
    )
    return {**canonical, "content_sha256": content_digest(canonical)}


# ---------------------------------------------------------------------------
# Feasibility as bipartite b-matching (max flow)
# ---------------------------------------------------------------------------


class _Dinic:
    """Tiny integer-capacity Dinic implementation (graphs here are shallow)."""

    def __init__(self, size: int):
        self.graph: list[list[list[Any]]] = [[] for _ in range(size)]

    def add_edge(self, source: int, target: int, capacity: int) -> None:
        forward = [target, int(capacity), len(self.graph[target])]
        backward = [source, 0, len(self.graph[source])]
        self.graph[source].append(forward)
        self.graph[target].append(backward)

    def max_flow(self, source: int, sink: int) -> int:
        total_flow = 0
        inf = 10**30
        while True:
            level = [-1] * len(self.graph)
            level[source] = 0
            queue: deque[int] = deque([source])
            while queue:
                node = queue.popleft()
                for target, capacity, _rev in self.graph[node]:
                    if capacity > 0 and level[target] < 0:
                        level[target] = level[node] + 1
                        queue.append(target)
            if level[sink] < 0:
                return total_flow

            next_edge = [0] * len(self.graph)

            def dfs(node: int, pushed: int) -> int:
                if node == sink:
                    return pushed
                while next_edge[node] < len(self.graph[node]):
                    edge_index = next_edge[node]
                    edge = self.graph[node][edge_index]
                    target, capacity, rev = edge
                    if capacity > 0 and level[target] == level[node] + 1:
                        sent = dfs(target, min(pushed, capacity))
                        if sent:
                            edge[1] -= sent
                            self.graph[target][rev][1] += sent
                            return sent
                    next_edge[node] += 1
                return 0

            while True:
                sent = dfs(source, inf)
                if not sent:
                    break
                total_flow += sent


def reservation_feasible(
    demands: Sequence[tuple[int, Sequence[str]]],
    capacities: Mapping[str, int],
) -> bool:
    """Whether every demand can be allocated integer units to its accounts.

    ``demands`` is a list of ``(units, allowed_account_ids)`` items (one item
    per pending minute or an aggregated group of minutes sharing an account
    set).  ``capacities[account]`` is the still-available quota after fixed
    settled deductions and any assignments already committed in the current
    settlement.  The allocation exists iff a max flow saturates total demand.
    """
    normalized: list[tuple[int, list[str]]] = []
    total_demand = 0
    for units, accounts in demands:
        units = int(units)
        if units <= 0:
            continue
        allowed = sorted({str(a) for a in accounts})
        if not allowed:
            return False
        normalized.append((units, allowed))
        total_demand += units
    if total_demand == 0:
        return True

    involved = sorted({account for _units, accounts in normalized for account in accounts})
    for account in involved:
        if int(capacities.get(account, 0)) < 0:
            return False

    account_index = {account: i for i, account in enumerate(involved)}
    demand_count = len(normalized)
    source = 0
    demand_base = 1
    account_base = demand_base + demand_count
    sink = account_base + len(involved)
    dinic = _Dinic(sink + 1)

    for i, (units, allowed) in enumerate(normalized):
        demand_node = demand_base + i
        dinic.add_edge(source, demand_node, units)
        for account in allowed:
            # The demand node never needs to send more than its own units.
            dinic.add_edge(demand_node, account_base + account_index[account], units)

    for account in involved:
        capacity = max(0, int(capacities.get(account, 0)))
        if capacity > 0:
            dinic.add_edge(account_base + account_index[account], sink, capacity)

    return dinic.max_flow(source, sink) == total_demand


# ---------------------------------------------------------------------------
# Deterministic per-minute booking
# ---------------------------------------------------------------------------


def select_account_for_charge(
    *,
    candidate: str,
    committed: Mapping[str, int],
    quotas: Mapping[str, int],
    remaining_current: int,
    current_accounts: Sequence[str],
    other_demands: Sequence[tuple[int, Sequence[str]]],
) -> bool:
    """Trial one lex-ordered candidate and test the global completion."""
    if int(committed.get(candidate, 0)) + 1 > int(quotas.get(candidate, 0)):
        return False
    trial = dict(committed)
    trial[candidate] = int(trial.get(candidate, 0)) + 1

    demands: list[tuple[int, Sequence[str]]] = []
    if remaining_current > 0:
        demands.append((remaining_current, list(current_accounts)))
    demands.extend((int(units), list(accounts)) for units, accounts in other_demands)

    capacities = {
        account: int(quota) - int(trial.get(account, 0))
        for account, quota in quotas.items()
    }
    return reservation_feasible(demands, capacities)


def assign_minute_charges(
    *,
    charge_seconds: Sequence[Mapping[str, Any]],
    account_ids: Sequence[str],
    quotas: Mapping[str, int],
    deducted: Mapping[str, int],
    other_demands: Sequence[tuple[int, Sequence[str]]],
) -> list[dict[str, Any]]:
    """Assign every chargeable second of one settling minute to an account.

    ``charge_seconds`` is ordered by second; each item has ``second`` and
    ``db``.  For each charge the lexicographically first permit account that
    preserves global feasibility is chosen.  Returns assignment rows
    ``{"second", "db", "account_id"}`` in second order.
    """
    accounts = sorted({str(a) for a in account_ids})
    if not accounts:
        raise ProtocolError("permit has no fundable accounts", 409)

    ordered = sorted(
        (
            {"second": int(item["second"]), "db": int(item["db"])}
            for item in charge_seconds
        ),
        key=lambda row: row["second"],
    )

    # Committed deductions for the accounts this settlement touches; start from
    # the persisted settled totals of every account (shared accounts matter).
    committed: dict[str, int] = {
        str(account): int(deducted.get(account, 0)) for account in quotas
    }
    assignments: list[dict[str, Any]] = []

    for position, charge in enumerate(ordered):
        remaining_current = len(ordered) - position - 1
        chosen: str | None = None
        for candidate in accounts:
            if select_account_for_charge(
                candidate=candidate,
                committed=committed,
                quotas=quotas,
                remaining_current=remaining_current,
                current_accounts=accounts,
                other_demands=other_demands,
            ):
                chosen = candidate
                committed[candidate] = int(committed.get(candidate, 0)) + 1
                break
        if chosen is None:
            # This must be unreachable when approval and every earlier
            # settlement preserved the global feasibility invariant.
            raise ProtocolError(
                "no fundable account can preserve the reservation feasibility "
                f"for minute charge second {charge['second']}",
                409,
                code="RESERVATION_INVARIANT",
            )
        assignments.append(
            {"second": charge["second"], "db": charge["db"], "account_id": chosen}
        )

    return assignments


def chargeable_seconds(
    announcement: Mapping[str, Any], threshold_db: int
) -> list[dict[str, Any]]:
    """Extract the charged seconds from a final minute announcement.

    A second charges exactly one unit when its finalized conclusion is
    ``value`` and its aggregated maximum decibel reaches the threshold.
    Explicit/evidence vacancies and below-threshold values do not charge.
    """
    threshold = int(threshold_db)
    rows: list[dict[str, Any]] = []
    for item in announcement.get("seconds", []):
        if item.get("state") == "value" and int(item["value"]) >= threshold:
            rows.append({"second": int(item["second"]), "db": int(item["value"])})
    rows.sort(key=lambda row: row["second"])
    return rows


def permit_live_end(permit: Mapping[str, Any]) -> int:
    """Last exclusive minute of the permit's currently binding interval.

    Cancellation releases everything from its computed effective minute
    onward, so the binding interval becomes ``[start, cancel_effective)``.
    """
    end = int(permit["end_minute"])
    cancel = permit.get("cancel")
    if isinstance(cancel, Mapping) and cancel.get("effective_minute") is not None:
        return min(end, int(cancel["effective_minute"]))
    return end


def pending_minute_count(permit: Mapping[str, Any]) -> int:
    return sum(
        1
        for entry in permit.get("minutes", {}).values()
        if isinstance(entry, Mapping) and entry.get("state") == "pending"
    )
