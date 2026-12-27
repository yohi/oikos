from __future__ import annotations

from decimal import Decimal

from .domain import Decision, Group, Portfolio, Snapshot


def decide(
    group: Group,
    history: tuple[Snapshot, ...],
    portfolio: Portfolio,
    candidate_id: str | None = None,
) -> Decision:
    snapshot = history[-1]
    if group is Group.CASH:
        return Decision(group, snapshot.id, "HOLD", "CASH_ONLY", None)
    if group is Group.AI_SELECT:
        return Decision(group, snapshot.id, "HOLD", "NO_PROPOSAL", None)
    if group is Group.HOLD:
        if portfolio.inventory > 0:
            return Decision(group, snapshot.id, "HOLD", "INITIAL_POSITION_HELD", None)
        return Decision(group, snapshot.id, "TARGET", "HOLD_INITIAL_BUY", Decimal("1"))
    closes = tuple(item.close for item in history if item.closed and item.close is not None)
    if len(closes) < 3:
        return Decision(group, snapshot.id, "HOLD", "INSUFFICIENT_CLOSED_BARS", None)
    average = sum(closes[-3:], Decimal(0)) / Decimal(3)
    target = Decimal("0.5") if closes[-1] > average else Decimal("0")
    return Decision(group, snapshot.id, "TARGET", "FIXED_V1_ABOVE_MEAN" if target else "FIXED_V1_NOT_ABOVE_MEAN", target)
