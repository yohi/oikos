from __future__ import annotations

import hashlib
import json
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Any, Mapping

from .broker import modeled_price
from .data import canonical_json
from .domain import Fill, Group, Portfolio, Side
from .ledger import Ledger


def _ceil(value: Decimal) -> Decimal:
    return value.quantize(Decimal("1"), rounding=ROUND_CEILING)


def _floor(value: Decimal) -> Decimal:
    return value.quantize(Decimal("1"), rounding=ROUND_FLOOR)


def _exit_value(qty: Decimal, mark_price: Decimal, taker_rate: Decimal) -> Decimal:
    gross = _floor(qty * mark_price)
    fee = (qty * mark_price * taker_rate).quantize(
        Decimal("1"), rounding=ROUND_FLOOR if taker_rate < 0 else ROUND_CEILING
    )
    return gross - fee


def _decimal(value: str | None, default: Decimal = Decimal(0)) -> Decimal:
    return default if value is None else Decimal(value)


def _not_run_report(
    portfolio: Portfolio,
    rules: dict[str, Any],
    policy: dict[str, Any],
    reasons: tuple[str, ...],
) -> dict[str, Any]:
    return {
        "initial_virtual_cash_jpy": Decimal("10000"),
        "cash_jpy": portfolio.cash,
        "inventory_qty": Decimal("0"),
        "nav_jpy": None,
        "trading_pnl_jpy": None,
        "realized_pnl_jpy": None,
        "unrealized_pnl_jpy": None,
        "economic_pnl_jpy": None,
        "economic_pnl_unavailable": {"reason": "AI_SELECT has no recorded proposal; group was not run"},
        "max_drawdown_pct": None,
        "turnover_jpy": None,
        "fill_count": 0,
        "fees_jpy": None,
        "reserved_cash_jpy": portfolio.reserved_cash,
        "reserved_inventory_qty": portfolio.reserved_qty,
        "execution_status": "NOT_RUN",
        "feasibility": "NOT_EVALUATED",
        "no_trade_reasons": ("NO_PROPOSAL",),
        "decision_reasons": reasons,
        "subscription_funding_jpy": Decimal("0"),
        "cost_assumptions": {
            "fee_rate": Decimal(rules["taker_rate"]),
            "slippage_bps": Decimal(policy["max_slippage_bps"]),
            "liquidity": "per-group synthetic quote/candle capacity",
        },
    }


def _exit_mark(
    ledger: Ledger,
    run_id: str,
    group: Group,
    rules: dict[str, Any],
    policy: dict[str, Any],
    portfolio: Portfolio,
) -> tuple[Decimal | None, Decimal | None]:
    if portfolio.inventory == 0:
        return None, Decimal(0)
    snapshot = ledger.latest_snapshot(run_id, group)
    if snapshot is None:
        return None, None
    mark = modeled_price(
        snapshot,
        Side.SELL,
        candle_spread_bps=Decimal(policy["candle_spread_bps"]),
        slippage_bps=Decimal(policy["max_slippage_bps"]),
        price_step=Decimal(rules["price_step"]),
    )
    if mark is None:
        return None, None
    return mark, _exit_value(portfolio.inventory, mark, Decimal(rules["taker_rate"]))


def _fill_accounting(ledger: Ledger, fills: tuple[Fill, ...]) -> tuple[Decimal, Decimal, Decimal]:
    average_basis = Decimal(0)
    basis_qty = Decimal(0)
    realized = Decimal(0)
    turnover = Decimal(0)
    fees = Decimal(0)
    for fill in fills:
        fees += fill.fee_jpy
        turnover += fill.qty * fill.price
        notional = fill.qty * fill.price
        if ledger.get_intent(fill.intent_id).side is Side.BUY:
            cost = _ceil(notional) + fill.fee_jpy
            total_basis = average_basis * basis_qty + cost
            basis_qty += fill.qty
            average_basis = total_basis / basis_qty if basis_qty else Decimal(0)
        else:
            proceeds = _floor(notional) - fill.fee_jpy
            sold_basis = average_basis * fill.qty
            realized += proceeds - sold_basis
            basis_qty -= fill.qty
            if basis_qty < 0:
                basis_qty = Decimal(0)
                average_basis = Decimal(0)
    return realized, turnover, fees


def _economic_pnl(
    group: Group, trading_pnl: Decimal | None, costs: Mapping[str, Decimal | None]
) -> tuple[Decimal | None, dict[str, str] | None]:
    incremental_cost = costs.get(f"{group.value}.incremental_cost_jpy", costs.get("incremental_cost_jpy"))
    if incremental_cost is None:
        return None, {"reason": "incremental operating cost was not supplied"}
    if trading_pnl is None:
        return None, {"reason": "NAV cannot be computed without a conservative exit price"}
    return trading_pnl - incremental_cost, None


def _drawdown(
    equity: tuple[dict[str, str], ...],
    nav: Decimal | None,
    rules: dict[str, Any],
) -> Decimal:
    nav_points: list[Decimal] = []
    for point in equity:
        point_cash = Decimal(point["cash"])
        point_qty = Decimal(point["inventory"])
        point_mark = Decimal(point["mark_price"])
        nav_points.append(point_cash + _exit_value(point_qty, point_mark, Decimal(rules["taker_rate"])))
    if nav is not None and (not nav_points or nav_points[-1] != nav):
        nav_points.append(nav)
    peak = None
    max_drawdown = Decimal(0)
    for value in nav_points:
        peak = value if peak is None else max(peak, value)
        if peak and peak > 0:
            max_drawdown = max(max_drawdown, (peak - value) / peak * Decimal("100"))
    return max_drawdown


def _execution_status(status: str, fills: tuple[Fill, ...]) -> str:
    if status in {"HALTED_DATA", "HALTED_RECONCILIATION"}:
        return "HALTED"
    return "NO_TRADE" if not fills else "EXECUTED"


def _not_evaluated_report(portfolio: Portfolio) -> dict[str, Any]:
    """No closed candle closes exist, so no zero result is reported for FIXED."""
    unavailable = dict.fromkeys((
        "inventory_qty", "nav_jpy", "trading_pnl_jpy", "realized_pnl_jpy",
        "unrealized_pnl_jpy", "economic_pnl_jpy", "max_drawdown_pct",
        "turnover_jpy", "fees_jpy",
    ))
    reason = ("NO_VERIFIED_CLOSED_CANDLES",)
    return {
        **unavailable,
        "initial_virtual_cash_jpy": Decimal("10000"),
        "cash_jpy": portfolio.cash,
        "economic_pnl_unavailable": {"reason": "FIXED_V1 could not be evaluated"},
        "fill_count": 0,
        "order_count": 0,
        "reserved_cash_jpy": portfolio.reserved_cash,
        "reserved_inventory_qty": portfolio.reserved_qty,
        "execution_status": "NOT_EVALUATED",
        "feasibility": "NOT_EVALUATED",
        "no_trade_reasons": reason,
        "decision_reasons": reason,
        "subscription_funding_jpy": Decimal("0"),
        "cost_assumptions": None,
    }


def _order_count(ledger: Ledger, run_id: str, group: Group) -> int:
    return ledger.connection.execute(
        "SELECT COUNT(*) AS n FROM order_intent WHERE run_id=? AND group_id=?",
        (run_id, group.value),
    ).fetchone()["n"]


def _group_report(
    ledger: Ledger,
    run_id: str,
    group: Group,
    config: dict[str, Any],
    costs: Mapping[str, Decimal | None],
) -> dict[str, Any]:
    portfolio = ledger.portfolio(run_id, group)
    rules = config["rules"]
    policy = config["policy"]
    fills = ledger.fills(run_id, group)
    decisions = ledger.decisions(run_id, group)
    equity = ledger.equity_points(run_id, group)
    status = ledger.state(run_id).value
    reasons = tuple(sorted({item["reason"] for item in decisions if item["reason"]}))
    ai_unrun = group is Group.AI_SELECT and not fills
    public = rules["source_id"].startswith("bitbank-")
    if ai_unrun:
        not_run = _not_run_report(portfolio, rules, policy, reasons)
        if public:
            not_run["cost_assumptions"]["liquidity"] = "not evaluated"
        return {**not_run, "order_count": 0}
    if group is Group.FIXED and public and not fills and sum(
        item.closed and item.close is not None
        for item in ledger.snapshots(run_id, group)
    ) < 3:
        return _not_evaluated_report(portfolio)
    _, exit_value = _exit_mark(ledger, run_id, group, rules, policy, portfolio)
    nav = None if exit_value is None else portfolio.cash + exit_value
    trading_pnl = None if nav is None else nav - Decimal("10000")
    realized, turnover, fees = _fill_accounting(ledger, fills)
    # Derive the residual from NAV so displayed realized + unrealized exactly reconciles.
    # Weighted-average allocation can repeat in Decimal when fills have differing quantities.
    unrealized = None if trading_pnl is None else trading_pnl - realized
    economic, economic_unavailable = _economic_pnl(group, trading_pnl, costs)
    max_drawdown = _drawdown(equity, nav, rules)
    infeasible = any(reason.startswith("INFEASIBLE") for reason in reasons)
    execution_status = _execution_status(status, fills)
    return {
        "initial_virtual_cash_jpy": Decimal("10000"),
        "cash_jpy": portfolio.cash,
        "inventory_qty": portfolio.inventory,
        "nav_jpy": nav,
        "trading_pnl_jpy": trading_pnl,
        "realized_pnl_jpy": realized,
        "unrealized_pnl_jpy": unrealized,
        "economic_pnl_jpy": economic,
        "economic_pnl_unavailable": economic_unavailable,
        "max_drawdown_pct": max_drawdown,
        "turnover_jpy": turnover,
        "fill_count": len(fills),
        "order_count": _order_count(ledger, run_id, group),
        "fees_jpy": fees,
        "reserved_cash_jpy": portfolio.reserved_cash,
        "reserved_inventory_qty": portfolio.reserved_qty,
        "execution_status": execution_status,
        "feasibility": "INFEASIBLE" if infeasible else "FEASIBLE",
        "no_trade_reasons": reasons if not fills else (),
        "decision_reasons": reasons,
        "subscription_funding_jpy": Decimal("0"),
        "cost_assumptions": {
            "fee_rate": Decimal(rules["taker_rate"]),
            "slippage_bps": Decimal(policy["max_slippage_bps"]),
            "candle_spread_bps": Decimal(policy["candle_spread_bps"]),
            "liquidity": (
                "per-group top-of-book quantity of each observation"
                if public else "per-group synthetic quote/candle capacity"
            ),
            "rounding": "buy notional and positive fees round up to JPY 1; sells round down",
        },
    }


_SYNTHETIC_LIMITATIONS = (
    "Synthetic fixture and instrument rules only; not sourced from a live exchange.",
    "Candle spread/liquidity and quote slippage are deterministic approximations.",
    "Historical synthetic outcomes do not establish real-market profitability.",
    "AI_SELECT has no proposal and is NOT_RUN.",
)
_PUBLIC_LIMITATIONS = (
    "Virtual fills only: queue position, book changes between observations and real "
    "executability are not reproduced; about one observation per minute.",
    "Minimum notional and exchange rounding are unpublished; Oikos rounds against "
    "the virtual portfolio.",
    "Candle timestamp semantics are unverified, so FIXED_V1 has no closed candles.",
    "A short sample establishes neither profitability nor statistical significance.",
    "AI_SELECT has no proposal and is NOT_RUN.",
)


def _data_quality(provenance: Any, lineage: dict[str, Any]) -> dict[str, Any]:
    digest = hashlib.sha256(canonical_json(lineage).encode("utf-8")).hexdigest()
    identity = (provenance or {}).get("source_identity", "")
    if not identity.endswith(f";lineage:{digest}"):
        raise ValueError("lineage does not belong to this run's dataset")
    excluded = lineage["excluded"]
    codes = [item["code"] for item in excluded]
    return {
        "session_status": lineage["session_status"],
        "session_gaps": lineage["session_gaps"],
        "rules_applicability": lineage["rules_applicability"],
        "assumed_rule_fields": lineage["assumed_rule_fields"],
        "unresolved_rule_fields": lineage["unresolved_rule_fields"],
        "accepted_count": len(lineage["accepted"]),
        "excluded_count": len(excluded),
        "excluded_by_reason": {code: codes.count(code) for code in sorted(set(codes))},
        "market_state_rejections": sum(code.startswith("MARKET_STATE") for code in codes),
        "rejected_runs": lineage["rejected_runs"],
    }


def build(
    ledger: Ledger,
    run_id: str,
    costs: Mapping[str, Decimal | None],
    *,
    lineage: dict[str, Any] | None = None,
) -> dict[str, Any]:
    with ledger.read_snapshot() as snapshot:
        report = _build_snapshot(snapshot, run_id, costs)
    if lineage is not None:
        report["data_quality"] = _data_quality(report["dataset_provenance"], lineage)
    return report


def _build_snapshot(
    ledger: Ledger, run_id: str, costs: Mapping[str, Decimal | None]
) -> dict[str, Any]:
    identity = ledger.identity(run_id)
    config = json.loads(identity["config_json"])
    groups = {group.value: _group_report(ledger, run_id, group, config, costs) for group in Group}
    comparisons = {
        "FIXED_minus_CASH_trading_pnl_jpy": (
            None if groups["FIXED"]["trading_pnl_jpy"] is None else
            groups["FIXED"]["trading_pnl_jpy"] - groups["CASH"]["trading_pnl_jpy"]
        ),
        "FIXED_minus_HOLD_trading_pnl_jpy": (
            None if groups["FIXED"]["trading_pnl_jpy"] is None else
            groups["FIXED"]["trading_pnl_jpy"] - groups["HOLD"]["trading_pnl_jpy"]
        ),
        "HOLD_minus_CASH_trading_pnl_jpy": (
            None if groups["HOLD"]["trading_pnl_jpy"] is None else
            groups["HOLD"]["trading_pnl_jpy"] - groups["CASH"]["trading_pnl_jpy"]
        ),
        "AI_SELECT_minus_CASH_trading_pnl_jpy": None,
        "AI_SELECT_minus_FIXED_trading_pnl_jpy": None,
        "AI_SELECT_minus_HOLD_trading_pnl_jpy": None,
        "AI_SELECT_status": "NOT_RUN",
        "AI_SELECT_comparison_unavailable": "No recorded proposal; AI_SELECT was not evaluated.",
    }
    public = config["rules"]["source_id"].startswith("bitbank-")
    mode = identity["mode"]
    evaluation_mode = (
        "SYNTHETIC" if not public
        else "LIVE_PUBLIC_PAPER" if mode == "PAPER" else "RECORDED_PUBLIC_DATA"
    )
    observed = ledger.snapshots(run_id, Group.CASH)
    rule_status: dict[str, Any] = {}
    applicability: dict[str, str] = {}
    if public:
        # Imported here because the synthetic sandbox probe ships report.py
        # without the public rule record.
        from .public_rules import confirmed_at, rule_field_status, source_id

        current_rules = config["rules"]["source_id"] == source_id()
        # None: the run used a rule record other than the current one.
        rule_status["field_status"] = rule_field_status() if current_rules else None
        # Derived from stored observation times so that omitting the lineage
        # file cannot present conditional results as unconditional.
        applicability["rules_applicability"] = (
            "UNDETERMINED" if not current_rules or not observed
            else "CONDITIONAL_SIMULATION"
            if min(item.available_at for item in observed) < confirmed_at()
            else "CONFIRMED_BEFORE_OBSERVATION"
        )
    return {
        "schema_version": 1,
        "evaluation_mode": evaluation_mode,
        **applicability,
        "evaluation_window": None if not observed else {
            "first_available_at": observed[0].available_at.isoformat(),
            "last_available_at": observed[-1].available_at.isoformat(),
            "observations": len(observed),
        },
        "run_id": run_id,
        "mode": identity["mode"],
        "dataset_id": config["dataset_id"],
        "dataset_digest": identity["dataset_digest"],
        "dataset_provenance": identity["dataset_provenance"],
        "config_digest": identity["config_digest"],
        "policy_id": config["policy"]["id"],
        "instrument_rules": {
            "pair": config["rules"]["pair"],
            "source_id": config["rules"]["source_id"],
            "effective_at": config["rules"]["effective_at"],
            "synthetic": config["rules"]["source_id"].startswith("synthetic-"),
            **rule_status,
        },
        "catalog_version": config["catalog_version"],
        "simulator_version": config["simulator_version"],
        "runtime_state": ledger.state(run_id).value,
        "halt_reason": ledger.state_reason(run_id),
        "external_network_calls": None if evaluation_mode == "LIVE_PUBLIC_PAPER" else 0,
        "llm_calls": 0,
        "groups": groups,
        "comparisons": comparisons,
        "actual_subscription_funding_jpy": Decimal("0"),
        "limitations": list(_PUBLIC_LIMITATIONS if public else _SYNTHETIC_LIMITATIONS),
    }


def _json_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, dict):
        return {key: _json_value(value[key]) for key in sorted(value)}
    if isinstance(value, (tuple, list)):
        return [_json_value(item) for item in value]
    return value


def render_json(report: dict[str, Any]) -> str:
    return json.dumps(_json_value(report), ensure_ascii=False, sort_keys=True, indent=2) + "\n"
