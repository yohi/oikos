from __future__ import annotations

import hashlib
from datetime import datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR

from .domain import Fill, Group, OrderIntent, OrderStatus, Result, RunConfig, Side, Snapshot
from .ledger import Ledger


def _round_step(value: Decimal, step: Decimal, rounding: str) -> Decimal:
    return (value / step).to_integral_value(rounding=rounding) * step


def _jpy(value: Decimal, rounding: str) -> Decimal:
    return value.quantize(Decimal("1"), rounding=rounding)


class Broker:
    def __init__(self, ledger: Ledger, config: RunConfig):
        self.ledger = ledger
        self.config = config

    def intent_id(self, group: Group, observed: Snapshot, side: Side, qty: Decimal,
                  limit_price: Decimal | None = None, ordinal: int = 0) -> str:
        payload = "|".join((self.config.run_id, group.value, observed.id, side.value,
                            format(qty, "f"), "" if limit_price is None else format(limit_price, "f"),
                            str(ordinal)))
        return "intent-" + hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]

    def _fresh(self, snapshot: Snapshot) -> bool:
        age = (snapshot.ingested_at - snapshot.event_at).total_seconds()
        return age >= 0 and age <= self.config.policy.max_age_seconds

    def _quote(self, snapshot: Snapshot, side: Side) -> Decimal | None:
        if snapshot.bid is not None and snapshot.ask is not None:
            return snapshot.ask if side is Side.BUY else snapshot.bid
        if snapshot.close is None or not snapshot.closed:
            return None
        half_spread = self.config.policy.candle_spread_bps / Decimal("20000")
        return snapshot.close * (Decimal(1) + half_spread if side is Side.BUY else Decimal(1) - half_spread)

    def _price(self, snapshot: Snapshot, side: Side, *, apply_slippage: bool) -> Decimal | None:
        quote = self._quote(snapshot, side)
        if quote is None:
            return None
        if apply_slippage:
            bps = self.config.policy.max_slippage_bps / Decimal("10000")
            quote *= Decimal(1) + bps if side is Side.BUY else Decimal(1) - bps
        return _round_step(
            quote,
            self.config.rules.price_step,
            ROUND_CEILING if side is Side.BUY else ROUND_FLOOR,
        )

    def _capacity(self, snapshot: Snapshot, side: Side) -> Decimal:
        if snapshot.bid is None:
            return self.config.policy.candle_liquidity_qty
        return snapshot.ask_qty if side is Side.BUY else snapshot.bid_qty

    def _fee(self, qty: Decimal, price: Decimal) -> Decimal:
        raw = qty * price * self.config.rules.taker_rate
        if raw < 0:
            return -_jpy(abs(raw), ROUND_FLOOR)
        return _jpy(raw, ROUND_CEILING)

    def submit(self, intent: OrderIntent, observed: Snapshot) -> Result[OrderStatus]:
        rules = self.config.rules
        if not rules.enabled or not rules.order_types:
            return Result(None, "NO_TRADE", "instrument rules are disabled or missing")
        if intent.run_id != self.config.run_id or observed.pair != rules.pair:
            return Result(None, "INVALID_INPUT", "intent run or observation pair differs from configuration")
        if not isinstance(intent.qty, Decimal) or not intent.qty.is_finite() or intent.qty <= 0:
            return Result(None, "INVALID_INPUT", "quantity must be a positive finite Decimal")
        if intent.snapshot_id != observed.id:
            return Result(None, "INVALID_INPUT", "intent identity does not match observation")
        if intent.status is not OrderStatus.INTENT_RECORDED or intent.created_at != observed.available_at:
            return Result(None, "INVALID_INPUT", "intent must bind to its decision observation and initial state")
        if not self._fresh(observed) or not observed.closed:
            return Result(None, "DATA_STALE", "order observation is stale or unclosed")
        if intent.qty < rules.min_qty or intent.qty > rules.max_qty or intent.qty % rules.qty_step != 0:
            return Result(None, "INVALID_INPUT", "quantity violates minimum, maximum or step")
        order_type = "limit" if intent.limit_price is not None else "market"
        if order_type not in rules.order_types:
            return Result(None, "UNSUPPORTED_ORDER", f"{order_type} orders are disabled")
        if intent.limit_price is not None and (
            not isinstance(intent.limit_price, Decimal)
            or not intent.limit_price.is_finite()
            or intent.limit_price <= 0
            or intent.limit_price % rules.price_step != 0
        ):
            return Result(None, "INVALID_INPUT", "limit price violates price step")
        quote = self._price(observed, intent.side, apply_slippage=intent.limit_price is None)
        if quote is None:
            return Result(None, "NO_TRADE", "no usable quote or closed candle")
        reference = self._quote(observed, intent.side)
        if reference is None:
            return Result(None, "NO_TRADE", "reference price unavailable")
        reservation_price = intent.limit_price if intent.limit_price is not None else quote
        notional = intent.qty * reservation_price
        if _jpy(notional, ROUND_CEILING) < rules.min_notional:
            return Result(None, "NO_TRADE", "order is below minimum notional")
        if _jpy(notional, ROUND_CEILING) > self.config.policy.max_order_jpy:
            return Result(None, "LIMIT_EXCEEDED", "order exceeds per-order JPY cap")
        if intent.side is Side.BUY:
            exposure = self.ledger.portfolio(intent.run_id, intent.group).inventory * reference + notional
            if exposure > self.config.policy.max_exposure_jpy:
                return Result(None, "LIMIT_EXCEEDED", "order exceeds exposure cap")
            portfolio = self.ledger.portfolio(intent.run_id, intent.group)
            if intent.limit_price is None:
                # A later eligible quote may gap. Reserve all currently free cash so
                # the order cannot consume funds assigned to another intent.
                reserve = portfolio.cash - portfolio.reserved_cash
            else:
                reserve = _jpy(notional, ROUND_CEILING) + max(
                    Decimal(0), self._fee(intent.qty, reservation_price)
                )
            result = self.ledger.record_intent(intent, reserve, Decimal(0))
        else:
            if self.ledger.portfolio(intent.run_id, intent.group).inventory < intent.qty:
                return Result(None, "INSUFFICIENT_BALANCE", "cannot sell unowned inventory")
            result = self.ledger.record_intent(intent, Decimal(0), intent.qty)
        if not result.ok:
            return Result(None, result.code, result.reason)
        return Result(OrderStatus.OPEN)

    def process(self, group: Group, observed: Snapshot) -> Result[tuple[Fill, ...]]:
        if observed.pair != self.config.rules.pair:
            return Result(None, "INVALID_INPUT", "execution observation pair differs from configured rules")
        if not self._fresh(observed) or not observed.closed:
            return Result(None, "DATA_STALE", "execution observation is stale or unclosed")
        fills: list[Fill] = []
        transitions: list[tuple[str, OrderStatus]] = []
        for intent in self.ledger.open_intents(self.config.run_id, group):
            # The observation that created an intent can never execute it.
            if observed.id == intent.snapshot_id or observed.available_at <= intent.created_at:
                continue
            remaining = intent.qty - sum(
                (Decimal(row["qty"]) for row in self.ledger.connection.execute(
                    "SELECT qty FROM fill WHERE intent_id=?", (intent.id,)
                )), Decimal(0)
            )
            if remaining <= 0:
                continue
            if intent.limit_price is not None:
                if observed.bid is None or observed.ask is None:
                    continue
                executable_quote = observed.ask if intent.side is Side.BUY else observed.bid
                if (intent.side is Side.BUY and executable_quote > intent.limit_price) or (
                    intent.side is Side.SELL and executable_quote < intent.limit_price
                ):
                    continue
                price = _round_step(
                    executable_quote,
                    self.config.rules.price_step,
                    ROUND_CEILING if intent.side is Side.BUY else ROUND_FLOOR,
                )
                if price > intent.limit_price if intent.side is Side.BUY else price < intent.limit_price:
                    continue
            else:
                price = self._price(observed, intent.side, apply_slippage=True)
            if price is None:
                continue
            capacity = self._capacity(observed, intent.side)
            qty = _round_step(min(remaining, capacity), self.config.rules.qty_step, ROUND_FLOOR)
            if qty < self.config.rules.min_qty:
                continue
            notional = qty * price
            if _jpy(notional, ROUND_CEILING) < self.config.rules.min_notional:
                continue
            if intent.side is Side.BUY:
                available = self.ledger.portfolio(intent.run_id, group).cash
                cost = _jpy(notional, ROUND_CEILING) + max(Decimal(0), self._fee(qty, price))
                reserved_cash, _ = self.ledger.reservation(intent.id)
                if cost > available or cost > reserved_cash:
                    # Never synthesize a fill outside reserved/current cash.
                    continue
            else:
                available = self.ledger.portfolio(intent.run_id, group).inventory
                if qty > available:
                    qty = _round_step(available, self.config.rules.qty_step, ROUND_FLOOR)
            fee = self._fee(qty, price)
            ordinal = self.ledger.connection.execute(
                "SELECT COUNT(*) AS n FROM fill WHERE intent_id=?", (intent.id,)
            ).fetchone()["n"]
            fill_id = self.fill_id(intent, observed, ordinal)
            fills.append(Fill(fill_id, intent.id, observed.id, qty, price, fee, observed.available_at))
            filled_so_far = intent.qty - remaining + qty
            transitions.append((intent.id, OrderStatus.FILLED if filled_so_far >= intent.qty else OrderStatus.PARTIAL))
        applied = self.ledger.apply_event(
            self.config.run_id, group, observed, tuple(fills), tuple(transitions)
        )
        if not applied.ok:
            return Result(None, applied.code, applied.reason)
        return Result(tuple(fills))

    def cancel(self, group: Group, intent_id: str) -> Result[None]:
        try:
            intent = self.ledger.get_intent(intent_id)
        except KeyError:
            return Result(None, "INVALID_INPUT", "unknown intent")
        if intent.run_id != self.config.run_id or intent.group is not group:
            return Result(None, "CONFLICT", "intent belongs to another run/group")
        return self.ledger.transition(intent_id, OrderStatus.CANCELED)

    @staticmethod
    def fill_id(intent: OrderIntent, event: Snapshot, ordinal: int) -> str:
        payload = f"{intent.run_id}|{intent.group.value}|{intent.id}|{event.id}|{ordinal}"
        return "fill-" + hashlib.sha256(payload.encode("utf-8")).hexdigest()[:32]
