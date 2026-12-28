from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR

from .domain import (
    Fill,
    Group,
    OrderIntent,
    OrderStatus,
    Result,
    RunConfig,
    RuntimeState,
    Side,
    Snapshot,
)
from .ledger import Ledger


def _round_step(value: Decimal, step: Decimal, rounding: str) -> Decimal:
    return (value / step).to_integral_value(rounding=rounding) * step


def _jpy(value: Decimal, rounding: str) -> Decimal:
    return value.quantize(Decimal("1"), rounding=rounding)


def modeled_price(
    snapshot: Snapshot,
    side: Side,
    *,
    candle_spread_bps: Decimal,
    slippage_bps: Decimal,
    price_step: Decimal,
) -> Decimal | None:
    if snapshot.bid is not None and snapshot.ask is not None:
        quote = snapshot.ask if side is Side.BUY else snapshot.bid
    elif snapshot.close is not None and snapshot.closed:
        half_spread = candle_spread_bps / Decimal("20000")
        quote = snapshot.close * (
            Decimal(1) + half_spread if side is Side.BUY else Decimal(1) - half_spread
        )
    else:
        return None
    slippage = slippage_bps / Decimal("10000")
    quote *= Decimal(1) + slippage if side is Side.BUY else Decimal(1) - slippage
    return _round_step(
        quote, price_step, ROUND_CEILING if side is Side.BUY else ROUND_FLOOR
    )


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
        return snapshot.close * (
            Decimal(1) + half_spread if side is Side.BUY else Decimal(1) - half_spread
        )

    def _price(self, snapshot: Snapshot, side: Side, *, apply_slippage: bool) -> Decimal | None:
        if apply_slippage:
            return modeled_price(
                snapshot,
                side,
                candle_spread_bps=self.config.policy.candle_spread_bps,
                slippage_bps=self.config.policy.max_slippage_bps,
                price_step=self.config.rules.price_step,
            )
        quote = self._quote(snapshot, side)
        if quote is None:
            return None
        return _round_step(
            quote, self.config.rules.price_step, ROUND_CEILING if side is Side.BUY else ROUND_FLOOR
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

    def target_buy_qty(
        self, group: Group, desired_qty: Decimal, price: Decimal
    ) -> Result[Decimal]:
        rules = self.config.rules
        portfolio = self.ledger.portfolio(self.config.run_id, group)
        free_cash = portfolio.cash - portfolio.reserved_cash
        max_qty = _round_step(min(desired_qty, rules.max_qty), rules.qty_step, ROUND_FLOOR)
        min_step_qty = _round_step(rules.min_qty, rules.qty_step, ROUND_CEILING)

        def fits_upper_limits(qty: Decimal) -> bool:
            notional = _jpy(qty * price, ROUND_CEILING)
            cost = notional + max(Decimal(0), self._fee(qty, price))
            exposure = portfolio.inventory * price + notional
            return (
                notional <= self.config.policy.max_order_jpy
                and exposure <= self.config.policy.max_exposure_jpy
                and cost <= free_cash
            )

        min_qty = min_step_qty
        if min_qty > max_qty:
            return Result(None, "NO_TRADE", "target is below minimum quantity")
        if _jpy(max_qty * price, ROUND_CEILING) < rules.min_notional:
            return Result(None, "NO_TRADE", "target is below minimum quantity or notional")
        if not fits_upper_limits(min_qty):
            notional = _jpy(min_qty * price, ROUND_CEILING)
            cost = notional + max(Decimal(0), self._fee(min_qty, price))
            if notional > self.config.policy.max_order_jpy or (
                portfolio.inventory * price + notional > self.config.policy.max_exposure_jpy
            ):
                return Result(None, "LIMIT_EXCEEDED", "minimum target quantity exceeds a risk cap")
            if cost > free_cash:
                return Result(None, "INSUFFICIENT_BALANCE", "free cash cannot fund minimum target quantity")
            return Result(None, "NO_TRADE", "minimum target quantity is not executable")

        units = int(max_qty / rules.qty_step)
        low, high = int(min_qty / rules.qty_step), units
        while low < high:
            midpoint = (low + high + 1) // 2
            qty = Decimal(midpoint) * rules.qty_step
            if fits_upper_limits(qty):
                low = midpoint
            else:
                high = midpoint - 1
        fitted_qty = Decimal(low) * rules.qty_step
        if _jpy(fitted_qty * price, ROUND_CEILING) < rules.min_notional:
            return Result(None, "NO_TRADE", "target is below minimum notional")
        return Result(fitted_qty)

    def _validate_submission(self, intent: OrderIntent, observed: Snapshot) -> Result[None]:
        rules = self.config.rules
        if not rules.enabled or not rules.order_types:
            return Result(None, "NO_TRADE", "instrument rules are disabled or missing")
        identity = self._validate_submission_identity(intent, observed)
        if not identity.ok:
            return identity
        quantity = self._validate_submission_quantity(intent)
        if not quantity.ok:
            return quantity
        if not self._fresh(observed) or not observed.closed:
            return Result(None, "DATA_STALE", "order observation is stale or unclosed")
        quantity_rules = self._validate_submission_quantity_rules(intent)
        if not quantity_rules.ok:
            return quantity_rules
        order_type = "limit" if intent.limit_price is not None else "market"
        if order_type not in rules.order_types:
            return Result(None, "UNSUPPORTED_ORDER", f"{order_type} orders are disabled")
        price = self._validate_submission_price(intent)
        if not price.ok:
            return price
        return Result(None)

    def _validate_submission_identity(
        self, intent: OrderIntent, observed: Snapshot
    ) -> Result[None]:
        if intent.run_id != self.config.run_id or observed.pair != self.config.rules.pair:
            return Result(None, "INVALID_INPUT", "intent run or observation pair differs from configuration")
        if intent.snapshot_id != observed.id:
            return Result(None, "INVALID_INPUT", "intent identity does not match observation")
        if intent.status is not OrderStatus.INTENT_RECORDED or intent.created_at != observed.available_at:
            return Result(None, "INVALID_INPUT", "intent must bind to its decision observation and initial state")
        return Result(None)

    def _validate_submission_quantity(self, intent: OrderIntent) -> Result[None]:
        if not isinstance(intent.qty, Decimal) or not intent.qty.is_finite() or intent.qty <= 0:
            return Result(None, "INVALID_INPUT", "quantity must be a positive finite Decimal")
        return Result(None)

    def _validate_submission_quantity_rules(self, intent: OrderIntent) -> Result[None]:
        rules = self.config.rules
        if intent.qty < rules.min_qty or intent.qty > rules.max_qty or intent.qty % rules.qty_step != 0:
            return Result(None, "INVALID_INPUT", "quantity violates minimum, maximum or step")
        return Result(None)

    def _validate_submission_price(self, intent: OrderIntent) -> Result[None]:
        if intent.limit_price is not None and (
            not isinstance(intent.limit_price, Decimal)
            or not intent.limit_price.is_finite()
            or intent.limit_price <= 0
            or intent.limit_price % self.config.rules.price_step != 0
        ):
            return Result(None, "INVALID_INPUT", "limit price violates price step")
        return Result(None)

    def _submission_reservation(
        self, intent: OrderIntent, observed: Snapshot
    ) -> Result[tuple[Decimal, Decimal]]:
        rules = self.config.rules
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
            required_cash = _jpy(notional, ROUND_CEILING) + max(
                Decimal(0), self._fee(intent.qty, reservation_price)
            )
            if intent.limit_price is None:
                # A later eligible quote may gap. Reserve all currently free cash so
                # the order cannot consume funds assigned to another intent.
                reserve = portfolio.cash - portfolio.reserved_cash
            else:
                reserve = required_cash
            if reserve < required_cash:
                return Result(None, "INSUFFICIENT_BALANCE", "insufficient free cash for the order")
            return Result((reserve, Decimal(0)))
        if self.ledger.portfolio(intent.run_id, intent.group).inventory < intent.qty:
            return Result(None, "INSUFFICIENT_BALANCE", "cannot sell unowned inventory")
        return Result((Decimal(0), intent.qty))

    def submit(self, intent: OrderIntent, observed: Snapshot) -> Result[OrderStatus]:
        try:
            existing = self.ledger.get_intent(intent.id)
        except KeyError:
            pass
        else:
            if replace(existing, status=OrderStatus.INTENT_RECORDED) == intent:
                return Result(existing.status)
            return Result(None, "CONFLICT", "intent id has conflicting payload")
        validation = self._validate_submission(intent, observed)
        if not validation.ok:
            return Result(None, validation.code, validation.reason)
        reservation = self._submission_reservation(intent, observed)
        if not reservation.ok or reservation.value is None:
            return Result(None, reservation.code, reservation.reason)
        result = self.ledger.record_intent(intent, *reservation.value)
        if not result.ok:
            return Result(None, result.code, result.reason)
        return Result(OrderStatus.OPEN)

    def _remaining(self, intent: OrderIntent) -> Decimal:
        filled = sum(
            (Decimal(row["qty"]) for row in self.ledger.connection.execute(
                "SELECT qty FROM fill WHERE intent_id=?", (intent.id,)
            )), Decimal(0)
        )
        return intent.qty - filled

    def _filled_notional(self, intent: OrderIntent) -> Decimal:
        return sum(
            (
                Decimal(row["qty"]) * Decimal(row["price"])
                for row in self.ledger.connection.execute(
                    "SELECT qty,price FROM fill WHERE intent_id=?", (intent.id,)
                )
            ),
            Decimal(0),
        )

    def _execution_price(self, intent: OrderIntent, observed: Snapshot) -> Decimal | None:
        if intent.limit_price is None:
            return self._price(observed, intent.side, apply_slippage=True)
        price = self._price(observed, intent.side, apply_slippage=True)
        if price is None or (
            intent.side is Side.BUY and price > intent.limit_price
        ) or (intent.side is Side.SELL and price < intent.limit_price):
            return None
        return price

    def _executable_qty(
        self,
        intent: OrderIntent,
        group: Group,
        observed: Snapshot,
        remaining: Decimal,
        price: Decimal,
        *,
        capacity_remaining: Decimal | None = None,
        pending_buy_notional: Decimal = Decimal(0),
    ) -> Decimal | None:
        qty = _round_step(
            min(
                remaining,
                self._capacity(observed, intent.side)
                if capacity_remaining is None else capacity_remaining,
            ),
            self.config.rules.qty_step,
            ROUND_FLOOR,
        )
        if qty < self.config.rules.min_qty:
            return None
        if _jpy(qty * price, ROUND_CEILING) < self.config.rules.min_notional:
            return None
        if intent.side is Side.BUY:
            portfolio = self.ledger.portfolio(intent.run_id, group)
            notional = _jpy(qty * price, ROUND_CEILING)
            cumulative_order_value = _jpy(
                self._filled_notional(intent) + qty * price, ROUND_CEILING
            )
            if cumulative_order_value > self.config.policy.max_order_jpy:
                return None
            exposure = portfolio.inventory * price + pending_buy_notional + notional
            if exposure > self.config.policy.max_exposure_jpy:
                return None
            available = portfolio.cash
            cost = _jpy(qty * price, ROUND_CEILING) + max(Decimal(0), self._fee(qty, price))
            reserved_cash, _ = self.ledger.reservation(intent.id)
            if cost > available or cost > reserved_cash:
                return None
        else:
            available = self.ledger.portfolio(intent.run_id, group).inventory
            if qty > available:
                qty = _round_step(available, self.config.rules.qty_step, ROUND_FLOOR)
        return qty

    def _prepare_fill(
        self,
        intent: OrderIntent,
        group: Group,
        observed: Snapshot,
        *,
        capacity_remaining: Decimal | None = None,
        pending_buy_notional: Decimal = Decimal(0),
    ) -> tuple[Fill, OrderStatus] | None:
        # The observation that created an intent can never execute it.
        if observed.id == intent.snapshot_id or observed.available_at <= intent.created_at:
            return None
        remaining = self._remaining(intent)
        if remaining <= 0:
            return None
        price = self._execution_price(intent, observed)
        if price is None:
            return None
        qty = self._executable_qty(
            intent,
            group,
            observed,
            remaining,
            price,
            capacity_remaining=capacity_remaining,
            pending_buy_notional=pending_buy_notional,
        )
        if qty is None:
            return None
        fee = self._fee(qty, price)
        ordinal = self.ledger.connection.execute(
            "SELECT COUNT(*) AS n FROM fill WHERE intent_id=?", (intent.id,)
        ).fetchone()["n"]
        fill_id = self.fill_id(intent, observed, ordinal)
        fill = Fill(fill_id, intent.id, observed.id, qty, price, fee, observed.available_at)
        filled_so_far = intent.qty - remaining + qty
        status = OrderStatus.FILLED if filled_so_far >= intent.qty else OrderStatus.PARTIAL
        return fill, status

    def process(self, group: Group, observed: Snapshot) -> Result[tuple[Fill, ...]]:
        if observed.pair != self.config.rules.pair:
            return Result(None, "INVALID_INPUT", "execution observation pair differs from configured rules")
        if not self._fresh(observed) or not observed.closed:
            return Result(None, "DATA_STALE", "execution observation is stale or unclosed")
        saved = self.ledger.event_fills(self.config.run_id, group, observed)
        if saved is not None:
            if not saved.ok and saved.code == "CONFLICT":
                self.ledger.set_state(
                    self.config.run_id,
                    RuntimeState.HALTED_RECONCILIATION,
                    saved.reason or "conflicting duplicate event",
                )
            return saved
        fills: list[Fill] = []
        transitions: list[tuple[str, OrderStatus]] = []
        consumed = {side: Decimal(0) for side in Side}
        pending_buy_notional = Decimal(0)
        for intent in self.ledger.open_intents(self.config.run_id, group):
            capacity_remaining = max(
                Decimal(0), self._capacity(observed, intent.side) - consumed[intent.side]
            )
            prepared = self._prepare_fill(
                intent,
                group,
                observed,
                capacity_remaining=capacity_remaining,
                pending_buy_notional=pending_buy_notional,
            )
            if prepared is None:
                continue
            fill, status = prepared
            fills.append(fill)
            transitions.append((intent.id, status))
            consumed[intent.side] += fill.qty
            if intent.side is Side.BUY:
                pending_buy_notional += fill.qty * fill.price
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
