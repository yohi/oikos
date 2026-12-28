from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, ROUND_FLOOR
from typing import Iterable

from .broker import Broker
from .data import dataset_digest
from .domain import (
    Decision,
    Group,
    InstrumentRules,
    Mode,
    OrderIntent,
    Result,
    RunConfig,
    RuntimeState,
    Side,
    Snapshot,
)
from .ledger import Ledger
from .strategy import decide
from .clock import SimulationClock


class Engine:
    def __init__(self, config: RunConfig, ledger: Ledger):
        self.config = config
        self.ledger = ledger
        self.broker = Broker(ledger, config)
        forward_max_gap = (
            config.policy.max_age_seconds
            if config.mode is Mode.PAPER and config.policy.max_age_seconds > 0
            else None
        )
        self.clock = SimulationClock(
            datetime.min.replace(tzinfo=timezone.utc),
            expected_interval_seconds=(
                None if config.mode is Mode.PAPER else 60
            ),
            max_age_seconds=config.policy.max_age_seconds,
            max_gap_seconds=forward_max_gap,
        )
        self._history: list[Snapshot] = []
        self._by_id: dict[str, Snapshot] = {}
        self._active_frozen_rules: InstrumentRules | None = None
        self._active_frozen_events: tuple[Snapshot, ...] | None = None
        self._forward_halted = False

    def run(
        self,
        events: Iterable[Snapshot],
        frozen_rules: InstrumentRules | None = None,
        provenance: dict[str, str] | None = None,
        clock_contract: dict[str, int | None] | None = None,
    ) -> Result[None]:
        frozen = tuple(events)
        if not frozen:
            return Result(None, "INVALID_INPUT", "no market observations")
        writer = self.ledger.claim_writer(self.config.run_id)
        if not writer.ok:
            return writer
        if clock_contract is not None:
            if not isinstance(clock_contract, dict) or set(clock_contract) != {
                "expected_interval_seconds", "max_gap_seconds"
            }:
                return Result(None, "INVALID_INPUT", "invalid frozen dataset clock contract")
            try:
                configured_clock = SimulationClock(
                    self.clock.now,
                    expected_interval_seconds=clock_contract["expected_interval_seconds"],
                    max_age_seconds=self.config.policy.max_age_seconds,
                    max_gap_seconds=clock_contract["max_gap_seconds"],
                )
            except (TypeError, ValueError) as exc:
                return Result(None, "INVALID_INPUT", str(exc))
            if self.clock._events and (
                self.clock.expected_interval_seconds
                != configured_clock.expected_interval_seconds
                or self.clock.max_gap_seconds != configured_clock.max_gap_seconds
            ):
                return Result(None, "CONFLICT", "clock contract changed after processing began")
            self.clock.expected_interval_seconds = configured_clock.expected_interval_seconds
            self.clock.max_gap_seconds = configured_clock.max_gap_seconds
        rules = self.config.rules if frozen_rules is None else frozen_rules
        if frozen_rules is not None and frozen_rules != self.config.rules:
            reason = "frozen instrument rules differ from policy instrument rules"
            self.ledger.set_state(self.config.run_id, RuntimeState.HALTED_RECONCILIATION, reason)
            return Result(None, "CONFLICT", reason)
        for event in frozen:
            rejected = self._validate_rule_time(event, rules)
            if rejected is not None:
                return rejected
        reconciled = self.ledger.reconcile(self.config.run_id)
        if not reconciled.ok:
            return reconciled
        complete = self.ledger.verify_event_completion(self.config.run_id)
        if not complete.ok:
            return complete
        digest = dataset_digest(
            frozen,
            rules if frozen_rules is not None else None,
            provenance,
            clock_contract=clock_contract,
        )
        identity = self.ledger.set_dataset_digest(
            self.config.run_id, digest, provenance=provenance
        )
        if not identity.ok:
            return identity
        self._active_frozen_rules = frozen_rules
        self._active_frozen_events = frozen
        for event in frozen:
            result = self.step(event, frozen_rules=frozen_rules)
            if not result.ok:
                return result
        return Result(None)

    def step(
        self, event: Snapshot, frozen_rules: InstrumentRules | None = None
    ) -> Result[None]:
        if self._active_frozen_events is None:
            return Result(
                None,
                "INVALID_INPUT",
                "step requires a complete dataset bound through run()",
            )
        if event not in self._active_frozen_events:
            return Result(None, "INVALID_INPUT", "event is outside the bound frozen dataset")
        rules = frozen_rules or self._active_frozen_rules or self.config.rules
        rejected = self._validate_rule_identity(rules)
        if rejected is not None:
            return rejected
        rejected = self._validate_rule_time(event, rules)
        if rejected is not None:
            return rejected
        complete = self.ledger.verify_event_completion(self.config.run_id)
        if not complete.ok:
            return complete
        rejected = self._validate_event(event, rules)
        if rejected is not None:
            return rejected
        if frozen_rules is not None:
            self._active_frozen_rules = frozen_rules
        self._by_id[event.id] = event
        self._history.append(event)
        state = self.ledger.state(self.config.run_id)
        if state in {RuntimeState.HALTED_DATA, RuntimeState.HALTED_RECONCILIATION}:
            return Result(None, "HALTED", "run is durably halted")
        if state is RuntimeState.PAPER_PAUSED:
            return Result(None)
        history = tuple(self._history)
        for group in Group:
            result = self._process_group(group, event, history)
            if not result.ok:
                completion = self.ledger.verify_event_completion(self.config.run_id)
                if not completion.ok:
                    return completion
                return result
        return Result(None)

    def run_forward(self, event: Snapshot) -> Result[None]:
        if self._forward_halted:
            return Result(None, "HALTED", "forward engine is halted after a failed event")
        writer = self.ledger.claim_writer(self.config.run_id)
        if not writer.ok:
            return writer
        initialized = self.ledger.initialize(self.config, tuple(Group))
        if not initialized.ok:
            return initialized
        if self.config.mode is not Mode.PAPER:
            return Result(None, "INVALID_INPUT", "forward events require PAPER mode")
        state = self.ledger.state(self.config.run_id)
        if state is RuntimeState.PAPER_PAUSED:
            return Result(None, "PAPER_PAUSED", "run is durably paused")
        if state in {RuntimeState.HALTED_DATA, RuntimeState.HALTED_RECONCILIATION}:
            return Result(None, "HALTED", "run is durably halted")
        reconciled = self.ledger.reconcile(self.config.run_id)
        if not reconciled.ok:
            return reconciled
        complete = self.ledger.verify_event_completion(self.config.run_id)
        if not complete.ok:
            return complete
        if not self._history:
            restored = self.ledger.snapshots(self.config.run_id, Group.CASH)
            for previous in restored:
                advanced = self.clock.advance(previous)
                if not advanced.ok:
                    reason = "persisted forward history failed clock validation"
                    self.ledger.set_state(
                        self.config.run_id, RuntimeState.HALTED_RECONCILIATION, reason
                    )
                    return Result(None, "HALTED", reason)
                self._history.append(previous)
                self._by_id[previous.id] = previous
        prior = self._by_id.get(event.id)
        if prior is not None:
            if self._same_observation(prior, event):
                return Result(None)
            reason = "duplicate event id has conflicting payload"
            self.ledger.set_state(self.config.run_id, RuntimeState.HALTED_DATA, reason)
            return Result(None, "CONFLICT", reason)
        rejected = self._validate_event(event, self.config.rules)
        if rejected is not None:
            return rejected
        self._history.append(event)
        self._by_id[event.id] = event
        history = tuple(self._history)
        for group in Group:
            result = self._process_group(group, event, history)
            if not result.ok:
                self._forward_halted = True
                completion = self.ledger.verify_event_completion(self.config.run_id)
                if not completion.ok:
                    return completion
                state = self.ledger.state(self.config.run_id)
                if state not in {
                    RuntimeState.HALTED_DATA,
                    RuntimeState.HALTED_RECONCILIATION,
                }:
                    reason = result.reason or "forward event persistence failed"
                    halted = self.ledger.set_state(
                        self.config.run_id,
                        RuntimeState.HALTED_RECONCILIATION,
                        reason,
                    )
                    if not halted.ok:
                        return Result(
                            None,
                            "HALTED",
                            f"{reason}; durable halt failed: {halted.reason or halted.code}",
                        )
                return result
        return Result(None)

    def halt_data(self, reason: str) -> Result[None]:
        writer = self.ledger.claim_writer(self.config.run_id)
        if not writer.ok:
            return writer
        initialized = self.ledger.initialize(self.config, tuple(Group))
        if not initialized.ok:
            return initialized
        state = self.ledger.state(self.config.run_id)
        if state in {RuntimeState.HALTED_DATA, RuntimeState.HALTED_RECONCILIATION}:
            return Result(None, "HALTED", "run is durably halted")
        return self.ledger.set_state(
            self.config.run_id, RuntimeState.HALTED_DATA, reason
        )

    @staticmethod
    def _same_observation(prior: Snapshot, event: Snapshot) -> bool:
        prior_provenance = dict(prior.provenance)
        event_provenance = dict(event.provenance)
        source_time_missing = (
            "source_timestamp" in prior_provenance
            and "source_timestamp" in event_provenance
            and prior_provenance["source_timestamp"] is None
            and event_provenance["source_timestamp"] is None
            and isinstance(prior_provenance.get("source_payload_digest"), str)
            and prior_provenance.get("source_payload_digest")
            == event_provenance.get("source_payload_digest")
        )
        return (
            prior.id == event.id
            and prior.pair == event.pair
            and (prior.event_at == event.event_at or source_time_missing)
            and prior.bid == event.bid
            and prior.ask == event.ask
            and prior.bid_qty == event.bid_qty
            and prior.ask_qty == event.ask_qty
            and prior.close == event.close
            and prior.closed == event.closed
            and prior.provenance == event.provenance
        )

    def _validate_rule_identity(self, rules: InstrumentRules) -> Result[None] | None:
        if rules == self.config.rules:
            return None
        reason = "frozen instrument rules differ from policy instrument rules"
        self.ledger.set_state(
            self.config.run_id, RuntimeState.HALTED_RECONCILIATION, reason
        )
        return Result(None, "CONFLICT", reason)

    def _validate_rule_time(
        self, event: Snapshot, rules: InstrumentRules
    ) -> Result[None] | None:
        if rules.effective_at <= event.available_at:
            return None
        reason = "instrument rules are not effective by observation availability"
        self.ledger.set_state(self.config.run_id, RuntimeState.HALTED_DATA, reason)
        return Result(None, "INVALID_INPUT", reason)

    def _validate_event(
        self, event: Snapshot, rules: InstrumentRules
    ) -> Result[None] | None:
        rejected = self._validate_rule_identity(rules)
        if rejected is not None:
            return rejected
        rejected = self._validate_rule_time(event, rules)
        if rejected is not None:
            return rejected
        prior = self._by_id.get(event.id)
        if prior is not None:
            if prior == event:
                return Result(None)
            self.ledger.set_state(
                self.config.run_id,
                RuntimeState.HALTED_DATA,
                "duplicate event id has conflicting payload",
            )
            return Result(None, "CONFLICT", "event id has conflicting payload")
        if event.pair != self.config.rules.pair:
            self.ledger.set_state(
                self.config.run_id,
                RuntimeState.HALTED_DATA,
                "observation pair differs from configured instrument",
            )
            return Result(None, "INVALID_INPUT", "event pair differs from configured rules")
        clocked = self.clock.advance(event)
        if not clocked.ok:
            self.ledger.set_state(
                self.config.run_id,
                RuntimeState.HALTED_DATA,
                clocked.reason or "simulation clock rejected observation",
            )
            return Result(None, clocked.code, clocked.reason)
        return None

    def _process_group(
        self, group: Group, event: Snapshot, history: tuple[Snapshot, ...]
    ) -> Result[None]:
        checkpoint_at = self.ledger.checkpoint_at(self.config.run_id, group)
        if checkpoint_at is not None and event.available_at <= checkpoint_at:
            return Result(None)
        processed = self.broker.process(group, event)
        if not processed.ok:
            if processed.code == "DATA_STALE":
                self.ledger.set_state(
                    self.config.run_id, RuntimeState.HALTED_DATA, processed.reason or "invalid data"
                )
            return Result(None, processed.code, processed.reason)
        decision = self._decision_for(group, event, history)
        recorded = self.ledger.record_decision(self.config.run_id, decision)
        if not recorded.ok:
            return recorded
        mark = self.broker._price(event, Side.SELL, apply_slippage=True)
        if mark is None:
            return Result(None, "NO_TRADE", "no valuation price")
        return self.ledger.record_equity(self.config.run_id, group, event, mark)

    def _decision_for(
        self, group: Group, event: Snapshot, history: tuple[Snapshot, ...]
    ) -> Decision:
        decision = decide(group, history, self.ledger.portfolio(self.config.run_id, group))
        if self.ledger.open_intents(self.config.run_id, group):
            return Decision(group, event.id, "HOLD", "PENDING_ORDER", decision.target_fraction)
        if decision.action != "TARGET" or decision.target_fraction is None:
            return decision
        return self._target_decision(group, event, decision)

    def _target_decision(self, group: Group, event: Snapshot, decision: Decision) -> Decision:
        target = decision.target_fraction
        assert target is not None
        portfolio = self.ledger.portfolio(self.config.run_id, group)
        if target == 0 and portfolio.inventory == 0:
            return Decision(group, event.id, "HOLD", "TARGET_ALREADY_SATISFIED", target)
        intent_result = self._intent_for(group, event, target)
        if not intent_result.ok or intent_result.value is None:
            if intent_result.code == "NO_TRADE":
                reason = "TARGET_WITHIN_PRECISION" if portfolio.inventory > 0 else "INFEASIBLE_MINIMUM_OR_PRECISION"
            else:
                reason = f"INFEASIBLE_{intent_result.code}"
            return Decision(group, event.id, "HOLD", reason, target)
        intent = intent_result.value
        submitted = self.broker.submit(intent, event)
        if not submitted.ok:
            return Decision(group, event.id, "HOLD", f"INFEASIBLE_{submitted.code}", target)
        return decision

    def _intent_for(self, group: Group, event: Snapshot, target: Decimal) -> Result[OrderIntent]:
        portfolio = self.ledger.portfolio(self.config.run_id, group)
        reference = self.broker._quote(event, Side.BUY if target > 0 else Side.SELL)
        if reference is None or reference <= 0:
            return Result(None, "NO_TRADE", "target has no usable price")
        mark = event.close or reference
        nav = portfolio.cash + portfolio.inventory * mark
        desired = (nav * target / reference) if target > 0 else Decimal(0)
        step = self.config.rules.qty_step
        desired_qty = (desired / step).to_integral_value(rounding=ROUND_FLOOR) * step
        difference = desired_qty - portfolio.inventory
        side = Side.BUY if difference > 0 else Side.SELL
        qty = abs(difference)
        if qty < self.config.rules.min_qty:
            return Result(None, "NO_TRADE", "target is below minimum quantity")
        if qty > self.config.rules.max_qty:
            qty = (self.config.rules.max_qty / step).to_integral_value(rounding=ROUND_FLOOR) * step
        if qty < self.config.rules.min_qty:
            return Result(None, "NO_TRADE", "target is below minimum quantity")
        if side is Side.BUY:
            execution_price = self.broker._price(event, side, apply_slippage=True)
            if execution_price is None or execution_price <= 0:
                return Result(None, "NO_TRADE", "target has no executable buy price")
            fitted = self.broker.target_buy_qty(group, qty, execution_price)
            if not fitted.ok or fitted.value is None:
                return Result(None, fitted.code, fitted.reason)
            qty = fitted.value
        intent_id = self.broker.intent_id(group, event, side, qty)
        return Result(OrderIntent(intent_id, self.config.run_id, group, event.id, side, qty, None, event.available_at))
