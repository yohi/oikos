import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

from oikos.broker import Broker
from oikos.data import load_config, load_frozen
from oikos.domain import Group, Mode, OrderIntent, OrderStatus, RuntimeState, Side
from oikos.ledger import Ledger


ROOT = Path(__file__).parent
EVENTS = load_frozen(ROOT / "fixtures" / "market.json").value
CONFIG = load_config(ROOT / "fixtures" / "policy.json", Mode.BACKTEST, "broker-test", "synthetic-btc-jpy-v1").value


class BrokerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=ROOT)
        self.ledger = Ledger(Path(self.temp.name) / "broker.sqlite3")
        self.ledger.initialize(CONFIG, tuple(Group))
        self.broker = Broker(self.ledger, CONFIG)

    def tearDown(self):
        self.ledger.close()
        self.temp.cleanup()

    def _intent(self, side=Side.BUY, qty="0.0001", snapshot=EVENTS[0], limit=None, group=Group.HOLD):
        limit_price = None if limit is None else Decimal(limit)
        return OrderIntent(
            self.broker.intent_id(group, snapshot, side, Decimal(qty), limit_price),
            CONFIG.run_id, group, snapshot.id, side, Decimal(qty),
            limit_price, snapshot.available_at,
        )

    def _unit_broker(
        self, run_id, max_order="10000", max_exposure="10000", taker_rate="0"
    ):
        rules = replace(
            CONFIG.rules,
            min_qty=Decimal("1"),
            qty_step=Decimal("1"),
            max_qty=Decimal("10"),
            min_notional=Decimal("1"),
            maker_rate=Decimal("0"),
            taker_rate=Decimal(taker_rate),
        )
        policy = replace(
            CONFIG.policy,
            max_order_jpy=Decimal(max_order),
            max_exposure_jpy=Decimal(max_exposure),
            max_slippage_bps=Decimal("0"),
            candle_spread_bps=Decimal("0"),
        )
        config = replace(CONFIG, run_id=run_id, rules=rules, policy=policy)
        ledger = Ledger(Path(self.temp.name) / f"{run_id}.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        return config, ledger, Broker(ledger, config)

    def _unit_event(self, event, price, capacity):
        return replace(
            event,
            bid=Decimal(price),
            ask=Decimal(price),
            bid_qty=Decimal(capacity),
            ask_qty=Decimal(capacity),
            close=Decimal(price),
        )

    def test_no_trigger_fill_and_following_event_execution(self):
        intent = self._intent()
        submitted = self.broker.submit(intent, EVENTS[0])
        self.assertEqual(submitted.value, OrderStatus.OPEN)
        self.assertEqual(self.broker.process(Group.HOLD, EVENTS[0]).value, ())
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).inventory, Decimal("0"))
        fills = self.broker.process(Group.HOLD, EVENTS[1]).value
        self.assertEqual(len(fills), 1)
        self.assertEqual(fills[0].snapshot_id, EVENTS[1].id)
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).inventory, Decimal("0.0001"))

    def test_bid_ask_fee_and_explicit_rounding(self):
        quote = replace(EVENTS[1], bid=Decimal("10000000"), ask=Decimal("10010000"),
                        bid_qty=Decimal("0.002"), ask_qty=Decimal("0.002"))
        intent = self._intent(snapshot=EVENTS[0])
        self.broker.submit(intent, EVENTS[0])
        fill = self.broker.process(Group.HOLD, quote).value[0]
        self.assertEqual(fill.price, Decimal("10030020"))
        self.assertEqual(fill.fee_jpy, Decimal("2"))
        portfolio = self.ledger.portfolio(CONFIG.run_id, Group.HOLD)
        self.assertEqual(portfolio.cash, Decimal("8994"))
        self.assertEqual(portfolio.inventory, Decimal("0.0001"))

    def test_minimum_step_and_maximum_quantity_validation(self):
        below = self._intent(qty="0.00009")
        result = self.broker.submit(below, EVENTS[0])
        self.assertFalse(result.ok)
        off_step = self._intent(qty="0.00015")
        self.assertFalse(self.broker.submit(off_step, EVENTS[0]).ok)
        above_max = self._intent(qty="1.0001")
        self.assertFalse(self.broker.submit(above_max, EVENTS[0]).ok)

    def test_submit_rejects_non_intent_state_and_mismatched_decision_time(self):
        intent = self._intent()
        self.assertFalse(self.broker.submit(replace(intent, status=OrderStatus.FILLED), EVENTS[0]).ok)
        self.assertFalse(self.broker.submit(replace(intent, created_at=EVENTS[1].available_at), EVENTS[0]).ok)

    def test_submit_rejects_nonfinite_quantity_and_wrong_pair(self):
        intent = self._intent()
        self.assertFalse(self.broker.submit(replace(intent, qty=Decimal("NaN")), EVENTS[0]).ok)
        wrong_pair = replace(EVENTS[0], pair="other_jpy")
        wrong_intent = replace(intent, snapshot_id=wrong_pair.id, created_at=wrong_pair.available_at)
        self.assertFalse(self.broker.submit(wrong_intent, wrong_pair).ok)

    def test_fee_included_insufficient_cash_rejected_without_negative_balance(self):
        config, ledger, broker = self._unit_broker(
            "fee-inclusive-insufficient", max_order="10000", taker_rate="0.001"
        )
        expensive = self._unit_event(EVENTS[0], "1000", "10")
        intent = OrderIntent(
            broker.intent_id(Group.HOLD, expensive, Side.BUY, Decimal("10")),
            config.run_id, Group.HOLD, expensive.id, Side.BUY, Decimal("10"),
            None, expensive.available_at,
        )

        result = broker.submit(intent, expensive)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INSUFFICIENT_BALANCE")
        portfolio = ledger.portfolio(config.run_id, Group.HOLD)
        self.assertEqual(portfolio.cash, Decimal("10000"))
        self.assertEqual(portfolio.reserved_cash, Decimal("0"))
        ledger.close()

    def test_limit_buy_with_adverse_slippage_does_not_fill_above_limit(self):
        config, ledger, broker = self._unit_broker("limit-slippage")
        config = replace(
            config,
            policy=replace(config.policy, max_slippage_bps=Decimal("100")),
        )
        broker = Broker(ledger, config)
        first = self._unit_event(EVENTS[0], "900", "10")
        observed = self._unit_event(EVENTS[1], "1000", "10")
        intent = OrderIntent(
            broker.intent_id(Group.HOLD, first, Side.BUY, Decimal("1"), Decimal("1000")),
            config.run_id, Group.HOLD, first.id, Side.BUY, Decimal("1"),
            Decimal("1000"), first.available_at,
        )

        self.assertTrue(broker.submit(intent, first).ok)
        fills = broker.process(Group.HOLD, observed)

        self.assertTrue(fills.ok)
        self.assertEqual(fills.value, ())
        self.assertEqual(ledger.portfolio(config.run_id, Group.HOLD).inventory, Decimal("0"))
        ledger.close()

    def test_same_event_buy_orders_share_observed_capacity(self):
        config, ledger, broker = self._unit_broker("shared-capacity")
        first = self._unit_event(EVENTS[0], "1000", "10")
        observed = self._unit_event(EVENTS[1], "1000", "1")
        intents = tuple(
            replace(
                self._intent(qty="1", snapshot=first, limit="1000"),
                id=f"capacity-{index}",
                run_id=config.run_id,
            )
            for index in (1, 2)
        )
        for intent in intents:
            self.assertTrue(broker.submit(intent, first).ok)

        fills = broker.process(Group.HOLD, observed)

        self.assertTrue(fills.ok)
        self.assertEqual(sum((fill.qty for fill in fills.value), Decimal("0")), Decimal("1"))
        ledger.close()

    def test_same_event_buy_orders_share_exposure_limit(self):
        config, ledger, broker = self._unit_broker(
            "shared-exposure", max_exposure="1500"
        )
        first = self._unit_event(EVENTS[0], "1000", "10")
        observed = self._unit_event(EVENTS[1], "1000", "2")
        intents = tuple(
            replace(
                self._intent(qty="1", snapshot=first, limit="1000"),
                id=f"exposure-{index}",
                run_id=config.run_id,
            )
            for index in (1, 2)
        )
        for intent in intents:
            self.assertTrue(broker.submit(intent, first).ok)

        fills = broker.process(Group.HOLD, observed)

        self.assertTrue(fills.ok)
        self.assertEqual(sum((fill.qty for fill in fills.value), Decimal("0")), Decimal("1"))
        self.assertLessEqual(
            ledger.portfolio(config.run_id, Group.HOLD).inventory * Decimal("1000"),
            config.policy.max_exposure_jpy,
        )
        ledger.close()

    def test_resubmitting_same_intent_returns_existing_state_before_reserving(self):
        intent = self._intent()
        first = self.broker.submit(intent, EVENTS[0])

        repeated = self.broker.submit(intent, EVENTS[0])

        self.assertEqual(first.value, OrderStatus.OPEN)
        self.assertEqual(repeated.value, OrderStatus.OPEN)
        self.assertEqual(self.ledger.reservation(intent.id)[0], Decimal("10000"))
        conflict = self.broker.submit(replace(intent, qty=Decimal("0.0002")), EVENTS[0])
        self.assertFalse(conflict.ok)
        self.assertEqual(conflict.code, "CONFLICT")

    def test_reprocessing_same_partial_fill_event_returns_saved_fill(self):
        config, ledger, broker = self._unit_broker("same-event-replay")
        first = self._unit_event(EVENTS[0], "1000", "10")
        observed = self._unit_event(EVENTS[1], "1000", "1")
        intent = OrderIntent(
            broker.intent_id(Group.HOLD, first, Side.BUY, Decimal("2")),
            config.run_id, Group.HOLD, first.id, Side.BUY, Decimal("2"),
            None, first.available_at,
        )
        self.assertTrue(broker.submit(intent, first).ok)
        initial = broker.process(Group.HOLD, observed)

        repeated = broker.process(Group.HOLD, observed)

        self.assertTrue(repeated.ok)
        self.assertEqual(repeated.value, initial.value)
        self.assertEqual(len(ledger.fills(config.run_id, Group.HOLD)), 1)
        ledger.close()

    def test_reprocessing_older_committed_event_returns_its_saved_fills(self):
        config, ledger, broker = self._unit_broker("older-event-replay")
        first = self._unit_event(EVENTS[0], "1000", "10")
        observed = self._unit_event(EVENTS[1], "1000", "1")
        later = self._unit_event(EVENTS[2], "1000", "1")
        intent = OrderIntent(
            broker.intent_id(Group.HOLD, first, Side.BUY, Decimal("2")),
            config.run_id,
            Group.HOLD,
            first.id,
            Side.BUY,
            Decimal("2"),
            None,
            first.available_at,
        )
        self.assertTrue(broker.submit(intent, first).ok)
        initial = broker.process(Group.HOLD, observed)
        self.assertTrue(initial.ok, initial)
        self.assertTrue(broker.process(Group.HOLD, later).ok)

        repeated = broker.process(Group.HOLD, observed)

        self.assertTrue(repeated.ok, repeated)
        self.assertEqual(repeated.value, initial.value)
        self.assertEqual(len(ledger.fills(config.run_id, Group.HOLD)), 2)
        ledger.close()

    def test_conflicting_replay_of_committed_event_keeps_reconciliation_halt(self):
        intent = self._intent()
        self.assertTrue(self.broker.submit(intent, EVENTS[0]).ok)
        self.assertTrue(self.broker.process(Group.HOLD, EVENTS[1]).ok)
        conflict = replace(EVENTS[1], close=EVENTS[1].close + Decimal("1"))

        result = self.broker.process(Group.HOLD, conflict)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "CONFLICT")
        self.assertEqual(
            self.ledger.state(CONFIG.run_id),
            RuntimeState.HALTED_RECONCILIATION,
        )

    def test_no_unowned_sell(self):
        intent = self._intent(side=Side.SELL)
        result = self.broker.submit(intent, EVENTS[0])
        self.assertFalse(result.ok)
        portfolio = self.ledger.portfolio(CONFIG.run_id, Group.HOLD)
        self.assertEqual(portfolio.inventory, Decimal("0"))
        self.assertEqual(portfolio.reserved_qty, Decimal("0"))

    def test_limit_buy_reserves_at_limit_not_trigger_quote(self):
        intent = self._intent(limit="15000000")
        result = self.broker.submit(intent, EVENTS[0])
        self.assertTrue(result.ok, result)
        reservation = self.ledger.reservation(intent.id)
        self.assertGreaterEqual(reservation[0], Decimal("1502"))

    def test_market_buy_reserves_free_cash_without_double_allocation(self):
        first = self._intent()
        second = self._intent(qty="0.0002")

        self.assertTrue(self.broker.submit(first, EVENTS[0]).ok)
        self.assertEqual(self.ledger.reservation(first.id), (Decimal("10000"), Decimal("0")))
        rejected = self.broker.submit(second, EVENTS[0])

        self.assertFalse(rejected.ok, rejected)
        self.assertEqual(rejected.code, "INSUFFICIENT_BALANCE")

    def test_gap_partial_fill_reduces_reservation_by_actual_cost(self):
        config, ledger, broker = self._unit_broker("gap-partial")
        first = self._unit_event(EVENTS[0], "4000", "10")
        gap = self._unit_event(EVENTS[1], "6000", "1")
        later = self._unit_event(EVENTS[2], "6000", "1")
        intent = OrderIntent(
            broker.intent_id(Group.HOLD, first, Side.BUY, Decimal("2")),
            config.run_id,
            Group.HOLD,
            first.id,
            Side.BUY,
            Decimal("2"),
            None,
            first.available_at,
            OrderStatus.INTENT_RECORDED,
        )

        submitted = broker.submit(intent, first)
        self.assertTrue(submitted.ok, submitted)
        self.assertEqual(ledger.reservation(intent.id), (Decimal("10000"), Decimal("0")))

        partial = broker.process(Group.HOLD, gap)

        self.assertTrue(partial.ok, partial)
        self.assertEqual(tuple(fill.qty for fill in partial.value), (Decimal("1"),))
        portfolio = ledger.portfolio(config.run_id, Group.HOLD)
        self.assertEqual(portfolio.cash, Decimal("4000"))
        self.assertEqual(portfolio.reserved_cash, Decimal("4000"))
        self.assertLessEqual(portfolio.reserved_cash, portfolio.cash)
        self.assertEqual(ledger.portfolio(config.run_id, Group.CASH).cash, Decimal("10000"))
        self.assertEqual(ledger.portfolio(config.run_id, Group.CASH).reserved_cash, Decimal("0"))

        ledger.close()
        ledger = Ledger(Path(self.temp.name) / "gap-partial.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        broker = Broker(ledger, config)
        reopened = ledger.portfolio(config.run_id, Group.HOLD)
        self.assertEqual(reopened.cash, Decimal("4000"))
        self.assertEqual(reopened.reserved_cash, Decimal("4000"))
        self.assertTrue(ledger.reconcile(config.run_id).ok)

        blocked = broker.process(Group.HOLD, later)
        self.assertTrue(blocked.ok, blocked)
        self.assertEqual(blocked.value, ())
        canceled = broker.cancel(Group.HOLD, intent.id)
        self.assertTrue(canceled.ok, canceled)
        self.assertEqual(ledger.reservation(intent.id), (Decimal(0), Decimal(0)))
        self.assertTrue(ledger.reconcile(config.run_id).ok)
        ledger.close()

    def test_gap_partial_fill_reservation_includes_rounded_fee(self):
        config, ledger, broker = self._unit_broker("fee-partial", taker_rate="0.001")
        first = self._unit_event(EVENTS[0], "4000", "10")
        gap = self._unit_event(EVENTS[1], "6000", "1")
        intent = OrderIntent(
            broker.intent_id(Group.HOLD, first, Side.BUY, Decimal("2")),
            config.run_id,
            Group.HOLD,
            first.id,
            Side.BUY,
            Decimal("2"),
            None,
            first.available_at,
            OrderStatus.INTENT_RECORDED,
        )
        self.assertTrue(broker.submit(intent, first).ok)

        partial = broker.process(Group.HOLD, gap)

        self.assertTrue(partial.ok, partial)
        self.assertEqual(partial.value[0].fee_jpy, Decimal("6"))
        portfolio = ledger.portfolio(config.run_id, Group.HOLD)
        self.assertEqual(portfolio.cash, Decimal("3994"))
        self.assertEqual(portfolio.reserved_cash, Decimal("3994"))
        self.assertLessEqual(portfolio.reserved_cash, portfolio.cash)
        ledger.close()

    def test_multiple_partial_fills_can_complete_with_exact_reservation_release(self):
        config, ledger, broker = self._unit_broker("complete-partial")
        first = self._unit_event(EVENTS[0], "4000", "10")
        second = self._unit_event(EVENTS[1], "4000", "1")
        third = self._unit_event(EVENTS[2], "4000", "1")
        intent = OrderIntent(
            broker.intent_id(Group.HOLD, first, Side.BUY, Decimal("2")),
            config.run_id,
            Group.HOLD,
            first.id,
            Side.BUY,
            Decimal("2"),
            None,
            first.available_at,
            OrderStatus.INTENT_RECORDED,
        )

        self.assertTrue(broker.submit(intent, first).ok)
        first_partial = broker.process(Group.HOLD, second)
        self.assertEqual(tuple(fill.qty for fill in first_partial.value), (Decimal("1"),))
        self.assertEqual(ledger.reservation(intent.id), (Decimal("6000"), Decimal("0")))
        completed = broker.process(Group.HOLD, third)

        self.assertTrue(completed.ok, completed)
        self.assertEqual(tuple(fill.qty for fill in completed.value), (Decimal("1"),))
        self.assertEqual(ledger.get_intent(intent.id).status, OrderStatus.FILLED)
        self.assertEqual(ledger.reservation(intent.id), (Decimal(0), Decimal(0)))
        portfolio = ledger.portfolio(config.run_id, Group.HOLD)
        self.assertEqual(portfolio.cash, Decimal("2000"))
        self.assertEqual(portfolio.inventory, Decimal("2"))
        self.assertTrue(ledger.reconcile(config.run_id).ok)
        ledger.close()

    def test_gap_price_rechecks_buy_order_and_exposure_caps(self):
        cap_cases = (
            ("order-cap", "5000", "10000"),
            ("exposure-cap", "10000", "5000"),
        )
        for run_id, max_order, max_exposure in cap_cases:
            with self.subTest(run_id=run_id):
                config, ledger, broker = self._unit_broker(
                    run_id, max_order=max_order, max_exposure=max_exposure
                )
                trigger = self._unit_event(EVENTS[0], "1000", "5")
                gap = self._unit_event(EVENTS[1], "1500", "5")
                intent = OrderIntent(
                    broker.intent_id(Group.HOLD, trigger, Side.BUY, Decimal("5")),
                    config.run_id,
                    Group.HOLD,
                    trigger.id,
                    Side.BUY,
                    Decimal("5"),
                    None,
                    trigger.available_at,
                    OrderStatus.INTENT_RECORDED,
                )

                submitted = broker.submit(intent, trigger)
                self.assertTrue(submitted.ok, submitted)
                processed = broker.process(Group.HOLD, gap)

                self.assertTrue(processed.ok, processed)
                self.assertEqual(processed.value, ())
                self.assertEqual(ledger.fills(config.run_id, Group.HOLD), ())
                portfolio = ledger.portfolio(config.run_id, Group.HOLD)
                self.assertEqual(portfolio.cash, Decimal("10000"))
                self.assertEqual(portfolio.inventory, Decimal("0"))
                self.assertEqual(ledger.get_intent(intent.id).status, OrderStatus.OPEN)
                self.assertEqual(ledger.reservation(intent.id), (Decimal("10000"), Decimal("0")))
                ledger.close()

    def test_partial_fill_rechecks_cumulative_order_value(self):
        config, ledger, broker = self._unit_broker(
            "cumulative-order-cap", max_order="5000", max_exposure="10000"
        )
        trigger = self._unit_event(EVENTS[0], "1000", "5")
        first_fill_event = self._unit_event(EVENTS[1], "1500", "3")
        second_fill_event = self._unit_event(EVENTS[2], "1500", "1")
        intent = OrderIntent(
            broker.intent_id(Group.HOLD, trigger, Side.BUY, Decimal("5")),
            config.run_id,
            Group.HOLD,
            trigger.id,
            Side.BUY,
            Decimal("5"),
            None,
            trigger.available_at,
            OrderStatus.INTENT_RECORDED,
        )
        self.assertTrue(broker.submit(intent, trigger).ok)

        first_partial = broker.process(Group.HOLD, first_fill_event)
        second_partial = broker.process(Group.HOLD, second_fill_event)

        self.assertTrue(first_partial.ok, first_partial)
        self.assertEqual(tuple(fill.qty for fill in first_partial.value), (Decimal("3"),))
        self.assertTrue(second_partial.ok, second_partial)
        self.assertEqual(second_partial.value, ())
        self.assertEqual(
            sum((fill.qty * fill.price for fill in ledger.fills(config.run_id, Group.HOLD)), Decimal(0)),
            Decimal("4500"),
        )
        ledger.close()

    def test_partial_fill_rechecks_post_purchase_exposure(self):
        config, ledger, broker = self._unit_broker(
            "cumulative-exposure-cap", max_order="10000", max_exposure="5000"
        )
        trigger = self._unit_event(EVENTS[0], "1000", "5")
        first_fill_event = self._unit_event(EVENTS[1], "1500", "3")
        second_fill_event = self._unit_event(EVENTS[2], "1500", "1")
        intent = OrderIntent(
            broker.intent_id(Group.HOLD, trigger, Side.BUY, Decimal("5")),
            config.run_id,
            Group.HOLD,
            trigger.id,
            Side.BUY,
            Decimal("5"),
            None,
            trigger.available_at,
            OrderStatus.INTENT_RECORDED,
        )
        self.assertTrue(broker.submit(intent, trigger).ok)

        first_partial = broker.process(Group.HOLD, first_fill_event)
        second_partial = broker.process(Group.HOLD, second_fill_event)

        self.assertTrue(first_partial.ok, first_partial)
        self.assertEqual(tuple(fill.qty for fill in first_partial.value), (Decimal("3"),))
        self.assertTrue(second_partial.ok, second_partial)
        self.assertEqual(second_partial.value, ())
        self.assertEqual(ledger.portfolio(config.run_id, Group.HOLD).inventory, Decimal("3"))
        ledger.close()

    def test_buy_risk_caps_do_not_block_inventory_exit(self):
        config, ledger, broker = self._unit_broker(
            "exit-risk", max_order="5000", max_exposure="5000"
        )
        first = self._unit_event(EVENTS[0], "1000", "5")
        second = self._unit_event(EVENTS[1], "1000", "5")
        third = self._unit_event(EVENTS[2], "1500", "5")
        buy = OrderIntent(
            broker.intent_id(Group.HOLD, first, Side.BUY, Decimal("1")),
            config.run_id,
            Group.HOLD,
            first.id,
            Side.BUY,
            Decimal("1"),
            None,
            first.available_at,
            OrderStatus.INTENT_RECORDED,
        )
        self.assertTrue(broker.submit(buy, first).ok)
        self.assertTrue(broker.process(Group.HOLD, second).ok)
        sell = OrderIntent(
            broker.intent_id(Group.HOLD, third, Side.SELL, Decimal("1")),
            config.run_id,
            Group.HOLD,
            third.id,
            Side.SELL,
            Decimal("1"),
            None,
            third.available_at,
            OrderStatus.INTENT_RECORDED,
        )
        self.assertTrue(broker.submit(sell, third).ok)

        exit_event = self._unit_event(EVENTS[3], "1500", "5")
        result = broker.process(Group.HOLD, exit_event)

        self.assertTrue(result.ok, result)
        self.assertEqual(tuple(fill.qty for fill in result.value), (Decimal("1"),))
        self.assertEqual(ledger.portfolio(config.run_id, Group.HOLD).inventory, Decimal("0"))
        ledger.close()

    def test_partial_capacity_then_cancel_releases_remaining_reservation(self):
        low_capacity = replace(EVENTS[1], ask_qty=Decimal("0.00015"))
        intent = self._intent(qty="0.0002")
        self.assertTrue(self.broker.submit(intent, EVENTS[0]).ok)
        fills = self.broker.process(Group.HOLD, low_capacity).value
        self.assertEqual(sum((fill.qty for fill in fills), Decimal(0)), Decimal("0.0001"))
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.PARTIAL)
        self.assertGreater(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).reserved_cash, Decimal("0"))
        self.assertTrue(self.broker.cancel(Group.HOLD, intent.id).ok)
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.CANCELED)
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).reserved_cash, Decimal("0"))

    def test_limit_order_does_not_fill_on_candle_cross(self):
        candle = replace(EVENTS[1], bid=None, ask=None, bid_qty=None, ask_qty=None, close=Decimal("10000000"))
        intent = self._intent(limit="10000000")
        self.assertTrue(self.broker.submit(intent, EVENTS[0]).ok)
        self.assertEqual(self.broker.process(Group.HOLD, candle).value, ())
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.OPEN)

    def test_stale_disabled_or_missing_rules_fail_closed(self):
        stale = replace(EVENTS[1], ingested_at=EVENTS[1].available_at.replace(minute=EVENTS[1].available_at.minute + 3))
        intent = self._intent()
        self.broker.submit(intent, EVENTS[0])
        self.assertFalse(self.broker.process(Group.HOLD, stale).ok)
        disabled_config = replace(CONFIG, rules=replace(CONFIG.rules, enabled=False))
        disabled_broker = Broker(self.ledger, disabled_config)
        other = replace(intent, id="disabled-order", group=Group.FIXED)
        self.assertFalse(disabled_broker.submit(other, EVENTS[0]).ok)

    def test_rebate_rounding_never_creates_negative_fee(self):
        rebate_config = replace(CONFIG, rules=replace(CONFIG.rules, taker_rate=Decimal("-0.001")))
        broker = Broker(self.ledger, rebate_config)
        intent = self._intent(group=Group.FIXED)
        broker.submit(intent, EVENTS[0])
        fill = broker.process(Group.FIXED, EVENTS[1]).value[0]
        self.assertEqual(fill.fee_jpy, Decimal("-1"))

    def test_price_bound_and_exposure_limit(self):
        restricted = replace(CONFIG, policy=replace(CONFIG.policy, max_order_jpy=Decimal("500")))
        broker = Broker(self.ledger, restricted)
        intent = self._intent(group=Group.FIXED)
        self.assertFalse(broker.submit(intent, EVENTS[0]).ok)
        high_price = replace(EVENTS[1], ask=Decimal("100000000"))
        self.broker.submit(intent, EVENTS[0])
        self.assertEqual(self.broker.process(Group.FIXED, high_price).value, ())

    def test_nonnegative_balances_after_execution(self):
        intent = self._intent(qty="0.0001")
        self.broker.submit(intent, EVENTS[0])
        self.broker.process(Group.HOLD, EVENTS[1])
        portfolio = self.ledger.portfolio(CONFIG.run_id, Group.HOLD)
        self.assertGreaterEqual(portfolio.cash, Decimal("0"))
        self.assertGreaterEqual(portfolio.inventory, Decimal("0"))
        self.assertTrue(self.ledger.reconcile(CONFIG.run_id).ok)


if __name__ == "__main__":
    unittest.main()
