import tempfile
import unittest
from dataclasses import replace
from decimal import Decimal
from pathlib import Path

from oikos.broker import Broker
from oikos.data import load_config, load_frozen
from oikos.domain import Group, Mode, OrderIntent, OrderStatus, Side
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
        expensive = replace(EVENTS[1], ask=Decimal("1000000000"), ask_qty=Decimal("1"))
        intent = self._intent(qty="0.001")
        result = self.broker.submit(intent, expensive)
        self.assertFalse(result.ok)
        portfolio = self.ledger.portfolio(CONFIG.run_id, Group.HOLD)
        self.assertEqual(portfolio.cash, Decimal("10000"))
        self.assertEqual(portfolio.reserved_cash, Decimal("0"))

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
