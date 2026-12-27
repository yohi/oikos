import tempfile
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from oikos.data import load_config, load_frozen
from oikos.domain import Group, Mode, OrderIntent, OrderStatus, RuntimeState, Side
from oikos.ledger import Ledger


ROOT = Path(__file__).parent
EVENTS = load_frozen(ROOT / "fixtures" / "market.json").value
CONFIG = load_config(ROOT / "fixtures" / "policy.json", Mode.BACKTEST, "ledger-test", "synthetic-btc-jpy-v1").value


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.db = Path(self.temp.name) / "ledger.sqlite3"
        self.ledger = Ledger(self.db)
        self.assertTrue(self.ledger.initialize(CONFIG, tuple(Group)))

    def tearDown(self):
        self.ledger.close()
        self.temp.cleanup()

    def _intent(self, group=Group.HOLD, intent_id="intent-1", event=EVENTS[0], side=Side.BUY, qty="0.0001"):
        return OrderIntent(intent_id, CONFIG.run_id, group, event.id, side, Decimal(qty), None,
                           event.available_at, OrderStatus.INTENT_RECORDED)

    def test_four_groups_once_and_config_mismatch_halts(self):
        for group in Group:
            portfolio = self.ledger.portfolio(CONFIG.run_id, group)
            self.assertEqual(portfolio.cash, Decimal("10000"))
            self.assertEqual(portfolio.inventory, Decimal("0"))
        self.assertTrue(self.ledger.initialize(CONFIG, tuple(Group)))
        changed = load_config(ROOT / "fixtures" / "policy.json", Mode.BACKTEST, "ledger-test", "different").value
        self.assertFalse(self.ledger.initialize(changed, tuple(Group)).ok)
        self.ledger.close()
        self.ledger = Ledger(self.db)
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.CASH).cash, Decimal("10000"))

    def test_isolated_reservations(self):
        intent = self._intent()
        self.assertTrue(self.ledger.record_intent(intent, Decimal("2000"), Decimal("0")).ok)
        hold = self.ledger.portfolio(CONFIG.run_id, Group.HOLD)
        cash = self.ledger.portfolio(CONFIG.run_id, Group.CASH)
        self.assertEqual(hold.reserved_cash, Decimal("2000"))
        self.assertEqual(cash.reserved_cash, Decimal("0"))
        self.ledger.close()
        self.ledger = Ledger(self.db)
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).reserved_cash, Decimal("2000"))
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.CASH).cash, Decimal("10000"))

    def test_atomic_fill_checkpoint_and_duplicate_fill_exactly_once(self):
        intent = self._intent()
        self.assertTrue(self.ledger.record_intent(intent, Decimal("2000")).ok)
        fill = self._fill(intent, "fill-1")
        applied = self.ledger.apply_event(CONFIG.run_id, Group.HOLD, EVENTS[1], (fill,),
                                          ((intent.id, OrderStatus.FILLED),))
        self.assertTrue(applied.ok, applied)
        self.assertTrue(self.ledger.apply_event(CONFIG.run_id, Group.HOLD, EVENTS[1], (fill,),
                                                ((intent.id, OrderStatus.FILLED),)).ok)
        self.ledger.close()
        self.ledger = Ledger(self.db)
        portfolio = self.ledger.portfolio(CONFIG.run_id, Group.HOLD)
        self.assertEqual(portfolio.inventory, Decimal("0.0001"))
        self.assertEqual(portfolio.cash, Decimal("8994"))
        self.assertEqual(portfolio.reserved_cash, Decimal("0"))
        self.assertEqual(self.ledger.checkpoint(CONFIG.run_id, Group.HOLD), EVENTS[1].id)
        self.assertTrue(self.ledger.reconcile(CONFIG.run_id).ok)

    def test_rejected_fill_rolls_back_event_reservation_and_projection(self):
        intent = self._intent()
        self.ledger.record_intent(intent, Decimal("2000"))
        invalid = self._fill(intent, "bad-fill")
        invalid = invalid.__class__(**{**invalid.__dict__, "snapshot_id": EVENTS[0].id})
        result = self.ledger.apply_event(CONFIG.run_id, Group.HOLD, EVENTS[1], (invalid,),
                                         ((intent.id, OrderStatus.FILLED),))
        self.assertFalse(result.ok)
        self.assertIsNone(self.ledger.checkpoint(CONFIG.run_id, Group.HOLD))
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).cash, Decimal("10000"))
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).reserved_cash, Decimal("2000"))
        self.assertEqual(self.ledger.connection.execute("SELECT COUNT(*) FROM market_snapshot").fetchone()[0], 0)

    def test_conflicting_intent_halts(self):
        intent = self._intent()
        self.assertTrue(self.ledger.record_intent(intent, Decimal("2000")).ok)
        conflict = self._intent(qty="0.0002")
        self.assertFalse(self.ledger.record_intent(conflict, Decimal("2000")).ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)

    def test_crash_before_commit_rolls_back_all_state(self):
        before = self.ledger.portfolio(CONFIG.run_id, Group.HOLD)
        with self.assertRaises(RuntimeError):
            with self.ledger.transaction() as connection:
                connection.execute("UPDATE portfolio SET cash='1' WHERE run_id=? AND group_id=?",
                                   (CONFIG.run_id, Group.HOLD.value))
                raise RuntimeError("simulated crash before commit")
        self.ledger.close()
        self.ledger = Ledger(self.db)
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD), before)
        self.assertIsNone(self.ledger.checkpoint(CONFIG.run_id, Group.HOLD))
        self.assertTrue(self.ledger.reconcile(CONFIG.run_id).ok)

    def test_crash_after_commit_before_ack_survives_reopen(self):
        intent = self._intent()
        self.ledger.record_intent(intent, Decimal("2000"))
        fill = self._fill(intent, "fill-post-commit")
        self.ledger.apply_event(CONFIG.run_id, Group.HOLD, EVENTS[1], (fill,),
                                ((intent.id, OrderStatus.FILLED),))
        self.ledger.close()
        self.ledger = Ledger(self.db)
        self.assertEqual(self.ledger.checkpoint(CONFIG.run_id, Group.HOLD), EVENTS[1].id)
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).inventory, Decimal("0.0001"))
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).cash, Decimal("8994"))

    def test_restart_unfinished_intent_remains_reserved(self):
        intent = self._intent()
        self.ledger.record_intent(intent, Decimal("2000"))
        self.ledger.close()
        self.ledger = Ledger(self.db)
        self.assertEqual(tuple(item.id for item in self.ledger.open_intents(CONFIG.run_id, Group.HOLD)), (intent.id,))
        portfolio = self.ledger.portfolio(CONFIG.run_id, Group.HOLD)
        self.assertEqual(portfolio.reserved_cash, Decimal("2000"))
        self.assertIsNone(self.ledger.checkpoint(CONFIG.run_id, Group.HOLD))
        self.assertTrue(self.ledger.reconcile(CONFIG.run_id).ok)

    def test_projection_mismatch_halts(self):
        self.ledger.connection.execute("UPDATE portfolio SET cash='9999' WHERE run_id=? AND group_id=?",
                                       (CONFIG.run_id, Group.CASH.value))
        result = self.ledger.reconcile(CONFIG.run_id)
        self.assertFalse(result.ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)
        self.ledger.close()
        self.ledger = Ledger(self.db)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)

    def test_durable_pause_and_resume(self):
        self.assertTrue(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_PAUSED, "owner pause").ok)
        self.ledger.close()
        self.ledger = Ledger(self.db)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.PAPER_PAUSED)
        self.assertTrue(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_ACTIVE, "owner resume").ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.PAPER_ACTIVE)

    def test_terminal_state_cannot_regress(self):
        intent = self._intent()
        self.ledger.record_intent(intent)
        self.assertTrue(self.ledger.transition(intent.id, OrderStatus.CANCELED).ok)
        self.assertFalse(self.ledger.transition(intent.id, OrderStatus.OPEN).ok)
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.CANCELED)

    def _fill(self, intent, fill_id):
        from oikos.domain import Fill
        return Fill(fill_id, intent.id, EVENTS[1].id, Decimal("0.0001"), Decimal("10030020"),
                    Decimal("2"), EVENTS[1].available_at)


if __name__ == "__main__":
    unittest.main()
