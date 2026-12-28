import json
import tempfile
import unittest
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from oikos.broker import Broker
from oikos.data import canonical_json, load_config, load_frozen
from oikos.domain import Decision, Group, Mode, OrderIntent, OrderStatus, RuntimeState, Side
from oikos.ledger import Ledger


ROOT = Path(__file__).parent
EVENTS = load_frozen(ROOT / "fixtures" / "market.json").value
CONFIG = load_config(ROOT / "fixtures" / "policy.json", Mode.BACKTEST, "ledger-test", "synthetic-btc-jpy-v1").value


class LedgerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=ROOT)
        self.db = Path(self.temp.name) / "ledger.sqlite3"
        self.ledger = Ledger(self.db)
        self.assertTrue(self.ledger.initialize(CONFIG, tuple(Group)))

    def tearDown(self):
        self.ledger.close()
        self.temp.cleanup()

    def _intent(self, group=Group.HOLD, intent_id="intent-1", event=EVENTS[0], side=Side.BUY, qty="0.0001"):
        return OrderIntent(intent_id, CONFIG.run_id, group, event.id, side, Decimal(qty), None,
                           event.available_at, OrderStatus.INTENT_RECORDED)

    @staticmethod
    def _base_snapshot_payload(event):
        raw = json.loads(canonical_json(event))
        raw.pop("provenance", None)
        return json.dumps(raw, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    def _persist_base_snapshot_payload(self, event):
        self.assertTrue(
            self.ledger.apply_event(CONFIG.run_id, Group.CASH, event, (), ()).ok
        )
        payload = self._base_snapshot_payload(event)
        self.ledger.connection.execute(
            "UPDATE market_snapshot SET payload=? "
            "WHERE run_id=? AND group_id=? AND event_id=?",
            (payload, CONFIG.run_id, Group.CASH.value, event.id),
        )
        return payload

    def test_base_snapshot_without_provenance_is_idempotent_without_rewrite(self):
        event = EVENTS[0]
        legacy_payload = self._persist_base_snapshot_payload(event)

        saved = self.ledger.event_fills(CONFIG.run_id, Group.CASH, event)
        duplicate = self.ledger.apply_event(CONFIG.run_id, Group.CASH, event, (), ())
        broker_duplicate = Broker(self.ledger, CONFIG).process(Group.CASH, event)

        self.assertTrue(saved.ok, saved)
        self.assertEqual(saved.value, ())
        self.assertTrue(duplicate.ok, duplicate)
        self.assertTrue(broker_duplicate.ok, broker_duplicate)
        self.assertEqual(
            self.ledger.connection.execute(
                "SELECT payload FROM market_snapshot WHERE run_id=? AND group_id=? "
                "AND event_id=?",
                (CONFIG.run_id, Group.CASH.value, event.id),
            ).fetchone()["payload"],
            legacy_payload,
        )
        self.assertEqual(self.ledger.checkpoint(CONFIG.run_id, Group.CASH), event.id)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.PAPER_ACTIVE)

    def test_base_snapshot_still_conflicts_with_nonempty_provenance(self):
        event = EVENTS[0]
        legacy_payload = self._persist_base_snapshot_payload(event)
        changed = replace(event, provenance=(("provider", "mock"),))

        saved = self.ledger.event_fills(CONFIG.run_id, Group.CASH, changed)
        duplicate = self.ledger.apply_event(CONFIG.run_id, Group.CASH, changed, (), ())
        broker_duplicate = Broker(self.ledger, CONFIG).process(Group.CASH, changed)
        changed_economics = replace(event, ask=event.ask + Decimal("1"))
        economics_conflict = self.ledger.apply_event(
            CONFIG.run_id, Group.CASH, changed_economics, (), ()
        )

        self.assertEqual(saved.code, "CONFLICT")
        self.assertEqual(duplicate.code, "CONFLICT")
        self.assertEqual(broker_duplicate.code, "CONFLICT")
        self.assertEqual(economics_conflict.code, "CONFLICT")
        self.assertEqual(
            self.ledger.connection.execute(
                "SELECT payload FROM market_snapshot WHERE run_id=? AND group_id=? "
                "AND event_id=?",
                (CONFIG.run_id, Group.CASH.value, event.id),
            ).fetchone()["payload"],
            legacy_payload,
        )
        self.assertEqual(self.ledger.checkpoint(CONFIG.run_id, Group.CASH), event.id)
        self.assertEqual(
            self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION
        )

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

    def test_uri_shaped_database_path_is_used_as_a_literal_filename(self):
        path = Path(self.temp.name) / "file:ledger.sqlite3?mode=memory&cache=shared"
        ledger = Ledger(path)
        try:
            self.assertTrue(path.is_file())
            self.assertTrue(ledger.initialize(CONFIG, tuple(Group)).ok)
            self.assertEqual(ledger.state(CONFIG.run_id), RuntimeState.PAPER_ACTIVE)
        finally:
            ledger.close()

    def test_ledger_rejects_database_paths_outside_working_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            external = Path(directory) / "outside.sqlite3"

            with self.assertRaisesRegex(ValueError, "current working directory"):
                Ledger(external)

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
        self.assertTrue(self.ledger.initialize(CONFIG, tuple(Group)).ok)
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
        self.assertEqual(
            self.ledger.connection.execute(
                "SELECT COUNT(*) AS count FROM market_snapshot"
            ).fetchone()["count"],
            0,
        )

    def test_duplicate_checkpoint_with_conflicting_snapshot_halts(self):
        self.assertTrue(self.ledger.apply_event(CONFIG.run_id, Group.CASH, EVENTS[0], (), ()).ok)
        conflicting = replace(EVENTS[0], close=Decimal("1"))
        result = self.ledger.apply_event(CONFIG.run_id, Group.CASH, conflicting, (), ())
        self.assertFalse(result.ok)
        self.assertEqual(self.ledger.checkpoint(CONFIG.run_id, Group.CASH), EVENTS[0].id)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)

    def test_checkpoint_compares_instants_not_timestamp_strings(self):
        earlier = EVENTS[0]
        offset = timezone(timedelta(hours=-1))
        later = replace(
            EVENTS[1],
            event_at=EVENTS[1].event_at.astimezone(offset),
            available_at=EVENTS[1].available_at.astimezone(offset),
            ingested_at=EVENTS[1].ingested_at.astimezone(offset),
        )
        self.assertTrue(
            self.ledger.apply_event(CONFIG.run_id, Group.CASH, earlier, (), ()).ok
        )
        applied = self.ledger.apply_event(CONFIG.run_id, Group.CASH, later, (), ())

        self.assertTrue(applied.ok, applied)
        self.assertEqual(self.ledger.checkpoint(CONFIG.run_id, Group.CASH), later.id)

    def test_transition_rejects_intent_from_another_group_atomically(self):
        intent = self._intent(group=Group.CASH, intent_id="foreign-group-intent")
        self.assertTrue(self.ledger.record_intent(intent, Decimal("2000")).ok)

        result = self.ledger.apply_event(
            CONFIG.run_id,
            Group.HOLD,
            EVENTS[1],
            (),
            ((intent.id, OrderStatus.CANCELED),),
        )

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "CONFLICT")
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.OPEN)
        self.assertEqual(self.ledger.reservation(intent.id)[0], Decimal("2000"))
        self.assertIsNone(self.ledger.checkpoint(CONFIG.run_id, Group.HOLD))

    def test_second_ledger_cannot_initialize_same_run_writer(self):
        second = Ledger(self.db)
        try:
            result = second.initialize(CONFIG, tuple(Group))

            self.assertFalse(result.ok)
            self.assertEqual(result.code, "CONFLICT")
            blocked = second.record_intent(
                self._intent(intent_id="bypass-writer-lock"),
                Decimal("2000"),
            )
            self.assertFalse(blocked.ok)
            self.assertEqual(blocked.code, "CONFLICT")
            paused = second.set_state(CONFIG.run_id, RuntimeState.PAPER_PAUSED, "second writer")
            self.assertFalse(paused.ok)
            self.assertEqual(paused.code, "CONFLICT")
            self.assertEqual(
                self.ledger.record_decision(
                    CONFIG.run_id,
                    Decision(Group.CASH, EVENTS[0].id, "HOLD", "WRITER_TEST", None),
                ).code,
                "OK",
            )
        finally:
            second.close()

    def test_transaction_requires_explicit_owned_run_id(self):
        with self.assertRaises(TypeError):
            with self.ledger.transaction():
                pass
        with self.assertRaisesRegex(RuntimeError, "active run writer ownership"):
            with self.ledger.transaction("unowned-run"):
                pass

    def test_failed_initialize_releases_only_its_new_writer_lock(self):
        self.ledger.close()
        failed = Ledger(self.db)
        changed = replace(CONFIG, dataset_id="different-dataset")
        rejected = failed.initialize(changed, tuple(Group))
        self.assertFalse(rejected.ok)

        retry = Ledger(self.db)
        try:
            acquired = retry.initialize(CONFIG, tuple(Group))

            self.assertTrue(acquired.ok, acquired)
        finally:
            retry.close()
            failed.close()

    def test_conflicting_intent_halts(self):
        intent = self._intent()
        self.assertTrue(self.ledger.record_intent(intent, Decimal("2000")).ok)
        conflict = self._intent(qty="0.0002")
        self.assertFalse(self.ledger.record_intent(conflict, Decimal("2000")).ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)

    def test_crash_before_commit_rolls_back_all_state(self):
        before = self.ledger.portfolio(CONFIG.run_id, Group.HOLD)

        def simulate_crash():
            with self.ledger.transaction(CONFIG.run_id) as connection:
                connection.execute("UPDATE portfolio SET cash='1' WHERE run_id=? AND group_id=?",
                                   (CONFIG.run_id, Group.HOLD.value))
                raise RuntimeError("simulated crash before commit")

        with self.assertRaises(RuntimeError):
            simulate_crash()
        self.ledger.close()
        self.ledger = Ledger(self.db)
        self.assertTrue(self.ledger.initialize(CONFIG, tuple(Group)).ok)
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
        self.assertTrue(self.ledger.initialize(CONFIG, tuple(Group)).ok)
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
        self.assertTrue(self.ledger.initialize(CONFIG, tuple(Group)).ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.PAPER_PAUSED)
        self.assertTrue(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_ACTIVE, "owner resume").ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.PAPER_ACTIVE)

    def test_stale_resume_cannot_overwrite_config_mismatch_halt(self):
        self.assertTrue(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_PAUSED, "owner pause").ok)
        other = Ledger(self.db)
        changed = replace(CONFIG, dataset_id="changed-dataset")
        original_transaction = self.ledger.transaction
        injected = False

        @contextmanager
        def halt_before_resume_transaction(run_id):
            nonlocal injected
            if not injected:
                injected = True
                mismatch = self.ledger.initialize(changed, tuple(Group))
                self.assertFalse(mismatch.ok)
            with original_transaction(run_id) as db:
                yield db

        self.ledger.transaction = halt_before_resume_transaction
        result = self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_ACTIVE, "stale resume")

        self.assertTrue(injected)
        self.assertFalse(result.ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)
        self.assertEqual(self.ledger.state_reason(CONFIG.run_id), "run config identity mismatch")
        other.close()

    def test_resume_halts_on_incomplete_checkpoint(self):
        applied = self.ledger.apply_event(CONFIG.run_id, Group.HOLD, EVENTS[0], (), ())
        self.assertTrue(applied.ok, applied)
        self.assertTrue(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_PAUSED, "pause").ok)

        result = self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_ACTIVE, "resume")

        self.assertFalse(result.ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)
        self.assertIn("incomplete checkpoint", self.ledger.state_reason(CONFIG.run_id))

    def test_config_mismatch_does_not_replace_existing_data_halt(self):
        self.assertTrue(
            self.ledger.set_state(CONFIG.run_id, RuntimeState.HALTED_DATA, "original data halt").ok
        )
        changed = replace(CONFIG, dataset_id="changed-dataset")

        result = self.ledger.initialize(changed, tuple(Group))

        self.assertFalse(result.ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_DATA)
        self.assertEqual(self.ledger.state_reason(CONFIG.run_id), "original data halt")

    def test_reapplying_current_runtime_state_is_idempotent(self):
        self.assertTrue(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_ACTIVE, "already active").ok)
        self.assertTrue(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_PAUSED, "pause").ok)
        self.assertTrue(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_PAUSED, "already paused").ok)

    def test_duplicate_decision_is_idempotent_and_conflicting_decision_is_rejected(self):
        decision = Decision(Group.HOLD, EVENTS[0].id, "HOLD", "SAME", None)

        self.assertTrue(self.ledger.record_decision(CONFIG.run_id, decision).ok)
        self.assertTrue(self.ledger.record_decision(CONFIG.run_id, decision).ok)

        conflict = replace(decision, reason="DIFFERENT")
        result = self.ledger.record_decision(CONFIG.run_id, conflict)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "CONFLICT")
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)

    def test_duplicate_equity_is_idempotent_and_conflicting_equity_is_rejected(self):
        event = EVENTS[0]

        self.assertTrue(
            self.ledger.record_equity(CONFIG.run_id, Group.HOLD, event, Decimal("9999000")).ok
        )
        self.assertTrue(
            self.ledger.record_equity(CONFIG.run_id, Group.HOLD, event, Decimal("9999000")).ok
        )

        conflict = self.ledger.record_equity(CONFIG.run_id, Group.HOLD, event, Decimal("9999001"))

        self.assertFalse(conflict.ok)
        self.assertEqual(conflict.code, "CONFLICT")
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)

    def test_pause_cancels_open_order_and_releases_its_reservation(self):
        intent = self._intent()
        self.assertTrue(self.ledger.record_intent(intent, Decimal("2000")).ok)

        paused = self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_PAUSED, "owner pause")

        self.assertTrue(paused.ok, paused)
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.CANCELED)
        self.assertEqual(self.ledger.reservation(intent.id), (Decimal(0), Decimal(0)))
        self.assertEqual(self.ledger.portfolio(CONFIG.run_id, Group.HOLD).reserved_cash, Decimal(0))

    def test_unknown_and_halted_states_cannot_be_resumed_by_pause_toggle(self):
        intent = self._intent()
        self.ledger.record_intent(intent)
        self.assertTrue(self.ledger.transition(intent.id, OrderStatus.UNKNOWN).ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)
        self.assertFalse(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_PAUSED, "try bypass").ok)
        self.assertFalse(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_ACTIVE, "try resume").ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)

    def test_resume_reconciles_before_clearing_pause(self):
        self.assertTrue(self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_PAUSED, "pause").ok)
        self.ledger.connection.execute(
            "UPDATE portfolio SET cash='1' WHERE run_id=? AND group_id=?",
            (CONFIG.run_id, Group.HOLD.value),
        )
        result = self.ledger.set_state(CONFIG.run_id, RuntimeState.PAPER_ACTIVE, "resume")
        self.assertFalse(result.ok)
        self.assertEqual(self.ledger.state(CONFIG.run_id), RuntimeState.HALTED_RECONCILIATION)

    def test_pause_respects_policy_when_cancel_on_pause_is_disabled(self):
        config = replace(CONFIG, run_id="keep-open", policy=replace(CONFIG.policy, cancel_on_pause=False))
        self.assertTrue(self.ledger.initialize(config, tuple(Group)).ok)
        intent = self._intent(intent_id="keep-open-intent")
        intent = replace(intent, run_id="keep-open")
        self.assertTrue(self.ledger.record_intent(intent, Decimal("2000")).ok)
        self.assertTrue(self.ledger.set_state("keep-open", RuntimeState.PAPER_PAUSED, "pause").ok)
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.OPEN)
        self.assertEqual(self.ledger.reservation(intent.id), (Decimal("2000"), Decimal("0")))

    def test_terminal_state_cannot_regress(self):
        intent = self._intent()
        self.ledger.record_intent(intent)
        self.assertTrue(self.ledger.transition(intent.id, OrderStatus.CANCELED).ok)
        self.assertFalse(self.ledger.transition(intent.id, OrderStatus.OPEN).ok)
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.CANCELED)

    def test_filled_transition_requires_complete_committed_quantity(self):
        intent = self._intent()
        self.ledger.record_intent(intent, Decimal("2000"))
        result = self.ledger.apply_event(CONFIG.run_id, Group.HOLD, EVENTS[1], (),
                                         ((intent.id, OrderStatus.FILLED),))
        self.assertFalse(result.ok)
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.OPEN)
        self.assertIsNone(self.ledger.checkpoint(CONFIG.run_id, Group.HOLD))

    def test_standalone_filled_transition_cannot_release_unspent_reservation(self):
        intent = self._intent()
        self.ledger.record_intent(intent, Decimal("2000"))
        result = self.ledger.transition(intent.id, OrderStatus.FILLED)
        self.assertFalse(result.ok)
        self.assertEqual(self.ledger.get_intent(intent.id).status, OrderStatus.OPEN)
        self.assertEqual(self.ledger.reservation(intent.id), (Decimal("2000"), Decimal("0")))

    def _fill(self, intent, fill_id):
        from oikos.domain import Fill
        return Fill(fill_id, intent.id, EVENTS[1].id, Decimal("0.0001"), Decimal("10030020"),
                    Decimal("2"), EVENTS[1].available_at)


if __name__ == "__main__":
    unittest.main()
