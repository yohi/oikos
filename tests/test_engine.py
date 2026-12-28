import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from oikos.data import (
    dataset_digest,
    load_config,
    load_frozen,
    load_frozen_dataset,
    save_frozen_dataset,
)
from oikos.domain import Decision, Group, Mode, RuntimeState
from oikos.engine import Engine
from oikos.ledger import Ledger


ROOT = Path(__file__).parent
EVENTS = load_frozen(ROOT / "fixtures" / "market.json").value
POLICY = ROOT / "fixtures" / "policy.json"


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=ROOT)
        self.directory = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def _run(self, mode, run_id, db_path, events=EVENTS):
        config = load_config(POLICY, mode, run_id, "synthetic-btc-jpy-v1").value
        ledger = Ledger(db_path)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)
        result = engine.run(events)
        self.assertTrue(result.ok, result)
        return ledger, engine

    def test_backtest_and_replay_have_equivalent_economics(self):
        backtest, _ = self._run(Mode.BACKTEST, "backtest", self.directory / "backtest.sqlite3")
        replay, _ = self._run(Mode.REPLAY, "replay", self.directory / "replay.sqlite3")
        for group in (Group.CASH, Group.HOLD, Group.FIXED):
            self.assertEqual(backtest.portfolio("backtest", group), replay.portfolio("replay", group))
        for group in (Group.HOLD, Group.FIXED):
            self.assertEqual(
                tuple((fill.snapshot_id, fill.qty, fill.price, fill.fee_jpy) for fill in backtest.fills("backtest", group)),
                tuple((fill.snapshot_id, fill.qty, fill.price, fill.fee_jpy) for fill in replay.fills("replay", group)),
            )
        backtest.close()
        replay.close()

    def test_replay_uses_clock_contract_bound_to_variable_interval_dataset(self):
        config = load_config(
            POLICY, Mode.REPLAY, "variable-clock", "synthetic-btc-jpy-v1"
        ).value
        events = tuple(
            replace(
                event,
                event_at=EVENTS[0].event_at + timedelta(seconds=30 * index),
                available_at=event.available_at
                + (EVENTS[0].event_at + timedelta(seconds=30 * index) - event.event_at),
                ingested_at=event.ingested_at
                + (EVENTS[0].event_at + timedelta(seconds=30 * index) - event.event_at),
            )
            for index, event in enumerate(EVENTS)
        )
        ledger = Ledger(self.directory / "variable-clock.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)

        result = Engine(config, ledger).run(
            events,
            clock_contract={
                "expected_interval_seconds": None,
                "max_gap_seconds": 120,
            },
        )

        self.assertTrue(result.ok, result)
        self.assertEqual(ledger.checkpoint(config.run_id, Group.CASH), events[-1].id)
        ledger.close()

    def test_no_lookahead_and_only_later_event_can_fill(self):
        ledger, _ = self._run(Mode.BACKTEST, "causal", self.directory / "causal.sqlite3", EVENTS)
        self.assertTrue(any(fill.snapshot_id == EVENTS[1].id for fill in ledger.fills("causal")))
        self.assertFalse(any(fill.snapshot_id == EVENTS[0].id for fill in ledger.fills("causal")))
        ledger.close()

    def test_invalid_event_durably_halts_without_advancing_checkpoint(self):
        config = load_config(POLICY, Mode.BACKTEST, "invalid-event", "synthetic-btc-jpy-v1").value
        ledger = Ledger(self.directory / "invalid-event.sqlite3")
        ledger.initialize(config, tuple(Group))
        engine = Engine(config, ledger)
        invalid = replace(EVENTS[1], available_at=EVENTS[1].available_at.replace(year=2030))
        result = engine.run((EVENTS[0], invalid))
        self.assertFalse(result.ok)
        self.assertEqual(ledger.state("invalid-event"), RuntimeState.HALTED_DATA)
        self.assertEqual(ledger.checkpoint("invalid-event", Group.CASH), EVENTS[0].id)
        ledger.close()

    def test_conflicting_duplicate_durably_halts(self):
        config = load_config(POLICY, Mode.BACKTEST, "conflicting-event", "synthetic-btc-jpy-v1").value
        ledger = Ledger(self.directory / "conflicting-event.sqlite3")
        ledger.initialize(config, tuple(Group))
        engine = Engine(config, ledger)
        result = engine.run((EVENTS[0], replace(EVENTS[0], close=EVENTS[0].close + 1)))
        self.assertFalse(result.ok)
        self.assertEqual(ledger.state("conflicting-event"), RuntimeState.HALTED_DATA)
        self.assertEqual(ledger.checkpoint("conflicting-event", Group.CASH), EVENTS[0].id)
        ledger.close()

    def test_wrong_pair_durably_halts(self):
        config = load_config(POLICY, Mode.BACKTEST, "wrong-pair", "synthetic-btc-jpy-v1").value
        ledger = Ledger(self.directory / "wrong-pair.sqlite3")
        ledger.initialize(config, tuple(Group))
        engine = Engine(config, ledger)
        wrong = replace(EVENTS[0], pair="other_jpy")
        self.assertFalse(engine.run((wrong,)).ok)
        self.assertEqual(ledger.state("wrong-pair"), RuntimeState.HALTED_DATA)
        self.assertIsNone(ledger.checkpoint("wrong-pair", Group.CASH))
        ledger.close()

    def test_cash_hold_fixed_and_ai_select_behavior(self):
        ledger, _ = self._run(Mode.BACKTEST, "groups", self.directory / "groups.sqlite3")
        self.assertEqual(ledger.fills("groups", Group.CASH), ())
        self.assertGreaterEqual(len(ledger.fills("groups", Group.HOLD)), 1)
        self.assertGreaterEqual(len(ledger.fills("groups", Group.FIXED)), 1)
        self.assertEqual(ledger.fills("groups", Group.AI_SELECT), ())
        self.assertEqual(ledger.decisions("groups", Group.AI_SELECT)[0]["reason"], "NO_PROPOSAL")
        ledger.close()

    def test_infeasible_hold_is_reported_not_fabricated(self):
        tiny = load_config(POLICY, Mode.BACKTEST, "tiny", "synthetic-btc-jpy-v1").value
        tiny = tiny.__class__(tiny.run_id, tiny.mode, tiny.dataset_id,
                              tiny.rules.__class__(**{**tiny.rules.__dict__, "min_qty": tiny.rules.max_qty}),
                              tiny.policy, tiny.catalog_version, tiny.simulator_version)
        ledger = Ledger(self.directory / "tiny.sqlite3")
        ledger.initialize(tiny, tuple(Group))
        engine = Engine(tiny, ledger)
        self.assertTrue(engine.run(EVENTS).ok)
        decisions = ledger.decisions("tiny", Group.HOLD)
        self.assertIn("INFEASIBLE", " ".join(item["reason"] for item in decisions))
        self.assertEqual(ledger.fills("tiny", Group.HOLD), ())
        ledger.close()

    def test_fixed_zero_target_without_inventory_is_not_infeasible(self):
        ledger, _ = self._run(Mode.BACKTEST, "fixed-zero", self.directory / "fixed-zero.sqlite3", EVENTS[:3])
        decisions = ledger.decisions("fixed-zero", Group.FIXED)
        self.assertEqual(decisions[-1]["reason"], "TARGET_ALREADY_SATISFIED")
        ledger.close()

    def test_fixed_target_within_precision_is_not_infeasible(self):
        ledger, _ = self._run(Mode.BACKTEST, "fixed-precision", self.directory / "fixed-precision.sqlite3")
        reasons = {item["event_id"]: item["reason"] for item in ledger.decisions("fixed-precision", Group.FIXED)}
        self.assertEqual(reasons["m-005"], "TARGET_WITHIN_PRECISION")
        ledger.close()

    def test_target_buy_shrinks_to_largest_fee_inclusive_feasible_quantity(self):
        config = load_config(POLICY, Mode.BACKTEST, "fee-fit", "synthetic-btc-jpy-v1").value
        config = replace(
            config,
            rules=replace(
                config.rules,
                min_qty=Decimal("1"),
                qty_step=Decimal("1"),
                max_qty=Decimal("20"),
                price_step=Decimal("1"),
                taker_rate=Decimal("0.001"),
            ),
            policy=replace(
                config.policy,
                max_order_jpy=Decimal("10000"),
                max_exposure_jpy=Decimal("10000"),
                max_slippage_bps=Decimal("0"),
            ),
        )
        event = replace(
            EVENTS[0],
            bid=Decimal("999"),
            ask=Decimal("1000"),
            bid_qty=Decimal("20"),
            ask_qty=Decimal("20"),
            close=Decimal("1000"),
        )
        ledger = Ledger(self.directory / "fee-fit.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)
        decision = engine._target_decision(
            Group.HOLD, event, Decision(Group.HOLD, event.id, "TARGET", "TEST_TARGET", Decimal("1"))
        )

        intents = ledger.open_intents(config.run_id, Group.HOLD)
        self.assertEqual(decision.reason, "TEST_TARGET")
        self.assertEqual(len(intents), 1)
        self.assertEqual(intents[0].qty, Decimal("9"))
        self.assertGreater(
            Decimal("10") * Decimal("1000") + engine.broker._fee(Decimal("10"), Decimal("1000")),
            Decimal("10000"),
        )
        self.assertLessEqual(
            intents[0].qty * Decimal("1000") + engine.broker._fee(intents[0].qty, Decimal("1000")),
            Decimal("10000"),
        )
        ledger.close()

    def test_target_sizing_checks_minimum_notional_on_final_quantity(self):
        config = load_config(POLICY, Mode.BACKTEST, "notional-fit", "synthetic-btc-jpy-v1").value
        config = replace(
            config,
            rules=replace(
                config.rules,
                min_qty=Decimal("1"),
                qty_step=Decimal("1"),
                max_qty=Decimal("20"),
                min_notional=Decimal("5000"),
                taker_rate=Decimal("0.001"),
            ),
            policy=replace(config.policy, max_slippage_bps=Decimal("0")),
        )
        event = replace(
            EVENTS[0],
            bid=Decimal("999"),
            ask=Decimal("1000"),
            bid_qty=Decimal("20"),
            ask_qty=Decimal("20"),
            close=Decimal("1000"),
        )
        ledger = Ledger(self.directory / "notional-fit.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)

        decision = Engine(config, ledger)._target_decision(
            Group.HOLD, event, Decision(Group.HOLD, event.id, "TARGET", "TEST_TARGET", Decimal("1"))
        )

        self.assertEqual(decision.reason, "TEST_TARGET")
        self.assertEqual(ledger.open_intents(config.run_id, Group.HOLD)[0].qty, Decimal("9"))
        ledger.close()

    def test_target_buy_reports_order_cap_when_no_minimum_quantity_is_feasible(self):
        config = load_config(POLICY, Mode.BACKTEST, "cap-fit", "synthetic-btc-jpy-v1").value
        config = replace(
            config,
            rules=replace(config.rules, min_qty=Decimal("1"), qty_step=Decimal("1"), max_qty=Decimal("20")),
            policy=replace(config.policy, max_order_jpy=Decimal("500"), max_slippage_bps=Decimal("0")),
        )
        event = replace(
            EVENTS[0],
            bid=Decimal("999"),
            ask=Decimal("1000"),
            bid_qty=Decimal("20"),
            ask_qty=Decimal("20"),
            close=Decimal("1000"),
        )
        ledger = Ledger(self.directory / "cap-fit.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        decision = Engine(config, ledger)._target_decision(
            Group.HOLD, event, Decision(Group.HOLD, event.id, "TARGET", "TEST_TARGET", Decimal("1"))
        )

        self.assertEqual(decision.reason, "INFEASIBLE_LIMIT_EXCEEDED")
        self.assertEqual(ledger.open_intents(config.run_id, Group.HOLD), ())
        ledger.close()

    def test_target_buy_reports_exposure_cap_when_no_minimum_quantity_is_feasible(self):
        config = load_config(POLICY, Mode.BACKTEST, "exposure-fit", "synthetic-btc-jpy-v1").value
        config = replace(
            config,
            rules=replace(config.rules, min_qty=Decimal("1"), qty_step=Decimal("1"), max_qty=Decimal("20")),
            policy=replace(
                config.policy,
                max_order_jpy=Decimal("10000"),
                max_exposure_jpy=Decimal("500"),
                max_slippage_bps=Decimal("0"),
            ),
        )
        event = replace(
            EVENTS[0],
            bid=Decimal("999"),
            ask=Decimal("1000"),
            bid_qty=Decimal("20"),
            ask_qty=Decimal("20"),
            close=Decimal("1000"),
        )
        ledger = Ledger(self.directory / "exposure-fit.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        decision = Engine(config, ledger)._target_decision(
            Group.HOLD, event, Decision(Group.HOLD, event.id, "TARGET", "TEST_TARGET", Decimal("1"))
        )

        self.assertEqual(decision.reason, "INFEASIBLE_LIMIT_EXCEEDED")
        self.assertEqual(ledger.open_intents(config.run_id, Group.HOLD), ())
        ledger.close()

    def test_target_buy_is_clamped_to_instrument_maximum_quantity(self):
        config = load_config(POLICY, Mode.BACKTEST, "maximum-fit", "synthetic-btc-jpy-v1").value
        config = replace(
            config,
            rules=replace(config.rules, min_qty=Decimal("1"), qty_step=Decimal("1"), max_qty=Decimal("5")),
            policy=replace(
                config.policy,
                max_order_jpy=Decimal("10000"),
                max_exposure_jpy=Decimal("10000"),
                max_slippage_bps=Decimal("0"),
            ),
        )
        event = replace(
            EVENTS[0],
            bid=Decimal("999"),
            ask=Decimal("1000"),
            bid_qty=Decimal("20"),
            ask_qty=Decimal("20"),
            close=Decimal("1000"),
        )
        ledger = Ledger(self.directory / "maximum-fit.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        decision = Engine(config, ledger)._target_decision(
            Group.HOLD, event, Decision(Group.HOLD, event.id, "TARGET", "TEST_TARGET", Decimal("1"))
        )

        self.assertEqual(decision.reason, "TEST_TARGET")
        self.assertEqual(ledger.open_intents(config.run_id, Group.HOLD)[0].qty, Decimal("5"))
        ledger.close()

    def test_restart_does_not_duplicate_fills_or_capital(self):
        db = self.directory / "restart.sqlite3"
        ledger, _ = self._run(Mode.BACKTEST, "restart", db)
        before = ledger.fills("restart")
        balances = {group: ledger.portfolio("restart", group) for group in Group}
        ledger.close()
        ledger, _ = self._run(Mode.BACKTEST, "restart", db)
        self.assertEqual(before, ledger.fills("restart"))
        self.assertEqual(balances, {group: ledger.portfolio("restart", group) for group in Group})
        for group in Group:
            self.assertEqual(ledger.checkpoint("restart", group), EVENTS[-1].id)
        ledger.close()

    def _assert_interrupted_event_halts_on_restart(self, run_id, inject_failure):
        db = self.directory / f"{run_id}.sqlite3"
        config = load_config(POLICY, Mode.BACKTEST, run_id, "synthetic-btc-jpy-v1").value
        ledger = Ledger(db)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)

        inject_failure(engine, ledger)
        with self.assertRaisesRegex(RuntimeError, "injected interruption"):
            engine.run(EVENTS[:1])
        ledger.close()

        reopened = Ledger(db)
        restarted = Engine(config, reopened)
        result = restarted.run(EVENTS[:1])

        self.assertFalse(result.ok)
        self.assertEqual(reopened.state(run_id), RuntimeState.HALTED_RECONCILIATION)
        self.assertEqual(reopened.checkpoint(run_id, Group.CASH), EVENTS[0].id)
        reopened.close()

    def test_restart_halts_if_interrupted_immediately_after_event_commit(self):
        def interrupt(engine, _ledger):
            def fail_decision(*_args):
                raise RuntimeError("injected interruption")

            engine._decision_for = fail_decision

        self._assert_interrupted_event_halts_on_restart("crash-after-event", interrupt)

    def test_restart_halts_if_interrupted_after_intent_before_decision(self):
        def interrupt(_engine, ledger):
            record_decision = ledger.record_decision

            def fail_on_hold(run_id, decision):
                if decision.group is Group.HOLD:
                    raise RuntimeError("injected interruption")
                return record_decision(run_id, decision)

            ledger.record_decision = fail_on_hold

        self._assert_interrupted_event_halts_on_restart("crash-after-intent", interrupt)

    def test_restart_halts_if_interrupted_after_decision_before_equity(self):
        def interrupt(_engine, ledger):
            def fail_equity(*_args):
                raise RuntimeError("injected interruption")

            ledger.record_equity = fail_equity

        self._assert_interrupted_event_halts_on_restart("crash-after-decision", interrupt)

    def _assert_direct_step_halts_incomplete_checkpoint(self, suffix, reuse_engine, same_event):
        db = self.directory / f"direct-step-{suffix}.sqlite3"
        run_id = f"direct-step-{suffix}"
        config = load_config(POLICY, Mode.BACKTEST, run_id, "synthetic-btc-jpy-v1").value
        ledger = Ledger(db)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)
        record_decision = ledger.record_decision

        def interrupt_on_hold(decision_run_id, decision):
            if decision.group is Group.HOLD:
                raise RuntimeError("injected interruption")
            return record_decision(decision_run_id, decision)

        ledger.record_decision = interrupt_on_hold
        with self.assertRaisesRegex(RuntimeError, "injected interruption"):
            engine.run(EVENTS[:1])
        before = (
            ledger.fills(run_id),
            ledger.decisions(run_id),
            ledger.equity_points(run_id, Group.HOLD),
        )
        ledger.close()

        ledger = Ledger(db)
        resumed = engine if reuse_engine else Engine(config, ledger)
        if reuse_engine:
            resumed.ledger = ledger
            resumed.broker.ledger = ledger
        result = resumed.run(EVENTS)

        self.assertFalse(result.ok)
        self.assertEqual(ledger.state(run_id), RuntimeState.HALTED_RECONCILIATION)
        self.assertEqual(
            (ledger.fills(run_id), ledger.decisions(run_id), ledger.equity_points(run_id, Group.HOLD)),
            before,
        )
        ledger.close()

    def test_direct_step_halts_incomplete_checkpoint_on_same_and_new_engines(self):
        cases = (
            ("same-engine-same-event", True, True),
            ("same-engine-later-event", True, False),
            ("new-engine-same-event", False, True),
            ("new-engine-later-event", False, False),
        )
        for suffix, reuse_engine, same_event in cases:
            with self.subTest(suffix=suffix):
                self._assert_direct_step_halts_incomplete_checkpoint(suffix, reuse_engine, same_event)

    def test_restart_after_committed_fill_halts_without_reapplying_fill(self):
        db = self.directory / "crash-after-fill.sqlite3"
        config = load_config(POLICY, Mode.BACKTEST, "crash-after-fill", "synthetic-btc-jpy-v1").value
        ledger = Ledger(db)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)
        original_decision = engine._decision_for

        def interrupt_after_hold_fill(group, event, history):
            if group is Group.HOLD and event.id == EVENTS[1].id:
                raise RuntimeError("injected interruption")
            return original_decision(group, event, history)

        engine._decision_for = interrupt_after_hold_fill
        with self.assertRaisesRegex(RuntimeError, "injected interruption"):
            engine.run(EVENTS)
        committed_fills = ledger.fills(config.run_id, Group.HOLD)
        committed_portfolio = ledger.portfolio(config.run_id, Group.HOLD)
        self.assertEqual(len(committed_fills), 1)
        ledger.close()

        reopened = Ledger(db)
        result = Engine(config, reopened).run(EVENTS)

        self.assertFalse(result.ok)
        self.assertEqual(reopened.state(config.run_id), RuntimeState.HALTED_RECONCILIATION)
        self.assertEqual(reopened.fills(config.run_id, Group.HOLD), committed_fills)
        self.assertEqual(reopened.portfolio(config.run_id, Group.HOLD), committed_portfolio)
        reopened.close()

    def test_restart_projection_mismatch_halts_before_processing(self):
        db = self.directory / "bad-restart.sqlite3"
        ledger, _ = self._run(Mode.BACKTEST, "bad-restart", db)
        ledger.connection.execute(
            "UPDATE portfolio SET cash='1' WHERE run_id=? AND group_id=?",
            ("bad-restart", Group.HOLD.value),
        )
        before = ledger.fills("bad-restart")
        ledger.close()
        config = load_config(POLICY, Mode.BACKTEST, "bad-restart", "synthetic-btc-jpy-v1").value
        ledger = Ledger(db)
        engine = Engine(config, ledger)
        result = engine.run(EVENTS)
        self.assertFalse(result.ok)
        self.assertEqual(ledger.fills("bad-restart"), before)
        self.assertEqual(ledger.state("bad-restart"), RuntimeState.HALTED_RECONCILIATION)
        ledger.close()

    def test_restart_with_changed_frozen_rules_halts_without_reapplying_history(self):
        db = self.directory / "changed-rules.sqlite3"
        config = load_config(POLICY, Mode.BACKTEST, "changed-rules", "synthetic-btc-jpy-v1").value
        ledger = Ledger(db)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        self.assertTrue(Engine(config, ledger).run(EVENTS, frozen_rules=config.rules).ok)
        fills = ledger.fills(config.run_id)
        balances = {group: ledger.portfolio(config.run_id, group) for group in Group}
        self.assertEqual(ledger.identity(config.run_id)["dataset_digest"],
                         dataset_digest(EVENTS, config.rules))
        ledger.close()

        ledger = Ledger(db)
        changed_rules = replace(config.rules, taker_rate=Decimal("0.002"))
        result = Engine(config, ledger).run(EVENTS, frozen_rules=changed_rules)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "CONFLICT")
        self.assertEqual(ledger.state(config.run_id), RuntimeState.HALTED_RECONCILIATION)
        self.assertEqual(ledger.fills(config.run_id), fills)
        self.assertEqual(
            {group: ledger.portfolio(config.run_id, group) for group in Group}, balances
        )
        ledger.close()

    def test_frozen_minimum_fee_and_source_mismatches_durably_halt(self):
        config = load_config(POLICY, Mode.BACKTEST, "frozen-mismatch", "synthetic-btc-jpy-v1").value
        variants = (
            ("minimum", replace(config.rules, min_qty=Decimal("0.0002"))),
            ("fee", replace(config.rules, taker_rate=Decimal("0.002"))),
            ("source", replace(config.rules, source_id="other-synthetic-source")),
        )
        for name, frozen_rules in variants:
            with self.subTest(name=name):
                run_id = f"frozen-mismatch-{name}"
                run_config = replace(config, run_id=run_id)
                ledger = Ledger(self.directory / f"{run_id}.sqlite3")
                self.assertTrue(ledger.initialize(run_config, tuple(Group)).ok)

                result = Engine(run_config, ledger).run(EVENTS, frozen_rules=frozen_rules)

                self.assertFalse(result.ok)
                self.assertEqual(result.code, "CONFLICT")
                self.assertEqual(ledger.state(run_id), RuntimeState.HALTED_RECONCILIATION)
                self.assertEqual(ledger.fills(run_id), ())
                ledger.close()

    def test_run_rejects_rules_effective_one_second_after_first_event(self):
        config = load_config(POLICY, Mode.BACKTEST, "future-rules-run", "synthetic-btc-jpy-v1").value
        future_rules = replace(
            config.rules,
            effective_at=EVENTS[0].available_at + timedelta(seconds=1),
        )
        config = replace(config, rules=future_rules)
        ledger = Ledger(self.directory / "future-rules-run.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)
        initial_clock = engine.clock.now

        result = engine.run(EVENTS[:2], frozen_rules=future_rules)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertEqual(ledger.state(config.run_id), RuntimeState.HALTED_DATA)
        self.assertIsNone(ledger.identity(config.run_id)["dataset_digest"])
        self.assertEqual(ledger.fills(config.run_id), ())
        self.assertEqual(ledger.decisions(config.run_id), ())
        self.assertEqual(ledger.equity_points(config.run_id, Group.HOLD), ())
        self.assertEqual(
            ledger.connection.execute(
                "SELECT COUNT(*) AS n FROM market_snapshot WHERE run_id=?", (config.run_id,)
            ).fetchone()["n"],
            0,
        )
        self.assertEqual(engine._history, [])
        self.assertEqual(engine.clock.now, initial_clock)
        self.assertEqual(engine._by_id, {})
        for group in Group:
            self.assertIsNone(ledger.checkpoint(config.run_id, group))
        ledger.close()

    def test_run_preflights_every_event_before_processing_first_event(self):
        config = load_config(POLICY, Mode.BACKTEST, "preflight-rules-run", "synthetic-btc-jpy-v1").value
        late_event = replace(
            EVENTS[0],
            event_at=EVENTS[0].event_at + timedelta(seconds=9),
            available_at=EVENTS[0].available_at + timedelta(seconds=9),
            ingested_at=EVENTS[0].ingested_at + timedelta(seconds=9),
        )
        early_event = replace(
            EVENTS[1],
            event_at=EVENTS[0].event_at,
            available_at=EVENTS[0].available_at,
            ingested_at=EVENTS[0].ingested_at,
        )
        future_rules = replace(
            config.rules,
            effective_at=EVENTS[0].available_at + timedelta(seconds=5),
        )
        config = replace(config, rules=future_rules)
        ledger = Ledger(self.directory / "preflight-rules-run.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)

        result = engine.run((late_event, early_event), frozen_rules=future_rules)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertEqual(ledger.fills(config.run_id), ())
        self.assertEqual(ledger.decisions(config.run_id), ())
        self.assertEqual(engine._history, [])
        self.assertEqual(
            ledger.connection.execute(
                "SELECT COUNT(*) AS n FROM market_snapshot WHERE run_id=?", (config.run_id,)
            ).fetchone()["n"],
            0,
        )
        ledger.close()

    def test_bound_frozen_dataset_rejects_out_of_dataset_step(self):
        ledger, engine = self._run(
            Mode.BACKTEST, "bound-step", self.directory / "bound-step.sqlite3", EVENTS
        )
        extra = replace(
            EVENTS[-1],
            id="outside-frozen-dataset",
            event_at=EVENTS[-1].event_at + timedelta(seconds=60),
            available_at=EVENTS[-1].available_at + timedelta(seconds=60),
            ingested_at=EVENTS[-1].ingested_at + timedelta(seconds=60),
        )
        before = ledger.decisions("bound-step")

        result = engine.step(extra)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertEqual(ledger.decisions("bound-step"), before)
        self.assertEqual(ledger.checkpoint("bound-step", Group.HOLD), EVENTS[-1].id)
        ledger.close()

    def test_step_requires_a_complete_bound_frozen_dataset(self):
        config = load_config(POLICY, Mode.BACKTEST, "unbound-step", "synthetic-btc-jpy-v1").value
        config = replace(
            config,
            rules=replace(
                config.rules,
                effective_at=EVENTS[0].available_at + timedelta(seconds=1),
            ),
        )
        ledger = Ledger(self.directory / "unbound-step.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)

        result = engine.step(EVENTS[0])

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertEqual(ledger.state(config.run_id), RuntimeState.PAPER_ACTIVE)
        self.assertIsNone(ledger.checkpoint(config.run_id, Group.CASH))
        self.assertEqual(ledger.decisions(config.run_id), ())
        ledger.close()

    def test_restart_requires_full_history_before_fixed_step_and_replays_same_decisions(self):
        db = self.directory / "restart-fixed-history.sqlite3"
        ledger, _ = self._run(Mode.BACKTEST, "restart-fixed", db, EVENTS)
        fixed_before = tuple(
            (item["event_id"], item["action"], item["reason"])
            for item in ledger.decisions("restart-fixed", Group.FIXED)
        )
        ledger.close()

        reopened = Ledger(db)
        restarted = Engine(
            load_config(POLICY, Mode.BACKTEST, "restart-fixed", "synthetic-btc-jpy-v1").value,
            reopened,
        )
        direct = restarted.step(EVENTS[-1])
        replay = restarted.run(EVENTS)
        fixed_after = tuple(
            (item["event_id"], item["action"], item["reason"])
            for item in reopened.decisions("restart-fixed", Group.FIXED)
        )

        self.assertFalse(direct.ok)
        self.assertEqual(direct.code, "INVALID_INPUT")
        self.assertTrue(replay.ok, replay)
        self.assertEqual(fixed_after, fixed_before)
        reopened.close()

    def test_direct_step_rejects_future_policy_rules_without_processing_event(self):
        config = load_config(POLICY, Mode.BACKTEST, "future-rules-step", "synthetic-btc-jpy-v1").value
        future_rules = replace(
            config.rules,
            effective_at=EVENTS[0].available_at + timedelta(seconds=1),
        )
        config = replace(config, rules=future_rules)
        ledger = Ledger(self.directory / "future-rules-step.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)
        initial_clock = engine.clock.now

        result = engine.run((EVENTS[0],))

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertEqual(ledger.state(config.run_id), RuntimeState.HALTED_DATA)
        self.assertEqual(ledger.fills(config.run_id), ())
        self.assertEqual(ledger.decisions(config.run_id), ())
        self.assertEqual(ledger.equity_points(config.run_id, Group.HOLD), ())
        self.assertEqual(engine._history, [])
        self.assertEqual(engine.clock.now, initial_clock)
        self.assertEqual(ledger.checkpoint(config.run_id, Group.HOLD), None)
        ledger.close()

    def test_direct_step_rejects_explicit_future_rules_without_processing_event(self):
        config = load_config(POLICY, Mode.BACKTEST, "future-explicit-step", "synthetic-btc-jpy-v1").value
        future_rules = replace(
            config.rules,
            effective_at=EVENTS[0].available_at + timedelta(seconds=1),
        )
        config = replace(config, rules=future_rules)
        ledger = Ledger(self.directory / "future-explicit-step.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)

        result = engine.run((EVENTS[0],), frozen_rules=future_rules)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertEqual(ledger.state(config.run_id), RuntimeState.HALTED_DATA)
        self.assertEqual(ledger.fills(config.run_id), ())
        self.assertEqual(ledger.decisions(config.run_id), ())
        self.assertEqual(engine._history, [])
        ledger.close()

    def test_direct_step_accepts_explicit_rules_at_available_time_boundary(self):
        config = load_config(POLICY, Mode.BACKTEST, "boundary-rules-step", "synthetic-btc-jpy-v1").value
        boundary_rules = replace(config.rules, effective_at=EVENTS[0].available_at)
        config = replace(config, rules=boundary_rules)
        ledger = Ledger(self.directory / "boundary-rules-step.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        engine = Engine(config, ledger)

        result = engine.run((EVENTS[0],), frozen_rules=boundary_rules)

        self.assertTrue(result.ok, result)
        self.assertEqual(ledger.checkpoint(config.run_id, Group.HOLD), EVENTS[0].id)
        ledger.close()

    def test_run_accepts_rules_at_available_time_boundary_and_binds_digest(self):
        config = load_config(POLICY, Mode.BACKTEST, "boundary-rules-run", "synthetic-btc-jpy-v1").value
        boundary_rules = replace(config.rules, effective_at=EVENTS[0].available_at)
        config = replace(config, rules=boundary_rules)
        ledger = Ledger(self.directory / "boundary-rules-run.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)

        result = Engine(config, ledger).run(EVENTS[:1], frozen_rules=boundary_rules)

        self.assertTrue(result.ok, result)
        self.assertEqual(
            ledger.identity(config.run_id)["dataset_digest"],
            dataset_digest(EVENTS[:1], boundary_rules),
        )
        ledger.close()

    def test_run_reopens_legacy_rules_digest_without_rebinding_or_halt(self):
        from oikos.data import load_frozen_dataset

        dataset = load_frozen_dataset(ROOT / "fixtures" / "market.json").value
        config = load_config(
            ROOT / "fixtures" / "policy.json",
            Mode.REPLAY,
            "legacy-rules-digest",
            dataset.dataset_id,
        ).value
        ledger = Ledger(self.directory / "legacy-rules-digest.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        legacy_digest = "2593437e3b7cbc9c7aff25891e607e282da2da483e503bc8b450f965111278b6"
        self.assertTrue(ledger.set_dataset_digest(config.run_id, legacy_digest).ok)

        result = Engine(config, ledger).run(
            dataset.events, frozen_rules=dataset.rules
        )

        self.assertTrue(result.ok, result)
        self.assertEqual(ledger.identity(config.run_id)["dataset_digest"], legacy_digest)
        self.assertEqual(ledger.state(config.run_id), RuntimeState.PAPER_ACTIVE)
        ledger.close()

    def test_legacy_rules_digest_still_rejects_changed_rules(self):
        from oikos.data import load_frozen_dataset

        dataset = load_frozen_dataset(ROOT / "fixtures" / "market.json").value
        config = load_config(
            ROOT / "fixtures" / "policy.json",
            Mode.REPLAY,
            "legacy-rules-mismatch",
            dataset.dataset_id,
        ).value
        ledger = Ledger(self.directory / "legacy-rules-mismatch.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        legacy_digest = "2593437e3b7cbc9c7aff25891e607e282da2da483e503bc8b450f965111278b6"
        self.assertTrue(ledger.set_dataset_digest(config.run_id, legacy_digest).ok)
        changed_rules = replace(dataset.rules, taker_rate=dataset.rules.taker_rate + 1)

        result = Engine(config, ledger).run(
            dataset.events, frozen_rules=changed_rules
        )

        self.assertFalse(result.ok)
        self.assertEqual(ledger.state(config.run_id), RuntimeState.HALTED_RECONCILIATION)
        self.assertEqual(ledger.fills(config.run_id), ())
        ledger.close()

    def test_legacy_run_without_frozen_rules_does_not_claim_rules_provenance(self):
        config = load_config(POLICY, Mode.BACKTEST, "unattested-rules", "synthetic-btc-jpy-v1").value
        ledger = Ledger(self.directory / "unattested-rules.sqlite3")
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)

        result = Engine(config, ledger).run(EVENTS[:1])

        self.assertTrue(result.ok, result)
        self.assertEqual(
            ledger.identity(config.run_id)["dataset_digest"], dataset_digest(EVENTS[:1])
        )
        self.assertNotEqual(
            ledger.identity(config.run_id)["dataset_digest"],
            dataset_digest(EVENTS[:1], config.rules),
        )
        ledger.close()

    def test_pause_resume_guard(self):
        db = self.directory / "pause.sqlite3"
        config = load_config(POLICY, Mode.REPLAY, "pause", "synthetic-btc-jpy-v1").value
        ledger = Ledger(db)
        ledger.initialize(config, tuple(Group))
        self.assertTrue(ledger.set_state("pause", RuntimeState.PAPER_PAUSED, "test pause").ok)
        self.assertTrue(Engine(config, ledger).run(EVENTS).ok)
        self.assertEqual(ledger.fills("pause"), ())
        self.assertTrue(ledger.set_state("pause", RuntimeState.PAPER_ACTIVE, "test resume").ok)
        ledger.close()
        ledger = Ledger(db)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        self.assertTrue(Engine(config, ledger).run(EVENTS).ok)
        self.assertGreater(len(ledger.fills("pause", Group.HOLD)), 0)
        for group in Group:
            self.assertEqual(ledger.checkpoint("pause", group), EVENTS[-1].id)
        ledger.close()

    def test_cli_exit_codes_and_no_live_mode(self):
        help_result = subprocess.run([sys.executable, "-m", "oikos", "--help"], capture_output=True, text=True)
        self.assertEqual(help_result.returncode, 0, help_result.stderr)
        self.assertNotIn("live", help_result.stdout.lower())
        invalid = subprocess.run([sys.executable, "-m", "oikos", "backtest"], capture_output=True, text=True)
        self.assertEqual(invalid.returncode, 2)
        self.assertEqual(invalid.stdout, "")
        self.assertTrue(invalid.stderr)

    def test_cli_runs_without_network_or_external_dependencies(self):
        db = self.directory / "cli.sqlite3"
        result = subprocess.run(
            [sys.executable, "-m", "oikos", "backtest", "--data", str(ROOT / "fixtures" / "market.json"),
             "--policy", str(POLICY), "--db", str(db), "--run-id", "cli-test"],
            capture_output=True, text=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertTrue(result.stdout.startswith("{"))
        self.assertEqual(result.stderr, "")

    def test_cli_persists_dataset_provenance_into_report(self):
        dataset = load_frozen_dataset(ROOT / "fixtures" / "market.json").value
        data_path = self.directory / "provenance-dataset.json"
        events = tuple(
            replace(
                event,
                event_at=dataset.events[0].event_at + timedelta(seconds=30 * index),
                available_at=event.available_at
                + (dataset.events[0].event_at + timedelta(seconds=30 * index) - event.event_at),
                ingested_at=event.ingested_at
                + (dataset.events[0].event_at + timedelta(seconds=30 * index) - event.event_at),
            )
            for index, event in enumerate(dataset.events)
        )
        clock_contract = {
            "expected_interval_seconds": None,
            "max_gap_seconds": 120,
        }
        saved = save_frozen_dataset(
            data_path,
            dataset_id="cli-provenance",
            rules=dataset.rules,
            events=events,
            source_identity="confirmed-synthetic-fixture",
            clock_contract=clock_contract,
        )
        self.assertTrue(saved.ok, saved)
        expected = json.loads(data_path.read_text(encoding="utf-8"))["provenance"]
        db = self.directory / "cli-provenance.sqlite3"
        run = subprocess.run(
            [
                sys.executable,
                "-m",
                "oikos",
                "replay",
                "--data",
                str(data_path),
                "--policy",
                str(POLICY),
                "--db",
                str(db),
                "--run-id",
                "cli-provenance",
            ],
            capture_output=True,
            text=True,
        )

        self.assertEqual(run.returncode, 0, run.stderr)
        self.assertEqual(json.loads(run.stdout)["dataset_provenance"], expected)
        report = subprocess.run(
            [
                sys.executable,
                "-m",
                "oikos",
                "report",
                "--db",
                str(db),
                "--run-id",
                "cli-provenance",
            ],
            capture_output=True,
            text=True,
        )

        self.assertEqual(report.returncode, 0, report.stderr)
        self.assertEqual(json.loads(report.stdout)["dataset_provenance"], expected)

    def test_cli_does_not_echo_malformed_dataset_contents(self):
        marker = "sensitive-file-content-marker"
        data = self.directory / "malformed.json"
        data.write_text(marker, encoding="utf-8")
        result = subprocess.run(
            [sys.executable, "-m", "oikos", "backtest", "--data", str(data),
             "--policy", str(POLICY), "--db", str(self.directory / "malformed.sqlite3"),
             "--run-id", "malformed"],
            capture_output=True, text=True,
        )

        self.assertEqual(result.returncode, 2)
        self.assertEqual(result.stdout, "")
        self.assertIn("INVALID_INPUT", result.stderr)
        self.assertNotIn(marker, result.stderr)

    def test_cli_paper_fails_closed_without_boundary_proof(self):
        db_path = self.directory / "must-not-create.sqlite3"
        result = subprocess.run(
            [sys.executable, "-m", "oikos", "paper", "--policy", str(POLICY),
             "--db", str(db_path), "--run-id", "blocked-paper", "--max-polls", "1"],
            cwd=ROOT.parent, capture_output=True, text=True, check=False,
        )
        self.assertEqual(result.returncode, 3)
        self.assertIn("PAPER_BLOCKED", result.stderr)
        self.assertFalse(db_path.exists())

    def test_cli_rejects_paths_outside_working_directory(self):
        with tempfile.TemporaryDirectory() as external_directory:
            external = Path(external_directory)
            external_data = external / "market.json"
            external_policy = external / "policy.json"
            shutil.copyfile(ROOT / "fixtures" / "market.json", external_data)
            shutil.copyfile(POLICY, external_policy)
            external_db = external / "outside.sqlite3"
            symlink_data = self.directory / "external-market.json"
            symlink_data.symlink_to(external_data)

            cases = (
                (external_data, POLICY, self.directory / "data-outside.sqlite3"),
                (ROOT / "fixtures" / "market.json", external_policy, self.directory / "policy-outside.sqlite3"),
                (ROOT / "fixtures" / "market.json", POLICY, external_db),
                (symlink_data, POLICY, self.directory / "symlink-outside.sqlite3"),
            )
            for index, (data, policy, db) in enumerate(cases):
                result = subprocess.run(
                    [sys.executable, "-m", "oikos", "backtest", "--data", str(data),
                     "--policy", str(policy), "--db", str(db), "--run-id", f"outside-{index}"],
                    capture_output=True, text=True,
                )
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertIn("INVALID_INPUT", result.stderr)
            self.assertFalse(external_db.exists())

    def test_cli_pause_resume_report_and_unavailable_exit(self):
        db = self.directory / "cli-control.sqlite3"
        base = [sys.executable, "-m", "oikos"]
        run = subprocess.run(
            base + ["backtest", "--data", str(ROOT / "fixtures" / "market.json"),
                    "--policy", str(POLICY), "--db", str(db), "--run-id", "control"],
            capture_output=True, text=True,
        )
        self.assertEqual(run.returncode, 0, run.stderr)
        pause = subprocess.run(base + ["pause", "--db", str(db), "--run-id", "control"],
                               capture_output=True, text=True)
        self.assertEqual(pause.returncode, 0, pause.stderr)
        self.assertIn("PAPER_PAUSED", pause.stdout)
        report = subprocess.run(base + ["report", "--db", str(db), "--run-id", "control"],
                                capture_output=True, text=True)
        self.assertEqual(report.returncode, 0, report.stderr)
        self.assertIn('"runtime_state": "PAPER_PAUSED"', report.stdout)
        resume = subprocess.run(base + ["resume", "--db", str(db), "--run-id", "control"],
                                capture_output=True, text=True)
        self.assertEqual(resume.returncode, 0, resume.stderr)
        self.assertIn("PAPER_ACTIVE", resume.stdout)
        unavailable = subprocess.run(base + ["report", "--db", str(db), "--run-id", "missing"],
                                     capture_output=True, text=True)
        self.assertEqual(unavailable.returncode, 3)
        self.assertEqual(unavailable.stdout, "")
        bad_database = subprocess.run(
            base + ["backtest", "--data", str(ROOT / "fixtures" / "market.json"),
                    "--policy", str(POLICY), "--db", str(self.directory), "--run-id", "bad-db"],
            capture_output=True, text=True,
        )
        self.assertEqual(bad_database.returncode, 3)
        self.assertEqual(bad_database.stdout, "")


if __name__ == "__main__":
    unittest.main()
