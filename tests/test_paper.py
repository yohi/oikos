import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from oikos.data import load_config, load_frozen_dataset, save_frozen_dataset
from oikos.domain import Group, Mode, Result, RuntimeState
from oikos.engine import Engine
from oikos.ledger import Ledger
from oikos.paper import PaperLoop
from oikos.public_data import PublicDataAdapter
from oikos.public_policy import PublicPolicy
from oikos.report import build


ROOT = Path(__file__).parent
FIXTURE = load_frozen_dataset(ROOT / "fixtures" / "market.json").value
POLICY_FILE = ROOT / "fixtures" / "policy.json"


class FixtureTransport:
    offline_fixture = True

    def __init__(self, events):
        self.events = list(events)
        self.calls = 0
        self.received_at = None

    def get(self, request, *, timeout_seconds, max_response_bytes):
        self.calls += 1
        if not self.events:
            return Result(None, "NO_DATA", "fixture exhausted")
        event = self.events.pop(0)
        self.received_at = event.ingested_at
        return Result({
            "pair": event.pair,
            "operation": "depth",
            "source_timestamp": event.event_at.isoformat(),
            "available_timestamp": event.available_at.isoformat(),
            "bid": str(event.bid),
            "ask": str(event.ask),
            "bid_qty": str(event.bid_qty),
            "ask_qty": str(event.ask_qty),
            "close": None,
            "closed": True,
        })


class PaperLoopTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=ROOT)
        self.directory = Path(self.temp.name)

    def tearDown(self):
        self.temp.cleanup()

    def _engine(self, run_id, path):
        config = load_config(POLICY_FILE, Mode.PAPER, run_id, "mock-paper-v1").value
        ledger = Ledger(path)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        return Engine(config, ledger), ledger

    def _loop(self, events, engine, max_polls):
        adapter = PublicDataAdapter(
            PublicPolicy(), FixtureTransport(events), offline_fixture=True
        )
        return PaperLoop(engine=engine, adapter=adapter, max_polls=max_polls), adapter

    def test_mock_forward_uses_same_engine_broker_and_persists_event(self):
        engine, ledger = self._engine("forward", self.directory / "forward.sqlite3")
        loop, adapter = self._loop(FIXTURE.events, engine, len(FIXTURE.events))

        for _ in FIXTURE.events:
            result = loop.poll_once()
            self.assertTrue(result.ok, result)

        self.assertIs(loop.engine, engine)
        self.assertIs(loop.engine.broker, engine.broker)
        self.assertEqual(adapter.transport.calls, len(FIXTURE.events))
        self.assertEqual(ledger.checkpoint("forward", Group.CASH), engine.ledger.latest_snapshot("forward", Group.CASH).id)
        self.assertGreater(len(ledger.decisions("forward")), 0)
        self.assertGreater(len(ledger.fills("forward")), 0)
        self.assertEqual(ledger.state("forward"), RuntimeState.PAPER_ACTIVE)
        ledger.close()

    def test_duplicate_event_does_not_create_duplicate_fill(self):
        engine, ledger = self._engine("duplicate", self.directory / "duplicate.sqlite3")
        loop, _ = self._loop(FIXTURE.events[:2], engine, 2)
        self.assertTrue(loop.poll_once().ok)
        self.assertTrue(loop.poll_once().ok)
        fills = ledger.fills("duplicate")
        persisted = ledger.latest_snapshot("duplicate", Group.CASH)
        result = engine.run_forward(replace(
            persisted,
            available_at=persisted.available_at.replace(second=30),
            ingested_at=persisted.ingested_at.replace(second=30),
        ))
        self.assertTrue(result.ok, result)
        self.assertEqual(ledger.fills("duplicate"), fills)
        ledger.close()

    def test_restart_restores_history_and_does_not_reinitialize_capital(self):
        db = self.directory / "restart.sqlite3"
        engine, ledger = self._engine("restart", db)
        first_loop, _ = self._loop(FIXTURE.events[:3], engine, 3)
        for _ in range(3):
            self.assertTrue(first_loop.poll_once().ok)
        prior_fills = ledger.fills("restart")
        prior_balances = {group: ledger.portfolio("restart", group) for group in Group}
        ledger.close()

        resumed_engine, resumed_ledger = self._engine("restart", db)
        self.assertEqual(
            {group: resumed_ledger.portfolio("restart", group) for group in Group},
            prior_balances,
        )
        second_loop, _ = self._loop(FIXTURE.events[3:], resumed_engine, 3)
        for _ in range(3):
            self.assertTrue(second_loop.poll_once().ok)
        self.assertEqual(
            resumed_ledger.checkpoint("restart", Group.CASH),
            resumed_ledger.latest_snapshot("restart", Group.CASH).id,
        )
        self.assertGreaterEqual(len(resumed_ledger.fills("restart")), len(prior_fills))
        baseline_engine, baseline_ledger = self._engine(
            "full", self.directory / "full.sqlite3"
        )
        baseline_loop, _ = self._loop(FIXTURE.events, baseline_engine, len(FIXTURE.events))
        for _ in FIXTURE.events:
            self.assertTrue(baseline_loop.poll_once().ok)
        self.assertEqual(
            {group: resumed_ledger.portfolio("restart", group) for group in Group},
            {group: baseline_ledger.portfolio("full", group) for group in Group},
        )
        baseline_ledger.close()
        resumed_ledger.close()

    def test_forward_dataset_replays_identical_economics(self):
        db = self.directory / "forward.sqlite3"
        engine, ledger = self._engine("forward", db)
        loop, _ = self._loop(FIXTURE.events, engine, len(FIXTURE.events))
        for _ in FIXTURE.events:
            self.assertTrue(loop.poll_once().ok)
        forward_report = build(ledger, "forward", {})
        dataset_path = self.directory / "forward-dataset.json"
        saved = save_frozen_dataset(
            dataset_path,
            dataset_id="mock-forward-v1",
            rules=engine.config.rules,
            events=ledger.snapshots("forward", Group.CASH),
            source_identity="mock-fixture",
        )
        self.assertTrue(saved.ok, saved)
        loaded = load_frozen_dataset(dataset_path)
        self.assertTrue(loaded.ok, loaded)
        replay_config = load_config(
            POLICY_FILE, Mode.REPLAY, "replay", loaded.value.dataset_id
        ).value
        replay_ledger = Ledger(self.directory / "replay.sqlite3")
        self.assertTrue(replay_ledger.initialize(replay_config, tuple(Group)).ok)
        replayed = Engine(replay_config, replay_ledger).run(
            loaded.value.events, frozen_rules=loaded.value.rules
        )
        self.assertTrue(replayed.ok, replayed)
        replay_report = build(replay_ledger, "replay", {})
        for group in Group:
            left, right = forward_report["groups"][group.value], replay_report["groups"][group.value]
            for field in (
                "initial_virtual_cash_jpy", "nav_jpy", "trading_pnl_jpy",
                "max_drawdown_pct", "fill_count",
            ):
                self.assertEqual(left[field], right[field], (group, field))
        self.assertEqual(
            forward_report["groups"]["AI_SELECT"]["execution_status"], "NOT_RUN"
        )
        replay_ledger.close()
        ledger.close()

    def test_no_boundary_proof_disables_public_transport(self):
        engine, ledger = self._engine("blocked", self.directory / "blocked.sqlite3")
        adapter = PublicDataAdapter(PublicPolicy())
        loop = PaperLoop(engine, adapter, max_polls=1)
        self.assertEqual(loop.poll_once().code, "PAPER_BLOCKED")
        self.assertIsNone(ledger.checkpoint("blocked", Group.CASH))
        ledger.close()


if __name__ == "__main__":
    unittest.main()
