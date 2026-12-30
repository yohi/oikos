import json
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

from oikos.data import load_config, load_frozen_dataset, save_frozen_dataset
from oikos.domain import Group, Mode, Result, RuntimeState
from oikos.activation import MAX_RESPONSE_BYTES, StorageGuard, StorageLimits
from oikos.engine import Engine
from oikos.ledger import Ledger
from oikos.paper import PaperLoop
from oikos.public_data import PublicDataAdapter, normalize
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


class InvalidOnceTransport(FixtureTransport):
    def __init__(self, events, code):
        super().__init__(events)
        self.code = code

    def get(self, request, *, timeout_seconds, max_response_bytes):
        if self.calls == 0:
            self.calls += 1
            return Result(None, self.code, "synthetic invalid adapter result")
        return super().get(
            request,
            timeout_seconds=timeout_seconds,
            max_response_bytes=max_response_bytes,
        )


class NoTradeTransport(FixtureTransport):
    def get(self, request, *, timeout_seconds, max_response_bytes):
        self.calls += 1
        return Result(None, "NO_TRADE", "synthetic valid no-trade condition")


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
        return PaperLoop(
            engine=engine,
            adapter=adapter,
            max_polls=max_polls,
            storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=0)),
        ), adapter

    def test_normal_test_loop_uses_storage_guard_without_free_space_floor(self):
        engine, ledger = self._engine(
            "test-storage-floor", self.directory / "test-storage-floor.sqlite3"
        )

        loop, _ = self._loop(FIXTURE.events, engine, max_polls=1)

        self.assertEqual(loop.storage_guard.limits.minimum_available_bytes, 0)
        ledger.close()

    def _interrupt_after_cash(self, engine, event):
        process = engine._process_group

        def injected(group, current, history):
            if group is Group.HOLD:
                return Result(None, "INJECTED", "stop after CASH commit")
            return process(group, current, history)

        engine._process_group = injected
        result = engine.run_forward(event)
        engine._process_group = process
        self.assertEqual(result.code, "HALTED")

    def _fail_next_snapshot_insert(self, ledger):
        remaining = 1

        def fail_once():
            nonlocal remaining
            if remaining:
                remaining -= 1
                raise RuntimeError("synthetic market snapshot insert failure")

        ledger.connection.create_function("synthetic_fail_once", 0, fail_once)
        ledger.connection.execute(
            "CREATE TEMP TRIGGER fail_next_snapshot BEFORE INSERT ON market_snapshot "
            "BEGIN SELECT synthetic_fail_once(); END"
        )

    @staticmethod
    def _retime_events(events, interval_seconds):
        origin = events[0].event_at
        retimed = []
        for index, event in enumerate(events):
            event_at = origin + timedelta(seconds=interval_seconds * index)
            shift = event_at - event.event_at
            retimed.append(replace(
                event,
                event_at=event_at,
                available_at=event.available_at + shift,
                ingested_at=event.ingested_at + shift,
            ))
        return tuple(retimed)

    def test_forward_accepts_variable_updates_within_max_gap(self):
        engine, ledger = self._engine(
            "variable-updates", self.directory / "variable-updates.sqlite3"
        )
        for event in self._retime_events(FIXTURE.events, 30):
            result = engine.run_forward(event)
            self.assertTrue(result.ok, result)
        self.assertEqual(
            ledger.checkpoint("variable-updates", Group.CASH),
            self._retime_events(FIXTURE.events, 30)[-1].id,
        )
        ledger.close()

    def test_storage_guard_blocks_poll_before_transport(self):
        engine, ledger = self._engine(
            "storage-block", self.directory / "storage-block.sqlite3"
        )
        adapter = PublicDataAdapter(
            PublicPolicy(), FixtureTransport(FIXTURE.events), offline_fixture=True
        )
        loop = PaperLoop(
            engine,
            adapter,
            max_polls=1,
            storage_guard=StorageGuard(
                StorageLimits(minimum_available_bytes=10**100,
                              maximum_run_storage_bytes=1024**3)
            ),
        )

        result = loop.poll_once()

        self.assertEqual(result.code, "STORAGE_GUARD")
        self.assertEqual(adapter.transport.calls, 0)
        self.assertEqual(ledger.state("storage-block"), RuntimeState.HALTED_DATA)
        ledger.close()

    def test_storage_guard_failure_stops_same_loop_after_durable_halt(self):
        engine, ledger = self._engine(
            "storage-fail-once", self.directory / "storage-fail-once.sqlite3"
        )
        adapter = PublicDataAdapter(
            PublicPolicy(), FixtureTransport(FIXTURE.events), offline_fixture=True
        )

        class FailOnceGuard(StorageGuard):
            calls = 0

            def check_ledger(self, ledger_path, *, reserve_bytes=MAX_RESPONSE_BYTES):
                self.calls += 1
                if self.calls == 1:
                    raise OSError("synthetic storage guard failure")

        guard = FailOnceGuard()
        loop = PaperLoop(engine, adapter, max_polls=3, storage_guard=guard)

        first = loop.poll_once()
        recovered = loop.poll_once()

        self.assertEqual(first.code, "STORAGE_GUARD")
        self.assertEqual(recovered.code, "HALTED")
        self.assertEqual(guard.calls, 1)
        self.assertEqual(adapter.transport.calls, 0)
        self.assertEqual(ledger.state("storage-fail-once"), RuntimeState.HALTED_DATA)
        self.assertEqual(ledger.snapshots("storage-fail-once", Group.CASH), ())
        self.assertEqual(ledger.fills("storage-fail-once"), ())
        ledger.close()

    def test_storage_guard_failure_stops_same_loop_when_durable_halt_fails(self):
        engine, ledger = self._engine(
            "storage-halt-fail", self.directory / "storage-halt-fail.sqlite3"
        )
        adapter = PublicDataAdapter(
            PublicPolicy(), FixtureTransport(FIXTURE.events), offline_fixture=True
        )

        class FailOnceGuard(StorageGuard):
            calls = 0

            def check_ledger(self, ledger_path, *, reserve_bytes=MAX_RESPONSE_BYTES):
                self.calls += 1
                if self.calls == 1:
                    raise OSError("synthetic storage guard failure")

        guard = FailOnceGuard()
        loop = PaperLoop(engine, adapter, max_polls=3, storage_guard=guard)
        engine.halt_data = lambda reason: Result(
            None, "HALTED", "synthetic durable halt failure"
        )

        first = loop.poll_once()
        recovered = loop.poll_once()

        self.assertEqual(first.code, "HALTED")
        self.assertIn("durable halt failed", first.reason)
        self.assertIn("recovery required", first.reason)
        self.assertEqual(recovered.code, "HALTED")
        self.assertIn("recovery required", recovered.reason)
        self.assertEqual(guard.calls, 1)
        self.assertEqual(adapter.transport.calls, 0)
        self.assertEqual(ledger.state("storage-halt-fail"), RuntimeState.PAPER_ACTIVE)
        self.assertEqual(ledger.snapshots("storage-halt-fail", Group.CASH), ())
        self.assertEqual(ledger.fills("storage-halt-fail"), ())
        ledger.close()

    def test_forward_halts_when_update_gap_exceeds_max_gap(self):
        engine, ledger = self._engine(
            "long-gap", self.directory / "long-gap.sqlite3"
        )
        first = FIXTURE.events[0]
        too_late = replace(
            FIXTURE.events[1],
            event_at=first.event_at + timedelta(seconds=121),
            available_at=first.available_at + timedelta(seconds=121),
            ingested_at=first.ingested_at + timedelta(seconds=121),
        )
        self.assertTrue(engine.run_forward(first).ok)

        result = engine.run_forward(too_late)

        self.assertEqual(result.code, "DATA_GAP")
        self.assertEqual(ledger.state("long-gap"), RuntimeState.HALTED_DATA)
        self.assertEqual(ledger.checkpoint("long-gap", Group.CASH), first.id)
        ledger.close()

    def test_snapshot_insert_failure_blocks_same_and_later_event_on_engine(self):
        engine, ledger = self._engine(
            "snapshot-failure", self.directory / "snapshot-failure.sqlite3"
        )
        self._fail_next_snapshot_insert(ledger)

        first = engine.run_forward(FIXTURE.events[0])
        duplicate = engine.run_forward(FIXTURE.events[0])
        later = engine.run_forward(FIXTURE.events[1])

        self.assertEqual(first.code, "HALTED")
        self.assertEqual(duplicate.code, "HALTED")
        self.assertEqual(later.code, "HALTED")
        self.assertEqual(
            ledger.state("snapshot-failure"), RuntimeState.HALTED_RECONCILIATION
        )
        self.assertEqual(
            ledger.connection.execute(
                "SELECT COUNT(*) AS n FROM market_snapshot WHERE run_id=?",
                ("snapshot-failure",),
            ).fetchone()["n"],
            0,
        )
        self.assertEqual(ledger.fills("snapshot-failure"), ())
        self.assertEqual(ledger.decisions("snapshot-failure"), ())
        for group in Group:
            self.assertEqual(ledger.equity_points("snapshot-failure", group), ())
        for group in Group:
            self.assertIsNone(ledger.checkpoint("snapshot-failure", group))
        ledger.close()

        resumed, reopened = self._engine(
            "snapshot-failure", self.directory / "snapshot-failure.sqlite3"
        )
        after_restart = resumed.run_forward(FIXTURE.events[0])
        later_after_restart = resumed.run_forward(FIXTURE.events[1])

        self.assertEqual(after_restart.code, "HALTED")
        self.assertEqual(later_after_restart.code, "HALTED")
        self.assertEqual(
            reopened.state("snapshot-failure"), RuntimeState.HALTED_RECONCILIATION
        )
        for group in Group:
            self.assertIsNone(reopened.checkpoint("snapshot-failure", group))
        reopened.close()

    def test_snapshot_insert_failure_after_complete_event_blocks_followup(self):
        engine, ledger = self._engine(
            "snapshot-failure-after-event",
            self.directory / "snapshot-failure-after-event.sqlite3",
        )
        self.assertTrue(engine.run_forward(FIXTURE.events[0]).ok)
        before_fills = ledger.fills("snapshot-failure-after-event")
        before_decisions = ledger.decisions("snapshot-failure-after-event")
        before_balances = {
            group: ledger.portfolio("snapshot-failure-after-event", group)
            for group in Group
        }
        before_equity = {
            group: ledger.equity_points("snapshot-failure-after-event", group)
            for group in Group
        }
        self._fail_next_snapshot_insert(ledger)

        first = engine.run_forward(FIXTURE.events[1])
        duplicate = engine.run_forward(FIXTURE.events[1])
        later = engine.run_forward(FIXTURE.events[2])

        self.assertEqual(first.code, "HALTED")
        self.assertEqual(duplicate.code, "HALTED")
        self.assertEqual(later.code, "HALTED")
        self.assertEqual(
            ledger.state("snapshot-failure-after-event"),
            RuntimeState.HALTED_RECONCILIATION,
        )
        for group in Group:
            expected = FIXTURE.events[0].id
            self.assertEqual(
                ledger.checkpoint("snapshot-failure-after-event", group), expected
            )
            self.assertEqual(
                ledger.portfolio("snapshot-failure-after-event", group),
                before_balances[group],
            )
            self.assertEqual(
                ledger.equity_points("snapshot-failure-after-event", group),
                before_equity[group],
            )
        self.assertEqual(ledger.fills("snapshot-failure-after-event"), before_fills)
        self.assertEqual(
            ledger.decisions("snapshot-failure-after-event"), before_decisions
        )
        ledger.close()

    def test_fully_committed_exact_duplicate_remains_successful_and_idempotent(self):
        engine, ledger = self._engine(
            "complete-duplicate", self.directory / "complete-duplicate.sqlite3"
        )
        event = FIXTURE.events[0]
        self.assertTrue(engine.run_forward(event).ok)
        before = {
            "fills": ledger.fills("complete-duplicate"),
            "decisions": ledger.decisions("complete-duplicate"),
            "equity": {
                group: ledger.equity_points("complete-duplicate", group)
                for group in Group
            },
            "portfolios": {
                group: ledger.portfolio("complete-duplicate", group)
                for group in Group
            },
        }

        duplicate = engine.run_forward(event)

        self.assertTrue(duplicate.ok, duplicate)
        self.assertEqual(ledger.fills("complete-duplicate"), before["fills"])
        self.assertEqual(ledger.decisions("complete-duplicate"), before["decisions"])
        for group in Group:
            self.assertEqual(
                ledger.equity_points("complete-duplicate", group),
                before["equity"][group],
            )
            self.assertEqual(
                ledger.portfolio("complete-duplicate", group),
                before["portfolios"][group],
            )
        self.assertEqual(
            ledger.state("complete-duplicate"), RuntimeState.PAPER_ACTIVE
        )
        ledger.close()

    def test_non_halted_group_failure_is_durably_quarantined(self):
        engine, ledger = self._engine(
            "group-conflict", self.directory / "group-conflict.sqlite3"
        )

        def fail_before_checkpoint(group, event, history):
            return Result(None, "CONFLICT", "synthetic broker conflict")

        engine._process_group = fail_before_checkpoint
        first = engine.run_forward(FIXTURE.events[0])
        duplicate = engine.run_forward(FIXTURE.events[0])
        later = engine.run_forward(FIXTURE.events[1])

        self.assertEqual(first.code, "CONFLICT")
        self.assertEqual(duplicate.code, "HALTED")
        self.assertEqual(later.code, "HALTED")
        self.assertEqual(
            ledger.state("group-conflict"), RuntimeState.HALTED_RECONCILIATION
        )
        self.assertIsNone(ledger.checkpoint("group-conflict", Group.CASH))
        self.assertEqual(ledger.decisions("group-conflict"), ())
        self.assertEqual(ledger.fills("group-conflict"), ())
        ledger.close()

    def test_engine_blocks_retry_when_sqlite_cannot_persist_halt(self):
        engine, ledger = self._engine(
            "unwritable-halt", self.directory / "unwritable-halt.sqlite3"
        )
        self._fail_next_snapshot_insert(ledger)
        ledger.connection.execute(
            "CREATE TEMP TRIGGER block_halt BEFORE UPDATE OF runtime_state ON run "
            "WHEN NEW.runtime_state='HALTED_RECONCILIATION' "
            "BEGIN SELECT RAISE(ABORT, 'synthetic halt write failure'); END"
        )

        first = engine.run_forward(FIXTURE.events[0])
        duplicate = engine.run_forward(FIXTURE.events[0])
        later = engine.run_forward(FIXTURE.events[1])

        self.assertEqual(first.code, "HALTED")
        self.assertIn("durable halt failed", first.reason or "")
        self.assertEqual(duplicate.code, "HALTED")
        self.assertEqual(later.code, "HALTED")
        self.assertEqual(ledger.state("unwritable-halt"), RuntimeState.PAPER_ACTIVE)
        self.assertIsNone(ledger.checkpoint("unwritable-halt", Group.CASH))
        ledger.close()

    def test_partial_group_event_is_durably_quarantined_on_retry(self):
        database = self.directory / "partial.sqlite3"
        engine, ledger = self._engine("partial", database)
        self._interrupt_after_cash(engine, FIXTURE.events[0])
        self.assertEqual(ledger.checkpoint("partial", Group.CASH), FIXTURE.events[0].id)
        for group in Group:
            if group is not Group.CASH:
                self.assertIsNone(ledger.checkpoint("partial", group))

        retried = engine.run_forward(FIXTURE.events[0])

        self.assertEqual(retried.code, "HALTED")
        self.assertEqual(ledger.state("partial"), RuntimeState.HALTED_RECONCILIATION)
        ledger.close()

    def test_partial_group_event_halts_after_restart_before_later_event(self):
        database = self.directory / "partial-restart.sqlite3"
        engine, ledger = self._engine("partial-restart", database)
        self._interrupt_after_cash(engine, FIXTURE.events[0])
        ledger.close()

        resumed, reopened = self._engine("partial-restart", database)
        result = resumed.run_forward(FIXTURE.events[1])

        self.assertEqual(result.code, "HALTED")
        self.assertEqual(reopened.state("partial-restart"), RuntimeState.HALTED_RECONCILIATION)
        self.assertIsNone(reopened.checkpoint("partial-restart", Group.HOLD))
        self.assertIsNone(reopened.latest_snapshot("partial-restart", Group.HOLD))
        reopened.close()

    def test_forward_entry_halts_on_persisted_run_identity_mismatch(self):
        changes = (
            {"dataset_id": "other-stream"},
            {"mode": Mode.REPLAY},
            {"rules": replace(FIXTURE.rules, taker_rate=FIXTURE.rules.taker_rate + 1)},
        )
        for index, change in enumerate(changes):
            with self.subTest(change=change):
                database = self.directory / f"identity-{index}.sqlite3"
                _, ledger = self._engine("identity", database)
                original = load_config(
                    POLICY_FILE, Mode.PAPER, "identity", "mock-paper-v1"
                ).value
                mismatched = replace(original, **change)
                engine = Engine(mismatched, ledger)

                result = engine.run_forward(FIXTURE.events[0])

                self.assertEqual(result.code, "CONFLICT")
                self.assertEqual(
                    ledger.state("identity"), RuntimeState.HALTED_RECONCILIATION
                )
                self.assertEqual(ledger.fills("identity"), ())
                self.assertEqual(ledger.decisions("identity"), ())
                self.assertEqual(ledger.equity_points("identity", Group.CASH), ())
                self.assertIsNone(ledger.checkpoint("identity", Group.CASH))
                ledger.close()

    def test_forward_entry_halts_when_expected_group_set_differs(self):
        database = self.directory / "group-identity.sqlite3"
        config = load_config(
            POLICY_FILE, Mode.PAPER, "group-identity", "mock-paper-v1"
        ).value
        ledger = Ledger(database)
        self.assertTrue(ledger.initialize(config, (Group.CASH,)).ok)

        result = Engine(config, ledger).run_forward(FIXTURE.events[0])

        self.assertEqual(result.code, "CONFLICT")
        self.assertEqual(ledger.state("group-identity"), RuntimeState.HALTED_RECONCILIATION)
        self.assertEqual(ledger.portfolio("group-identity", Group.CASH).cash, Decimal("10000"))
        self.assertIsNone(ledger.checkpoint("group-identity", Group.CASH))
        ledger.close()

    def test_valid_no_trade_is_not_durably_halted(self):
        engine, ledger = self._engine("no-trade", self.directory / "no-trade.sqlite3")
        transport = NoTradeTransport(FIXTURE.events)
        loop = PaperLoop(
            engine,
            PublicDataAdapter(PublicPolicy(), transport, offline_fixture=True),
            max_polls=1,
            storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=0)),
        )

        self.assertEqual(loop.poll_once().code, "NO_TRADE")
        self.assertEqual(ledger.state("no-trade"), RuntimeState.PAPER_ACTIVE)
        self.assertIsNone(ledger.checkpoint("no-trade", Group.CASH))
        ledger.close()

    def test_source_timestamp_missing_reload_is_same_forward_observation(self):
        database = self.directory / "source-less-reload.sqlite3"
        engine, ledger = self._engine(
            "source-less-reload", database
        )
        first_received = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
        response = {
            "pair": "btc_jpy",
            "operation": "depth",
            "source_timestamp": None,
            "bid": "9999000",
            "ask": "10001000",
            "bid_qty": "0.001",
            "ask_qty": "0.001",
            "close": None,
            "closed": True,
        }
        first = normalize(
            response, first_received, operation="depth", provider="mock"
        ).value["snapshot"]
        second = normalize(
            response,
            first_received + timedelta(seconds=1),
            operation="depth",
            provider="mock",
        ).value["snapshot"]
        self.assertEqual(first.id, second.id)
        self.assertNotEqual(first.event_at, second.event_at)

        first_result = engine.run_forward(first)
        before_fills = ledger.fills("source-less-reload")
        before_decisions = ledger.decisions("source-less-reload")
        second_result = engine.run_forward(second)

        self.assertTrue(first_result.ok, first_result)
        self.assertTrue(second_result.ok, second_result)
        self.assertEqual(ledger.fills("source-less-reload"), before_fills)
        self.assertEqual(ledger.decisions("source-less-reload"), before_decisions)
        self.assertEqual(
            ledger.state("source-less-reload"), RuntimeState.PAPER_ACTIVE
        )
        ledger.close()

        resumed, reopened = self._engine("source-less-reload", database)
        after_restart = resumed.run_forward(second)

        self.assertTrue(after_restart.ok, after_restart)
        self.assertEqual(reopened.fills("source-less-reload"), before_fills)
        self.assertEqual(
            reopened.state("source-less-reload"), RuntimeState.PAPER_ACTIVE
        )
        reopened.close()

    def test_adapter_ok_without_value_reports_failure_after_durable_halt(self):
        engine, ledger = self._engine(
            "empty-ok", self.directory / "empty-ok.sqlite3"
        )

        class EmptyOkAdapter:
            enabled = True
            offline_fixture = True

            def read(self, request):
                return Result(None)

        result = PaperLoop(
            engine,
            EmptyOkAdapter(),
            max_polls=1,
            storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=0)),
        ).poll_once()

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertEqual(ledger.state("empty-ok"), RuntimeState.HALTED_DATA)
        self.assertEqual(ledger.fills("empty-ok"), ())
        self.assertEqual(ledger.decisions("empty-ok"), ())
        ledger.close()

    def test_invalid_or_missing_adapter_data_durably_halts_and_blocks_retry(self):
        for code in ("INVALID_INPUT", "NO_DATA"):
            with self.subTest(code=code):
                database = self.directory / f"adapter-{code}.sqlite3"
                engine, ledger = self._engine("adapter", database)
                transport = InvalidOnceTransport(FIXTURE.events, code)
                adapter = PublicDataAdapter(
                    PublicPolicy(), transport, offline_fixture=True
                )
                loop = PaperLoop(
                    engine,
                    adapter,
                    max_polls=2,
                    storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=0)),
                )

                first = loop.poll_once()
                later = loop.poll_once()

                self.assertEqual(first.code, code)
                self.assertEqual(later.code, "HALTED")
                self.assertEqual(ledger.state("adapter"), RuntimeState.HALTED_DATA)
                self.assertEqual(transport.calls, 1)
                self.assertEqual(ledger.fills("adapter"), ())
                self.assertEqual(ledger.decisions("adapter"), ())
                ledger.close()

    def test_invalid_adapter_data_remains_halted_after_restart(self):
        database = self.directory / "adapter-restart.sqlite3"
        engine, ledger = self._engine("adapter-restart", database)
        transport = InvalidOnceTransport(FIXTURE.events, "INVALID_INPUT")
        loop = PaperLoop(
            engine,
            PublicDataAdapter(PublicPolicy(), transport, offline_fixture=True),
            max_polls=1,
            storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=0)),
        )
        self.assertEqual(loop.poll_once().code, "INVALID_INPUT")
        self.assertEqual(ledger.state("adapter-restart"), RuntimeState.HALTED_DATA)
        ledger.close()

        resumed, reopened = self._engine("adapter-restart", database)
        valid_transport = FixtureTransport(FIXTURE.events)
        retry = PaperLoop(
            resumed,
            PublicDataAdapter(
                PublicPolicy(), valid_transport, offline_fixture=True
            ),
            max_polls=1,
            storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=0)),
        )
        result = retry.poll_once()
        self.assertEqual(result.code, "HALTED")
        self.assertEqual(reopened.state("adapter-restart"), RuntimeState.HALTED_DATA)
        self.assertEqual(valid_transport.calls, 0)
        reopened.close()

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
            loaded.value.events,
            frozen_rules=loaded.value.rules,
            provenance=dict(loaded.value.provenance),
        )
        self.assertTrue(replayed.ok, replayed)
        replay_report = build(replay_ledger, "replay", {})
        self.assertEqual(
            replay_ledger.identity("replay")["dataset_digest"], saved.value
        )
        self.assertEqual(
            replay_ledger.identity("replay")["dataset_provenance"],
            dict(loaded.value.provenance),
        )
        self.assertEqual(
            replay_report["dataset_provenance"], dict(loaded.value.provenance)
        )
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

    def test_variable_forward_clock_contract_replays_same_economics(self):
        events = self._retime_events(FIXTURE.events, 30)
        engine, ledger = self._engine(
            "variable-forward", self.directory / "variable-forward.sqlite3"
        )
        loop, _ = self._loop(events, engine, len(events))
        for _ in events:
            self.assertTrue(loop.poll_once().ok)
        forward_report = build(ledger, "variable-forward", {})
        dataset_path = self.directory / "variable-forward.json"
        contract = {
            "expected_interval_seconds": None,
            "max_gap_seconds": 120,
        }
        saved = save_frozen_dataset(
            dataset_path,
            dataset_id="variable-forward",
            rules=engine.config.rules,
            events=ledger.snapshots("variable-forward", Group.CASH),
            source_identity="mock-variable-fixture",
            clock_contract=contract,
        )
        self.assertTrue(saved.ok, saved)
        dataset = load_frozen_dataset(dataset_path)
        self.assertTrue(dataset.ok, dataset)
        replay_config = load_config(
            POLICY_FILE, Mode.REPLAY, "variable-replay", dataset.value.dataset_id
        ).value
        replay_ledger = Ledger(self.directory / "variable-replay.sqlite3")
        self.assertTrue(replay_ledger.initialize(replay_config, tuple(Group)).ok)

        replayed = Engine(replay_config, replay_ledger).run(
            dataset.value.events,
            frozen_rules=dataset.value.rules,
            provenance=dict(dataset.value.provenance),
            clock_contract=dict(dataset.value.clock_contract),
        )

        self.assertTrue(replayed.ok, replayed)
        replay_report = build(replay_ledger, "variable-replay", {})
        for group in Group:
            left = forward_report["groups"][group.value]
            right = replay_report["groups"][group.value]
            for field in (
                "initial_virtual_cash_jpy",
                "nav_jpy",
                "trading_pnl_jpy",
                "max_drawdown_pct",
                "fill_count",
            ):
                self.assertEqual(left[field], right[field], (group, field))
        replay_ledger.close()
        ledger.close()

    def test_export_uses_confirmed_source_and_observed_gap_status(self):
        engine, ledger = self._engine("provenance", self.directory / "provenance.sqlite3")
        loop, _ = self._loop(FIXTURE.events, engine, len(FIXTURE.events))
        for _ in FIXTURE.events:
            self.assertTrue(loop.poll_once().ok)
        path = self.directory / "provenance.json"
        exported = save_frozen_dataset(
            path,
            dataset_id="confirmed-mock",
            rules=engine.config.rules,
            events=ledger.snapshots("provenance", Group.CASH),
            source_identity="mock-fixture",
        )
        self.assertTrue(exported.ok, exported)
        loaded = load_frozen_dataset(path)
        self.assertTrue(loaded.ok, loaded)
        provenance = dict(loaded.value.provenance)
        self.assertEqual(provenance["provider"], "mock")
        self.assertEqual(provenance["observation_kind"], "synthetic")
        self.assertEqual(provenance["gap_information"], "observed-contiguous:60s")
        ledger.close()

    def test_export_does_not_infer_synthetic_source_from_label_prefix(self):
        engine, ledger = self._engine("unknown-source", self.directory / "unknown-source.sqlite3")
        path = self.directory / "unknown-source.json"
        result = save_frozen_dataset(
            path,
            dataset_id="unconfirmed-source",
            rules=engine.config.rules,
            events=(FIXTURE.events[0],),
            source_identity="mock-but-unverified",
        )
        self.assertTrue(result.ok, result)
        dataset = load_frozen_dataset(path)
        self.assertTrue(dataset.ok, dataset)
        provenance = dict(dataset.value.provenance)
        self.assertEqual(provenance["provider"], "unknown")
        self.assertEqual(provenance["observation_kind"], "unknown")
        self.assertEqual(provenance["gap_information"], "unverified-single-observation")
        ledger.close()

    def test_export_refuses_unobserved_gap_instead_of_claiming_contiguous(self):
        engine, ledger = self._engine("gap-export", self.directory / "gap-export.sqlite3")
        path = self.directory / "gap-export.json"
        result = save_frozen_dataset(
            path,
            dataset_id="gap-export",
            rules=engine.config.rules,
            events=(FIXTURE.events[0], FIXTURE.events[2]),
            source_identity="mock-fixture",
        )
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertIn("gap", result.reason or "")
        self.assertFalse(path.exists())
        ledger.close()

    def test_exported_provenance_tampering_is_rejected(self):
        engine, ledger = self._engine("tamper", self.directory / "tamper.sqlite3")
        path = self.directory / "tampered-dataset.json"
        saved = save_frozen_dataset(
            path,
            dataset_id="tamper",
            rules=engine.config.rules,
            events=FIXTURE.events,
            source_identity="fixture-label",
        )
        self.assertTrue(saved.ok, saved)
        payload = json.loads(path.read_text(encoding="utf-8"))
        payload["provenance"]["provider"] = "bitbank"
        path.write_text(json.dumps(payload), encoding="utf-8")

        loaded = load_frozen_dataset(path)

        self.assertEqual(loaded.code, "INVALID_INPUT")
        self.assertIn("digest", loaded.reason or "")
        ledger.close()

    def test_no_boundary_proof_disables_public_transport(self):
        engine, ledger = self._engine("blocked", self.directory / "blocked.sqlite3")
        adapter = PublicDataAdapter(PublicPolicy())
        loop = PaperLoop(
            engine,
            adapter,
            max_polls=1,
            storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=0)),
        )
        self.assertEqual(loop.poll_once().code, "PAPER_BLOCKED")
        self.assertIsNone(ledger.checkpoint("blocked", Group.CASH))
        ledger.close()


if __name__ == "__main__":
    unittest.main()
