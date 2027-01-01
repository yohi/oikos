from __future__ import annotations

import contextlib
import functools
import hashlib
import hmac
import io
import json
import sqlite3
import sys
import tempfile
import time
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from oikos.collection import CollectionOwnerApprovalAuthority, CollectionSession
from oikos.data import (
    canonical_json,
    load_config,
    load_frozen_dataset,
    save_frozen_dataset,
)
from oikos.domain import Group, Mode, Result, RuntimeState
from oikos.engine import Engine
from oikos.ledger import Ledger
from oikos.observation import (
    ObservationLimits,
    ObservationStore,
    _observation_jsonable,
)
from oikos.public_data import normalize
from oikos.public_paper import (
    MarketGate,
    PublicPaperConsumer,
    check_paper_start,
    open_paper_ledger,
    export_recorded,
    load_session,
)
from oikos.public_policy import PublicPolicy
from oikos.public_rules import RULE_RECORD, check_public_rules, verified_rules
from oikos.report import build

ROOT = Path(__file__).resolve().parents[1]
POLICY = ROOT / "policies" / "bitbank-btc_jpy-public.json"
BASE = datetime(2027, 1, 1, 17, 0, tzinfo=timezone.utc)
OPERATIONS = ("ticker", "depth", "circuit_break_info")


def _ms(value: datetime) -> int:
    return int(value.timestamp() * 1000)


def _payload(operation: str, source_at: datetime, *, sequence: int = 1,
             mode: str = "NONE", fee_type: str = "NORMAL", price: int = 8_000_000,
             ask_qty: str = "0.5") -> bytes:
    if operation == "ticker":
        data = {"sell": str(price + 1000), "buy": str(price), "high": str(price),
                "low": str(price), "open": str(price), "last": str(price),
                "vol": "1.0", "timestamp": _ms(source_at)}
    elif operation == "depth":
        data = {"asks": [[str(price + 1000), ask_qty]], "bids": [[str(price), "0.5"]],
                "timestamp": _ms(source_at), "sequenceId": str(sequence)}
    else:
        data = {"mode": mode, "estimated_itayose_price": None,
                "estimated_itayose_amount": None, "itayose_upper_price": None,
                "itayose_lower_price": None, "upper_trigger_price": None,
                "lower_trigger_price": None, "fee_type": fee_type,
                "reopen_timestamp": None, "timestamp": _ms(source_at)}
    return json.dumps({"success": 1, "data": data}, separators=(",", ":")).encode()


def _write_run(session: Path, number: int, at: datetime, **options) -> dict:
    run_id = f"{session.name}-run-{number:03d}"
    run_dir = session / "runs" / run_id
    store = ObservationStore(
        run_dir, run_id=run_id, source="PUBLIC", policy_digest=PublicPolicy().digest,
        runtime_identity="a" * 64,
        limits=ObservationLimits(3, 60.0, 1_000_000, 1_000_000),
    )
    depth_age = options.get("depth_age", 2)
    state_age = options.get("state_age", 60)
    for index, operation in enumerate(OPERATIONS):
        received = at + timedelta(seconds=index)
        age = {"ticker": 2, "depth": depth_age, "circuit_break_info": state_age}[operation]
        raw = _payload(
            operation, received - timedelta(seconds=age),
            sequence=options.get("sequence", number),
            mode=options.get("mode", "NONE"),
            fee_type=options.get("fee_type", "NORMAL"),
            price=options.get("price", 8_000_000),
            ask_qty=options.get("ask_qty", "0.5"),
        )
        value = normalize(json.loads(raw), received, operation=operation, provider="bitbank")
        appended = store.append(
            operation=operation, provider="bitbank", pair="btc_jpy", raw_payload=raw,
            normalized_payload=_observation_jsonable(dict(value.value)),
            source_timestamp=value.value["source_timestamp"], received_at=received,
            availability_at=received, schema_identity="test-schema",
            adapter_version="oikos-public-v2", validation_result=value.code,
        )
        assert appended.ok, appended.reason
    manifest = store.finish(
        reason="REQUEST_BUDGET_EXHAUSTED", attempts=3, broker_requests=3,
        transport_attempts=3, expected_operations=OPERATIONS,
    )
    assert manifest["status"] == "COMPLETE", manifest
    return {
        "run_id": run_id, "status": "COMPLETE", "runtime_identity": "a" * 64,
        "manifest_path": f"runs/{run_id}/manifest.json",
        "manifest_sha256": hashlib.sha256((run_dir / "manifest.json").read_bytes()).hexdigest(),
    }


def _sign(manifest: dict) -> bytes:
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_digest"}
    canonical = json.dumps(unsigned, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    unsigned["manifest_digest"] = hashlib.sha256(canonical.encode()).hexdigest()
    return json.dumps(unsigned, sort_keys=True, separators=(",", ":")).encode()


def _write_session(root: Path, runs: list[dict], name: str = "sess") -> Path:
    session = root / name
    (session / "runs").mkdir(parents=True)
    entries = []
    for number, options in enumerate(runs, 1):
        at = BASE + timedelta(seconds=options.pop("offset", 60 * (number - 1)))
        entries.append(_write_run(session, number, at, **options))
    manifest = {
        "schema_version": 1, "session_id": name, "source": "PUBLIC", "provider": "bitbank",
        "pair": "btc_jpy", "policy_identity": PublicPolicy().digest, "runs": entries,
        "status": "INCOMPLETE", "termination_reason": "DEADLINE_RUN_WINDOW_TOO_SHORT",
        "started_runs": len(entries), "failed_runs": 0, "missing_runs": 0,
        "missed_intervals": 0,
    }
    (session / "session-manifest.json").write_bytes(_sign(manifest))
    return session


def _tree(root: Path) -> dict[str, str]:
    return {
        str(path.relative_to(root)): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*")) if path.is_file()
    }


def _config(run_id: str, mode: Mode = Mode.PAPER, dataset_id: str = "live-public-paper-v1"):
    loaded = load_config(POLICY, mode, run_id, dataset_id)
    assert loaded.ok, loaded.reason
    return loaded.value


def _economics(report: dict) -> dict:
    keys = ("cash_jpy", "inventory_qty", "nav_jpy", "trading_pnl_jpy", "fees_jpy",
            "fill_count", "order_count", "reserved_cash_jpy", "max_drawdown_pct")
    return {group: {key: value.get(key) for key in keys}
            for group, value in report["groups"].items()}


class _TempCase(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)


class PublicRuleTests(unittest.TestCase):
    now = datetime(2027, 1, 2, tzinfo=timezone.utc)

    def test_policy_file_binds_the_verified_rule_record(self):
        rules = _config("rules").rules
        self.assertEqual(rules, verified_rules())
        self.assertEqual(rules.min_qty, Decimal("0.0001"))
        self.assertEqual(rules.price_step, Decimal("1"))
        self.assertEqual(rules.taker_rate, Decimal("0.001"))
        self.assertEqual(rules.maker_rate, Decimal("0"))
        self.assertEqual(rules.max_qty, Decimal("10"))
        self.assertEqual(rules.order_types, ("market",))
        self.assertTrue(check_public_rules(rules, now=self.now).ok)

    def test_only_the_owner_approved_values_are_assumed(self):
        verified = set(RULE_RECORD["verified_fields"])
        assumed = set(RULE_RECORD["assumed_fields"])
        unknown = set(RULE_RECORD["unresolved_fields"])
        self.assertEqual(assumed, {"min_notional", "fee_and_notional_rounding"})
        self.assertFalse(verified & assumed or verified & unknown or assumed & unknown)
        self.assertIn("candlestick_timestamp_boundary_and_confirmation", unknown)

    def test_traded_value_neither_verified_nor_approved_fails_closed(self):
        verified = [name for name in RULE_RECORD["verified_fields"] if name != "taker_rate"]
        for assumed in (
            RULE_RECORD["assumed_fields"],
            [*RULE_RECORD["assumed_fields"], "taker_rate"],
        ):
            with patch.dict(RULE_RECORD, verified_fields=verified, assumed_fields=assumed):
                self.assertEqual(
                    check_public_rules(verified_rules(), now=self.now).code,
                    "RULES_UNVERIFIED",
                )

    def test_altered_or_synthetic_rules_fail_closed(self):
        for altered in (
            replace(verified_rules(), taker_rate=Decimal("0")),
            replace(verified_rules(), source_id="synthetic-fixture-only"),
            replace(verified_rules(), min_qty=Decimal("0.00001")),
        ):
            self.assertEqual(
                check_public_rules(altered, now=self.now).code, "RULES_UNVERIFIED"
            )

    def test_rules_outside_their_validity_window_fail_closed(self):
        for now in (datetime(2026, 1, 1, tzinfo=timezone.utc),
                    self.now + timedelta(days=8)):
            self.assertEqual(
                check_public_rules(verified_rules(), now=now).code, "RULES_EXPIRED"
            )


class MarketGateTests(_TempCase):
    def _codes(self, runs):
        session = _write_session(self.root, runs, name=f"s{len(list(self.root.iterdir()))}")
        gate = MarketGate()
        codes = []
        for run in load_session(session).value.runs:
            for row in run.rows:
                result = gate.accept(row)
                if row["operation"] == "depth":
                    codes.append(result.code)
        return codes

    def test_state_received_after_depth_is_not_used_for_that_depth(self):
        self.assertEqual(self._codes([{}, {}]), ["MARKET_STATE_MISSING", "OK"])
        # Run 2 reports NONE only after its depth, so run 1's halt still applies.
        self.assertEqual(
            self._codes([{"mode": "CIRCUIT_BREAK"}, {}, {}]),
            ["MARKET_STATE_MISSING", "MARKET_STATE_ABNORMAL", "OK"],
        )

    def test_only_normal_mode_and_fee_type_admit_orders(self):
        for options in ({"mode": "CIRCUIT_BREAK"}, {"mode": "FULL_RANGE_CIRCUIT_BREAK"},
                        {"mode": "RESUMPTION"}, {"mode": "LISTING"},
                        {"fee_type": "SELL_MAKER"}, {"fee_type": "BUY_MAKER"},
                        {"fee_type": "DYNAMIC"}, {"fee_type": "SOMETHING_NEW"}):
            with self.subTest(options):
                self.assertEqual(self._codes([options, {}])[1], "MARKET_STATE_ABNORMAL")

    def test_stale_market_state_and_stale_depth_are_rejected(self):
        self.assertEqual(self._codes([{}, {"offset": 200}])[1], "MARKET_STATE_STALE")
        self.assertEqual(self._codes([{"state_age": 301}, {}])[1], "MARKET_STATE_STALE")
        self.assertEqual(self._codes([{}, {"depth_age": 11}])[1], "DEPTH_STALE")

    def test_duplicate_and_regressed_depth_sequences(self):
        self.assertEqual(self._codes([{"sequence": 5}, {"sequence": 5}])[1], "DUPLICATE")
        self.assertEqual(
            self._codes([{"sequence": 5}, {"sequence": 4}])[1], "INTEGRITY_ERROR"
        )

    def test_time_regression_is_an_integrity_error(self):
        self.assertEqual(
            self._codes([{"offset": 100}, {"offset": 0}])[1], "INTEGRITY_ERROR"
        )

    def test_row_that_differs_from_its_raw_payload_is_rejected(self):
        session = _write_session(self.root, [{}])
        row = dict(load_session(session).value.runs[0].rows[1])
        row["normalized_payload"] = json.loads(json.dumps(row["normalized_payload"]))
        row["normalized_payload"]["snapshot"]["ask"] = "1"
        self.assertEqual(MarketGate().accept(row).code, "INTEGRITY_ERROR")


class RecordedSessionTests(_TempCase):
    def test_incomplete_session_is_usable_without_mutating_the_original(self):
        session = _write_session(self.root, [{}, {}, {}])
        before = _tree(session)
        loaded = load_session(session)
        self.assertTrue(loaded.ok, loaded.reason)
        self.assertEqual(loaded.value.manifest["status"], "INCOMPLETE")
        self.assertEqual(len(loaded.value.runs), 3)
        self.assertEqual(_tree(session), before)

    def test_tampered_run_is_rejected_and_not_used(self):
        session = _write_session(self.root, [{}, {}])
        target = session / "runs" / "sess-run-002" / "observations.jsonl"
        target.write_bytes(target.read_bytes().replace(b"8000000", b"7000000"))
        loaded = load_session(session)
        self.assertTrue(loaded.ok, loaded.reason)
        self.assertEqual([run.run_id for run in loaded.value.runs], ["sess-run-001"])
        self.assertEqual(loaded.value.rejected[0]["run_id"], "sess-run-002")

    def test_tampered_session_manifest_stops_processing(self):
        session = _write_session(self.root, [{}])
        path = session / "session-manifest.json"
        path.write_bytes(path.read_bytes().replace(b"INCOMPLETE", b"COMPLETE"))
        self.assertEqual(load_session(session).code, "INTEGRITY_ERROR")

    def test_run_path_cannot_escape_the_session(self):
        session = _write_session(self.root, [{}])
        path = session / "session-manifest.json"
        manifest = json.loads(path.read_bytes())
        manifest["runs"][0]["manifest_path"] = "../outside/manifest.json"
        path.write_bytes(_sign(manifest))
        loaded = load_session(session)
        self.assertEqual(loaded.value.runs, ())
        self.assertEqual(len(loaded.value.rejected), 1)

    def _export(self, runs):
        session = _write_session(self.root, runs)
        dataset = self.root / "derived" / "dataset.json"
        lineage = self.root / "derived" / "lineage.json"
        result = export_recorded(session, _config("export"), dataset, lineage)
        return result, dataset, lineage

    def test_export_keeps_lineage_and_replay_reports_each_group(self):
        result, dataset, lineage_path = self._export([{}, {}, {}])
        self.assertTrue(result.ok, result.reason)
        lineage = json.loads(lineage_path.read_text())
        self.assertEqual(len(lineage["accepted"]), 2)
        self.assertEqual(lineage["excluded"][0]["code"], "MARKET_STATE_MISSING")
        self.assertEqual(lineage["rules_applicability"], "CONDITIONAL_SIMULATION")
        self.assertEqual(
            lineage["accepted"][0]["market_state"]["run_id"], "sess-run-001"
        )
        loaded = load_frozen_dataset(dataset)
        self.assertTrue(loaded.ok, loaded.reason)

        config = _config("replay", Mode.REPLAY, loaded.value.dataset_id)
        ledger = Ledger(self.root / "replay.sqlite3")
        self.addCleanup(ledger.close)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        ran = Engine(config, ledger).run(
            loaded.value.events, frozen_rules=loaded.value.rules,
            provenance=dict(loaded.value.provenance),
            clock_contract=dict(loaded.value.clock_contract),
        )
        self.assertTrue(ran.ok, ran.reason)
        report = build(ledger, "replay", {}, lineage=lineage)
        groups = report["groups"]
        self.assertEqual(report["evaluation_mode"], "RECORDED_PUBLIC_DATA")
        self.assertEqual(groups["CASH"]["nav_jpy"], Decimal("10000"))
        self.assertEqual(groups["HOLD"]["fill_count"], 1)
        self.assertEqual(groups["HOLD"]["order_count"], 1)
        self.assertEqual(groups["FIXED"]["execution_status"], "NOT_EVALUATED")
        self.assertIsNone(groups["FIXED"]["nav_jpy"])
        self.assertIsNone(groups["FIXED"]["trading_pnl_jpy"])
        self.assertIsNone(report["comparisons"]["FIXED_minus_CASH_trading_pnl_jpy"])
        self.assertEqual(groups["AI_SELECT"]["execution_status"], "NOT_RUN")
        self.assertEqual(report["actual_subscription_funding_jpy"], Decimal("0"))
        self.assertFalse(any("Synthetic" in item for item in report["limitations"]))
        self.assertEqual(report["data_quality"]["excluded_count"], 1)
        self.assertEqual(
            report["data_quality"]["assumed_rule_fields"], RULE_RECORD["assumed_fields"]
        )
        status = report["instrument_rules"]["field_status"]
        self.assertEqual(status["ASSUMED"], RULE_RECORD["assumed_fields"])
        self.assertEqual(status["UNKNOWN"], RULE_RECORD["unresolved_fields"])
        self.assertNotIn("min_notional", status["VERIFIED"])
        self.assertNotIn("fee_and_notional_rounding", status["VERIFIED"])

        # The order is never executed on the observation that created it.
        fill = ledger.fills("replay", Group.HOLD)[0]
        intent = ledger.get_intent(fill.intent_id)
        self.assertNotEqual(fill.snapshot_id, intent.snapshot_id)
        self.assertGreater(fill.filled_at, intent.created_at)
        # Top-of-book price with slippage, taker fee rounded up to JPY 1.
        self.assertEqual(fill.price, Decimal("8017002"))
        self.assertEqual(
            fill.fee_jpy,
            (fill.qty * fill.price * Decimal("0.001")).to_integral_value("ROUND_CEILING"),
        )

        with self.assertRaises(ValueError):
            build(ledger, "replay", {}, lineage=dict(lineage, excluded=[]))

    def test_data_after_a_gap_is_excluded_not_interpolated(self):
        result, _, lineage_path = self._export([{}, {}, {"offset": 400}, {"offset": 460}])
        self.assertTrue(result.ok, result.reason)
        lineage = json.loads(lineage_path.read_text())
        self.assertEqual(len(lineage["accepted"]), 1)
        self.assertEqual(
            [item["code"] for item in lineage["excluded"]][1:],
            ["MARKET_STATE_STALE", "AFTER_DATA_GAP"],
        )

    def test_integrity_error_stops_export(self):
        result, dataset, _ = self._export([{"sequence": 5}, {"sequence": 4}])
        self.assertEqual(result.code, "INTEGRITY_ERROR")
        self.assertFalse(dataset.exists())

    def test_export_never_overwrites_or_writes_inside_the_source(self):
        session = _write_session(self.root, [{}, {}])
        inside = export_recorded(
            session, _config("x"), session / "dataset.json", self.root / "lineage.json"
        )
        self.assertEqual(inside.code, "INVALID_INPUT")
        target = self.root / "dataset.json"
        target.write_text("keep")
        exists = export_recorded(session, _config("x"), target, self.root / "lineage.json")
        self.assertEqual(exists.code, "INVALID_INPUT")
        self.assertEqual(target.read_text(), "keep")


class DepthRegressionTests(_TempCase):
    def _depth_codes(self, second_depth_age: int) -> list[str]:
        # Receipt moves forward 60s; the age moves only the depth source time.
        session = _write_session(
            self.root,
            [{"sequence": 7}, {"sequence": 7, "depth_age": second_depth_age}],
            name=f"age{second_depth_age}",
        )
        gate = MarketGate()
        return [
            gate.accept(row).code
            for run in load_session(session).value.runs
            for row in run.rows
            if row["operation"] == "depth"
        ]

    def test_repeated_sequence_with_an_earlier_time_is_an_integrity_error(self):
        self.assertEqual(self._depth_codes(90)[1], "INTEGRITY_ERROR")

    def test_repeated_sequence_without_regression_stays_a_duplicate(self):
        for name, age in (("same time", 62), ("later time", 2)):
            with self.subTest(name):
                self.assertEqual(self._depth_codes(age)[1], "DUPLICATE")


class ExportCleanupTests(_TempCase):
    def setUp(self):
        super().setUp()
        self.session = _write_session(self.root, [{}, {}])
        self.dataset = self.root / "d.json"
        self.lineage = self.root / "l.json"

    def _export(self, lineage: Path | None = None):
        return export_recorded(
            self.session, _config("x"), self.dataset, lineage or self.lineage
        )

    def test_unusable_lineage_location_leaves_no_dataset_and_allows_retry(self):
        blocker = self.root / "blocker"
        blocker.write_text("keep")
        before = _tree(self.session)
        self.assertEqual(self._export(blocker / "l.json").code, "INVALID_INPUT")
        self.assertFalse(self.dataset.exists())
        self.assertEqual(blocker.read_text(), "keep")
        self.assertEqual(_tree(self.session), before)
        self.assertTrue(self._export().ok)

    def test_failed_lineage_write_removes_both_new_files(self):
        calls = []

        def fail_on_write(value):
            calls.append(value)
            if len(calls) == 2:  # 1: digest, 2: writing the opened file
                raise OSError("no space left")
            return canonical_json(value)

        with patch("oikos.public_paper.canonical_json", fail_on_write):
            self.assertEqual(self._export().code, "INVALID_INPUT")
        self.assertFalse(self.dataset.exists())
        self.assertFalse(self.lineage.exists())

    def test_a_lineage_file_created_by_someone_else_is_kept(self):
        def save_then_collide(*args, **kwargs):
            saved = save_frozen_dataset(*args, **kwargs)
            self.lineage.write_text("theirs")
            return saved

        with patch("oikos.public_paper.save_frozen_dataset", save_then_collide):
            self.assertEqual(self._export().code, "INVALID_INPUT")
        self.assertEqual(self.lineage.read_text(), "theirs")
        self.assertFalse(self.dataset.exists())


class PaperStartTests(_TempCase):
    now = datetime(2027, 1, 2, tzinfo=timezone.utc)

    def test_durably_stopped_or_conflicting_runs_cannot_start(self):
        database = self.root / "paper.sqlite3"
        config = _config("start")
        self.assertTrue(check_paper_start(config, database, now=self.now).ok)
        self.assertFalse(database.exists())

        def refusal() -> str:
            opened = open_paper_ledger(config, database, now=self.now)
            if opened.ok:
                opened.value.close()
            return opened.code

        ledger = Ledger(database)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        ledger.set_state("start", RuntimeState.PAPER_PAUSED, "test")
        ledger.close()
        self.assertEqual(refusal(), "PAPER_PAUSED")
        ledger = Ledger(database)
        self.assertTrue(ledger.claim_writer("start").ok)
        self.assertTrue(ledger.set_state("start", RuntimeState.PAPER_ACTIVE, "test").ok)
        self.assertEqual(refusal(), "CONFLICT")
        ledger.set_state("start", RuntimeState.HALTED_DATA, "test")
        ledger.close()
        self.assertEqual(refusal(), "HALTED")

    def test_preflight_leaves_wal_sidecars_untouched(self):
        live = self.root / "live"
        live.mkdir()
        writer = Ledger(live / "paper.sqlite3")
        self.addCleanup(writer.close)
        self.assertTrue(writer.initialize(_config("start"), tuple(Group)).ok)
        orphan = self.root / "orphan"
        orphan.mkdir()
        for name in ("paper.sqlite3", "paper.sqlite3-wal"):
            (orphan / name).write_bytes((live / name).read_bytes())
        for directory in (live, orphan):
            with self.subTest(directory.name):
                before = _tree(directory)
                self.assertTrue(check_paper_start(
                    _config("start"), directory / "paper.sqlite3", now=self.now
                ).ok)
                self.assertEqual(_tree(directory), before)


class ApprovalBoundaryTests(_TempCase):
    """Nothing is written before approval; conditions are rechecked after it."""

    def _ledger(self, name: str, statement: str | None = None) -> Path:
        database = self.root / f"{name}.sqlite3"
        ledger = Ledger(database)
        self.assertTrue(ledger.initialize(_config(name), tuple(Group)).ok)
        ledger.close()
        if statement is not None:
            self._execute(database, statement)
        return database

    def _execute(self, database: Path, statement: str) -> list:
        connection = sqlite3.connect(database)
        try:
            with connection:
                return connection.execute(statement).fetchall()
        finally:
            connection.close()

    def _paper(self, database: Path, run_id: str, approve, *, rules=None,
               max_requests: str = "6", extra: tuple[str, ...] = ()):
        """Run the CLI with a stubbed approval; collection never really starts."""
        from oikos.__main__ import main

        started = []

        def start(session):
            started.append(session)
            raise RuntimeError("stub: collection would start here")

        stderr = io.StringIO()
        with patch.object(CollectionOwnerApprovalAuthority, "confirm_from_terminal",
                          lambda authority: approve()), \
                patch.object(CollectionSession, "__init__", lambda self, **kwargs: None), \
                patch.object(CollectionSession, "run", start), \
                patch("oikos.public_paper.check_public_rules",
                      side_effect=rules or (lambda *args, **kwargs: Result(None))), \
                contextlib.redirect_stderr(stderr):
            main([
                "paper", "--public", "--policy", str(POLICY), "--db", str(database),
                "--run-id", run_id, "--session-id", "s", "--output-dir",
                str(self.root / "obs"), "--max-duration-seconds", "180",
                "--max-runs", "2", "--max-requests", max_requests, *extra,
            ])
        return json.loads(stderr.getvalue())["error"], bool(started)

    def test_refused_approval_leaves_existing_databases_unchanged(self):
        foreign = self.root / "foreign.sqlite3"
        self._execute(foreign, "CREATE TABLE keep (x)")
        corrupt = self._ledger(
            "corrupt", "UPDATE portfolio SET cash='1' WHERE group_id='CASH'"
        )
        for database in (foreign, corrupt):
            with self.subTest(database.name):
                before = _tree(self.root)
                code, started = self._paper(database, "corrupt", lambda: None)
                self.assertEqual((code, started), ("OWNER_APPROVAL_REQUIRED", False))
                self.assertEqual(_tree(self.root), before)

    def test_conditions_that_change_during_approval_stop_before_collection(self):
        paused = self._ledger("paused")
        corrupt = self._ledger("broken")

        def pause():
            self._execute(paused, "UPDATE run SET runtime_state='PAPER_PAUSED'")
            return object()

        def corrupt_now():
            self._execute(corrupt, "UPDATE portfolio SET cash='1' WHERE group_id='CASH'")
            return object()

        self.assertEqual(self._paper(paused, "paused", pause), ("PAPER_PAUSED", False))
        self.assertEqual(self._paper(corrupt, "broken", corrupt_now), ("HALTED", False))
        # The permanent halt is still recorded.
        self.assertEqual(
            self._execute(corrupt, "SELECT runtime_state FROM run"),
            [("HALTED_RECONCILIATION",)],
        )

    def test_stopped_conflicting_or_incomplete_ledgers_send_no_request(self):
        halted = self._ledger("halted", "UPDATE run SET runtime_state='HALTED_DATA'")
        incomplete = self._ledger(
            "partial",
            "INSERT INTO event_checkpoint VALUES"
            "('partial','CASH','e1','2027-01-01T17:00:00+00:00')",
        )
        busy = self._ledger("busy")
        writer = Ledger(busy)
        self.addCleanup(writer.close)
        self.assertTrue(writer.claim_writer("busy").ok)
        for database, run_id, code in (
            (halted, "halted", "HALTED"),
            (incomplete, "partial", "HALTED"),
            (busy, "busy", "CONFLICT"),
        ):
            with self.subTest(run_id):
                self.assertEqual(
                    self._paper(database, run_id, object), (code, False)
                )

    def test_rules_that_expire_during_approval_create_nothing(self):
        database = self.root / "expired.sqlite3"
        checks = [Result(None), Result(None, "RULES_EXPIRED", "expired while waiting")]
        outcome = self._paper(
            database, "expired", object, rules=lambda *a, **k: checks.pop(0)
        )
        self.assertEqual(outcome, ("RULES_EXPIRED", False))
        self.assertFalse(database.exists())

    def test_unchanged_conditions_start_the_session(self):
        database = self._ledger("normal")
        self.assertEqual(
            self._paper(database, "normal", object), ("COLLECTION_FAILED", True)
        )

    def test_max_polls_is_rejected_before_approval(self):
        def approve():
            self.fail("approval must not be requested")

        database = self.root / "polls.sqlite3"
        self.assertEqual(
            self._paper(database, "polls", approve, extra=("--max-polls", "1")),
            ("INVALID_INPUT", False),
        )
        self.assertFalse(database.exists())

    def test_request_budget_must_fill_whole_runs(self):
        def approve():
            self.fail("approval must not be requested")

        database = self.root / "budget.sqlite3"
        self.assertEqual(
            self._paper(database, "budget", approve, max_requests="5"),
            ("INVALID_INPUT", False),
        )
        self.assertFalse(database.exists())


class ProvenanceWithoutSidecarTests(_TempCase):
    def _report(self, runs: list[dict]) -> dict:
        session = _write_session(self.root, runs)
        dataset = self.root / "d.json"
        result = export_recorded(session, _config("x"), dataset, self.root / "l.json")
        self.assertTrue(result.ok, result.reason)
        loaded = load_frozen_dataset(dataset).value
        config = _config("replay", Mode.REPLAY, loaded.dataset_id)
        ledger = Ledger(self.root / "replay.sqlite3")
        self.addCleanup(ledger.close)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        self.assertTrue(Engine(config, ledger).run(
            loaded.events, frozen_rules=loaded.rules,
            provenance=dict(loaded.provenance),
            clock_contract=dict(loaded.clock_contract),
        ).ok)
        return build(ledger, "replay", {})

    def test_observations_before_confirmation_stay_conditional(self):
        report = self._report([{}, {}, {}])
        self.assertEqual(report["rules_applicability"], "CONDITIONAL_SIMULATION")

    def test_observations_after_confirmation_are_not_conditional(self):
        report = self._report([{"offset": 7200}, {"offset": 7260}, {"offset": 7320}])
        self.assertEqual(report["rules_applicability"], "CONFIRMED_BEFORE_OBSERVATION")

    def test_another_rule_record_is_undetermined(self):
        with patch("oikos.public_rules.source_id", return_value="bitbank-other"):
            report = self._report([{}, {}, {}])
        self.assertEqual(report["rules_applicability"], "UNDETERMINED")


class CompleteRunTests(_TempCase):
    def _rewrite(self, session: Path, number: int, rows: int, **counts) -> None:
        """Re-sign one run so that only its counts are wrong, not its digests."""
        run_id = f"{session.name}-run-{number:03d}"
        run_dir = session / "runs" / run_id
        data = b"".join(
            (run_dir / "observations.jsonl").read_bytes().splitlines(True)[:rows]
        )
        (run_dir / "observations.jsonl").write_bytes(data)
        manifest = json.loads((run_dir / "manifest.json").read_bytes())
        manifest.update({"saved_count": rows, **counts})
        manifest["files"]["observations.jsonl"] = {
            "sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)
        }
        (run_dir / "manifest.json").write_bytes(_sign(manifest))
        session_manifest = json.loads((session / "session-manifest.json").read_bytes())
        session_manifest["runs"][number - 1]["manifest_sha256"] = hashlib.sha256(
            (run_dir / "manifest.json").read_bytes()
        ).hexdigest()
        (session / "session-manifest.json").write_bytes(_sign(session_manifest))

    def test_short_or_inconsistent_complete_runs_are_rejected_alone(self):
        for name, rows, counts in (
            ("empty", 0, {}),
            ("short", 2, {"attempts": 2, "broker_requests": 2, "transport_attempts": 2}),
            ("attempts", 3, {"attempts": 9}),
            ("broker", 3, {"broker_requests": 0}),
            ("transport", 3, {"transport_attempts": 2}),
            ("failed", 3, {"failed_count": 1}),
            ("float", 3, {"attempts": 3.0}),
            ("float-broker", 3, {"broker_requests": 3.0}),
            ("float-transport", 3, {"transport_attempts": 3.0}),
            ("float-saved", 3, {"saved_count": 3.0}),
            ("float-failed", 3, {"failed_count": 0.0}),
            ("bool-failed", 3, {"failed_count": False}),
            ("bool-attempts", 3, {"attempts": True}),
        ):
            with self.subTest(name):
                session = _write_session(self.root, [{}, {}], name=name)
                self._rewrite(session, 2, rows, **counts)
                loaded = load_session(session).value
                self.assertEqual([run.run_id for run in loaded.runs], [f"{name}-run-001"])
                self.assertEqual(loaded.rejected[0]["run_id"], f"{name}-run-002")
                self.assertEqual(loaded.manifest["status"], "INCOMPLETE")


class PublicPaperE2ETests(_TempCase):
    """Real Bubblewrap, Broker and guard with a networkless controlled transport."""

    def test_controlled_public_paper_matches_replay_of_its_own_observations(self):
        from oikos.collection import CollectionLimits, CollectionSession, collection_profile
        from oikos.collection import CollectionOwnerApprovalAuthority, SessionApproval
        from oikos.observation import (
            ObservationProfile,
            OwnerApprovalAuthority,
            run_public_observation,
        )
        from tests.observation_test_support import require_bubblewrap

        bubblewrap = require_bubblewrap(self)
        session_dir = self.root / "e2e"
        limits = CollectionLimits(
            maximum_observation_runs=4, maximum_total_http_attempts=12,
        )
        config = _config("e2e-paper")
        extension = {"paper": {"run_id": "e2e-paper"}}
        policy_identity = PublicPolicy().digest
        digest = collection_profile(limits, policy_identity, extension)[1]
        authority = CollectionOwnerApprovalAuthority(
            session_id="e2e", source="PUBLIC", profile_digest=digest,
            output_dir=session_dir, expires_at=time.monotonic() + 3600,
            maximum_runs=4, maximum_total_attempts=12,
            maximum_storage_bytes=limits.maximum_storage_bytes,
            policy_identity=policy_identity,
            run_profile_digest=OwnerApprovalAuthority._profile_identity_digest(
                ObservationProfile.initial_public_observation()
            ),
        )
        unsigned = SessionApproval(
            "e2e", "PUBLIC", digest, authority.output_dir, authority.expires_at, 4, 12,
            limits.maximum_storage_bytes, "", authority.run_profile_digest,
        )
        approval = replace(unsigned, signature=hmac.new(
            authority._key, authority._payload(unsigned), hashlib.sha256
        ).hexdigest())
        counter = [0]

        def run_one(*, output_dir, run_id, max_requests, max_duration_seconds,
                    maximum_storage_bytes, **session):
            counter[0] += 1
            now = datetime.now(timezone.utc) - timedelta(seconds=1)
            return run_public_observation(
                output_dir=output_dir, run_id=run_id, max_requests=max_requests,
                max_duration_seconds=max_duration_seconds, app_root=Path.cwd(),
                python=sys.executable, bubblewrap=bubblewrap, runtime_files=(),
                maximum_storage_bytes=maximum_storage_bytes,
                _controlled_responses={
                    f"/btc_jpy/{operation}": _payload(
                        operation, now, sequence=counter[0],
                        price=8_000_000 + 1000 * counter[0],
                    )
                    for operation in OPERATIONS
                },
                **{f"_{key}": value for key, value in session.items()},
            )

        database = self.root / "live.sqlite3"
        ledger = Ledger(database)
        self.addCleanup(ledger.close)
        self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
        consumer = PublicPaperConsumer(Engine(config, ledger), max_polls=4)
        manifest = CollectionSession(
            session_id="e2e", output_dir=session_dir, source="PUBLIC", limits=limits,
            run_one=run_one, wait=lambda seconds: None, minimum_free_storage_bytes=0,
            approval_authority=authority, approval=approval,
            policy_identity=policy_identity, profile_extension=extension,
            after_run=consumer.after_run,
        ).run()
        self.assertEqual(manifest["status"], "COMPLETE", manifest)
        self.assertTrue(manifest["virtual_orders"])
        self.assertFalse(manifest["real_orders"])
        live = build(ledger, "e2e-paper", {})
        self.assertEqual(live["evaluation_mode"], "LIVE_PUBLIC_PAPER")
        self.assertIsNone(live["external_network_calls"])
        self.assertEqual(live["groups"]["HOLD"]["fill_count"], 1)
        self.assertEqual(consumer.summary["accepted"], 3)
        self.assertEqual(consumer.summary["excluded"], {"MARKET_STATE_MISSING": 1})

        # Restart: re-delivering the same observations creates nothing new.
        again = PublicPaperConsumer(Engine(config, ledger), max_polls=4)
        for run in load_session(session_dir).value.runs:
            self.assertIsNone(again.consume(run.rows))
        self.assertEqual(_economics(build(ledger, "e2e-paper", {})), _economics(live))

        dataset = self.root / "e2e-dataset.json"
        exported = export_recorded(
            session_dir, config, dataset, self.root / "e2e-lineage.json"
        )
        self.assertTrue(exported.ok, exported.reason)
        frozen = load_frozen_dataset(dataset).value
        replay_config = _config("e2e-replay", Mode.REPLAY, frozen.dataset_id)
        replay = Ledger(self.root / "replay.sqlite3")
        self.addCleanup(replay.close)
        self.assertTrue(replay.initialize(replay_config, tuple(Group)).ok)
        self.assertTrue(Engine(replay_config, replay).run(
            frozen.events, frozen_rules=frozen.rules,
            provenance=dict(frozen.provenance),
            clock_contract=dict(frozen.clock_contract),
        ).ok)
        self.assertEqual(
            _economics(build(replay, "e2e-replay", {})), _economics(live)
        )

    def test_storage_guard_and_integrity_errors_halt_durably(self):
        from oikos.activation import StorageGuard, StorageLimits

        session = _write_session(self.root, [{}, {}])
        rows = [run.rows for run in load_session(session).value.runs]
        for name, consumer_options, batches in (
            ("storage", {"storage_guard": StorageGuard(StorageLimits(0, 1))}, rows),
            ("integrity", {}, [rows[1], rows[0]]),
        ):
            with self.subTest(name):
                config = _config(name)
                ledger = Ledger(self.root / f"{name}.sqlite3")
                self.addCleanup(ledger.close)
                self.assertTrue(ledger.initialize(config, tuple(Group)).ok)
                consumer = PublicPaperConsumer(
                    Engine(config, ledger), max_polls=4, **consumer_options
                )
                reasons = [consumer.consume(batch) for batch in batches]
                self.assertTrue(any(reasons), reasons)
                self.assertIs(ledger.state(name), RuntimeState.HALTED_DATA)
                self.assertEqual(ledger.fills(name), ())


class PublicPaperCliTests(_TempCase):
    def _main(self, *argv):
        from oikos.__main__ import main

        stdout, stderr = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            code = main(list(argv))
        return code, stdout.getvalue(), stderr.getvalue()

    def test_recorded_commands_verify_export_replay_report_and_reconcile(self):
        session = _write_session(self.root, [{}, {}, {}])
        code, out, err = self._main("recorded", "--session", str(session),
                                    "--policy", str(POLICY))
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(out)["accepted_observations"], 2)
        dataset, lineage = self.root / "d.json", self.root / "l.json"
        code, _, err = self._main(
            "recorded", "--session", str(session), "--policy", str(POLICY),
            "--output", str(dataset), "--lineage", str(lineage),
        )
        self.assertEqual(code, 0, err)
        database = str(self.root / "r.sqlite3")
        code, _, err = self._main("replay", "--data", str(dataset), "--policy",
                                  str(POLICY), "--db", database, "--run-id", "r")
        self.assertEqual(code, 0, err)
        code, out, err = self._main("report", "--db", database, "--run-id", "r",
                                    "--lineage", str(lineage))
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(out)["data_quality"]["accepted_count"], 2)
        code, out, err = self._main("reconcile", "--db", database, "--run-id", "r")
        self.assertEqual(code, 0, err)
        self.assertEqual(json.loads(out)["reconciled"], True)

    def test_live_paper_without_a_terminal_creates_nothing(self):
        from unittest import mock

        database, output = self.root / "p.sqlite3", self.root / "obs"
        with mock.patch(
            "oikos.collection.CollectionOwnerApprovalAuthority.confirm_from_terminal",
            return_value=None,
        ):
            code, _, err = self._main(
                "paper", "--public", "--policy", str(POLICY), "--db", str(database),
                "--run-id", "p", "--session-id", "p", "--output-dir", str(output),
                "--max-duration-seconds", "180", "--max-runs", "2",
                "--max-requests", "6",
            )
        self.assertEqual(code, 3)
        self.assertIn(json.loads(err)["error"],
                      {"OWNER_APPROVAL_REQUIRED", "RULES_EXPIRED"})
        self.assertFalse(database.exists())
        self.assertFalse(output.exists())

    def test_live_paper_requires_finite_session_arguments(self):
        code, _, err = self._main(
            "paper", "--public", "--policy", str(POLICY), "--db",
            str(self.root / "p.sqlite3"), "--run-id", "p",
        )
        self.assertEqual(code, 2, err)


if __name__ == "__main__":
    unittest.main()
