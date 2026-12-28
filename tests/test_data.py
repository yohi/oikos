import json
import tempfile
import unittest
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from oikos.clock import SimulationClock
from oikos.data import (
    dataset_digest,
    frozen_dataset_id,
    load_config,
    load_frozen,
    load_frozen_dataset,
    save_frozen_dataset,
)
from oikos.domain import Mode


ROOT = Path(__file__).parent
MARKET = ROOT / "fixtures" / "market.json"
POLICY = ROOT / "fixtures" / "policy.json"


class FrozenDataTests(unittest.TestCase):
    def test_explicit_relative_and_absolute_data_paths_are_supported(self):
        relative = load_frozen(Path("tests/fixtures/market.json"))
        absolute = load_frozen(MARKET.resolve())

        self.assertTrue(relative.ok, relative)
        self.assertTrue(absolute.ok, absolute)
        self.assertEqual(relative.value, absolute.value)

    def test_data_loader_rejects_paths_outside_working_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            external = Path(directory) / "market.json"
            external.write_bytes(MARKET.read_bytes())

            result = load_frozen(external)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertIn("current working directory", result.reason or "")

    def test_malformed_file_content_is_not_in_input_error(self):
        marker = "sensitive-file-content-marker"
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "malformed.json"
            path.write_text(marker, encoding="utf-8")

            result = load_frozen(path)

        self.assertFalse(result.ok)
        self.assertNotIn(marker, result.reason or "")

    def test_exact_decimal_and_digest(self):
        loaded = load_frozen(MARKET)
        self.assertTrue(loaded.ok, loaded)
        events = loaded.value
        self.assertEqual(events[0].bid, Decimal("9999000"))
        self.assertEqual(
            dataset_digest(events),
            "c0d77b28953e66523c6142f80841aa703f618ed00451e043afd7239bb99968b8",
        )
        self.assertEqual(len(dataset_digest(events)), 64)

    def test_frozen_dataset_retains_rules_and_binds_them_into_digest(self):
        loaded = load_frozen_dataset(MARKET)

        self.assertTrue(loaded.ok, loaded)
        self.assertEqual(loaded.value.rules.source_id, "synthetic-fixture-only")
        config = load_config(POLICY, Mode.BACKTEST, "rules-bind", loaded.value.dataset_id).value
        self.assertEqual(loaded.value.rules, config.rules)
        changed_rules = replace(loaded.value.rules, taker_rate=Decimal("0.002"))
        self.assertNotEqual(
            dataset_digest(loaded.value.events, loaded.value.rules),
            dataset_digest(loaded.value.events, changed_rules),
        )

    def test_disabled_rules_still_validate_provenance_and_saved_digest(self):
        loaded = load_frozen_dataset(MARKET)
        raw = json.loads(MARKET.read_text(encoding="utf-8"))
        raw["rules"]["enabled"] = False
        rules = replace(loaded.value.rules, enabled=False)
        provenance = {"source_identity": "disabled-fixture"}
        raw["provenance"] = provenance
        raw["dataset_digest"] = dataset_digest(
            loaded.value.events, rules, provenance
        )
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "disabled.json"

            raw["provenance"] = {"bad": 1}
            path.write_text(json.dumps(raw), encoding="utf-8")
            malformed = load_frozen_dataset(path)

            raw["provenance"] = provenance
            raw["dataset_digest"] = "0" * 64
            path.write_text(json.dumps(raw), encoding="utf-8")
            mismatch = load_frozen_dataset(path)

            raw["dataset_digest"] = dataset_digest(
                loaded.value.events, rules, provenance
            )
            path.write_text(json.dumps(raw), encoding="utf-8")
            disabled = load_frozen_dataset(path)

        self.assertEqual(malformed.code, "INVALID_INPUT")
        self.assertEqual(mismatch.code, "INVALID_INPUT")
        self.assertEqual(disabled.code, "NO_TRADE")
        self.assertEqual(dict(disabled.value.provenance), provenance)

    def test_frozen_dataset_id_accepts_optional_provenance_and_digest_keys(self):
        raw = json.loads(MARKET.read_text(encoding="utf-8"))
        raw["provenance"] = {"source_identity": "fixture"}
        raw["dataset_digest"] = "a" * 64
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "optional-keys.json"
            path.write_text(json.dumps(raw), encoding="utf-8")

            result = frozen_dataset_id(path)

        self.assertTrue(result.ok, result)
        self.assertEqual(result.value, raw["dataset_id"])

    def test_save_removes_only_its_partial_file_after_write_failure(self):
        loaded = load_frozen_dataset(MARKET)
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "partial.json"
            existing = Path(directory) / "existing.json"
            existing.write_text("keep", encoding="utf-8")
            original_open = Path.open

            class PartialWriter:
                def __init__(self, output):
                    self.output = output

                def __enter__(self):
                    return self

                def __exit__(self, exc_type, exc, traceback):
                    self.output.close()

                def write(self, value):
                    self.output.write(value[:20])
                    self.output.flush()
                    raise OSError("synthetic disk write failure")

                def fileno(self):
                    return self.output.fileno()

            def fail_target_open(target, *args, **kwargs):
                output = original_open(target, *args, **kwargs)
                if target.resolve() == path.resolve():
                    return PartialWriter(output)
                return output

            with patch.object(Path, "open", fail_target_open):
                result = save_frozen_dataset(
                    path,
                    dataset_id="partial",
                    rules=loaded.value.rules,
                    events=loaded.value.events,
                    source_identity="fixture",
                )
                existing_result = save_frozen_dataset(
                    existing,
                    dataset_id="existing",
                    rules=loaded.value.rules,
                    events=loaded.value.events,
                    source_identity="fixture",
                )

            self.assertFalse(result.ok)
            self.assertFalse(path.exists())
            self.assertFalse(existing_result.ok)
            self.assertEqual(existing.read_text(encoding="utf-8"), "keep")

    def test_save_rejects_serialized_dataset_over_read_limit_before_creation(self):
        loaded = load_frozen_dataset(MARKET)
        oversized = replace(
            loaded.value.events[0],
            provenance=(("payload", "x" * 4_000_001),),
        )
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "oversized.json"

            result = save_frozen_dataset(
                path,
                dataset_id="oversized",
                rules=loaded.value.rules,
                events=(oversized,),
                source_identity="fixture",
            )

            self.assertFalse(result.ok)
            self.assertEqual(result.code, "INVALID_INPUT")
            self.assertFalse(path.exists())

    def test_saved_clock_contract_round_trips_and_binds_digest(self):
        loaded = load_frozen_dataset(MARKET)
        clock_contract = {
            "expected_interval_seconds": None,
            "max_gap_seconds": 120,
        }
        events = tuple(
            replace(
                event,
                event_at=event.event_at + timedelta(seconds=30 * index),
                available_at=event.available_at + timedelta(seconds=30 * index),
                ingested_at=event.ingested_at + timedelta(seconds=30 * index),
            )
            for index, event in enumerate(loaded.value.events)
        )
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "clock-contract.json"
            saved = save_frozen_dataset(
                path,
                dataset_id="clock-contract",
                rules=loaded.value.rules,
                events=events,
                source_identity="fixture",
                clock_contract=clock_contract,
            )
            restored = load_frozen_dataset(path) if saved.ok else None

        self.assertTrue(saved.ok, saved)
        self.assertTrue(restored.ok, restored)
        self.assertEqual(dict(restored.value.clock_contract), clock_contract)
        self.assertNotEqual(
            dataset_digest(events, loaded.value.rules),
            dataset_digest(events, loaded.value.rules, clock_contract=clock_contract),
        )

    def test_saved_clock_contract_rejects_gap_before_creating_file(self):
        loaded = load_frozen_dataset(MARKET)
        events = (
            loaded.value.events[0],
            replace(
                loaded.value.events[1],
                event_at=loaded.value.events[0].event_at + timedelta(seconds=121),
                available_at=loaded.value.events[0].available_at + timedelta(seconds=121),
                ingested_at=loaded.value.events[0].ingested_at + timedelta(seconds=121),
            ),
        )
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "too-wide-gap.json"
            result = save_frozen_dataset(
                path,
                dataset_id="too-wide-gap",
                rules=loaded.value.rules,
                events=events,
                source_identity="fixture",
                clock_contract={
                    "expected_interval_seconds": None,
                    "max_gap_seconds": 120,
                },
            )

        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertFalse(path.exists())

    def test_save_rejects_inconsistent_clock_contract_for_single_observation(self):
        loaded = load_frozen_dataset(MARKET)
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "inconsistent-clock-contract.json"

            result = save_frozen_dataset(
                path,
                dataset_id="inconsistent-clock-contract",
                rules=loaded.value.rules,
                events=(loaded.value.events[0],),
                source_identity="fixture",
                clock_contract={
                    "expected_interval_seconds": 120,
                    "max_gap_seconds": 60,
                },
            )

        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertFalse(path.exists())

    def test_load_rejects_inconsistent_clock_contract_for_single_observation(self):
        raw = json.loads(MARKET.read_text(encoding="utf-8"))
        raw["observations"] = raw["observations"][:1]
        raw["clock_contract"] = {
            "expected_interval_seconds": 120,
            "max_gap_seconds": 60,
        }
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "inconsistent-clock-contract.json"
            path.write_text(json.dumps(raw), encoding="utf-8")

            result = load_frozen_dataset(path)

        self.assertEqual(result.code, "INVALID_INPUT")

    def test_explicit_null_clock_contract_is_treated_as_absent(self):
        raw = json.loads(MARKET.read_text(encoding="utf-8"))
        raw["observations"] = raw["observations"][:2]
        raw["observations"][1]["event_at"] = "2026-12-06T00:00:30Z"
        raw["observations"][1]["available_at"] = "2026-12-06T00:00:31Z"
        raw["observations"][1]["ingested_at"] = "2026-12-06T00:00:32Z"
        raw["clock_contract"] = None
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "null-clock-contract.json"
            path.write_text(json.dumps(raw), encoding="utf-8")

            result = load_frozen_dataset(path)

        self.assertTrue(result.ok, result)
        self.assertIsNone(result.value.clock_contract)

    def test_rules_digest_preserves_phase_h_legacy_payload(self):
        loaded = load_frozen_dataset(MARKET)
        self.assertTrue(loaded.ok, loaded)
        self.assertEqual(
            dataset_digest(loaded.value.events, loaded.value.rules),
            "2593437e3b7cbc9c7aff25891e607e282da2da483e503bc8b450f965111278b6",
        )

    def test_legacy_absent_provenance_differs_from_explicit_provenance(self):
        loaded = load_frozen_dataset(MARKET)
        self.assertNotEqual(
            dataset_digest(loaded.value.events, loaded.value.rules),
            dataset_digest(loaded.value.events, loaded.value.rules, {}),
        )
        self.assertNotEqual(
            dataset_digest(loaded.value.events, loaded.value.rules, {"provider": "mock"}),
            dataset_digest(loaded.value.events, loaded.value.rules, {"provider": "bitbank"}),
        )

    def test_legacy_frozen_payload_with_saved_rules_digest_still_loads(self):
        raw = json.loads(MARKET.read_text(encoding="utf-8"))
        raw["dataset_digest"] = (
            "2593437e3b7cbc9c7aff25891e607e282da2da483e503bc8b450f965111278b6"
        )
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "legacy-with-digest.json"
            path.write_text(json.dumps(raw), encoding="utf-8")
            loaded = load_frozen_dataset(path)

        self.assertTrue(loaded.ok, loaded)
        self.assertIsNone(loaded.value.provenance)

    def test_frozen_rules_must_be_effective_by_observation_availability(self):
        raw = json.loads(MARKET.read_text(encoding="utf-8"))
        raw["rules"]["effective_at"] = "2026-12-06T00:00:02Z"
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "future-rules.json"
            path.write_text(json.dumps(raw), encoding="utf-8")

            result = load_frozen_dataset(path)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertIn("effective", result.reason or "")

    def test_frozen_policy_rule_differences_are_detectable(self):
        loaded = load_frozen_dataset(MARKET)
        config = load_config(POLICY, Mode.BACKTEST, "rules-differ", loaded.value.dataset_id).value
        variants = (
            replace(loaded.value.rules, min_qty=Decimal("0.0002")),
            replace(loaded.value.rules, taker_rate=Decimal("0.002")),
            replace(loaded.value.rules, source_id="other-synthetic-source"),
        )

        for frozen_rules in variants:
            with self.subTest(frozen_rules=frozen_rules):
                self.assertNotEqual(frozen_rules, config.rules)

    def test_future_unclosed_and_stale_rejected_without_clock_advance(self):
        events = load_frozen(MARKET).value
        clock = SimulationClock(events[0].available_at, max_age_seconds=120)
        self.assertTrue(clock.advance(events[0]).ok)
        prior = clock.now
        future = events[1].__class__(
            **{**events[1].__dict__, "available_at": datetime(2030, 1, 1, tzinfo=timezone.utc)}
        )
        self.assertFalse(clock.advance(future).ok)
        self.assertEqual(clock.now, prior)
        unclosed = events[1].__class__(**{**events[1].__dict__, "closed": False})
        closed_clock = SimulationClock(events[0].available_at)
        self.assertTrue(closed_clock.advance(events[0]).ok)
        closed_prior = closed_clock.now
        self.assertFalse(closed_clock.advance(unclosed).ok)
        self.assertEqual(closed_clock.now, closed_prior)
        stale = events[1].__class__(
            **{
                **events[1].__dict__,
                "ingested_at": events[1].available_at.replace(minute=events[1].available_at.minute + 10),
            }
        )
        stale_clock = SimulationClock(events[0].available_at, max_age_seconds=120)
        self.assertTrue(stale_clock.advance(events[0]).ok)
        stale_prior = stale_clock.now
        self.assertFalse(stale_clock.advance(stale).ok)
        self.assertEqual(stale_clock.now, stale_prior)

    def test_duplicate_same_payload_is_idempotent(self):
        events = load_frozen(MARKET).value
        clock = SimulationClock(events[0].available_at)
        self.assertTrue(clock.advance(events[0]).ok)
        repeated = clock.advance(events[0])
        self.assertTrue(repeated.ok, repeated)
        self.assertEqual(repeated.value, events[0].available_at)

    def test_conflicting_duplicate_and_out_of_order_halt(self):
        events = load_frozen(MARKET).value
        clock = SimulationClock(events[0].available_at)
        self.assertTrue(clock.advance(events[0]).ok)
        conflict = events[0].__class__(**{**events[0].__dict__, "close": Decimal("1")})
        self.assertFalse(clock.advance(conflict).ok)
        self.assertFalse(clock.advance(events[1]).ok)
        self.assertEqual(clock.now, events[0].available_at)

        other = SimulationClock(events[1].available_at)
        self.assertTrue(other.advance(events[1]).ok)
        self.assertFalse(other.advance(events[0]).ok)

    def test_gap_detection_halts_clock(self):
        events = load_frozen(MARKET).value
        clock = SimulationClock(events[0].available_at, expected_interval_seconds=60)
        self.assertTrue(clock.advance(events[0]).ok)
        before = clock.now
        gap = replace(events[2])
        result = clock.advance(gap)
        self.assertEqual(result.code, "DATA_GAP")
        self.assertEqual(clock.now, before)

    def test_clock_rejects_naive_timestamps_before_comparison(self):
        event = replace(
            load_frozen(MARKET).value[0],
            available_at=datetime(2026, 12, 6, 0, 0, 0),
        )
        clock = SimulationClock(datetime(2026, 12, 6, 0, 0, 0, tzinfo=timezone.utc))

        result = clock.advance(event)

        self.assertEqual(result.code, "INVALID_INPUT")

    def test_clock_rejects_first_event_before_start_but_allows_equal_time(self):
        event = load_frozen(MARKET).value[0]
        equal_clock = SimulationClock(event.available_at)
        earlier_clock = SimulationClock(load_frozen(MARKET).value[1].available_at)

        self.assertTrue(equal_clock.advance(event).ok)
        earlier = earlier_clock.advance(event)

        self.assertFalse(earlier.ok)
        self.assertEqual(earlier.code, "DATA_GAP")

    def test_input_size_is_rejected_over_four_megabytes(self):
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "oversized.json"
            path.write_bytes(b" " * 4_000_001)

            result = load_frozen(path)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertIn("4 MiB", result.reason or "")

    def test_huge_json_integer_returns_invalid_input(self):
        raw = MARKET.read_text(encoding="utf-8").replace('"schema_version": 1', '"schema_version": ' + "9" * 5000, 1)
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "huge-integer.json"
            path.write_text(raw, encoding="utf-8")

            result = load_frozen_dataset(path)

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")

    def test_schema_version_requires_non_boolean_integer_one_at_each_entry(self):
        for value in (True, 1.0):
            with self.subTest(value=value):
                raw_dataset = json.loads(MARKET.read_text(encoding="utf-8"))
                raw_dataset["schema_version"] = value
                raw_policy = json.loads(POLICY.read_text(encoding="utf-8"))
                raw_policy["schema_version"] = value
                with tempfile.TemporaryDirectory(dir=ROOT) as directory:
                    dataset_path = Path(directory) / "market.json"
                    policy_path = Path(directory) / "policy.json"
                    dataset_path.write_text(json.dumps(raw_dataset), encoding="utf-8")
                    policy_path.write_text(json.dumps(raw_policy), encoding="utf-8")

                    self.assertFalse(load_frozen_dataset(dataset_path).ok)
                    self.assertFalse(frozen_dataset_id(dataset_path).ok)
                    self.assertFalse(
                        load_config(policy_path, Mode.BACKTEST, "schema-test", "fixture-v1").ok
                    )

    def test_negative_finite_taker_rate_is_allowed_but_negative_maker_rate_is_not(self):
        raw = json.loads(POLICY.read_text(encoding="utf-8"))
        raw["rules"]["taker_rate"] = "-0.001"
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "negative-taker.json"
            path.write_text(json.dumps(raw), encoding="utf-8")
            allowed = load_config(path, Mode.BACKTEST, "negative-taker", "fixture-v1")

            raw["rules"]["maker_rate"] = "-0.001"
            path.write_text(json.dumps(raw), encoding="utf-8")
            rejected = load_config(path, Mode.BACKTEST, "negative-maker", "fixture-v1")

        self.assertTrue(allowed.ok, allowed)
        self.assertEqual(allowed.value.rules.taker_rate, Decimal("-0.001"))
        self.assertFalse(rejected.ok)

    def test_missing_or_disabled_rules_do_not_enable_trading(self):
        result = load_config(POLICY, Mode.BACKTEST, "test-run", "fixture-v1")
        self.assertTrue(result.ok, result)
        self.assertTrue(result.value.rules.enabled)
        self.assertEqual(result.value.rules.min_qty, Decimal("0.0001"))
        disabled = json.loads(POLICY.read_text())
        disabled["rules"]["enabled"] = False
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "policy.json"
            path.write_text(json.dumps(disabled))
            config = load_config(path, Mode.BACKTEST, "test-run", "fixture-v1")
        self.assertTrue(config.ok, config)
        self.assertFalse(config.value.rules.enabled)

    def test_invalid_decimal_and_timestamp_rejected(self):
        raw = json.loads(MARKET.read_text())
        raw["observations"][0]["close"] = 1.25
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "market.json"
            path.write_text(json.dumps(raw))
            self.assertFalse(load_frozen(path).ok)
        raw = json.loads(MARKET.read_text())
        raw["observations"][0]["event_at"] = "2026-12-07T00:00:00"
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "market.json"
            path.write_text(json.dumps(raw))
            self.assertFalse(load_frozen(path).ok)

    def test_invalid_config_fields_return_invalid_input(self):
        raw = json.loads(POLICY.read_text(encoding="utf-8"))
        raw["max_age_seconds"] = -1
        with tempfile.TemporaryDirectory(dir=ROOT) as directory:
            path = Path(directory) / "policy.json"
            path.write_text(json.dumps(raw), encoding="utf-8")

            result = load_config(path, Mode.BACKTEST, "invalid-policy", "fixture-v1")

        self.assertFalse(result.ok)
        self.assertEqual(result.code, "INVALID_INPUT")
        self.assertIn("max_age_seconds", result.reason or "")

    def test_strict_schema_rejects_unknown_fields_and_missing_values(self):
        for mutate in (
            lambda raw: raw.update({"unexpected": True}),
            lambda raw: raw["observations"][0].pop("close"),
        ):
            raw = json.loads(MARKET.read_text())
            mutate(raw)
            with tempfile.TemporaryDirectory(dir=ROOT) as directory:
                path = Path(directory) / "market.json"
                path.write_text(json.dumps(raw))
                self.assertFalse(load_frozen(path).ok)


if __name__ == "__main__":
    unittest.main()
