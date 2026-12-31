import unittest
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import json
import hashlib

from oikos.observation import (
    ObservationBudget,
    ObservationLimits,
    ObservationProfile,
    OwnerApproval,
    OwnerApprovalAuthority,
    RuntimeBoundEgressGuard,
    RuntimeIdentity,
    ObservationStore,
)
from oikos.activation import StorageGuard, StorageLimits


class ObservationBudgetTests(unittest.TestCase):
    @staticmethod
    def _unavailable_runtime_identity():
        return RuntimeIdentity(
            session_id="test-session",
            application_identity="sha256:application",
            policy_digest="sha256:policy",
            broker_pid=1,
            broker_start_time="not-live",
            sandbox_pid=2,
            sandbox_start_time="not-live",
            network_namespace="net:[100]",
            socket_path="/nonexistent/oikos-test.sock",
            socket_device=3,
            socket_inode=4,
            mount_digest="sha256:mounts",
        )

    def test_budget_counts_failed_attempts_before_starting_them(self):
        budget = ObservationBudget(
            ObservationLimits(
                maximum_http_attempts=2,
                maximum_duration_seconds=20,
                minimum_request_interval_seconds=1,
                request_timeout_seconds=5,
                maximum_response_bytes=1_000_000,
                maximum_storage_bytes=16 * 1024 * 1024,
            ),
            started_at=100.0,
        )

        first = budget.begin_attempt(now=100.0)
        second = budget.begin_attempt(now=101.0)
        denied = budget.begin_attempt(now=102.0)

        self.assertTrue(first.ok)
        self.assertTrue(second.ok)
        self.assertEqual(denied.code, "BUDGET_EXHAUSTED")
        self.assertEqual(budget.attempts, 2)

    def test_budget_rejects_attempt_after_deadline_and_rate_limit(self):
        budget = ObservationBudget(
            ObservationLimits(
                maximum_http_attempts=10,
                maximum_duration_seconds=10,
                minimum_request_interval_seconds=1,
                request_timeout_seconds=5,
                maximum_response_bytes=1_000_000,
                maximum_storage_bytes=16 * 1024 * 1024,
            ),
            started_at=100.0,
        )

        self.assertTrue(budget.begin_attempt(now=100.0).ok)
        self.assertEqual(budget.begin_attempt(now=100.5).code, "RATE_LIMITED")
        self.assertEqual(budget.begin_attempt(now=110.0).code, "DEADLINE_EXCEEDED")
        self.assertEqual(budget.attempts, 1)

    def test_initial_profile_has_only_three_approved_operations(self):
        profile = ObservationProfile.initial_public_observation()

        self.assertEqual(profile.provider, "bitbank")
        self.assertEqual(profile.pair, "btc_jpy")
        self.assertEqual(
            profile.operations,
            ("ticker", "depth", "circuit_break_info"),
        )
        self.assertEqual(profile.limits.maximum_http_attempts, 10)
        self.assertEqual(profile.limits.maximum_duration_seconds, 120)
        self.assertEqual(profile.limits.maximum_storage_bytes, 16 * 1024 * 1024)

    def test_egress_guard_fails_closed_without_runtime_bound_owner_approval(self):
        identity = self._unavailable_runtime_identity()

        guard = RuntimeBoundEgressGuard(identity, approval=None)

        self.assertFalse(
            guard.allow_https("GET", "public.bitbank.cc", "/btc_jpy/ticker")
        )

    def test_egress_guard_rejects_test_identity_not_bound_to_live_runtime(self):
        profile = ObservationProfile.initial_public_observation()
        identity = self._unavailable_runtime_identity()
        approval = OwnerApproval(
            runtime_digest=identity.digest,
            host=profile.host,
            port=profile.port,
            method=profile.method,
            paths=("/btc_jpy/ticker",),
            maximum_attempts=profile.limits.maximum_http_attempts,
            expires_at=1000.0,
            maximum_storage_bytes=profile.limits.maximum_storage_bytes,
            signature="forged",
        )

        authority = OwnerApprovalAuthority(identity, profile)
        guard = RuntimeBoundEgressGuard(
            identity,
            approval=approval,
            authority=authority,
            now=lambda: 1.0,
        )

        self.assertFalse(
            guard.allow_https("GET", "public.bitbank.cc", "/btc_jpy/ticker")
        )
        self.assertFalse(
            guard.allow_https("GET", "public.bitbank.cc", "/btc_jpy/candlestick/1min/20261231")
        )
        self.assertFalse(
            guard.allow_https("POST", "public.bitbank.cc", "/btc_jpy/ticker")
        )

    def test_store_persists_raw_payload_provenance_and_completed_manifest(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            parent = Path(directory) / "observations"
            parent.mkdir()
            output = parent / "run-1"
            store = ObservationStore(
                output,
                run_id="run-1",
                source="MOCK",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                storage_guard=StorageGuard(
                    StorageLimits(minimum_available_bytes=1)
                ),
                limits=ObservationLimits(maximum_storage_bytes=4096),
            )
            raw = b'{"success":1,"data":{"test":"mock"}}'
            received = datetime(2026, 12, 31, tzinfo=timezone.utc)

            saved = store.append(
                operation="ticker",
                provider="mock",
                pair="btc_jpy",
                raw_payload=raw,
                normalized_payload={"result": "NO_TRADE"},
                source_timestamp=None,
                received_at=received,
                availability_at=received,
                schema_identity="official-schema",
                adapter_version="oikos-public-v2",
                validation_result="NO_TRADE",
            )
            manifest = store.finish(reason="REQUEST_BUDGET_EXHAUSTED", attempts=1)

            row = json.loads((output / "observations.jsonl").read_text().strip())
            self.assertTrue(saved.ok)
            self.assertEqual(row["raw_payload_digest"], hashlib.sha256(raw).hexdigest())
            self.assertEqual(row["validation_result"], "NO_TRADE")
            self.assertEqual(manifest["status"], "COMPLETE")
            self.assertEqual(manifest["saved_count"], 1)
            self.assertTrue((output / "manifest.json").is_file())

    def test_store_refuses_existing_run_without_overwriting(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory) / "existing"
            output.mkdir()
            (output / "sentinel").write_text("preserve", encoding="ascii")

            with self.assertRaises(FileExistsError):
                ObservationStore(
                    output,
                    run_id="existing",
                    source="MOCK",
                    policy_digest="sha256:policy",
                    runtime_identity="sha256:runtime",
                )

            self.assertEqual((output / "sentinel").read_text(), "preserve")

    def test_store_rejects_output_path_outside_current_working_directory(self):
        with tempfile.TemporaryDirectory(prefix="oikos-observation-outside-") as directory:
            output = Path(directory) / "run-1"

            with self.assertRaises(ValueError):
                ObservationStore(
                    output,
                    run_id="run-1",
                    source="MOCK",
                    policy_digest="sha256:policy",
                    runtime_identity="sha256:runtime",
                    storage_guard=StorageGuard(
                        StorageLimits(minimum_available_bytes=1)
                    ),
                )

            self.assertFalse(output.exists())

    def test_store_marks_non_budget_termination_incomplete(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory) / "run-1"
            store = ObservationStore(
                output,
                run_id="run-1",
                source="MOCK",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                storage_guard=StorageGuard(
                    StorageLimits(minimum_available_bytes=1)
                ),
            )

            manifest = store.finish(reason="WORKER_ERROR", attempts=0)

            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["termination_reason"], "WORKER_ERROR")


if __name__ == "__main__":
    unittest.main()
