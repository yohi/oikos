import json
import hashlib
import hmac
import shutil
import sys
import tempfile
import unittest
import time
from pathlib import Path
from unittest.mock import patch
from oikos.observation import run_mock_observation
from oikos.public_policy import PublicPolicy
from oikos.observation import run_public_observation, _mock_public_payloads

from oikos.collection import (
    CollectionLimits,
    CollectionOwnerApprovalAuthority,
    SessionApproval,
    CollectionSession,
)


def _write_run_manifest(output_dir, run_id, max_requests):
    output_dir.mkdir(mode=0o700)
    payload = b'{"test":"offline"}\n'
    (output_dir / "observations.jsonl").write_bytes(payload)
    operations = ("ticker", "depth", "circuit_break_info")[:max_requests]
    manifest = {
        "run_id": run_id,
        "source": "MOCK",
        "status": "COMPLETE",
        "attempts": max_requests,
        "broker_requests": max_requests,
        "transport_attempts": max_requests,
        "saved_count": max_requests,
        "failed_count": 0,
        "operation_counts": {
            operation: 1 for operation in operations
        },
        "files": {
            "observations.jsonl": {
                "bytes": len(payload),
                "sha256": hashlib.sha256(payload).hexdigest(),
            }
        },
    }
    manifest["manifest_digest"] = hashlib.sha256(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    (output_dir / "manifest.json").write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    return manifest


class CollectionLimitsTests(unittest.TestCase):
    def test_terminal_approval_rejects_non_ascii_input_without_raising(self):
        authority = CollectionOwnerApprovalAuthority(
            session_id="session-a",
            source="PUBLIC",
            profile_digest="profile-a",
            output_dir=Path.cwd() / "observations" / "session-a",
            expires_at=100.0,
            maximum_runs=2,
            maximum_total_attempts=6,
            maximum_storage_bytes=1024,
        )
        with (
            patch("oikos.collection.os.open", return_value=41),
            patch("oikos.collection.os.write", return_value=1000),
            patch(
                "oikos.collection.os.read", return_value="許可\n".encode("utf-8")
            ),
            patch("oikos.collection.os.close"),
            patch(
                "oikos.collection.select.select", return_value=([41], [], [])
            ),
        ):
            approval = authority.confirm_from_terminal(
                monotonic=iter((0.0, 1.0, 2.0)).__next__
            )

        self.assertIsNone(approval)

    def test_rejects_limits_above_initial_public_profile(self):
        with self.assertRaises(ValueError):
            CollectionLimits(maximum_session_duration_seconds=3601)
        with self.assertRaises(ValueError):
            CollectionLimits(maximum_observation_runs=61)
        with self.assertRaises(ValueError):
            CollectionLimits(maximum_total_http_attempts=181)
        with self.assertRaises(ValueError):
            CollectionLimits(maximum_storage_bytes=16 * 1024 * 1024 + 1)

    def test_session_approval_is_bound_to_profile_path_and_run_budget(self):
        authority = CollectionOwnerApprovalAuthority(
            session_id="session-a",
            source="PUBLIC",
            profile_digest="profile-a",
            output_dir=Path.cwd() / "observations" / "session-a",
            expires_at=100.0,
            maximum_runs=2,
            maximum_total_attempts=6,
            maximum_storage_bytes=1024,
        )
        unsigned = SessionApproval(
            session_id="session-a",
            source="PUBLIC",
            profile_digest="profile-a",
            output_dir=str(Path.cwd() / "observations" / "session-a"),
            expires_at=100.0,
            maximum_runs=2,
            maximum_total_attempts=6,
            maximum_storage_bytes=1024,
            signature="",
        )
        approval = SessionApproval(
            **{
                **unsigned.__dict__,
                "signature": hmac.new(
                    authority._key,
                    authority._payload(unsigned),
                    hashlib.sha256,
                ).hexdigest(),
            }
        )

        self.assertTrue(
            authority.permits_run(
                approval,
                run_id="session-a-run-001",
                output_dir=Path.cwd() / "observations" / "session-a" / "runs",
                profile_digest="profile-a",
                run_number=1,
                maximum_attempts=3,
                maximum_storage_bytes=1024,
                now=99.0,
            )
        )
        self.assertFalse(
            authority.permits_run(
                approval,
                run_id="other-run",
                output_dir=Path.cwd() / "observations" / "session-a" / "runs",
                profile_digest="profile-a",
                run_number=1,
                maximum_attempts=3,
                maximum_storage_bytes=1024,
                now=99.0,
            )
        )
        self.assertFalse(
            authority.permits_run(
                approval,
                run_id="session-a-run-003",
                output_dir=Path.cwd() / "observations" / "session-a" / "runs",
                profile_digest="profile-a",
                run_number=3,
                maximum_attempts=3,
                maximum_storage_bytes=1024,
                now=99.0,
            )
        )
        self.assertFalse(
            authority.permits_run(
                approval,
                run_id="session-a-run-001",
                output_dir=Path.cwd() / "observations" / "session-a" / "runs",
                profile_digest="profile-a",
                run_number=1,
                maximum_attempts=4,
                maximum_storage_bytes=1024,
                now=99.0,
            )
        )
        self.assertFalse(
            authority.permits_run(
                approval,
                run_id="session-a-run-001",
                output_dir=Path.cwd() / "observations" / "session-a" / "runs",
                profile_digest="profile-a",
                run_number=1,
                maximum_attempts=3,
                maximum_storage_bytes=1024,
                now=100.0,
            )
        )
        restarted_authority = CollectionOwnerApprovalAuthority(
            session_id="session-a",
            source="PUBLIC",
            profile_digest="profile-a",
            output_dir=Path.cwd() / "observations" / "session-a",
            expires_at=100.0,
            maximum_runs=2,
            maximum_total_attempts=6,
            maximum_storage_bytes=1024,
        )
        self.assertFalse(restarted_authority.verifies(approval))

    def test_runtime_approval_rejects_run_path_or_reservation_mismatch(self):
        import hmac
        from dataclasses import replace
        from unittest.mock import patch

        from oikos.observation import (
            ObservationLimits,
            ObservationProfile,
            OwnerApprovalAuthority,
            RuntimeIdentity,
        )

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "session"
            session_authority = CollectionOwnerApprovalAuthority(
                session_id="session-a",
                source="PUBLIC",
                profile_digest="session-profile",
                output_dir=root,
                expires_at=100.0,
                maximum_runs=2,
                maximum_total_attempts=6,
                maximum_storage_bytes=4096,
            )
            unsigned = SessionApproval(
                session_id="session-a",
                source="PUBLIC",
                profile_digest="session-profile",
                output_dir=str(root.resolve()),
                expires_at=100.0,
                maximum_runs=2,
                maximum_total_attempts=6,
                maximum_storage_bytes=4096,
                signature="",
            )
            session_approval = SessionApproval(
                **{
                    **unsigned.__dict__,
                    "signature": hmac.new(
                        session_authority._key,
                        session_authority._payload(unsigned),
                        hashlib.sha256,
                    ).hexdigest(),
                }
            )
            identity = RuntimeIdentity(
                session_id="runtime-session",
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
            run_id = "session-a-run-001"
            expected_run_dir = root / "runs" / run_id
            mismatch_cases = (
                (
                    "path",
                    Path(temporary) / "other-run",
                    3,
                    1024,
                    expected_run_dir,
                    3,
                    1024,
                ),
                (
                    "attempts",
                    expected_run_dir,
                    3,
                    1024,
                    expected_run_dir,
                    1,
                    1024,
                ),
                (
                    "storage",
                    expected_run_dir,
                    3,
                    1024,
                    expected_run_dir,
                    3,
                    512,
                ),
            )
            for (
                mismatch,
                actual_run_dir,
                actual_attempts,
                actual_storage,
                reserved_run_dir,
                reserved_attempts,
                reserved_storage,
            ) in mismatch_cases:
                with self.subTest(mismatch=mismatch):
                    profile = ObservationProfile.initial_public_observation()
                    profile = replace(
                        profile,
                        limits=replace(
                            profile.limits,
                            maximum_http_attempts=actual_attempts,
                            maximum_storage_bytes=actual_storage,
                        ),
                    )
                    runtime_authority = OwnerApprovalAuthority(
                        identity,
                        profile,
                        run_id=run_id,
                        output_dir=actual_run_dir,
                    )
                    with (
                        patch.object(
                            RuntimeIdentity, "is_current", return_value=True
                        ),
                        patch("oikos.observation.time.monotonic", return_value=1.0),
                    ):
                        approval = runtime_authority.approve_from_collection_session(
                            session_authority,
                            session_approval,
                            session_deadline=90.0,
                            run_number=1,
                            reserved_run_output_dir=reserved_run_dir,
                            reserved_maximum_attempts=reserved_attempts,
                            reserved_maximum_storage_bytes=reserved_storage,
                        )

                    self.assertIsNone(approval)

    def test_runtime_approval_rejects_session_grant_bound_to_other_run_profile(self):
        import hmac
        from dataclasses import replace
        from unittest.mock import patch

        from oikos.observation import (
            ObservationProfile,
            OwnerApprovalAuthority,
            RuntimeIdentity,
        )

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "session"
            approved_profile = replace(
                ObservationProfile.initial_public_observation(),
                limits=replace(
                    ObservationProfile.initial_public_observation().limits,
                    maximum_http_attempts=3,
                ),
            )
            profile_digest = OwnerApprovalAuthority._profile_digest(approved_profile)
            session_authority = CollectionOwnerApprovalAuthority(
                session_id="session-profile-mismatch",
                source="PUBLIC",
                profile_digest=profile_digest,
                output_dir=root,
                expires_at=100.0,
                maximum_runs=1,
                maximum_total_attempts=3,
                maximum_storage_bytes=approved_profile.limits.maximum_storage_bytes,
                run_profile_digest="0" * 64,
            )
            unsigned = SessionApproval(
                session_id="session-profile-mismatch",
                source="PUBLIC",
                profile_digest=profile_digest,
                output_dir=str(root.resolve()),
                expires_at=100.0,
                maximum_runs=1,
                maximum_total_attempts=3,
                maximum_storage_bytes=approved_profile.limits.maximum_storage_bytes,
                signature="",
                run_profile_digest="0" * 64,
            )
            session_approval = SessionApproval(
                **{
                    **unsigned.__dict__,
                    "signature": hmac.new(
                        session_authority._key,
                        session_authority._payload(unsigned),
                        hashlib.sha256,
                    ).hexdigest(),
                }
            )
            identity = RuntimeIdentity(
                session_id="runtime-session",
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
            run_id = "session-profile-mismatch-run-001"
            runtime_profile = approved_profile
            runtime_authority = OwnerApprovalAuthority(
                identity,
                runtime_profile,
                run_id=run_id,
                output_dir=root / "runs" / run_id,
            )

            with (
                patch.object(RuntimeIdentity, "is_current", return_value=True),
                patch("oikos.observation.time.monotonic", return_value=1.0),
            ):
                approval = runtime_authority.approve_from_collection_session(
                    session_authority,
                    session_approval,
                    session_deadline=90.0,
                    run_number=1,
                    reserved_run_output_dir=root / "runs" / run_id,
                    reserved_maximum_attempts=3,
                    reserved_maximum_storage_bytes=(
                        runtime_profile.limits.maximum_storage_bytes
                    ),
                )
                missing_approval = runtime_authority.approve_from_collection_session(
                    session_authority,
                    None,
                    session_deadline=90.0,
                    run_number=1,
                    reserved_run_output_dir=root / "runs" / run_id,
                    reserved_maximum_attempts=3,
                    reserved_maximum_storage_bytes=(
                        runtime_profile.limits.maximum_storage_bytes
                    ),
                )

            self.assertIsNone(approval)
            self.assertIsNone(missing_approval)


class CollectionSessionTests(unittest.TestCase):
    def test_incomplete_run_aggregates_market_and_failure_operations(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "failed-operation-run"

            def run_with_failure_operation(output_dir, run_id, max_requests, **_):
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                run_manifest.update(
                    {
                        "status": "INCOMPLETE",
                        "saved_count": 2,
                        "failed_count": 1,
                        "operation_counts": {"ticker": 2, "broker": 1},
                        "termination_reason": "BROKER_ERROR",
                    }
                )
                run_manifest.pop("manifest_digest")
                run_manifest["manifest_digest"] = hashlib.sha256(
                    json.dumps(
                        run_manifest, sort_keys=True, separators=(",", ":")
                    ).encode()
                ).hexdigest()
                (output_dir / "manifest.json").write_text(
                    json.dumps(
                        run_manifest, sort_keys=True, separators=(",", ":")
                    ),
                    encoding="utf-8",
                )
                return {
                    "manifest": run_manifest,
                    "runtime_identity": "runtime-failed-operation",
                }

            session = CollectionSession(
                session_id="failed-operation-run",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=1,
                    maximum_total_http_attempts=3,
                ),
                run_one=run_with_failure_operation,
                minimum_free_storage_bytes=0,
            )

            manifest = session.run()

            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["saved_count"], 2)
            self.assertEqual(manifest["failed_observation_count"], 1)
            self.assertEqual(manifest["operation_counts"], {"broker": 1, "ticker": 2})
            self.assertEqual(len(manifest["runs"]), 1)
            self.assertEqual(
                manifest["runs"][0]["manifest_sha256"],
                hashlib.sha256(
                    (root / "runs" / "failed-operation-run-run-001" / "manifest.json")
                    .read_bytes()
                ).hexdigest(),
            )

    def test_incomplete_run_rejects_invalid_operation_counts(self):
        invalid_operation_counts = (
            {"": 1},
            {"ticker": True},
            {"ticker": 1},
        )
        for index, operation_counts in enumerate(invalid_operation_counts):
            with self.subTest(operation_counts=operation_counts):
                with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
                    root = Path(temporary) / f"invalid-operation-{index}"

                    def run_with_invalid_counts(
                        output_dir, run_id, max_requests, **_
                    ):
                        run_manifest = _write_run_manifest(
                            output_dir, run_id, max_requests
                        )
                        run_manifest.update(
                            {
                                "status": "INCOMPLETE",
                                "saved_count": 2,
                                "failed_count": 1,
                                "operation_counts": operation_counts,
                                "termination_reason": "BROKER_ERROR",
                            }
                        )
                        run_manifest.pop("manifest_digest")
                        run_manifest["manifest_digest"] = hashlib.sha256(
                            json.dumps(
                                run_manifest,
                                sort_keys=True,
                                separators=(",", ":"),
                            ).encode()
                        ).hexdigest()
                        (output_dir / "manifest.json").write_text(
                            json.dumps(
                                run_manifest,
                                sort_keys=True,
                                separators=(",", ":"),
                            ),
                            encoding="utf-8",
                        )
                        return {"manifest": run_manifest}

                    session = CollectionSession(
                        session_id=f"invalid-operation-{index}",
                        output_dir=root,
                        source="MOCK",
                        limits=CollectionLimits(
                            maximum_session_duration_seconds=120,
                            maximum_observation_runs=1,
                            maximum_total_http_attempts=3,
                        ),
                        run_one=run_with_invalid_counts,
                        minimum_free_storage_bytes=0,
                    )

                    manifest = session.run()

                    self.assertEqual(manifest["runs"], [])
                    self.assertEqual(manifest["saved_count"], 0)
                    self.assertEqual(
                        manifest["termination_reason"], "RUN_MANIFEST_INVALID"
                    )

    def test_exception_after_terminal_manifest_aggregates_verified_run_evidence(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "terminal-run-failure"
            written_manifest = {}

            def fail_after_terminal_manifest(output_dir, run_id, max_requests, **_):
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                run_manifest.update(
                    {
                        "status": "INCOMPLETE",
                        "attempts": 1,
                        "broker_requests": 1,
                        "transport_attempts": 1,
                        "saved_count": 1,
                        "operation_counts": {"ticker": 1},
                        "termination_reason": "WORKER_ERROR",
                    }
                )
                run_manifest.pop("manifest_digest")
                run_manifest["manifest_digest"] = hashlib.sha256(
                    json.dumps(
                        run_manifest, sort_keys=True, separators=(",", ":")
                    ).encode()
                ).hexdigest()
                (output_dir / "manifest.json").write_text(
                    json.dumps(
                        run_manifest, sort_keys=True, separators=(",", ":")
                    ),
                    encoding="utf-8",
                )
                written_manifest.update(run_manifest)
                raise RuntimeError("cleanup failed after terminal manifest")

            session = CollectionSession(
                session_id="terminal-run-failure",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=1,
                    maximum_total_http_attempts=3,
                ),
                run_one=fail_after_terminal_manifest,
                minimum_free_storage_bytes=0,
            )

            with self.assertRaisesRegex(RuntimeError, "cleanup failed"):
                session.run()

            manifest = json.loads(
                (root / "session-manifest.json").read_text(encoding="utf-8")
            )
            run_record = manifest["runs"][0]
            run_manifest_path = root / run_record["manifest_path"]
            self.assertEqual(manifest["reserved_http_attempts"], 0)
            self.assertEqual(manifest["http_attempts"], 3)
            self.assertEqual(manifest["saved_count"], 1)
            self.assertEqual(manifest["failed_runs"], 1)
            self.assertEqual(manifest["missing_runs"], 0)
            self.assertEqual(run_record["run_id"], "terminal-run-failure-run-001")
            self.assertEqual(run_record["failure_reason"], "WORKER_ERROR")
            self.assertEqual(
                run_record["manifest_sha256"],
                hashlib.sha256(run_manifest_path.read_bytes()).hexdigest(),
            )
            self.assertEqual(
                run_record["manifest_sha256"],
                hashlib.sha256(
                    json.dumps(
                        written_manifest,
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode()
                ).hexdigest(),
            )

    def test_ambiguous_run_failure_consumes_reserved_attempts(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "collection-failed"

            def fail_run(**_):
                raise RuntimeError("worker cleanup could not be confirmed")

            session = CollectionSession(
                session_id="collection-failed",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=2,
                    maximum_total_http_attempts=6,
                ),
                run_one=fail_run,
            )

            with self.assertRaisesRegex(RuntimeError, "cleanup"):
                session.run()
            manifest = json.loads(
                (root / "session-manifest.json").read_text(encoding="utf-8")
            )

            self.assertEqual(manifest["http_attempts"], 3)
            self.assertEqual(manifest["reserved_http_attempts"], 0)
            self.assertEqual(manifest["failed_runs"], 1)
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["termination_reason"], "RUN_FAILED")
            self.assertEqual(manifest["missing_runs"], 1)

    def test_unexpected_pre_run_io_failure_persists_incomplete_session(self):
        from unittest.mock import patch

        from oikos import collection

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "pre-run-io"
            original_disk_usage = collection.shutil.disk_usage
            calls = [0]

            def fail_run_preflight(path):
                calls[0] += 1
                if calls[0] == 2:
                    raise OSError("injected run preflight I/O failure")
                return original_disk_usage(path)

            session = CollectionSession(
                session_id="pre-run-io",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=1,
                    maximum_total_http_attempts=3,
                ),
                run_one=lambda **_: self.fail("Run must not start"),
                minimum_free_storage_bytes=0,
            )

            with (
                patch(
                    "oikos.collection.shutil.disk_usage",
                    side_effect=fail_run_preflight,
                ),
                self.assertRaisesRegex(OSError, "run preflight"),
            ):
                session.run()

            manifest = json.loads(
                (root / "session-manifest.json").read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["termination_reason"], "SESSION_EXCEPTION")
            self.assertEqual(manifest["started_runs"], 0)
            self.assertEqual(manifest["reserved_http_attempts"], 0)

    def test_unexpected_post_run_io_failure_persists_incomplete_session(self):
        from unittest.mock import patch

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "post-run-io"

            def run_one(output_dir, run_id, max_requests, **_):
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                return {"manifest": run_manifest, "runtime_identity": "mock-runtime"}

            session = CollectionSession(
                session_id="post-run-io",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=1,
                    maximum_total_http_attempts=3,
                ),
                run_one=run_one,
                minimum_free_storage_bytes=0,
            )
            original_read_bytes = Path.read_bytes

            def fail_run_manifest_digest(path):
                if path.name == "manifest.json" and path.parent.name.endswith(
                    "-run-001"
                ):
                    raise OSError("injected post-run I/O failure")
                return original_read_bytes(path)

            with (
                patch.object(Path, "read_bytes", fail_run_manifest_digest),
                self.assertRaisesRegex(OSError, "post-run"),
            ):
                session.run()

            manifest = json.loads(
                (root / "session-manifest.json").read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["termination_reason"], "SESSION_EXCEPTION")
            self.assertEqual(manifest["started_runs"], 1)
            self.assertEqual(manifest["completed_runs"], 0)
            self.assertEqual(manifest["http_attempts"], 3)
            self.assertEqual(manifest["reserved_http_attempts"], 0)

    def test_unexpected_failure_after_reservation_keeps_attempts_reserved(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "reserved-run-io"
            monotonic_calls = [0]

            def fail_after_reservation():
                monotonic_calls[0] += 1
                if monotonic_calls[0] == 3:
                    raise OSError("injected post-reservation I/O failure")
                return 0.0

            session = CollectionSession(
                session_id="reserved-run-io",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=1,
                    maximum_total_http_attempts=3,
                ),
                run_one=lambda **_: self.fail("Run must not start"),
                monotonic=fail_after_reservation,
                minimum_free_storage_bytes=0,
            )

            with self.assertRaisesRegex(OSError, "post-reservation"):
                session.run()

            manifest = json.loads(
                (root / "session-manifest.json").read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["termination_reason"], "SESSION_EXCEPTION")
            self.assertEqual(manifest["reserved_http_attempts"], 3)
            self.assertEqual(manifest["http_attempts"], 0)

    def test_keyboard_interrupt_after_reservation_persists_incomplete_session(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "collection-interrupted"

            def interrupt_run(**_):
                raise KeyboardInterrupt

            session = CollectionSession(
                session_id="collection-interrupted",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=2,
                    maximum_total_http_attempts=6,
                ),
                run_one=interrupt_run,
            )

            manifest = session.run()
            saved_manifest = json.loads(
                (root / "session-manifest.json").read_text(encoding="utf-8")
            )

            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["termination_reason"], "OWNER_STOPPED")
            self.assertEqual(manifest["http_attempts"], 3)
            self.assertEqual(manifest["reserved_http_attempts"], 0)
            self.assertEqual(saved_manifest["status"], "INCOMPLETE")

    def test_attempt_budget_is_shared_and_final_run_can_reserve_one_attempt(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "collection-budget"
            requests = []

            def run_one(output_dir, run_id, max_requests, **_):
                requests.append(max_requests)
                run_manifest = _write_run_manifest(
                    output_dir, run_id, max_requests
                )
                return {"manifest": run_manifest, "runtime_identity": run_id}

            session = CollectionSession(
                session_id="collection-budget",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=3600,
                    maximum_observation_runs=3,
                    maximum_total_http_attempts=4,
                ),
                run_one=run_one,
                wait=lambda _seconds: None,
            )

            manifest = session.run()

            self.assertEqual(requests, [3, 1])
            self.assertEqual(manifest["http_attempts"], 4)
            self.assertEqual(manifest["started_runs"], 2)
            self.assertEqual(manifest["status"], "COMPLETE")

    def test_manifest_write_failures_never_produce_complete_session(self):
        for fail_on_write in range(1, 5):
            with self.subTest(fail_on_write=fail_on_write):
                with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
                    root = Path(temporary) / f"manifest-failure-{fail_on_write}"
                    started = []

                    class FailingManifestSession(CollectionSession):
                        write_count = 0

                        def _write_manifest(self, manifest):
                            self.write_count += 1
                            if self.write_count == fail_on_write:
                                raise OSError("injected session manifest write failure")
                            return super()._write_manifest(manifest)

                    def run_one(output_dir, run_id, max_requests, **_):
                        started.append(run_id)
                        run_manifest = _write_run_manifest(
                            output_dir, run_id, max_requests
                        )
                        return {
                            "manifest": run_manifest,
                            "runtime_identity": run_id,
                        }

                    session = FailingManifestSession(
                        session_id=f"manifest-failure-{fail_on_write}",
                        output_dir=root,
                        source="MOCK",
                        limits=CollectionLimits(
                            maximum_session_duration_seconds=120,
                            maximum_observation_runs=1,
                            maximum_total_http_attempts=3,
                        ),
                        run_one=run_one,
                    )

                    with self.assertRaisesRegex(OSError, "injected"):
                        session.run()

                    manifest = json.loads(
                        (root / "session-manifest.json").read_text(encoding="utf-8")
                    )
                    self.assertNotEqual(manifest["status"], "COMPLETE")
                    if fail_on_write < 4:
                        self.assertEqual(
                            manifest["termination_reason"],
                            "SESSION_MANIFEST_WRITE_FAILED",
                        )
                    if fail_on_write == 2:
                        self.assertEqual(started, [])
                        self.assertEqual(manifest["reserved_http_attempts"], 3)

    def test_fallback_manifest_write_failure_is_logged(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "fallback-manifest-failure"

            class FailingFallbackSession(CollectionSession):
                write_count = 0

                def _write_manifest(self, manifest):
                    self.write_count += 1
                    if self.write_count == 3:
                        raise OSError("primary manifest failure")
                    if self.write_count == 4:
                        raise OSError("fallback manifest failure")
                    return super()._write_manifest(manifest)

            session = FailingFallbackSession(
                session_id="fallback-manifest-failure",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=1,
                    maximum_total_http_attempts=3,
                ),
                run_one=lambda **_: None,
                minimum_free_storage_bytes=0,
            )

            with self.assertLogs("oikos.collection", level="ERROR") as captured:
                with self.assertRaisesRegex(OSError, "primary manifest failure"):
                    session.run()

        self.assertIn("fallback manifest failure", captured.output[0])

    def test_terminal_manifest_sync_failure_downgrades_visible_status(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "terminal-manifest-sync-failure"

            class PostReplaceFailureSession(CollectionSession):
                write_count = 0

                def _write_manifest(self, manifest):
                    self.write_count += 1
                    result = super()._write_manifest(manifest)
                    if self.write_count == 4:
                        raise OSError("injected directory sync failure")
                    return result

            def run_one(output_dir, run_id, max_requests, **_):
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                return {"manifest": run_manifest, "runtime_identity": run_id}

            session = PostReplaceFailureSession(
                session_id="terminal-manifest-sync-failure",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=1,
                    maximum_total_http_attempts=3,
                ),
                run_one=run_one,
            )

            with self.assertRaisesRegex(OSError, "directory sync"):
                session.run()

            manifest = json.loads(
                (root / "session-manifest.json").read_text(encoding="utf-8")
            )
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(
                manifest["termination_reason"], "SESSION_MANIFEST_WRITE_FAILED"
            )

    def test_storage_preflight_stops_before_creating_session(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "must-not-create"
            starts = []
            session = CollectionSession(
                session_id="storage-preflight",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(maximum_session_duration_seconds=60),
                run_one=lambda **kwargs: starts.append(kwargs),
                minimum_free_storage_bytes=10**20,
            )

            with self.assertRaisesRegex(OSError, "minimum free storage"):
                session.run()

            self.assertEqual(starts, [])
            self.assertFalse(root.exists())

    def test_session_does_not_start_run_without_minimum_run_window(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "short-window"
            now = [0.0]
            starts = []

            def one_slow_run(output_dir, run_id, max_requests, **_):
                starts.append(run_id)
                run_manifest = _write_run_manifest(
                    output_dir, run_id, max_requests
                )
                now[0] += 70
                return {
                    "manifest": run_manifest,
                    "runtime_identity": "runtime-one",
                }

            session = CollectionSession(
                session_id="short-window",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=100,
                    maximum_observation_runs=2,
                    maximum_total_http_attempts=6,
                ),
                run_one=one_slow_run,
                monotonic=lambda: now[0],
                wait=lambda seconds: now.__setitem__(0, now[0] + seconds),
            )

            manifest = session.run()

            self.assertEqual(len(starts), 1)
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(
                manifest["termination_reason"], "DEADLINE_RUN_WINDOW_TOO_SHORT"
            )
            self.assertEqual(manifest["missed_intervals"], 0)
            self.assertEqual(manifest["missing_runs"], 0)

    def test_overrun_is_missing_when_exactly_60_seconds_remain(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "exact-60-second-window"
            now = [0.0]

            def one_slow_run(output_dir, run_id, max_requests, **_):
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                now[0] += 70
                return {"manifest": run_manifest, "runtime_identity": "runtime-one"}

            session = CollectionSession(
                session_id="exact-60-second-window",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=2,
                    maximum_total_http_attempts=6,
                ),
                run_one=one_slow_run,
                monotonic=lambda: now[0],
                wait=lambda _seconds: None,
            )

            manifest = session.run()

            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(
                manifest["termination_reason"], "DEADLINE_RUN_WINDOW_TOO_SHORT"
            )
            self.assertEqual(manifest["missing_runs"], 1)
            self.assertEqual(manifest["missed_intervals"], 1)

    def test_overrun_missed_intervals_respect_partial_followup_run_budget(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "partial-followup-budget"
            now = [0.0]

            def one_run(output_dir, run_id, max_requests, **_):
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                if run_id.endswith("-001"):
                    now[0] += 240
                return {"manifest": run_manifest, "runtime_identity": run_id}

            session = CollectionSession(
                session_id="partial-followup-budget",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=360,
                    maximum_observation_runs=4,
                    maximum_total_http_attempts=7,
                ),
                run_one=one_run,
                monotonic=lambda: now[0],
                wait=lambda seconds: now.__setitem__(0, now[0] + seconds),
            )

            manifest = session.run()

        self.assertEqual(manifest["missed_intervals"], 2)
        self.assertEqual(manifest["missing_runs"], 2)

    def test_wait_that_leaves_less_than_minimum_run_window_does_not_start(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "wait-short-window"
            now = [0.0]
            started = []

            def one_run(output_dir, run_id, max_requests, **_):
                started.append(run_id)
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                now[0] += 40
                return {"manifest": run_manifest, "runtime_identity": run_id}

            session = CollectionSession(
                session_id="wait-short-window",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=100,
                    maximum_observation_runs=3,
                    maximum_total_http_attempts=9,
                ),
                run_one=one_run,
                monotonic=lambda: now[0],
                wait=lambda seconds: now.__setitem__(0, now[0] + seconds),
            )

            manifest = session.run()

            self.assertEqual(started, ["wait-short-window-run-001"])
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(
                manifest["termination_reason"], "DEADLINE_RUN_WINDOW_TOO_SHORT"
            )
            self.assertEqual(manifest["missing_runs"], 0)

    def test_delayed_wakeup_records_misses_and_starts_one_late_run(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "delayed-wakeup"
            now = [0.0]
            started_at = []
            wait_calls = []

            def one_run(output_dir, run_id, max_requests, **_):
                started_at.append(now[0])
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                if len(started_at) == 1:
                    now[0] += 20
                return {"manifest": run_manifest, "runtime_identity": run_id}

            def delayed_wait(seconds):
                wait_calls.append(seconds)
                now[0] += seconds + (120 if len(wait_calls) == 1 else 0)

            session = CollectionSession(
                session_id="delayed-wakeup",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=600,
                    maximum_observation_runs=3,
                    maximum_total_http_attempts=9,
                ),
                run_one=one_run,
                monotonic=lambda: now[0],
                wait=delayed_wait,
                minimum_free_storage_bytes=0,
            )

            manifest = session.run()

            self.assertEqual(len(wait_calls), 2)
            self.assertEqual(started_at, [0.0, 180.0, 240.0])
            self.assertEqual(manifest["missed_intervals"], 2)
            self.assertEqual(manifest["missing_runs"], 2)
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(
                manifest["termination_reason"], "SCHEDULED_RUN_MISSED"
            )

    def test_small_wakeup_jitter_does_not_count_the_started_run_as_missed(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "wakeup-jitter"
            now = [0.0]
            started_at = []

            def one_run(output_dir, run_id, max_requests, **_):
                started_at.append(now[0])
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                return {"manifest": run_manifest, "runtime_identity": run_id}

            def jittered_wait(seconds):
                now[0] += seconds + 0.001

            session = CollectionSession(
                session_id="wakeup-jitter",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=240,
                    maximum_observation_runs=2,
                    maximum_total_http_attempts=6,
                ),
                run_one=one_run,
                monotonic=lambda: now[0],
                wait=jittered_wait,
                minimum_free_storage_bytes=0,
            )

            manifest = session.run()

        self.assertEqual(len(started_at), 2)
        self.assertAlmostEqual(started_at[1], 60.001)
        self.assertEqual(manifest["missed_intervals"], 0)
        self.assertEqual(manifest["missing_runs"], 0)
        self.assertEqual(manifest["status"], "COMPLETE")

    def test_none_run_result_uses_verified_manifest_without_result_fields(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "none-run-result"

            def one_run(output_dir, run_id, max_requests, **_):
                _write_run_manifest(output_dir, run_id, max_requests)
                return None

            session = CollectionSession(
                session_id="none-run-result",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=1,
                    maximum_total_http_attempts=3,
                ),
                run_one=one_run,
                minimum_free_storage_bytes=0,
            )

            manifest = session.run()

        self.assertEqual(manifest["completed_runs"], 1)
        self.assertIsNone(manifest["runs"][0]["runtime_identity"])
        self.assertIsNone(manifest["runs"][0]["worker_returncode"])
        self.assertEqual(manifest["status"], "COMPLETE")

    def test_reservation_persistence_time_cannot_shrink_run_window(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "reservation-short-window"
            now = [0.0]
            started = []

            class SlowReservationSession(CollectionSession):
                def _write_manifest(self, manifest):
                    result = super()._write_manifest(manifest)
                    if (
                        manifest["started_runs"] == 2
                        and manifest["reserved_http_attempts"] == 3
                    ):
                        now[0] += 1
                    return result

            def one_run(output_dir, run_id, max_requests, **_):
                started.append(run_id)
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                if len(started) == 1:
                    now[0] += 59
                return {"manifest": run_manifest, "runtime_identity": run_id}

            session = SlowReservationSession(
                session_id="reservation-short-window",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=2,
                    maximum_total_http_attempts=6,
                ),
                run_one=one_run,
                monotonic=lambda: now[0],
                wait=lambda seconds: now.__setitem__(0, now[0] + seconds),
            )

            manifest = session.run()

            self.assertEqual(started, ["reservation-short-window-run-001"])
            self.assertEqual(manifest["reserved_http_attempts"], 3)
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(
                manifest["termination_reason"], "DEADLINE_RUN_WINDOW_TOO_SHORT"
            )

    def test_two_public_source_runs_are_controlled_and_runtime_bound(self):
        from oikos.observation import (
            ObservationProfile,
            OwnerApprovalAuthority,
        )

        bubblewrap = shutil.which("bwrap")
        if bubblewrap is None:
            self.skipTest("Bubblewrap is unavailable")
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary)
            output = root / "observations" / "public-control-e2e"
            output.parent.mkdir(mode=0o700)
            limits = CollectionLimits(
                maximum_session_duration_seconds=3600,
                maximum_observation_runs=2,
                maximum_attempts_per_run=3,
                maximum_total_http_attempts=6,
            )
            policy_identity = PublicPolicy().digest
            profile_digest = hashlib.sha256(
                json.dumps(
                    {
                        "provider": "bitbank",
                        "pair": "btc_jpy",
                        "operations": [
                            "ticker",
                            "depth",
                            "circuit_break_info",
                        ],
                        "scheme": "https",
                        "host": "public.bitbank.cc",
                        "port": 443,
                        "method": "GET",
                        "limits": {
                            "collection_interval_seconds": 60.0,
                            "maximum_session_duration_seconds": 3600,
                            "maximum_observation_runs": 2,
                            "maximum_attempts_per_run": 3,
                            "maximum_total_http_attempts": 6,
                            "maximum_storage_bytes": 16 * 1024 * 1024,
                            "minimum_free_storage_bytes": 10 * 1024 * 1024 * 1024,
                        },
                        "application_identity": "oikos.collection.v1",
                        "policy_identity": policy_identity,
                        "real_orders": False,
                        "virtual_orders": False,
                        "llm_inference": False,
                        "paid_fallback": False,
                    },
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode()
            ).hexdigest()
            expires_at = time.monotonic() + 3600
            authority = CollectionOwnerApprovalAuthority(
                session_id="public-control-e2e",
                source="PUBLIC",
                profile_digest=profile_digest,
                output_dir=output,
                expires_at=expires_at,
                maximum_runs=2,
                maximum_total_attempts=6,
                maximum_storage_bytes=limits.maximum_storage_bytes,
                policy_identity=policy_identity,
                run_profile_digest=OwnerApprovalAuthority._profile_identity_digest(
                    ObservationProfile.initial_public_observation()
                ),
            )
            unsigned = SessionApproval(
                session_id="public-control-e2e",
                source="PUBLIC",
                profile_digest=profile_digest,
                output_dir=str(output.resolve()),
                expires_at=expires_at,
                maximum_runs=2,
                maximum_total_attempts=6,
                maximum_storage_bytes=limits.maximum_storage_bytes,
                signature="",
                run_profile_digest=authority.run_profile_digest,
            )
            approval = SessionApproval(
                **{
                    **unsigned.__dict__,
                    "signature": hmac.new(
                        authority._key,
                        authority._payload(unsigned),
                        hashlib.sha256,
                    ).hexdigest(),
                }
            )

            def run_one(**kwargs):
                return run_public_observation(
                    app_root=Path.cwd(),
                    python=sys.executable,
                    bubblewrap=bubblewrap,
                    runtime_files=(),
                    _controlled_responses=_mock_public_payloads(),
                    **{
                        key: value
                        for key, value in kwargs.items()
                        if key not in {
                            "session_authority",
                            "session_approval",
                            "session_deadline",
                            "session_run_number",
                            "session_reserved_run_output_dir",
                            "session_reserved_attempts",
                            "session_reserved_storage_bytes",
                        }
                    },
                    _session_authority=kwargs["session_authority"],
                    _session_approval=kwargs["session_approval"],
                    _session_deadline=kwargs["session_deadline"],
                    _session_run_number=kwargs["session_run_number"],
                    _session_reserved_run_output_dir=kwargs[
                        "session_reserved_run_output_dir"
                    ],
                    _session_reserved_attempts=kwargs["session_reserved_attempts"],
                    _session_reserved_storage_bytes=kwargs[
                        "session_reserved_storage_bytes"
                    ],
                )

            session = CollectionSession(
                session_id="public-control-e2e",
                output_dir=output,
                source="PUBLIC",
                limits=limits,
                run_one=run_one,
                approval_authority=authority,
                approval=approval,
                policy_identity=policy_identity,
                wait=lambda _seconds: None,
            )

            manifest = session.run()

            self.assertEqual(manifest["status"], "COMPLETE")
            self.assertEqual(manifest["completed_runs"], 2)
            self.assertEqual(manifest["http_attempts"], 6)
            self.assertEqual(manifest["broker_requests"], 6)
            self.assertEqual(manifest["transport_attempts"], 6)
            self.assertEqual(manifest["saved_count"], 6)
            self.assertEqual(len({run["runtime_identity"] for run in manifest["runs"]}), 2)

    def test_two_real_bubblewrap_mock_runs_have_distinct_runtime_receipts(self):
        bubblewrap = shutil.which("bwrap")
        if bubblewrap is None:
            self.skipTest("Bubblewrap is unavailable")
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary)
            output = root / "observations" / "collection-e2e"
            output.parent.mkdir(mode=0o700)
            now = [0.0]

            def run_one(**kwargs):
                return run_mock_observation(
                    app_root=Path.cwd(),
                    python=sys.executable,
                    bubblewrap=bubblewrap,
                    runtime_files=(),
                    **kwargs,
                )

            session = CollectionSession(
                session_id="collection-e2e",
                output_dir=output,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=3600,
                    maximum_observation_runs=2,
                    maximum_attempts_per_run=3,
                    maximum_total_http_attempts=6,
                ),
                run_one=run_one,
                monotonic=lambda: now[0],
                wait=lambda _seconds: None,
            )

            manifest = session.run()
            runs = manifest["runs"]

            self.assertEqual(manifest["status"], "COMPLETE")
            self.assertEqual(manifest["completed_runs"], 2)
            self.assertEqual(manifest["http_attempts"], 6)
            self.assertEqual(manifest["saved_count"], 6)
            self.assertEqual(len({item["runtime_identity"] for item in runs}), 2)
            self.assertEqual([item["worker_returncode"] for item in runs], [0, 0])
            self.assertTrue(
                all(
                    json.loads(
                        (output / item["manifest_path"]).read_text(
                            encoding="utf-8"
                        )
                    )["status"] == "COMPLETE"
                    for item in runs
                )
            )

    def test_runs_sequentially_and_writes_digested_session_manifest(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "collection-test"
            starts = []

            def run_one(output_dir: Path, run_id: str, max_requests: int, **_):
                starts.append(run_id)
                run_manifest = _write_run_manifest(
                    output_dir, run_id, max_requests
                )
                return {
                    "manifest": run_manifest,
                    "runtime_identity": f"runtime-{run_id}",
                }

            now = [0.0]
            session = CollectionSession(
                session_id="collection-test",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    collection_interval_seconds=60,
                    maximum_session_duration_seconds=3600,
                    maximum_observation_runs=3,
                    maximum_attempts_per_run=3,
                    maximum_total_http_attempts=9,
                ),
                run_one=run_one,
                monotonic=lambda: now[0],
                wait=lambda seconds: now.__setitem__(0, now[0] + seconds),
            )

            result = session.run()
            manifest = json.loads(
                (root / "session-manifest.json").read_text(encoding="utf-8")
            )

            self.assertEqual(starts, ["collection-test-run-001"] * 1
                             + ["collection-test-run-002"]
                             + ["collection-test-run-003"])
            self.assertEqual(result["status"], "COMPLETE")
            self.assertEqual(manifest["completed_runs"], 3)
            self.assertEqual(manifest["http_attempts"], 9)
            self.assertEqual(len(manifest["runs"]), 3)
            self.assertTrue(all(item["manifest_sha256"] for item in manifest["runs"]))
            unsigned = dict(manifest)
            digest = unsigned.pop("manifest_digest")
            self.assertEqual(
                digest,
                hashlib.sha256(
                    json.dumps(
                        unsigned, sort_keys=True, separators=(",", ":")
                    ).encode()
                ).hexdigest(),
            )
            self.assertEqual(manifest["storage_bytes"], sum(
                path.stat().st_size
                for path in root.rglob("*")
                if path.is_file()
            ))

    def test_stops_without_catch_up_burst_after_late_run(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "collection-late"
            now = [0.0]
            started = []

            def late_run(output_dir: Path, run_id: str, max_requests: int, **_):
                started.append((run_id, now[0]))
                now[0] += 2.5
                run_manifest = _write_run_manifest(
                    output_dir, run_id, max_requests
                )
                return {
                    "manifest": run_manifest,
                    "runtime_identity": f"runtime-{run_id}",
                }

            session = CollectionSession(
                session_id="collection-late",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    collection_interval_seconds=60,
                    maximum_session_duration_seconds=120,
                    maximum_observation_runs=4,
                    maximum_attempts_per_run=3,
                    maximum_total_http_attempts=12,
                ),
                run_one=late_run,
                monotonic=lambda: now[0],
                wait=lambda seconds: now.__setitem__(0, now[0] + seconds),
            )

            result = session.run()

            self.assertEqual(len(started), 2)
            self.assertGreaterEqual(started[1][1] - started[0][1], 60)
            self.assertEqual(result["status"], "INCOMPLETE")
            self.assertEqual(
                result["termination_reason"], "DEADLINE_RUN_WINDOW_TOO_SHORT"
            )

    def test_success_after_missed_interval_keeps_session_incomplete(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "late-then-success"
            now = [0.0]
            started = []

            def run_one(output_dir, run_id, max_requests, **_):
                started.append(run_id)
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                if len(started) == 1:
                    now[0] += 70
                return {"manifest": run_manifest, "runtime_identity": run_id}

            session = CollectionSession(
                session_id="late-then-success",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=240,
                    maximum_observation_runs=2,
                    maximum_total_http_attempts=6,
                ),
                run_one=run_one,
                monotonic=lambda: now[0],
                wait=lambda seconds: now.__setitem__(0, now[0] + seconds),
            )

            manifest = session.run()
            saved_manifest = json.loads(
                (root / "session-manifest.json").read_text(encoding="utf-8")
            )

            self.assertEqual(len(started), 2)
            self.assertEqual(saved_manifest["missed_intervals"], 1)
            self.assertEqual(saved_manifest["missing_runs"], 1)
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(saved_manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["termination_reason"], "SCHEDULED_RUN_MISSED")

    def test_repeated_slight_wait_delays_do_not_count_started_runs_as_missed(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "repeated-wait-delay"
            now = [0.0]
            started = []

            def run_one(output_dir, run_id, max_requests, **_):
                started.append(now[0])
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                return {"manifest": run_manifest, "runtime_identity": run_id}

            def delayed_wait(seconds):
                now[0] += seconds + 0.25

            session = CollectionSession(
                session_id="repeated-wait-delay",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=240,
                    maximum_observation_runs=3,
                    maximum_total_http_attempts=9,
                ),
                run_one=run_one,
                monotonic=lambda: now[0],
                wait=delayed_wait,
            )

            manifest = session.run()

            self.assertEqual(len(started), 3)
            self.assertAlmostEqual(started[1] - started[0], 60.25)
            self.assertAlmostEqual(started[2] - started[1], 60.25)
            self.assertEqual(manifest["missed_intervals"], 0)
            self.assertEqual(manifest["missing_runs"], 0)
            self.assertEqual(manifest["status"], "COMPLETE")

    def test_slow_final_run_does_not_create_an_unplanned_missing_slot(self):
        for maximum_runs, maximum_attempts in ((1, 3), (3, 3)):
            with self.subTest(
                maximum_runs=maximum_runs,
                maximum_attempts=maximum_attempts,
            ):
                with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
                    root = Path(temporary) / "slow-final-run"
                    now = [0.0]

                    def slow_run(output_dir, run_id, max_requests, **_):
                        run_manifest = _write_run_manifest(
                            output_dir, run_id, max_requests
                        )
                        now[0] += 70
                        return {
                            "manifest": run_manifest,
                            "runtime_identity": "mock-runtime",
                        }

                    session = CollectionSession(
                        session_id="slow-final-run",
                        output_dir=root,
                        source="MOCK",
                        limits=CollectionLimits(
                            maximum_session_duration_seconds=3600,
                            maximum_observation_runs=maximum_runs,
                            maximum_total_http_attempts=maximum_attempts,
                        ),
                        run_one=slow_run,
                        monotonic=lambda: now[0],
                        wait=lambda _seconds: None,
                        minimum_free_storage_bytes=0,
                    )

                    manifest = session.run()

                    self.assertEqual(manifest["status"], "COMPLETE")
                    self.assertEqual(manifest["completed_runs"], 1)
                    self.assertEqual(manifest["missed_intervals"], 0)
                    self.assertEqual(manifest["missing_runs"], 0)

    def test_overrun_gap_count_is_bounded_by_remaining_attempt_budget(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "budget-bounded-gap"
            now = [0.0]
            request_budgets = []

            def run_one(output_dir, run_id, max_requests, **_):
                request_budgets.append(max_requests)
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                if len(request_budgets) == 1:
                    now[0] += 130
                return {"manifest": run_manifest, "runtime_identity": "mock-runtime"}

            session = CollectionSession(
                session_id="budget-bounded-gap",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=3600,
                    maximum_observation_runs=3,
                    maximum_total_http_attempts=4,
                ),
                run_one=run_one,
                monotonic=lambda: now[0],
                wait=lambda seconds: now.__setitem__(0, now[0] + seconds),
                minimum_free_storage_bytes=0,
            )

            manifest = session.run()

            self.assertEqual(request_budgets, [3, 1])
            self.assertEqual(manifest["missed_intervals"], 1)
            self.assertEqual(manifest["missing_runs"], 1)
            self.assertEqual(manifest["status"], "INCOMPLETE")

    def test_overrun_gap_count_excludes_slots_after_session_deadline(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as temporary:
            root = Path(temporary) / "deadline-bounded-gap"
            now = [0.0]

            def run_one(output_dir, run_id, max_requests, **_):
                run_manifest = _write_run_manifest(output_dir, run_id, max_requests)
                now[0] += 130
                return {"manifest": run_manifest, "runtime_identity": "mock-runtime"}

            session = CollectionSession(
                session_id="deadline-bounded-gap",
                output_dir=root,
                source="MOCK",
                limits=CollectionLimits(
                    maximum_session_duration_seconds=150,
                    maximum_observation_runs=3,
                    maximum_total_http_attempts=9,
                ),
                run_one=run_one,
                monotonic=lambda: now[0],
                wait=lambda _seconds: None,
                minimum_free_storage_bytes=0,
            )

            manifest = session.run()

            self.assertEqual(manifest["missed_intervals"], 1)
            self.assertEqual(manifest["missing_runs"], 1)
            self.assertEqual(manifest["status"], "INCOMPLETE")


if __name__ == "__main__":
    unittest.main()
