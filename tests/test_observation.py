import unittest
from datetime import datetime, timezone
from pathlib import Path
import tempfile
import json
import hashlib
import base64
import hmac
import shutil
import sys
import threading
import time
from unittest.mock import MagicMock, patch

from oikos.observation import (
    ObservationBudget,
    ObservationLimits,
    ObservationProfile,
    OwnerApproval,
    OwnerApprovalAuthority,
    RuntimeBoundEgressGuard,
    RuntimeIdentity,
    ObservationStore,
    _MockRuntimeContext,
    _collect_mock_worker_output,
    _finish_incomplete_after_error,
    _handle_observation_failure,
    _store_worker_row,
)
from oikos.activation import (
    BrokerReceipt,
    StorageGuard,
    StorageLimits,
    _no_duplicate_keys,
)
from oikos.public_data import normalize
from oikos.public_policy import PublicPolicy, PublicRequest


class ObservationBudgetTests(unittest.TestCase):
    def test_worker_output_wait_uses_earlier_absolute_budget_deadline(self):
        clock = [10.0]
        timeouts = []

        class LateWorker:
            returncode = 0

            def communicate(self, *, timeout):
                timeouts.append(timeout)
                clock[0] = 10.06
                return "late output", ""

        with patch("oikos.observation.time.monotonic", side_effect=lambda: clock[0]):
            result = _collect_mock_worker_output(
                LateWorker(),
                started_at=10.0,
                maximum_duration_seconds=5.0,
                absolute_deadline=10.05,
            )

        self.assertEqual(result, ("late output", "", "DEADLINE_EXCEEDED"))
        self.assertEqual(len(timeouts), 1)
        self.assertAlmostEqual(timeouts[0], 0.05)

    def test_absolute_deadline_stops_and_reaps_active_https_process_before_worker(self):
        from tests.observation_test_support import (
            ControlledProcessTransport,
            sleeping_process_command,
            start_sleeping_worker,
            start_transport_request,
        )

        transport = ControlledProcessTransport(sleeping_process_command())
        _, transport_thread, network_process, _ = start_transport_request(transport)
        worker = start_sleeping_worker()
        started_at = time.monotonic()
        stdout, stderr, reason = _collect_mock_worker_output(
            worker,
            started_at=started_at,
            maximum_duration_seconds=0.2,
            stop_active_transport=lambda: transport.stop_active(
                grace_seconds=0.05, force_seconds=1.0
            ),
        )
        transport_thread.join(timeout=2)

        self.assertEqual((stdout, stderr, reason), ("", "", "DEADLINE_EXCEEDED"))
        self.assertFalse(transport_thread.is_alive())
        self.assertIsNotNone(network_process.returncode)
        self.assertIsNotNone(worker.returncode)
        self.assertLess(time.monotonic() - started_at, 2.0)

    def test_keyboard_interrupt_cleanup_stops_network_process_worker_and_writes_manifest(self):
        from tests.observation_test_support import (
            ControlledProcessTransport,
            sleeping_process_command,
            start_sleeping_worker,
            start_transport_request,
        )

        class Server:
            requests = 0

            def close(self):
                pass

        transport = ControlledProcessTransport(sleeping_process_command())
        _, transport_thread, network_process, _ = start_transport_request(transport)
        worker = start_sleeping_worker()
        server_thread = threading.Thread(target=lambda: None)
        server_thread.start()
        server_thread.join()
        context = _MockRuntimeContext(
            Server(), worker, server_thread, [], None, transport=transport
        )
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            store = ObservationStore(
                Path(directory) / "interrupted",
                run_id="interrupted",
                source="PUBLIC",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                limits=ObservationLimits(maximum_http_attempts=1),
            )
            started_at = time.monotonic()
            _handle_observation_failure(
                store,
                context,
                budget=type("Budget", (), {"attempts": 1})(),
                transport=transport,
                expected_operations=("ticker",),
                cause=KeyboardInterrupt(),
            )
            elapsed = time.monotonic() - started_at
            manifest = json.loads((store.output_dir / "manifest.json").read_text())

        transport_thread.join(timeout=2)
        self.assertFalse(transport_thread.is_alive())
        self.assertIsNotNone(network_process.returncode)
        self.assertIsNotNone(worker.returncode)
        self.assertLess(elapsed, 2.0)
        self.assertEqual(manifest["status"], "INCOMPLETE")

    def test_runtime_invalidation_stops_active_https_process_before_deadline(self):
        from tests.observation_test_support import (
            ControlledProcessTransport,
            sleeping_process_command,
            start_sleeping_worker,
            start_transport_request,
        )

        transport = ControlledProcessTransport(sleeping_process_command())
        _, transport_thread, network_process, _ = start_transport_request(transport)
        worker = start_sleeping_worker()
        started_at = time.monotonic()
        stdout, stderr, reason = _collect_mock_worker_output(
            worker,
            started_at=started_at,
            maximum_duration_seconds=5.0,
            stop_active_transport=lambda: transport.stop_active(
                grace_seconds=0.05, force_seconds=1.0
            ),
            runtime_is_current=lambda: False,
        )
        transport_thread.join(timeout=2)

        self.assertEqual(reason, "RUNTIME_INVALID")
        self.assertFalse(transport_thread.is_alive())
        self.assertIsNotNone(network_process.returncode)
        self.assertIsNotNone(worker.returncode)
        self.assertLess(time.monotonic() - started_at, 2.0)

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

    def test_budget_rejects_non_finite_start_time(self):
        for started_at in (float("nan"), float("inf"), float("-inf")):
            with self.subTest(started_at=started_at):
                with self.assertRaisesRegex(ValueError, "start time"):
                    ObservationBudget(ObservationLimits(), started_at=started_at)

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

    def test_owner_approval_binds_run_and_output_and_uses_finite_tty_wait(self):
        profile = ObservationProfile.initial_public_observation()
        identity = self._unavailable_runtime_identity()
        authority = OwnerApprovalAuthority(
            identity,
            profile,
            run_id="public-run-1",
            output_dir=Path("observations/public-run-1"),
        )
        with (
            patch("oikos.observation.os.open", return_value=41),
            patch("oikos.observation.os.write", return_value=1_000) as write_terminal,
            patch(
                "oikos.observation.os.read",
                return_value=f"AUTHORIZE {identity.digest[:16]}\n".encode(),
            ) as read_terminal,
            patch("oikos.observation.os.close"),
            patch("oikos.observation.select.select", return_value=([41], [], []))
                as wait_for_input,
            patch.object(RuntimeIdentity, "is_current", return_value=True),
            patch(
                "oikos.observation.time.monotonic",
                side_effect=(123.0, 125.0, 125.0),
            ),
        ):
            approval = authority.confirm_from_terminal(timeout_seconds=7.0)

        self.assertIsNotNone(approval)
        self.assertEqual(approval.run_id, "public-run-1")
        self.assertEqual(
            approval.output_dir,
            str(Path("observations/public-run-1").resolve()),
        )
        self.assertEqual(approval.expires_at, 245.0)
        wait_for_input.assert_called_once_with([41], [], [], 5.0)
        self.assertEqual(read_terminal.call_args.args, (41, 256))
        prompt = b"".join(call.args[1] for call in write_terminal.mock_calls).decode()
        self.assertIn("/btc_jpy/ticker", prompt)
        self.assertIn("/btc_jpy/depth", prompt)
        self.assertIn("/btc_jpy/circuit_break_info", prompt)
        self.assertIn("10737418240", prompt)
        self.assertTrue(authority.verifies(approval))

    def test_owner_approval_lifetime_is_capped_by_profile_duration(self):
        profile = ObservationProfile.initial_public_observation()
        identity = self._unavailable_runtime_identity()
        authority = OwnerApprovalAuthority(
            identity,
            profile,
            run_id="public-run-1",
            output_dir=Path("observations/public-run-1"),
        )
        with (
            patch("oikos.observation.os.open", return_value=41),
            patch("oikos.observation.os.write", return_value=1_000),
            patch(
                "oikos.observation.os.read",
                return_value=f"AUTHORIZE {identity.digest[:16]}\n".encode(),
            ),
            patch("oikos.observation.os.close"),
            patch("oikos.observation.select.select", return_value=([41], [], [])),
            patch.object(RuntimeIdentity, "is_current", return_value=True),
            patch(
                "oikos.observation.time.monotonic",
                side_effect=(100.0, 101.0, 101.0),
            ),
        ):
            approval = authority.confirm_from_terminal(timeout_seconds=240.0)

        self.assertIsNotNone(approval)
        self.assertEqual(
            approval.expires_at,
            101.0 + profile.limits.maximum_duration_seconds,
        )

    def test_owner_approval_timeout_fails_closed_without_reading_tty(self):
        profile = ObservationProfile.initial_public_observation()
        identity = self._unavailable_runtime_identity()
        authority = OwnerApprovalAuthority(
            identity,
            profile,
            run_id="public-run-1",
            output_dir=Path("observations/public-run-1"),
        )
        with (
            patch("oikos.observation.os.open", return_value=41),
            patch("oikos.observation.os.write", return_value=1_000),
            patch("oikos.observation.os.read") as read_terminal,
            patch("oikos.observation.os.close"),
            patch("oikos.observation.select.select", return_value=([], [], []))
            as wait_for_terminal,
            patch.object(RuntimeIdentity, "is_current", return_value=True),
        ):
            approval = authority.confirm_from_terminal(timeout_seconds=0.01)

        self.assertIsNone(approval)
        wait_for_terminal.assert_called_once()
        read_terminal.assert_not_called()

    def test_owner_approval_rejects_oversized_terminal_input(self):
        authority = OwnerApprovalAuthority(
            self._unavailable_runtime_identity(),
            ObservationProfile.initial_public_observation(),
            run_id="public-run-1",
            output_dir=Path("observations/public-run-1"),
        )
        with (
            patch("oikos.observation.os.open", return_value=41),
            patch("oikos.observation.os.write", return_value=1_000),
            patch(
                "oikos.observation.os.read",
                side_effect=(b"A" * 256, b"A"),
            ) as read_terminal,
            patch("oikos.observation.os.close"),
            patch("oikos.observation.select.select", return_value=([41], [], [])),
            patch.object(RuntimeIdentity, "is_current", return_value=True),
            patch("oikos.observation.time.monotonic", return_value=123.0),
        ):
            approval = authority.confirm_from_terminal(timeout_seconds=7.0)

        self.assertIsNone(approval)
        self.assertEqual(
            [call.args[1] for call in read_terminal.call_args_list],
            [256, 1],
        )

    def test_owner_approval_rejects_incorrect_terminal_input(self):
        authority = OwnerApprovalAuthority(
            self._unavailable_runtime_identity(),
            ObservationProfile.initial_public_observation(),
            run_id="public-run-1",
            output_dir=Path("observations/public-run-1"),
        )
        with (
            patch("oikos.observation.os.open", return_value=41),
            patch("oikos.observation.os.write", return_value=1_000),
            patch("oikos.observation.os.read", return_value=b"NO\n"),
            patch("oikos.observation.os.close"),
            patch("oikos.observation.select.select", return_value=([41], [], [])),
            patch.object(RuntimeIdentity, "is_current", return_value=True),
        ):
            approval = authority.confirm_from_terminal(timeout_seconds=7.0)

        self.assertIsNone(approval)

    def test_owner_approval_real_pty_partial_input_times_out(self):
        import os
        import pty
        import select
        import tty

        profile = ObservationProfile.initial_public_observation()
        identity = self._unavailable_runtime_identity()
        authority = OwnerApprovalAuthority(
            identity,
            profile,
            run_id="public-run-1",
            output_dir=Path("observations/public-run-1"),
        )
        master_fd, slave_fd = pty.openpty()
        tty.setraw(slave_fd)
        result = []

        def request_approval():
            try:
                result.append(
                    authority.confirm_from_terminal(timeout_seconds=0.2)
                )
            except BaseException as exc:
                result.append(exc)

        thread = threading.Thread(
            target=request_approval
        )
        try:
            with patch(
                "oikos.observation.os.open",
                side_effect=lambda *args, **kwargs: os.dup(slave_fd),
            ), patch.object(RuntimeIdentity, "is_current", return_value=True):
                thread.start()
                ready, _, _ = select.select([master_fd], [], [], 1.0)
                self.assertTrue(ready, "approval prompt was not written to the PTY")
                os.read(master_fd, 4096)
                os.write(master_fd, b"AUTH")
                thread.join(timeout=1.0)
                self.assertFalse(thread.is_alive(), "partial PTY input exceeded timeout")
                self.assertEqual(result, [None])
        finally:
            if thread.is_alive():
                os.write(master_fd, b"\n")
                thread.join(timeout=1.0)
            os.close(master_fd)
            os.close(slave_fd)

    def test_owner_authority_rejects_wrong_approval_type_without_exception(self):
        authority = OwnerApprovalAuthority(
            self._unavailable_runtime_identity(),
            ObservationProfile.initial_public_observation(),
            run_id="run-1",
            output_dir=Path("observations/run-1"),
        )

        self.assertFalse(authority.verifies({"signature": "not-an-approval"}))

    def test_egress_guard_rejects_test_identity_not_bound_to_live_runtime(self):
        profile = ObservationProfile.initial_public_observation()
        identity = self._unavailable_runtime_identity()
        approval = OwnerApproval(
            runtime_digest=identity.digest,
            run_id="run-1",
            output_dir=str(Path("observations/run-1").resolve()),
            profile_digest=OwnerApprovalAuthority._profile_digest(profile),
            host=profile.host,
            port=profile.port,
            method=profile.method,
            paths=("/btc_jpy/ticker",),
            maximum_attempts=profile.limits.maximum_http_attempts,
            expires_at=1000.0,
            maximum_storage_bytes=profile.limits.maximum_storage_bytes,
            signature="forged",
        )

        authority = OwnerApprovalAuthority(
            identity,
            profile,
            run_id="run-1",
            output_dir=Path("observations/run-1"),
        )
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

    def test_public_mode_bubblewrap_e2e_uses_local_transport_and_bound_approval(self):
        from tests.observation_test_support import require_bubblewrap

        bubblewrap = require_bubblewrap(self)

        from oikos.observation import _mock_public_payloads, run_public_observation

        def approval_fixture(authority, identity, profile):
            unsigned = OwnerApproval(
                runtime_digest=identity.digest,
                run_id="live-path-e2e",
                output_dir=authority.output_dir,
                profile_digest=authority._profile_digest(profile),
                host=profile.host,
                port=profile.port,
                method=profile.method,
                paths=tuple(
                    f"/{profile.pair}/{operation}"
                    for operation in profile.operations
                ),
                maximum_attempts=profile.limits.maximum_http_attempts,
                expires_at=time.monotonic() + 100,
                maximum_storage_bytes=profile.limits.maximum_storage_bytes,
                signature="",
            )
            signature = hmac.new(
                authority._key,
                authority._payload(unsigned),
                hashlib.sha256,
            ).hexdigest()
            approval = OwnerApproval(**{**unsigned.__dict__, "signature": signature})
            if not authority.verifies(approval):
                raise AssertionError(
                    "test approval fields do not match authority: "
                    f"{approval!r} versus run={authority.run_id}, "
                    f"output={authority.output_dir}, profile="
                    f"{authority._profile_digest(profile)}"
                )
            return approval

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            parent = Path(directory) / "observations"
            parent.mkdir(mode=0o700)
            result = run_public_observation(
                output_dir=parent / "live-path-e2e",
                run_id="live-path-e2e",
                max_requests=3,
                max_duration_seconds=15,
                app_root=Path.cwd(),
                python=sys.executable,
                bubblewrap=bubblewrap,
                runtime_files=(),
                _controlled_responses=_mock_public_payloads(),
                _approval_provider=approval_fixture,
            )
            manifest = result["manifest"]
            self.assertEqual(manifest["status"], "COMPLETE", result)
            observations = [
                json.loads(line)
                for line in (parent / "live-path-e2e" / "observations.jsonl")
                .read_text(encoding="utf-8").splitlines()
            ]

        self.assertEqual(manifest["source"], "PUBLIC")
        self.assertEqual(manifest["status"], "COMPLETE")
        self.assertEqual(manifest["saved_count"], 3)
        self.assertEqual(result["broker_requests"], 3)
        self.assertEqual(result["transport_attempts"], 3)
        self.assertEqual(
            [row["operation"] for row in observations],
            ["ticker", "depth", "circuit_break_info"],
        )
        self.assertTrue(all(row["provider"] == "bitbank" for row in observations))

    def test_public_launcher_fails_closed_when_bubblewrap_is_unavailable(self):
        from oikos.observation import run_public_observation

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            parent = Path(directory) / "observations"
            parent.mkdir(mode=0o700)
            output = parent / "live-run"

            with self.assertRaisesRegex(FileNotFoundError, "Bubblewrap"):
                run_public_observation(
                    output_dir=output,
                    run_id="live-run",
                    max_requests=3,
                    max_duration_seconds=120,
                    app_root=Path.cwd(),
                    python=sys.executable,
                    bubblewrap="",
                    runtime_files=(Path(sys.executable),),
                )

            self.assertFalse(output.exists())

    def test_public_startup_failure_after_store_creation_writes_incomplete_manifest(self):
        from oikos.observation import OwnerApproval, run_public_observation

        identity = self._unavailable_runtime_identity()

        class Worker:
            def poll(self):
                return 0

        class Server:
            runtime_identity = None
            requests = 0

        class Context:
            def __init__(self):
                self.identity = identity
                self.worker = Worker()
                self.server = Server()

        class Guard:
            def __init__(self, *args, **kwargs):
                pass

            def allow_https(self, method, host, path):
                return True

        def approve(authority, selected_identity, profile):
            unsigned = OwnerApproval(
                runtime_digest=selected_identity.digest,
                run_id="startup-failure",
                output_dir=authority.output_dir,
                profile_digest=authority._profile_digest(profile),
                host=profile.host,
                port=profile.port,
                method=profile.method,
                paths=tuple(
                    f"/{profile.pair}/{operation}"
                    for operation in profile.operations
                ),
                maximum_attempts=profile.limits.maximum_http_attempts,
                expires_at=time.monotonic() + 30,
                maximum_storage_bytes=profile.limits.maximum_storage_bytes,
                signature="",
            )
            signature = hmac.new(
                authority._key,
                authority._payload(unsigned),
                hashlib.sha256,
            ).hexdigest()
            return OwnerApproval(**{**unsigned.__dict__, "signature": signature})

        def fail_after_approval(**kwargs):
            kwargs["before_worker_release"](Context())
            raise OSError("synthetic launcher-ready failure")

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            parent = Path(directory) / "observations"
            parent.mkdir()
            output = parent / "startup-failure"
            with (
                patch.object(RuntimeIdentity, "is_current", return_value=True),
                patch("oikos.observation.RuntimeBoundEgressGuard", Guard),
                patch("oikos.observation._start_mock_runtime", side_effect=fail_after_approval),
                self.assertRaisesRegex(OSError, "synthetic launcher-ready failure"),
            ):
                run_public_observation(
                    output_dir=output,
                    run_id="startup-failure",
                    max_requests=3,
                    max_duration_seconds=15,
                    app_root=Path.cwd(),
                    python=sys.executable,
                    bubblewrap="unused-in-test",
                    runtime_files=(Path(sys.executable),),
                    _controlled_responses={},
                    _approval_provider=approve,
                )

            manifest = json.loads((output / "manifest.json").read_text())
            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["termination_reason"], "WORKER_ERROR")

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
                limits=ObservationLimits(
                    maximum_http_attempts=1,
                    maximum_storage_bytes=4096,
                ),
                storage_guard=StorageGuard(
                    StorageLimits(minimum_available_bytes=1)
                ),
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
            manifest = store.finish(
                reason="REQUEST_BUDGET_EXHAUSTED",
                attempts=1,
                broker_requests=1,
                transport_attempts=1,
                expected_operations=("ticker",),
            )

            row = json.loads((output / "observations.jsonl").read_text().strip())
            self.assertTrue(saved.ok)
            self.assertEqual(row["raw_payload_digest"], hashlib.sha256(raw).hexdigest())
            self.assertEqual(row["validation_result"], "NO_TRADE")
            self.assertEqual(manifest["status"], "COMPLETE")
            self.assertEqual(manifest["saved_count"], 1)
            self.assertEqual(manifest["attempts"], 1)
            self.assertEqual(manifest["broker_requests"], 1)
            self.assertEqual(manifest["transport_attempts"], 1)
            self.assertTrue((output / "manifest.json").is_file())

    def test_store_rejects_output_path_different_from_approved_path_before_write(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            actual_parent = root / "actual"
            approved_parent = root / "approved"
            actual_parent.mkdir()
            approved_parent.mkdir()
            alias = root / "alias"
            alias.symlink_to(actual_parent, target_is_directory=True)
            output = alias / "run-1"
            approved_output = approved_parent / "run-1"

            with self.assertRaisesRegex(ValueError, "approved output"):
                ObservationStore(
                    output,
                    run_id="run-1",
                    source="PUBLIC",
                    policy_digest="sha256:policy",
                    runtime_identity="sha256:runtime",
                    expected_output_dir=approved_output,
                )

            self.assertFalse((actual_parent / "run-1").exists())
            self.assertFalse(approved_output.exists())

    def test_worker_receipt_time_survives_delayed_parent_normalization(self):
        profile = ObservationProfile.initial_public_observation()
        policy = PublicPolicy()
        received_at = datetime.now(timezone.utc).replace(microsecond=0)
        raw = json.dumps(
            {
                "success": 1,
                "data": {
                    "sell": "101",
                    "buy": "100",
                    "high": "110",
                    "low": "90",
                    "open": "95",
                    "last": "100.5",
                    "vol": "12.3",
                    "timestamp": 1,
                },
            },
            separators=(",", ":"),
        ).encode()
        row = {
            "operation": "ticker",
            "receipt_operation": "ticker",
            "raw_payload_b64": base64.b64encode(raw).decode("ascii"),
            "raw_payload_digest": hashlib.sha256(raw).hexdigest(),
            "received_at": received_at.isoformat().replace("+00:00", "Z"),
        }

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory) / "run-1"
            store = ObservationStore(
                output,
                run_id="run-1",
                source="MOCK",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                limits=ObservationLimits(maximum_http_attempts=1),
                storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=1)),
            )
            _store_worker_row(
                row,
                store=store,
                profile=profile,
                policy=policy,
                expected_receipt=BrokerReceipt(
                    "ticker",
                    received_at,
                    hashlib.sha256(raw).hexdigest(),
                ),
                base64_module=base64,
                normalize=normalize,
                no_duplicate_keys=_no_duplicate_keys,
            )

            saved = json.loads((output / "observations.jsonl").read_text().strip())

        self.assertEqual(saved["received_timestamp"], row["received_at"])
        self.assertEqual(saved["availability_timestamp"], row["received_at"])
        self.assertGreater(
            datetime.fromisoformat(
                saved["ingestion_timestamp"].replace("Z", "+00:00")
            ),
            received_at,
        )

    def test_worker_receipt_rejects_invalid_timestamp(self):
        from tests.observation_test_support import ticker_payload_bytes

        profile = ObservationProfile.initial_public_observation()
        policy = PublicPolicy()
        raw = ticker_payload_bytes()
        row = {
            "operation": "ticker",
            "receipt_operation": "ticker",
            "raw_payload_b64": base64.b64encode(raw).decode("ascii"),
            "raw_payload_digest": hashlib.sha256(raw).hexdigest(),
            "received_at": "not-a-timestamp",
        }

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory) / "run-1"
            store = ObservationStore(
                output,
                run_id="run-1",
                source="MOCK",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                limits=ObservationLimits(maximum_http_attempts=1),
                storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=1)),
            )
            _store_worker_row(
                row,
                store=store,
                profile=profile,
                policy=policy,
                expected_receipt=BrokerReceipt(
                    "ticker",
                    datetime.now(timezone.utc),
                    hashlib.sha256(raw).hexdigest(),
                ),
                base64_module=base64,
                normalize=normalize,
                no_duplicate_keys=_no_duplicate_keys,
            )

            self.assertFalse((output / "observations.jsonl").exists())
            self.assertEqual(store.failed_count, 1)

    def test_worker_receipt_rejects_operation_or_digest_mismatch(self):
        from tests.observation_test_support import ticker_payload_bytes

        profile = ObservationProfile.initial_public_observation()
        policy = PublicPolicy()
        received_at = datetime.now(timezone.utc)
        raw = ticker_payload_bytes()
        base_row = {
            "operation": "ticker",
            "receipt_operation": "ticker",
            "raw_payload_b64": base64.b64encode(raw).decode("ascii"),
            "raw_payload_digest": hashlib.sha256(raw).hexdigest(),
            "received_at": received_at.isoformat().replace("+00:00", "Z"),
        }
        expected_receipts = (
            BrokerReceipt("depth", received_at, hashlib.sha256(raw).hexdigest()),
            BrokerReceipt("ticker", received_at, "0" * 64),
        )

        for expected_receipt in expected_receipts:
            with self.subTest(expected_receipt=expected_receipt):
                with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                    output = Path(directory) / "run-1"
                    store = ObservationStore(
                        output,
                        run_id="run-1",
                        source="MOCK",
                        policy_digest="sha256:policy",
                        runtime_identity="sha256:runtime",
                        limits=ObservationLimits(maximum_http_attempts=1),
                        storage_guard=StorageGuard(
                            StorageLimits(minimum_available_bytes=1)
                        ),
                    )
                    _store_worker_row(
                        base_row,
                        store=store,
                        profile=profile,
                        policy=policy,
                        expected_receipt=expected_receipt,
                        base64_module=base64,
                        normalize=normalize,
                        no_duplicate_keys=_no_duplicate_keys,
                    )

                    self.assertFalse((output / "observations.jsonl").exists())
                    self.assertEqual(store.failed_count, 1)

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

            manifest = store.finish(
                reason="WORKER_ERROR",
                attempts=0,
                broker_requests=0,
                transport_attempts=0,
                expected_operations=(),
            )

            self.assertEqual(manifest["status"], "INCOMPLETE")
            self.assertEqual(manifest["termination_reason"], "WORKER_ERROR")

    def test_store_completion_requires_budget_counts_and_operation_sequence(self):
        cases = (
            ("insufficient", 0, 0, 0, (), ()),
            ("excessive", 2, 2, 2, ("ticker", "depth"), ("ticker", "depth")),
            ("broker_mismatch", 1, 0, 1, ("ticker",), ("ticker",)),
            ("transport_mismatch", 1, 1, 0, ("ticker",), ("ticker",)),
            ("operation_sequence", 1, 1, 1, ("ticker",), ("depth",)),
        )
        for (
            name,
            attempts,
            broker_requests,
            transport_attempts,
            saved_operations,
            expected_operations,
        ) in cases:
            with self.subTest(name=name), tempfile.TemporaryDirectory(
                dir=Path.cwd()
            ) as directory:
                store = ObservationStore(
                    Path(directory) / "run-1",
                    run_id="run-1",
                    source="MOCK",
                    policy_digest="sha256:policy",
                    runtime_identity="sha256:runtime",
                    limits=ObservationLimits(maximum_http_attempts=1),
                    storage_guard=StorageGuard(
                        StorageLimits(minimum_available_bytes=1)
                    ),
                )

                now = datetime.now(timezone.utc)
                for operation in saved_operations:
                    self.assertTrue(
                        store.append(
                            operation=operation,
                            provider="mock",
                            pair="btc_jpy",
                            raw_payload=b"{}",
                            normalized_payload=None,
                            source_timestamp=None,
                            received_at=now,
                            availability_at=now,
                            schema_identity="schema",
                            adapter_version="1",
                            validation_result="VALID",
                        ).ok
                    )

                manifest = store.finish(
                    reason="REQUEST_BUDGET_EXHAUSTED",
                    attempts=attempts,
                    broker_requests=broker_requests,
                    transport_attempts=transport_attempts,
                    expected_operations=expected_operations,
                )

                self.assertEqual(manifest["status"], "INCOMPLETE")

    def test_observation_store_syncs_directories_for_durable_files(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            parent = Path(directory)
            output = parent / "run-1"
            with (
                patch(
                    "oikos.observation._fsync_directory",
                    side_effect=OSError("parent sync failed"),
                ),
                self.assertRaisesRegex(OSError, "parent sync failed"),
            ):
                ObservationStore(
                    parent / "failed-run",
                    run_id="failed-run",
                    source="MOCK",
                    policy_digest="sha256:policy",
                    runtime_identity="sha256:runtime",
                )

            with patch("oikos.observation._fsync_directory") as sync_directory:
                store = ObservationStore(
                    output,
                    run_id="run-1",
                    source="MOCK",
                    policy_digest="sha256:policy",
                    runtime_identity="sha256:runtime",
                    limits=ObservationLimits(maximum_http_attempts=1),
                    storage_guard=StorageGuard(
                        StorageLimits(minimum_available_bytes=1)
                    ),
                )
                sync_directory.assert_any_call(parent)
                sync_directory.assert_any_call(output)
                sync_directory.reset_mock()

                now = datetime.now(timezone.utc)
                self.assertTrue(
                    store.append(
                        operation="ticker",
                        provider="mock",
                        pair="btc_jpy",
                        raw_payload=b"{}",
                        normalized_payload=None,
                        source_timestamp=None,
                        received_at=now,
                        availability_at=now,
                        schema_identity="schema",
                        adapter_version="1",
                        validation_result="VALID",
                    ).ok
                )
                sync_directory.assert_called_once_with(output)

                sync_directory.reset_mock()
                sync_directory.side_effect = OSError("directory sync failed")
                with self.assertRaises(OSError):
                    store.finish(
                        reason="REQUEST_BUDGET_EXHAUSTED",
                        attempts=1,
                        broker_requests=1,
                        transport_attempts=1,
                        expected_operations=("ticker",),
                    )
                sync_directory.assert_called_once_with(output)
                self.assertFalse(store._terminal_written)

    def test_first_observation_directory_sync_failure_prevents_completion(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory) / "run-1"
            store = ObservationStore(
                output,
                run_id="run-1",
                source="MOCK",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                limits=ObservationLimits(maximum_http_attempts=1),
                storage_guard=StorageGuard(
                    StorageLimits(minimum_available_bytes=1)
                ),
            )
            now = datetime.now(timezone.utc)
            with patch(
                "oikos.observation._fsync_directory",
                side_effect=OSError("observation directory sync failed"),
            ):
                result = store.append(
                    operation="ticker",
                    provider="mock",
                    pair="btc_jpy",
                    raw_payload=b"{}",
                    normalized_payload=None,
                    source_timestamp=None,
                    received_at=now,
                    availability_at=now,
                    schema_identity="schema",
                    adapter_version="1",
                    validation_result="VALID",
                )

            self.assertEqual(result.code, "STORAGE_ERROR")
            self.assertTrue(store._failed)
            manifest = store.finish(
                reason="REQUEST_BUDGET_EXHAUSTED",
                attempts=1,
                broker_requests=1,
                transport_attempts=1,
                expected_operations=("ticker",),
            )
            self.assertEqual(manifest["status"], "INCOMPLETE")

    def test_store_completion_rejects_wrong_operation_order(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            store = ObservationStore(
                Path(directory) / "run-1",
                run_id="run-1",
                source="MOCK",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                limits=ObservationLimits(maximum_http_attempts=1),
                storage_guard=StorageGuard(
                    StorageLimits(minimum_available_bytes=1)
                ),
            )
            received = datetime.now(timezone.utc)
            store.append(
                operation="ticker",
                provider="mock",
                pair="btc_jpy",
                raw_payload=b"{}",
                normalized_payload={},
                source_timestamp=None,
                received_at=received,
                availability_at=received,
                schema_identity="schema",
                adapter_version="adapter",
                validation_result="OK",
            )

            manifest = store.finish(
                reason="REQUEST_BUDGET_EXHAUSTED",
                attempts=1,
                broker_requests=1,
                transport_attempts=1,
                expected_operations=("depth",),
            )

        self.assertEqual(manifest["status"], "INCOMPLETE")
        self.assertEqual(
            manifest["termination_reason"],
            "OBSERVATION_INTEGRITY_MISMATCH",
        )

    def test_worker_timeout_kills_process_after_terminate_timeout(self):
        import subprocess

        class StuckWorker:
            returncode = None
            communicate_calls = 0
            terminated = False
            killed = False

            def communicate(self, *, timeout):
                self.communicate_calls += 1
                if self.communicate_calls < 3:
                    raise subprocess.TimeoutExpired("worker", timeout)
                self.returncode = -9
                return "", ""

            def poll(self):
                return self.returncode

            def terminate(self):
                self.terminated = True

            def kill(self):
                self.killed = True

        worker = StuckWorker()

        stdout, stderr, reason = _collect_mock_worker_output(
            worker,
            started_at=0,
            maximum_duration_seconds=0,
        )

        self.assertEqual((stdout, stderr, reason), ("", "", "DEADLINE_EXCEEDED"))
        self.assertTrue(worker.terminated)
        self.assertTrue(worker.killed)
        self.assertEqual(worker.communicate_calls, 3)

    def test_worker_output_returned_after_deadline_is_not_success(self):
        class CompletedWorker:
            returncode = 0

            def communicate(self, *, timeout):
                clock[0] = 12.0
                return "late output", ""

        clock = [10.0]
        with patch("oikos.observation.time.monotonic", side_effect=lambda: clock[0]):
            stdout, stderr, reason = _collect_mock_worker_output(
                CompletedWorker(),
                started_at=0.0,
                maximum_duration_seconds=11.0,
            )

        self.assertEqual((stdout, stderr, reason), ("late output", "", "DEADLINE_EXCEEDED"))

    def test_startup_identity_received_at_deadline_is_rejected(self):
        from oikos.observation import _wait_for_runtime_identity

        clock = [5.0]
        identity = object()

        class Server:
            runtime_identity = identity

        class Worker:
            returncode = 0

            def poll(self):
                return 0

            def communicate(self, *, timeout):
                return "", ""

        with patch("oikos.observation.time.monotonic", side_effect=lambda: clock[0]):
            with self.assertRaisesRegex(RuntimeError, "RUNTIME_BOUNDARY_UNAVAILABLE"):
                _wait_for_runtime_identity(Server(), Worker(), deadline=5.0)

    def test_startup_identity_is_accepted_when_worker_exits_before_deadline(self):
        from oikos.observation import _wait_for_runtime_identity

        identity = object()

        class Server:
            runtime_identity = identity

        class Worker:
            returncode = 0

            def poll(self):
                return 0

            def communicate(self, *, timeout):
                return "", ""

        with patch("oikos.observation.time.monotonic", return_value=4.0):
            result = _wait_for_runtime_identity(Server(), Worker(), deadline=5.0)

        self.assertIs(result, identity)

    def test_startup_launch_finishing_after_deadline_is_cleaned_up(self):
        from oikos.observation import _start_mock_runtime

        events = []

        class FakeServer:
            def __init__(self, *args, **kwargs):
                self.runtime_identity_factory = None
                self.closed = False

            def open(self):
                pass

            def close(self):
                self.closed = True

        class FakeThread:
            def __init__(self, *args, **kwargs):
                self.started = False

            def start(self):
                events.append("broker-thread")
                self.started = True

            def join(self, timeout=None):
                pass

            def is_alive(self):
                return False

        class FakeWorker:
            pid = 123
            returncode = None
            stdout = None
            stderr = None

            def poll(self):
                return self.returncode

        class FakeRunner:
            def __init__(self, *args, **kwargs):
                pass

            def start_probe(self):
                events.append("worker")
                clock[0] = 2.0
                return FakeWorker()

        clock = [0.0]
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("oikos.activation.BrokerServer", FakeServer),
            patch("oikos.activation.BubblewrapRunner", FakeRunner),
            patch("threading.Thread", FakeThread),
            patch("oikos.observation.time.monotonic", side_effect=lambda: clock[0]),
            patch("oikos.observation._stop_worker_and_collect", return_value=("", "")) as stop,
        ):
            with self.assertRaisesRegex(TimeoutError, "startup deadline"):
                _start_mock_runtime(
                    root=Path(directory),
                    app_root=Path.cwd(),
                    python="python",
                    bubblewrap="bwrap",
                    runtime_files=(Path(__file__),),
                    policy=PublicPolicy(),
                    transport=object(),
                    max_requests=1,
                    limits=ObservationLimits(maximum_http_attempts=1),
                    startup_deadline=1.0,
                )

        stop.assert_called_once()
        self.assertEqual(events, ["worker", "broker-thread"])

    def test_accepted_worker_row_is_saved_without_deadline_gate(self):
        profile = ObservationProfile.initial_public_observation()
        policy = PublicPolicy()
        from tests.observation_test_support import ticker_payload_bytes

        received_at = datetime.now(timezone.utc).replace(microsecond=0)
        raw = ticker_payload_bytes()
        row = {
            "operation": "ticker",
            "receipt_operation": "ticker",
            "raw_payload_b64": base64.b64encode(raw).decode("ascii"),
            "raw_payload_digest": hashlib.sha256(raw).hexdigest(),
            "received_at": received_at.isoformat().replace("+00:00", "Z"),
        }

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory) / "run-1"
            store = ObservationStore(
                output,
                run_id="run-1",
                source="PUBLIC",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                limits=ObservationLimits(maximum_http_attempts=1),
                storage_guard=StorageGuard(StorageLimits(minimum_available_bytes=1)),
            )
            _store_worker_row(
                row,
                store=store,
                profile=profile,
                policy=policy,
                expected_receipt=BrokerReceipt(
                    "ticker",
                    received_at,
                    hashlib.sha256(raw).hexdigest(),
                ),
                base64_module=base64,
                normalize=normalize,
                no_duplicate_keys=_no_duplicate_keys,
                source="PUBLIC",
            )
            manifest = store.finish(
                reason="DEADLINE_EXCEEDED",
                attempts=1,
                broker_requests=1,
                transport_attempts=1,
                expected_operations=("ticker",),
            )
            saved = json.loads((output / "observations.jsonl").read_text().strip())

        self.assertEqual(saved["raw_payload"], raw.decode("utf-8"))
        self.assertEqual(saved["raw_payload_digest"], hashlib.sha256(raw).hexdigest())
        self.assertEqual(saved["provider"], "bitbank")
        self.assertEqual(manifest["saved_count"], 1)
        self.assertEqual(manifest["status"], "INCOMPLETE")

    def test_keyboard_interrupt_failure_records_incomplete_and_cleans_runtime(self):
        events = []

        class Context:
            server = type("Server", (), {"requests": 0})()

            def close(self):
                events.append(("close",))
                self.server.requests = 2

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory) / "run-1"
            store = ObservationStore(
                output,
                run_id="run-1",
                source="MOCK",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                limits=ObservationLimits(maximum_http_attempts=1),
                storage_guard=StorageGuard(
                    StorageLimits(minimum_available_bytes=1)
                ),
            )
            budget = type("Budget", (), {"attempts": 0})()
            transport = type("Transport", (), {"calls": 0})()
            context = Context()
            _handle_observation_failure(
                store,
                context,
                budget=budget,
                transport=transport,
                expected_operations=("ticker",),
                cause=KeyboardInterrupt(),
            )
            manifest = json.loads((output / "manifest.json").read_text())

        self.assertEqual(manifest["status"], "INCOMPLETE")
        self.assertEqual(manifest["termination_reason"], "WORKER_ERROR")
        self.assertEqual(manifest["attempts"], 0)
        self.assertEqual(manifest["broker_requests"], 2)
        self.assertEqual(manifest["transport_attempts"], 0)
        self.assertEqual(events, [("close",)])

    def test_terminal_manifest_is_not_written_twice_after_completion(self):
        class Store:
            _terminal_written = True

            def record_failure(self, operation):
                raise AssertionError("completed store must not be modified")

            def finish(self, **kwargs):
                raise AssertionError("terminal manifest must not be written twice")

        class Context:
            closed = False

            def close(self):
                self.closed = True

        context = Context()
        _handle_observation_failure(
            Store(),
            context,
            budget=type("Budget", (), {"attempts": 1})(),
            transport=type("Transport", (), {"calls": 1})(),
            expected_operations=("ticker",),
            cause=KeyboardInterrupt(),
        )

        self.assertTrue(context.closed)

    def test_keyboard_interrupt_cleanup_failure_still_writes_terminal_manifest(self):
        class Context:
            server = type("Server", (), {"requests": 0})()

            def close(self):
                raise OSError("cleanup failed")

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory) / "run-1"
            store = ObservationStore(
                output,
                run_id="run-1",
                source="MOCK",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                limits=ObservationLimits(maximum_http_attempts=1),
            )
            with self.assertRaisesRegex(
                RuntimeError, "OBSERVATION_FAILURE_UNRESOLVED"
            ):
                _handle_observation_failure(
                    store,
                    Context(),
                    budget=type("Budget", (), {"attempts": 0})(),
                    transport=type("Transport", (), {"calls": 0})(),
                    expected_operations=("ticker",),
                    cause=KeyboardInterrupt(),
                )

            manifest = json.loads((output / "manifest.json").read_text())
            self.assertEqual(manifest["status"], "INCOMPLETE")

    def test_repeated_close_after_failure_is_idempotent_and_finishes_manifest(self):
        class Store:
            _terminal_written = False
            finish_called = False

            def record_failure(self, operation):
                pass

            def finish(self, **kwargs):
                self.finish_called = True

        import threading

        class Server:
            requests = 1

            def close(self):
                pass

        class Worker:
            stdout = None
            stderr = None

            def poll(self):
                return None

        store = Store()
        thread = threading.Thread(target=lambda: None)
        thread.start()
        thread.join()
        context = _MockRuntimeContext(Server(), Worker(), thread, [], None)
        with patch("oikos.observation._stop_worker_and_collect",
                   side_effect=RuntimeError("worker did not stop")):
            with self.assertRaisesRegex(RuntimeError, "runtime cleanup failed"):
                context.close()

            _handle_observation_failure(
                store,
                context,
                budget=type("Budget", (), {"attempts": 1})(),
                transport=type("Transport", (), {"calls": 1})(),
                expected_operations=("ticker",),
                cause=RuntimeError("normal-path cleanup failed"),
            )

        self.assertTrue(store.finish_called)

    def test_worker_nonzero_exit_is_not_budget_exhaustion(self):
        class FailedWorker:
            returncode = 7

            def communicate(self, *, timeout):
                return "", "synthetic worker failure"

        with patch("oikos.observation.time.monotonic", return_value=0.5):
            stdout, stderr, reason = _collect_mock_worker_output(
                FailedWorker(),
                started_at=0,
                maximum_duration_seconds=1,
            )

        self.assertEqual((stdout, stderr), ("", "synthetic worker failure"))
        self.assertEqual(reason, "WORKER_ERROR")

    def test_runtime_cleanup_continues_after_pipe_close_failure(self):
        import threading

        class Stream:
            closed = False

            def __init__(self, fail=False):
                self.fail = fail

            def close(self):
                self.closed = True
                if self.fail:
                    raise OSError("synthetic pipe close failure")

        class Worker:
            returncode = 0
            stdout = Stream(fail=True)
            stderr = Stream()

            def poll(self):
                return self.returncode

        class Server:
            closed = False

            def close(self):
                self.closed = True

        server = Server()
        worker = Worker()
        thread = threading.Thread(target=lambda: None)
        thread.start()
        thread.join()
        context = _MockRuntimeContext(server, worker, thread, [], None)

        with self.assertRaisesRegex(RuntimeError, "runtime cleanup failed"):
            context.close()

        self.assertTrue(worker.stderr.closed)
        self.assertTrue(server.closed)
        self.assertFalse(thread.is_alive())

    def test_terminal_manifest_storage_failure_is_explicit(self):
        class FailTerminalWrite:
            checks = 0

            def check(self, path, run_storage_bytes):
                self.checks += 1
                if self.checks > 1:
                    raise OSError("synthetic terminal storage failure")

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory) / "run-1"
            store = ObservationStore(
                output,
                run_id="run-1",
                source="MOCK",
                policy_digest="sha256:policy",
                runtime_identity="sha256:runtime",
                limits=ObservationLimits(maximum_http_attempts=1),
                storage_guard=FailTerminalWrite(),
            )

            with self.assertRaisesRegex(
                RuntimeError,
                "TERMINAL_MANIFEST_PERSIST_FAILED",
            ):
                _finish_incomplete_after_error(
                    store,
                    attempts=0,
                    broker_requests=0,
                    transport_attempts=0,
                    expected_operations=("ticker",),
                    cause=RuntimeError("synthetic worker failure"),
                )

            manifest = json.loads((output / "manifest.json").read_text())
            self.assertEqual(manifest["status"], "RUNNING")


if __name__ == "__main__":
    unittest.main()
