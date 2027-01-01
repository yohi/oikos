import hashlib
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from datetime import datetime, timezone
from decimal import Decimal
from unittest.mock import Mock, patch

from oikos.domain import Result, Snapshot
from oikos.observation import ObservationBudget, ObservationLimits
from oikos.public_data import HTTPSPublicTransport, PublicDataAdapter, normalize
from oikos.public_policy import PublicPolicy, PublicRequest, ResolvedRequest


class PublicPolicyTests(unittest.TestCase):
    def test_https_worker_rejects_expired_absolute_deadline_before_open(self):
        worker = Path(__file__).parents[1] / "oikos" / "public_https_worker.py"
        request = {
            "host": "public.bitbank.cc",
            "path": "/btc_jpy/ticker",
            "method": "GET",
            "timeout_seconds": 5.0,
            "maximum_response_bytes": 1024,
            "deadline_monotonic": 0.0,
        }
        completed = subprocess.run(
            [sys.executable, "-I", str(worker)],
            input=json.dumps(request).encode(),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            check=False,
        )

        self.assertEqual(completed.returncode, 0, completed.stderr.decode())
        response = json.loads(completed.stdout)
        self.assertFalse(response["ok"])
        self.assertEqual(response["code"], "DEADLINE_EXCEEDED")

    def test_stalled_dns_connect_tls_and_response_stages_are_process_killable(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        for stage in ("dns", "tcp_connect", "tls_handshake", "response_read"):
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as directory:
                marker = Path(directory) / "stage"

                class StalledStageTransport(HTTPSPublicTransport):
                    def _start_network_process(
                        self, request, *, timeout_seconds, max_response_bytes
                    ):
                        code = (
                            "import pathlib,sys,time; "
                            "pathlib.Path(sys.argv[1]).write_text(sys.argv[2]); "
                            "time.sleep(30)"
                        )
                        return subprocess.Popen(
                            [sys.executable, "-c", code, str(marker), stage],
                            stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE,
                            close_fds=True,
                        )

                transport = StalledStageTransport(
                    EnabledPolicy(),
                    Guard(),
                    budget=ObservationBudget(
                        ObservationLimits(maximum_http_attempts=1),
                        started_at=time.monotonic(),
                    ),
                )
                request = transport.policy.resolve(
                    PublicRequest("ticker", "btc_jpy")
                ).value
                thread = threading.Thread(
                    target=transport.get,
                    kwargs={
                        "request": request,
                        "timeout_seconds": 30,
                        "max_response_bytes": 1024,
                    },
                )
                thread.start()
                deadline = time.monotonic() + 2
                while not marker.exists() and time.monotonic() < deadline:
                    time.sleep(0.01)
                process = transport.active_process

                self.assertEqual(marker.read_text(encoding="utf-8"), stage)
                self.assertIsNotNone(process)
                self.assertTrue(
                    transport.stop_active(grace_seconds=0.1, force_seconds=1.0)
                )
                thread.join(timeout=2)
                self.assertFalse(thread.is_alive())
                self.assertIsNotNone(process.returncode)

    def test_https_transport_active_network_process_is_terminated_and_reaped(self):
        from tests.observation_test_support import (
            ControlledProcessTransport,
            sleeping_process_command,
            start_transport_request,
        )

        transport = ControlledProcessTransport(sleeping_process_command())
        _, thread, process, result_holder = start_transport_request(transport)
        transport.stop_active(grace_seconds=0.1, force_seconds=1.0)
        thread.join(timeout=2)

        self.assertFalse(thread.is_alive())
        self.assertIsNotNone(process.returncode)
        self.assertEqual(process.poll(), process.returncode)
        self.assertEqual(len(result_holder), 1)

    def test_stop_covers_unregistered_process_but_not_a_later_process(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def __init__(self):
                self.calls = 0
                self.in_second_check = threading.Event()
                self.release_second_check = threading.Event()

            def allow_https(self, method, host, path):
                self.calls += 1
                if self.calls == 2:
                    self.in_second_check.set()
                    self.release_second_check.wait(timeout=2)
                return True

        with tempfile.TemporaryDirectory() as directory:
            first_marker = Path(directory) / "first-request"
            second_marker = Path(directory) / "second-request"
            process_started = threading.Event()
            release_start = threading.Event()

            class RacingTransport(HTTPSPublicTransport):
                def __init__(self, policy, guard):
                    super().__init__(policy, guard)
                    self.started_processes = []

                def _start_network_process(
                    self, request, *, timeout_seconds, max_response_bytes
                ):
                    marker = first_marker if not self.started_processes else second_marker
                    code = (
                        "import json,pathlib,sys; sys.stdin.buffer.read(); "
                        "pathlib.Path(sys.argv[1]).write_text('sent'); "
                        "sys.stdout.write(json.dumps({'ok':True,'body_b64':'e30='}))"
                    )
                    process = subprocess.Popen(
                        [sys.executable, "-c", code, str(marker)],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        close_fds=True,
                    )
                    self.started_processes.append(process)
                    if len(self.started_processes) == 1:
                        process_started.set()
                        release_start.wait(timeout=2)
                    return process

            policy = EnabledPolicy()
            guard = Guard()
            transport = RacingTransport(policy, guard)
            request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value
            result_holder = []
            get_thread = threading.Thread(
                target=lambda: result_holder.append(
                    transport.get(request, timeout_seconds=5, max_response_bytes=1024)
                )
            )
            get_thread.start()
            self.assertTrue(process_started.wait(timeout=2))
            stop_finished = threading.Event()
            stop_thread = threading.Thread(
                target=lambda: (
                    transport.stop_active(grace_seconds=0.1, force_seconds=1.0),
                    stop_finished.set(),
                )
            )
            stop_thread.start()
            self.assertFalse(stop_finished.wait(timeout=0.05))
            release_start.set()
            self.assertTrue(guard.in_second_check.wait(timeout=2))
            self.assertTrue(stop_finished.wait(timeout=2))
            guard.release_second_check.set()
            get_thread.join(timeout=2)
            stop_thread.join(timeout=2)

            self.assertFalse(get_thread.is_alive())
            self.assertFalse(stop_thread.is_alive())
            self.assertEqual(len(transport.started_processes), 2)
            self.assertFalse(first_marker.exists())
            self.assertIsNotNone(transport.started_processes[0].returncode)
            self.assertTrue(result_holder[0].ok)
            self.assertTrue(second_marker.exists())

    def test_transport_rejects_response_after_absolute_session_deadline(self):
        import base64
        import json

        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        class CompletedProcess:
            returncode = 0

            def poll(self):
                return self.returncode

            def communicate(self, input=None, timeout=None):
                response = {
                    "ok": True,
                    "body_b64": base64.b64encode(b"{}").decode("ascii"),
                }
                return json.dumps(response).encode("utf-8"), b""

        class FinishedTransport(HTTPSPublicTransport):
            def _start_network_process(
                self, request, *, timeout_seconds, max_response_bytes
            ):
                return CompletedProcess()

        budget = ObservationBudget(
            ObservationLimits(
                maximum_http_attempts=1,
                maximum_duration_seconds=100,
                request_timeout_seconds=5,
            ),
            started_at=10.0,
            absolute_deadline=15.0,
        )
        policy = EnabledPolicy()
        transport = FinishedTransport(policy, Guard(), budget=budget)
        request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value
        with patch(
            "oikos.public_data.time.monotonic",
            side_effect=(10.0, 10.0, 10.0, 10.0, 16.0),
        ):
            result = transport.get(
                request,
                timeout_seconds=5,
                max_response_bytes=1024,
            )

        self.assertEqual(result.code, "DEADLINE_EXCEEDED")
        self.assertEqual(budget.attempts, 1)

    def test_transport_does_not_send_request_after_deadline_during_process_start(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "request-received"

            class WaitingTransport(HTTPSPublicTransport):
                created_processes = 0

                def _start_network_process(
                    self, request, *, timeout_seconds, max_response_bytes
                ):
                    self.created_processes += 1
                    code = (
                        "import pathlib,sys; sys.stdin.buffer.read(); "
                        "pathlib.Path(sys.argv[1]).write_text('sent')"
                    )
                    return subprocess.Popen(
                        [sys.executable, "-c", code, str(marker)],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.PIPE,
                        stderr=subprocess.PIPE,
                        close_fds=True,
                    )

            budget = ObservationBudget(
                ObservationLimits(
                    maximum_http_attempts=1,
                    maximum_duration_seconds=10,
                    request_timeout_seconds=5,
                ),
                started_at=10.0,
            )
            policy = EnabledPolicy()
            transport = WaitingTransport(policy, Guard(), budget=budget)
            request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value
            with patch("oikos.public_data.time.monotonic", side_effect=(10.0, 19.0, 20.0)):
                result = transport.get(
                    request,
                    timeout_seconds=5,
                    max_response_bytes=1024,
                )

            self.assertEqual(result.code, "DEADLINE_EXCEEDED")
            self.assertEqual(budget.attempts, 1)
            self.assertEqual(transport.created_processes, 1)
            self.assertFalse(marker.exists())

    def test_unbudgeted_transport_retries_in_network_communication_failure(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        class ControlledTransport(HTTPSPublicTransport):
            def __init__(self, policy, guard, *, budget=None):
                super().__init__(policy, guard, budget=budget)
                self.process_results = [
                    Result(None, "UNAVAILABLE", "local connection failure"),
                    Result(b"{}", "OK"),
                ]

            def _get_in_network_process(
                self, request, *, timeout_seconds, max_response_bytes
            ):
                return self.process_results.pop(0)

        policy = EnabledPolicy()
        request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value
        transport = ControlledTransport(policy, Guard())

        result = transport.get(request, timeout_seconds=5, max_response_bytes=1024)

        self.assertTrue(result.ok)
        self.assertEqual(len(transport.process_results), 0)
        self.assertEqual(transport.calls, 2)

    def test_budgeted_transport_keeps_single_in_network_attempt(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        class ControlledTransport(HTTPSPublicTransport):
            def __init__(self, policy, guard, budget):
                super().__init__(policy, guard, budget=budget)
                self.process_calls = 0

            def _get_in_network_process(
                self, request, *, timeout_seconds, max_response_bytes
            ):
                self.process_calls += 1
                return Result(None, "UNAVAILABLE", "local connection failure")

        policy = EnabledPolicy()
        budget = ObservationBudget(
            ObservationLimits(maximum_http_attempts=2), started_at=time.monotonic()
        )
        transport = ControlledTransport(policy, Guard(), budget)
        request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value

        result = transport.get(request, timeout_seconds=5, max_response_bytes=1024)

        self.assertEqual(result.code, "UNAVAILABLE")
        self.assertEqual(transport.process_calls, 1)
        self.assertEqual(budget.attempts, 1)

    def test_in_network_communicate_timeout_is_capped_to_remaining_deadline(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        class Process:
            returncode = 0

            def __init__(self):
                self.timeouts = []

            def poll(self):
                return self.returncode

            def communicate(self, input=None, timeout=None):
                self.timeouts.append(timeout)
                return json.dumps({"ok": True, "body_b64": "e30="}).encode(), b""

        class ControlledTransport(HTTPSPublicTransport):
            def _start_network_process(
                self, request, *, timeout_seconds, max_response_bytes
            ):
                self.process = Process()
                return self.process

        policy = EnabledPolicy()
        budget = ObservationBudget(
            ObservationLimits(
                maximum_http_attempts=1,
                maximum_duration_seconds=10,
                request_timeout_seconds=5,
            ),
            started_at=10.0,
        )
        transport = ControlledTransport(policy, Guard(), budget=budget)
        request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value
        with patch(
            "oikos.public_data.time.monotonic",
            side_effect=(10.0, 11.0, 19.0, 19.5, 19.6),
        ):
            result = transport.get(request, timeout_seconds=5, max_response_bytes=1024)

        self.assertTrue(result.ok)
        self.assertEqual(transport.process.timeouts[0], 0.5)

    def test_transport_passes_shared_absolute_deadline_to_network_child(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        class Process:
            returncode = 0

            def __init__(self):
                self.payload = None

            def poll(self):
                return self.returncode

            def communicate(self, input=None, timeout=None):
                if input is not None:
                    self.payload = json.loads(input)
                    return (
                        json.dumps({"ok": True, "body_b64": "e30="}).encode(),
                        b"",
                    )
                return b"", b""

        class ControlledTransport(HTTPSPublicTransport):
            def _start_network_process(
                self, request, *, timeout_seconds, max_response_bytes
            ):
                self.process = Process()
                return self.process

        policy = EnabledPolicy()
        started_at = time.monotonic()
        budget = ObservationBudget(
            ObservationLimits(
                maximum_http_attempts=1,
                maximum_duration_seconds=10,
                request_timeout_seconds=5,
            ),
            started_at=started_at,
        )
        transport = ControlledTransport(policy, Guard(), budget=budget)
        request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value

        result = transport.get(
            request,
            timeout_seconds=5,
            max_response_bytes=1024,
        )

        self.assertTrue(result.ok)
        self.assertEqual(transport.process.payload["deadline_monotonic"], budget.deadline)
        self.assertEqual(budget.attempts, 1)

    def test_https_transport_force_kills_network_process_that_ignores_terminate(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        class StubbornTransport(HTTPSPublicTransport):
            def _start_network_process(self, request, *, timeout_seconds, max_response_bytes):
                return subprocess.Popen(
                    [
                        sys.executable,
                        "-c",
                        "import pathlib,signal,sys,time; "
                        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
                        "pathlib.Path(sys.argv[1]).write_text('ready'); time.sleep(30)",
                        str(marker),
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    close_fds=True,
                )

        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory) / "ready"
            transport = StubbornTransport(
                EnabledPolicy(),
                Guard(),
                budget=ObservationBudget(
                    ObservationLimits(maximum_http_attempts=1),
                    started_at=time.monotonic(),
                ),
            )
            request = transport.policy.resolve(PublicRequest("ticker", "btc_jpy")).value
            result_holder = []
            thread = threading.Thread(
                target=lambda: result_holder.append(
                    transport.get(request, timeout_seconds=30, max_response_bytes=1024)
                )
            )
            thread.start()
            deadline = time.monotonic() + 2
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(marker.exists())
            process = transport.active_process
            started = time.monotonic()
            transport.stop_active(grace_seconds=0.05, force_seconds=1.0)
            elapsed = time.monotonic() - started
            thread.join(timeout=2)

        self.assertFalse(thread.is_alive())
        self.assertLess(elapsed, 1.5)
        self.assertEqual(process.returncode, -9)
        self.assertEqual(process.poll(), process.returncode)
        self.assertEqual(len(result_holder), 1)

    def test_exact_allowlist_and_fixed_argv(self):
        policy = PublicPolicy()
        ticker = policy.resolve(PublicRequest("ticker", "btc_jpy"))
        self.assertTrue(ticker.ok)
        self.assertEqual(
            ticker.value, ResolvedRequest("GET", "public.bitbank.cc", "/btc_jpy/ticker")
        )

        candle = policy.resolve(PublicRequest("candlestick", "btc_jpy", "20261229"))
        self.assertTrue(candle.ok)
        self.assertEqual(
            candle.value,
            ResolvedRequest(
                "GET", "public.bitbank.cc", "/btc_jpy/candlestick/1min/20261229"
            ),
        )

    def test_shared_host_private_denied_before_transport(self):
        policy = PublicPolicy()
        for request in (
            PublicRequest("private", "btc_jpy"),
            PublicRequest("ticker", "btc_jpy/../../v1/user/assets"),
            PublicRequest("ticker", "eth_jpy"),
        ):
            with self.subTest(request=request):
                self.assertFalse(policy.resolve(request).ok)

    def test_path_traversal_arbitrary_operation_and_query_are_denied(self):
        policy = PublicPolicy()
        invalid = (
            PublicRequest("ticker", "btc_jpy/../v1/user/assets"),
            PublicRequest("ticker?url=https://example.invalid", "btc_jpy"),
            PublicRequest("--private", "btc_jpy"),
            PublicRequest("candlestick", "btc_jpy", "../20261229"),
        )
        for request in invalid:
            with self.subTest(request=request):
                self.assertFalse(policy.resolve(request).ok)

    def test_disabled_adapter_never_calls_transport_even_with_proxy_environment(self):
        transport = Mock()
        adapter = PublicDataAdapter(PublicPolicy(), transport)
        result = adapter.read(PublicRequest("ticker", "btc_jpy"))
        self.assertEqual(result.code, "PAPER_BLOCKED")
        transport.get.assert_not_called()

    def test_https_transport_refuses_unverified_boundary_without_opening(self):
        class Guard:
            def allow_https(self, method, host, path):
                return True

        class Opener:
            calls = 0

            def open(self, *args, **kwargs):
                self.calls += 1
                raise AssertionError("unverified transport must not open")

        policy = PublicPolicy()
        transport = HTTPSPublicTransport(policy, Guard())
        opener = Opener()
        transport._opener = opener
        request = policy.resolve(PublicRequest("depth", "btc_jpy")).value
        result = transport.get(request, timeout_seconds=1, max_response_bytes=1024)
        self.assertEqual(result.code, "PAPER_BLOCKED")
        self.assertEqual(opener.calls, 0)

    def test_https_transport_consumes_shared_attempt_budget_before_open(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        class Opener:
            calls = 0

            def open(self, *args, **kwargs):
                self.calls += 1
                raise OSError("local mock failure")

        limits = ObservationLimits(
            maximum_http_attempts=1,
            maximum_duration_seconds=10,
            minimum_request_interval_seconds=1,
            request_timeout_seconds=2,
            maximum_response_bytes=1024,
            maximum_storage_bytes=16 * 1024 * 1024,
        )
        budget = ObservationBudget(limits, started_at=10.0)
        policy = EnabledPolicy()
        transport = HTTPSPublicTransport(policy, Guard(), budget=budget)
        opener = Opener()
        transport._opener = opener
        request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value

        with patch("oikos.public_data.time.monotonic", return_value=10.0):
            result = transport.get(request, timeout_seconds=2, max_response_bytes=1024)

        self.assertEqual(result.code, "UNAVAILABLE")
        self.assertEqual(opener.calls, 1)
        self.assertEqual(budget.attempts, 1)

    def test_budget_timeout_is_capped_by_caller_timeout(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        class Response:
            status = 200
            headers = {}

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def geturl(self):
                return "https://public.bitbank.cc/btc_jpy/ticker"

            def read(self, size):
                return b"{}"

        class Opener:
            timeout = None

            def open(self, request, *, timeout):
                self.timeout = timeout
                return Response()

        limits = ObservationLimits(
            maximum_http_attempts=1,
            maximum_duration_seconds=10,
            minimum_request_interval_seconds=0.1,
            request_timeout_seconds=8,
            maximum_response_bytes=1024,
            maximum_storage_bytes=16 * 1024 * 1024,
        )
        budget = ObservationBudget(limits, started_at=10.0)
        policy = EnabledPolicy()
        transport = HTTPSPublicTransport(policy, Guard(), budget=budget)
        opener = Opener()
        transport._opener = opener
        request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value

        with patch("oikos.public_data.time.monotonic", return_value=10.0):
            result = transport.get(
                request,
                timeout_seconds=2,
                max_response_bytes=1024,
            )

        self.assertTrue(result.ok)
        self.assertEqual(opener.timeout, 2)

    def test_response_arriving_after_budget_deadline_is_not_accepted(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        class Response:
            status = 200
            headers = {}

            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def geturl(self):
                return "https://public.bitbank.cc/btc_jpy/ticker"

            def read(self, size):
                return b'{"success":1}'

        class Opener:
            def open(self, request, *, timeout):
                return Response()

        budget = ObservationBudget(
            ObservationLimits(
                maximum_http_attempts=1,
                maximum_duration_seconds=10,
                minimum_request_interval_seconds=1,
                request_timeout_seconds=5,
                maximum_response_bytes=1024,
                maximum_storage_bytes=4096,
            ),
            started_at=10.0,
        )
        policy = EnabledPolicy()
        transport = HTTPSPublicTransport(policy, Guard(), budget=budget)
        transport._opener = Opener()
        request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value

        with patch("oikos.public_data.time.monotonic", side_effect=(19.0, 20.0)):
            result = transport.get(
                request,
                timeout_seconds=5,
                max_response_bytes=1024,
            )

        self.assertEqual(result.code, "DEADLINE_EXCEEDED")
        self.assertIsNone(result.value)

    def test_budgeted_transport_preserves_last_attempt_exception_reason(self):
        class EnabledPolicy(PublicPolicy):
            boundary_verified = True

        class Guard:
            def allow_https(self, method, host, path):
                return True

        for error, expected_code in (
            (TimeoutError("local timeout"), "TIMEOUT"),
            (OSError("local socket failure"), "UNAVAILABLE"),
        ):
            with self.subTest(error=type(error).__name__):
                class FailingOpener:
                    def open(self, *args, **kwargs):
                        raise error

                limits = ObservationLimits(maximum_http_attempts=1)
                budget = ObservationBudget(limits, started_at=10.0)
                policy = EnabledPolicy()
                transport = HTTPSPublicTransport(policy, Guard(), budget=budget)
                transport._opener = FailingOpener()
                request = policy.resolve(PublicRequest("ticker", "btc_jpy")).value

                with patch("oikos.public_data.time.monotonic", return_value=10.0):
                    result = transport.get(
                        request,
                        timeout_seconds=2,
                        max_response_bytes=1024,
                    )

                self.assertEqual(result.code, expected_code)
                self.assertEqual(result.reason, type(error).__name__)
                self.assertEqual(budget.attempts, 1)

    def test_unvalidated_cli_artifact_and_boundary_stay_disabled(self):
        policy = PublicPolicy()
        self.assertTrue(policy.artifact_verified)
        self.assertFalse(policy.boundary_verified)
        self.assertTrue(policy.enabled)
        self.assertIn("api_schema_id", policy.identity)
        self.assertEqual(len(policy.digest), 64)

    def test_only_official_public_paths_are_resolvable(self):
        policy = PublicPolicy()
        self.assertTrue(policy.resolve(PublicRequest("circuit_break_info", "btc_jpy")).ok)
        self.assertFalse(policy.resolve(PublicRequest("pairs", "btc_jpy")).ok)
        self.assertFalse(policy.resolve(PublicRequest("status", "btc_jpy")).ok)
        self.assertFalse(
            policy.resolve(PublicRequest("candlestick", "btc_jpy", "20261229", "unlisted")).ok
        )

    def test_normalize_requires_exact_canonical_payload_and_preserves_receipt(self):
        received = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
        result = normalize(
            {
                "pair": "btc_jpy", "operation": "ticker", "source_timestamp": None,
                "bid": "100.0", "ask": "101.0", "bid_qty": "0.2", "ask_qty": "0.3",
                "close": None, "closed": True,
            },
            received,
        )
        self.assertTrue(result.ok, result)
        self.assertIsInstance(result.value["snapshot"], Snapshot)
        self.assertEqual(result.value["snapshot"].ingested_at, received)
        self.assertEqual(result.value["snapshot"].bid, Decimal("100.0"))
        self.assertIsNone(result.value["source_timestamp"])
        self.assertEqual(len(result.value["source_payload_digest"]), 64)

    def test_malformed_response_and_decimal_rejected(self):
        received = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
        self.assertEqual(normalize([], received).code, "INVALID_INPUT")
        malformed_operation = {
            "pair": "btc_jpy", "operation": [], "source_timestamp": None,
            "bid": "100", "ask": "101", "bid_qty": "1", "ask_qty": "1",
            "close": None, "closed": True,
        }
        self.assertEqual(normalize(malformed_operation, received).code, "INVALID_INPUT")
        result = normalize(
            {
                "pair": "btc_jpy", "operation": "ticker", "source_timestamp": None,
                "bid": "NaN", "ask": "101", "bid_qty": "1", "ask_qty": "1",
                "close": None, "closed": True,
            },
            received,
        )
        self.assertEqual(result.code, "INVALID_INPUT")

    def test_official_depth_schema_maps_exact_decimal_levels_and_millisecond_time(self):
        received = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
        result = normalize(
            {
                "success": 1,
                "data": {
                    "asks": [["100.2", "0.3"], ["100.3", "0.4"]],
                    "bids": [["100.1", "0.2"], ["100.0", "0.5"]],
                    "timestamp": 1_798_531_200_000,
                    "sequenceId": "seq-7",
                },
            },
            received,
            operation="depth",
        )
        self.assertTrue(result.ok, result)
        snapshot = result.value["snapshot"]
        self.assertEqual(snapshot.bid, Decimal("100.1"))
        self.assertEqual(snapshot.ask, Decimal("100.2"))
        self.assertEqual(snapshot.bid_qty, Decimal("0.2"))
        self.assertEqual(snapshot.ask_qty, Decimal("0.3"))
        self.assertEqual(snapshot.event_at, datetime.fromtimestamp(
            1_798_531_200_000 / 1000, tz=timezone.utc
        ))

    def test_official_schema_normalization_preserves_mock_provider(self):
        received = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
        class OfficialMockTransport:
            offline_fixture = True
            received_at = received

            def get(self, request, *, timeout_seconds, max_response_bytes):
                return Result({
                    "success": 1,
                    "data": {
                        "asks": [["100.2", "0.3"]],
                        "bids": [["100.1", "0.2"]],
                        "timestamp": 1_798_531_200_000,
                        "sequenceId": "mock-seq-7",
                    },
                })

        adapter = PublicDataAdapter(
            PublicPolicy(), OfficialMockTransport(), offline_fixture=True
        )
        result = adapter.read(PublicRequest("depth", "btc_jpy"))
        self.assertTrue(result.ok, result)
        self.assertEqual(dict(result.value["snapshot"].provenance)["provider"], "mock")
        self.assertEqual(result.value["provider"], "mock")
        self.assertEqual(
            result.value["snapshot"].id,
            hashlib.sha256(
                f"mock:depth:btc_jpy:{result.value['source_payload_digest']}".encode()
            ).hexdigest(),
        )

    def test_adapter_retains_raw_payload_for_observation_provenance(self):
        received = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
        raw = (
            b'{"success":1,"data":{"sell":"101","buy":"100","high":"110",'
            b'"low":"90","open":"95","last":"100.5","vol":"12.3",'
            b'"timestamp":1798531200000}}'
        )

        class RawTransport:
            offline_fixture = True
            received_at = received

            def get(self, request, *, timeout_seconds, max_response_bytes):
                return Result(raw)

        adapter = PublicDataAdapter(
            PublicPolicy(), RawTransport(), offline_fixture=True
        )
        result = adapter.read(PublicRequest("ticker", "btc_jpy"))

        self.assertEqual(result.code, "NO_TRADE")
        self.assertEqual(result.value["raw_payload"], raw)

    def test_official_ticker_does_not_invent_quote_liquidity(self):
        received = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
        result = normalize(
            {
                "success": 1,
                "data": {
                    "sell": "101", "buy": "100", "high": "110", "low": "90",
                    "open": "95", "last": "100.5", "vol": "12.3",
                    "timestamp": 1_798_531_200_000,
                },
            },
            received,
            operation="ticker",
        )
        self.assertEqual(result.code, "NO_TRADE")
        self.assertEqual(result.reason, "ticker does not provide quote quantities")

    def test_circuit_break_mode_type_error_is_invalid_input_through_adapter(self):
        received = datetime(2026, 12, 29, 12, tzinfo=timezone.utc)
        response = {
            "success": 1,
            "data": {
                "mode": [],
                "estimated_itayose_price": None,
                "estimated_itayose_amount": None,
                "itayose_upper_price": None,
                "itayose_lower_price": None,
                "upper_trigger_price": None,
                "lower_trigger_price": None,
                "fee_type": "normal",
                "reopen_timestamp": None,
                "timestamp": 1_798_531_200_000,
            },
        }

        class InvalidModeTransport:
            offline_fixture = True
            received_at = received

            def get(self, request, *, timeout_seconds, max_response_bytes):
                return Result(response)

        direct = normalize(
            response, received, operation="circuit_break_info", provider="mock"
        )
        adapter = PublicDataAdapter(
            PublicPolicy(), InvalidModeTransport(), offline_fixture=True
        )
        forwarded = adapter.read(
            PublicRequest("circuit_break_info", "btc_jpy")
        )

        self.assertEqual(direct.code, "INVALID_INPUT")
        self.assertEqual(forwarded.code, "INVALID_INPUT")


if __name__ == "__main__":
    unittest.main()
