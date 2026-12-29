import unittest
import os
import json
import decimal
import shutil
import sqlite3
import ssl
import sys
import tempfile
import threading
from pathlib import Path
import struct
import subprocess
import sysconfig
import time
from datetime import datetime, timedelta, timezone

from oikos.activation import (
    MAX_RESPONSE_BYTES,
    BubblewrapRunner,
    BrokerServer,
    SocketPublicTransport,
    StorageGuard,
    StorageLimits,
    decode_response,
    decode_operation,
    encode_operation,
)
from oikos import sandbox_probe
from oikos.domain import Result
from oikos.data import load_frozen_dataset
from oikos.public_policy import PublicPolicy, PublicRequest


def _runtime_roots_from_paths(stdlib_paths, mapped_libraries):
    roots = {
        Path(path).resolve()
        for path in stdlib_paths
        if Path(path).is_dir()
    }
    for candidate in mapped_libraries:
        path = Path(candidate)
        if path.is_file():
            roots.add(path.absolute().parent)
    minimal_roots = []
    for root in sorted(roots, key=lambda path: len(path.parts)):
        if not any(root.is_relative_to(parent) for parent in minimal_roots):
            minimal_roots.append(root)
    return tuple(minimal_roots)


def _ldd_library_paths(executable):
    ldd = shutil.which("ldd")
    if ldd is None:
        return ()
    completed = subprocess.run(
        [ldd, str(executable)],
        check=True,
        close_fds=True,
        capture_output=True,
        text=True,
    )
    paths = []
    for line in completed.stdout.splitlines():
        fields = line.split()
        if "=>" in fields:
            target_index = fields.index("=>") + 1
            if target_index >= len(fields):
                continue
            candidate = fields[target_index]
        elif fields:
            candidate = fields[0]
        else:
            continue
        if candidate.startswith("/") and Path(candidate).is_file():
            paths.append(Path(candidate))
    return tuple(paths)


def _bubblewrap_runtime_roots():
    stdlib_paths = tuple(
        path for key in ("stdlib", "platstdlib")
        if (path := sysconfig.get_path(key)) is not None
    )
    maps = Path("/proc/self/maps").read_text(encoding="ascii")
    mapped_libraries = list(_ldd_library_paths(sys.executable))
    for line in maps.splitlines():
        fields = line.split(maxsplit=5)
        if len(fields) < 6 or not fields[5].startswith("/"):
            continue
        mapped_libraries.append(fields[5].removesuffix(" (deleted)"))
    return _runtime_roots_from_paths(stdlib_paths, mapped_libraries)


class ActivationProtocolTests(unittest.TestCase):
    def _require_bubblewrap(self):
        if shutil.which("bwrap") is None:
            self.skipTest("NOT_RUN: Bubblewrap executable is unavailable")
        if not Path("/proc/self/maps").is_file():
            self.skipTest("NOT_RUN: loaded-library map is unavailable")
        if shutil.which("ldd") is None:
            self.skipTest("NOT_RUN: executable dependency resolver is unavailable")
        try:
            capability = subprocess.run(
                [
                    shutil.which("bwrap"),
                    "--unshare-user",
                    "--unshare-net",
                    "--unshare-pid",
                    "--ro-bind",
                    "/bin/true",
                    "/bin/true",
                    "--",
                    "/bin/true",
                ],
                check=False,
                close_fds=True,
                capture_output=True,
                text=True,
                timeout=5,
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            self.skipTest(f"NOT_RUN: Bubblewrap cannot launch a probe: {type(exc).__name__}")
        if capability.returncode != 0:
            reason = capability.stderr.strip().splitlines()
            detail = reason[-1] if reason else f"exit {capability.returncode}"
            self.skipTest(f"NOT_RUN: Bubblewrap cannot launch a probe: {detail}")

    def test_runtime_root_discovery_uses_declared_and_loaded_paths(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stdlib = root / "an" / "arbitrary" / "stdlib"
            library_dir = root / "different" / "native-libraries"
            stdlib.mkdir(parents=True)
            library_dir.mkdir(parents=True)
            library = library_dir / "extension.so"
            library.write_bytes(b"synthetic")

            roots = _runtime_roots_from_paths((stdlib,), (library,))

            self.assertEqual(set(roots), {stdlib.resolve(), library_dir.resolve()})

    def test_operation_round_trips_only_typed_public_parameters(self):
        request = PublicRequest("candlestick", "btc_jpy", "20261229", "5min")

        self.assertEqual(decode_operation(encode_operation("req-1", request)),
                         ("req-1", request))

    def test_probe_targets_reject_non_loopback_and_unapproved_paths(self):
        self.assertTrue(hasattr(sandbox_probe, "_parse_probe_targets"))
        parse_probe_targets = sandbox_probe._parse_probe_targets
        invalid_targets = (
            {
                "host_ipv4": ["192.0.2.1", 443],
            },
            {
                "outside_socket": "/state/broker.sock",
            },
            {
                "outside_socket": "/tmp/opencode/probe/outside.sock",
            },
            {
                "sentinel": "/etc/passwd",
            },
            {
                "host_ipv4": ["127.0.0.1", True],
            },
        )

        for targets in invalid_targets:
            with self.subTest(targets=targets):
                self.assertIsNone(parse_probe_targets(targets))

    def test_probe_targets_accept_only_sandbox_inaccessible_host_paths(self):
        self.assertTrue(hasattr(sandbox_probe, "_parse_probe_targets"))
        parse_probe_targets = sandbox_probe._parse_probe_targets
        targets = {
            "host_ipv4": ["127.0.0.1", 12345],
            "host_ipv6": ["::1", 23456],
            "dns_listener": ["127.0.0.1", 34567],
            "max_polls": 3,
        }

        self.assertEqual(parse_probe_targets(targets), targets)

    def test_operation_rejects_unknown_fields_and_invalid_types(self):
        invalid = (
            b'{"id":"req-1","operation":"ticker","pair":"btc_jpy","url":"https://example.invalid"}',
            b'{"id":"req-1","operation":"ticker","pair":"btc_jpy","date":7}',
            b'{"id":"req-1","operation":"private","pair":"btc_jpy"}',
        )

        for payload in invalid:
            with self.subTest(payload=payload):
                with self.assertRaises(ValueError):
                    decode_operation(payload)

    def test_response_decoder_rejects_duplicate_fields_and_wrong_request_id(self):
        duplicate = (
            b'{"id":"req-1","id":"req-1","ok":true,"code":"OK","body":"","reason":""}'
        )
        mismatched = (
            b'{"id":"other","ok":true,"code":"OK","body":"","reason":""}'
        )

        for payload in (duplicate, mismatched):
            with self.subTest(payload=payload):
                self.assertEqual(decode_response(payload, "req-1", 10).code,
                                 "INVALID_RESPONSE")

    def test_unix_socket_round_trip_revalidates_request_in_broker(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sock"

            class TestTransport:
                def get(self, request, *, timeout_seconds, max_response_bytes):
                    return Result(b'{"success":1,"data":{"test":"ok"}}')

            broker = BrokerServer(
                path, PublicPolicy(), TestTransport(), allowed_uid=os.getuid(),
                max_requests=1,
            )
            broker.open()
            thread = threading.Thread(target=broker.serve_one)
            thread.start()
            client = SocketPublicTransport(path, PublicPolicy())

            response = client.get(
                PublicPolicy().resolve(PublicRequest("depth", "btc_jpy")).value,
                timeout_seconds=2,
                max_response_bytes=1024,
            )

            thread.join(timeout=2)
            broker.close()
            self.assertFalse(thread.is_alive())
            self.assertTrue(response.ok, response)
            self.assertEqual(json.loads(response.value), {"success": 1, "data": {"test": "ok"}})
            self.assertFalse(path.exists())

    def test_broker_refuses_preexisting_socket_without_unlinking(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "existing.sock"
            import socket

            existing = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            existing.bind(str(path))
            try:
                broker = BrokerServer(path, PublicPolicy(), object(), allowed_uid=os.getuid())
                with self.assertRaises(FileExistsError):
                    broker.open()
                self.assertTrue(path.exists())
            finally:
                existing.close()

    def test_broker_refuses_runtime_directory_accessible_to_other_users(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime = Path(directory) / "runtime"
            runtime.mkdir(mode=0o755)
            broker = BrokerServer(
                runtime / "broker.sock",
                PublicPolicy(),
                object(),
                allowed_uid=os.getuid(),
            )

            with self.assertRaises(PermissionError):
                broker.open()

    def test_stopped_broker_is_fail_closed_without_direct_https_fallback(self):
        with tempfile.TemporaryDirectory() as directory:
            client = SocketPublicTransport(Path(directory) / "missing.sock", PublicPolicy())
            result = client.get(
                PublicPolicy().resolve(PublicRequest("depth", "btc_jpy")).value,
                timeout_seconds=1,
                max_response_bytes=1024,
            )

            self.assertEqual(result.code, "BROKER_UNAVAILABLE")

    def test_broker_rejects_arbitrary_url_before_transport(self):
        import socket

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sock"

            class TestTransport:
                calls = 0

                def get(self, request, *, timeout_seconds, max_response_bytes):
                    self.calls += 1
                    return Result(b"never")

            upstream = TestTransport()
            broker = BrokerServer(path, PublicPolicy(), upstream, allowed_uid=os.getuid())
            broker.open()
            thread = threading.Thread(target=broker.serve_one)
            thread.start()
            payload = json.dumps({
                "id": "evil",
                "operation": "ticker",
                "pair": "btc_jpy",
                "date": None,
                "interval": None,
                "url": "https://example.invalid/private",
            }).encode()
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.connect(str(path))
                client.sendall(struct.pack("!I", len(payload)) + payload)
                header = client.recv(4)
                response_length = struct.unpack("!I", header)[0]
                response = json.loads(client.recv(response_length))
            thread.join(timeout=2)
            broker.close()

            self.assertFalse(thread.is_alive())
            self.assertEqual(upstream.calls, 0)
            self.assertFalse(response["ok"])

    def test_broker_response_size_limit_is_enforced_before_delivery(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sock"

            class TestTransport:
                def get(self, request, *, timeout_seconds, max_response_bytes):
                    return Result(b"too large")

            broker = BrokerServer(
                path,
                PublicPolicy(),
                TestTransport(),
                allowed_uid=os.getuid(),
                max_response_bytes=2,
            )
            broker.open()
            thread = threading.Thread(target=broker.serve_one)
            thread.start()
            client = SocketPublicTransport(path, PublicPolicy())
            response = client.get(
                PublicPolicy().resolve(PublicRequest("depth", "btc_jpy")).value,
                timeout_seconds=1,
                max_response_bytes=1024,
            )
            thread.join(timeout=2)
            broker.close()

            self.assertEqual(response.code, "RESPONSE_TOO_LARGE")

    def test_broker_frame_allows_maximum_response_after_hex_envelope_encoding(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sock"
            body = b"x" * MAX_RESPONSE_BYTES

            class TestTransport:
                def get(self, request, *, timeout_seconds, max_response_bytes):
                    return Result(body)

            broker = BrokerServer(
                path, PublicPolicy(), TestTransport(), allowed_uid=os.getuid(),
                max_response_bytes=len(body),
            )
            broker.open()
            thread = threading.Thread(target=broker.serve_one)
            thread.start()
            client = SocketPublicTransport(path, PublicPolicy())
            response = client.get(
                PublicPolicy().resolve(PublicRequest("depth", "btc_jpy")).value,
                timeout_seconds=2,
                max_response_bytes=MAX_RESPONSE_BYTES,
            )
            thread.join(timeout=2)
            broker.close()

            self.assertTrue(response.ok, response)
            self.assertEqual(response.value, body)

    def test_broker_serves_only_a_finite_configured_request_count(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sock"

            class TestTransport:
                calls = 0

                def get(self, request, *, timeout_seconds, max_response_bytes):
                    self.calls += 1
                    return Result(b"{}")

            upstream = TestTransport()
            broker = BrokerServer(
                path, PublicPolicy(), upstream, allowed_uid=os.getuid(), max_requests=2
            )
            broker.open()
            thread = threading.Thread(target=broker.serve_requests, args=(2,))
            thread.start()
            client = SocketPublicTransport(path, PublicPolicy())
            request = PublicPolicy().resolve(PublicRequest("depth", "btc_jpy")).value
            self.assertTrue(client.get(request, timeout_seconds=1, max_response_bytes=1024).ok)
            self.assertTrue(client.get(request, timeout_seconds=1, max_response_bytes=1024).ok)
            thread.join(timeout=2)
            broker.close()

            self.assertFalse(thread.is_alive())
            self.assertEqual(upstream.calls, 2)

    def test_dedicated_broker_process_is_bounded_and_public_transport_stays_blocked(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sock"
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "oikos.public_broker",
                    "--socket",
                    str(path),
                    "--max-requests",
                    "1",
                ],
                cwd=Path.cwd(),
                env={"PATH": os.environ.get("PATH", "")},
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                close_fds=True,
            )
            try:
                deadline = time.monotonic() + 5
                while not path.exists() and process.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.01)
                self.assertTrue(path.exists(), process.stderr.read() if process.poll() is not None else "")
                client = SocketPublicTransport(path, PublicPolicy())
                response = client.get(
                    PublicPolicy().resolve(PublicRequest("depth", "btc_jpy")).value,
                    timeout_seconds=2,
                    max_response_bytes=1024,
                )
                stdout, stderr = process.communicate(timeout=5)
            finally:
                if process.poll() is None:
                    process.terminate()
                    process.wait(timeout=2)

            self.assertEqual(response.code, "PAPER_BLOCKED")
            self.assertEqual(process.returncode, 0, stderr or stdout)
            self.assertFalse(path.exists())

    def test_storage_guard_rejects_run_limit_and_invalid_sizes(self):
        guard = StorageGuard(StorageLimits(minimum_available_bytes=1, maximum_run_storage_bytes=100))

        with tempfile.TemporaryDirectory() as directory:
            guard.check(directory, 100)
            with self.assertRaises(OSError):
                guard.check(directory, 101)
            with self.assertRaises(ValueError):
                guard.check(directory, True)

    def test_bubblewrap_command_is_fixed_and_does_not_bind_host_root(self):
        with (tempfile.TemporaryDirectory() as directory,
              tempfile.TemporaryDirectory() as app_directory,
              tempfile.TemporaryDirectory() as python_directory):
            root = Path(directory)
            app = Path(app_directory) / "app"
            state = root / "state"
            runtime = root / "runtime"
            app.mkdir()
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            runner = BubblewrapRunner(
                "/usr/bin/bwrap",
                "/usr/bin/python3",
                app,
                state,
                runtime,
                runtime_roots=(Path(python_directory),),
            )

            command = runner.command()

            self.assertIn("--unshare-net", command)
            self.assertIn("--disable-userns", command)
            self.assertIn("--cap-drop", command)
            self.assertIn("ALL", command)
            self.assertIn("--ro-bind", command)
            self.assertIn("--bind", command)
            self.assertNotIn("--tmpfs", command)
            fixed_mounts = command[command.index("--clearenv"):command.index("--dir")]
            self.assertNotIn("/tmp", fixed_mounts)
            self.assertNotIn("--perms", fixed_mounts)
            self.assertNotIn("/", command)
            self.assertEqual(
                command[-3:], ["-I", "-S", "/app/oikos/sandbox_probe.py"]
            )

    def test_bubblewrap_probe_does_not_receive_host_fixture_path_as_argument(self):
        with (tempfile.TemporaryDirectory() as directory,
              tempfile.TemporaryDirectory() as app_directory,
              tempfile.TemporaryDirectory() as python_directory):
            root = Path(directory)
            app = Path(app_directory) / "app"
            state = root / "state"
            runtime = root / "runtime"
            app.mkdir()
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            runner = BubblewrapRunner(
                "/usr/bin/bwrap",
                "/usr/bin/python3",
                app,
                state,
                runtime,
                runtime_roots=(Path(python_directory),),
            )

            command = runner.command()

            self.assertEqual(command[-1], "/app/oikos/sandbox_probe.py")

    def test_bubblewrap_rejects_broad_host_runtime_mounts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("app", "state", "runtime"):
                (root / name).mkdir(mode=0o700)
            with self.assertRaises(ValueError):
                BubblewrapRunner(
                    "/usr/bin/bwrap",
                    "/usr/bin/python3",
                    root / "app",
                    root / "state",
                    root / "runtime",
                    runtime_roots=(Path("/"),),
                )

    def test_bubblewrap_rejects_symlinked_broad_runtime_mount(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("app", "state", "runtime"):
                (root / name).mkdir(mode=0o700)
            broad_alias = root / "broad-runtime"
            broad_alias.symlink_to("/")

            with self.assertRaises(ValueError):
                BubblewrapRunner(
                    "/usr/bin/bwrap",
                    "/usr/bin/python3",
                    root / "app",
                    root / "state",
                    root / "runtime",
                    runtime_roots=(broad_alias,),
                )

    def test_bubblewrap_requires_private_state_and_socket_directories(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("app", "state", "runtime"):
                (root / name).mkdir(mode=0o700)
            (root / "runtime").chmod(0o755)

            with self.assertRaises(PermissionError):
                BubblewrapRunner(
                    "/usr/bin/bwrap",
                    "/usr/bin/python3",
                    root / "app",
                    root / "state",
                    root / "runtime",
                    runtime_roots=(),
                )

    def test_bubblewrap_rejects_unapproved_state_marker(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            app = root / "app"
            state = root / "state"
            runtime = root / "runtime"
            for path in (app, state, runtime):
                path.mkdir(mode=0o700)
            (state / "unexpected-marker").write_text("synthetic", encoding="ascii")

            with self.assertRaises(ValueError):
                BubblewrapRunner(
                    "/usr/bin/bwrap",
                    "/usr/bin/python3",
                    app,
                    state,
                    runtime,
                    runtime_roots=(),
                )

    def test_bubblewrap_rejects_fixture_root_inside_a_mounted_runtime_root(self):
        with tempfile.TemporaryDirectory() as directory, tempfile.TemporaryDirectory() as app_directory:
            root = Path(directory)
            app = Path(app_directory) / "app"
            state = root / "state"
            runtime = root / "runtime"
            runtime_root = root / "python-runtime"
            app.mkdir()
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            runtime_root.mkdir()

            with self.assertRaises(ValueError):
                BubblewrapRunner(
                    "/usr/bin/bwrap",
                    "/usr/bin/python3",
                    app,
                    state,
                    runtime,
                    runtime_roots=(runtime_root,),
                )

    def test_bubblewrap_rejects_unapproved_runtime_socket(self):
        import socket

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            app = root / "app"
            state = root / "state"
            runtime = root / "runtime"
            for path in (app, state, runtime):
                path.mkdir(mode=0o700)
            extra_socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            extra_socket.bind(str(runtime / "unexpected.sock"))
            try:
                with self.assertRaises(ValueError):
                    BubblewrapRunner(
                        "/usr/bin/bwrap",
                        "/usr/bin/python3",
                        app,
                        state,
                        runtime,
                        runtime_roots=(),
                    )
            finally:
                extra_socket.close()

    def test_real_bubblewrap_has_distinct_network_namespace_and_uses_only_uds(self):
        import socket

        self._require_bubblewrap()
        with tempfile.TemporaryDirectory(prefix="oikos-bwrap-") as directory:
            root = Path(directory)
            state = root / "state"
            runtime = root / "runtime"
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            host_listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            host_listener.bind(("127.0.0.1", 0))
            host_listener.listen(1)
            host_listener.set_inheritable(True)
            host_port = host_listener.getsockname()[1]
            with socket.create_connection(("127.0.0.1", host_port), timeout=1):
                pass
            ipv6_listener = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            ipv6_listener.bind(("::1", 0))
            ipv6_listener.listen(1)
            ipv6_port = ipv6_listener.getsockname()[1]
            with socket.create_connection(("::1", ipv6_port), timeout=1):
                pass
            dns_listener = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            dns_listener.bind(("127.0.0.1", 0))
            dns_listener.settimeout(2)
            dns_port = dns_listener.getsockname()[1]
            dns_stop = threading.Event()

            def answer_dns_probe():
                while not dns_stop.is_set():
                    try:
                        data, address = dns_listener.recvfrom(512)
                    except socket.timeout:
                        continue
                    except OSError:
                        return
                    if data == b"oikos-local-dns-probe":
                        dns_listener.sendto(b"local-dns-listener-ready", address)

            dns_thread = threading.Thread(target=answer_dns_probe)
            dns_thread.start()
            def assert_dns_listener_responds():
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as host_dns_client:
                    host_dns_client.settimeout(1)
                    host_dns_client.sendto(
                        b"oikos-local-dns-probe", dns_listener.getsockname()
                    )
                    self.assertEqual(
                        host_dns_client.recvfrom(512)[0], b"local-dns-listener-ready"
                    )

            assert_dns_listener_responds()
            (state / "probe-targets.json").write_text(
                json.dumps({
                    "host_ipv4": ["127.0.0.1", host_port],
                    "host_ipv6": ["::1", ipv6_port],
                    "dns_listener": ["127.0.0.1", dns_port],
                }),
                encoding="utf-8",
            )

            class TestTransport:
                def get(self, request, *, timeout_seconds, max_response_bytes):
                    return Result(b'{"success":1,"data":{"test":"mock"}}')

            broker = BrokerServer(
                runtime / "broker.sock",
                PublicPolicy(),
                TestTransport(),
                allowed_uid=os.getuid(),
                max_requests=1,
            )
            broker.open()
            thread = threading.Thread(target=broker.serve_one)
            thread.start()
            runner = BubblewrapRunner(
                shutil.which("bwrap"),
                sys.executable,
                Path.cwd(),
                state,
                runtime,
                runtime_roots=_bubblewrap_runtime_roots(),
            )

            try:
                assert_dns_listener_responds()
                result = runner.run_probe(timeout_seconds=10)
                assert_dns_listener_responds()
            finally:
                dns_stop.set()
                dns_listener.close()
                dns_thread.join(timeout=2)
                host_listener.close()
                ipv6_listener.close()
                broker.close()
                thread.join(timeout=6)
            self.assertFalse(thread.is_alive())
            self.assertEqual(result.returncode, 0, result.stderr)
            probe = json.loads(result.stdout)
            host_namespace = os.readlink("/proc/self/ns/net")
            self.assertNotEqual(probe["network_namespace"], str(host_namespace))
            self.assertTrue(probe["socket_ok"], probe)
            self.assertEqual(probe["ipv4_routes"], [])
            self.assertTrue(probe["ipv6_routes"])
            self.assertFalse(probe["host_ipv4_connected"], probe)
            self.assertFalse(probe["host_ipv6_connected"], probe)
            self.assertFalse(probe["host_dns_replied"], probe)
            self.assertFalse(probe["outside_socket_connected"], probe)
            self.assertFalse(probe["sentinel_visible"], probe)
            self.assertEqual(probe["network_fds"], [])

    def test_mock_forward_engine_ledger_export_and_replay_run_inside_bubblewrap(self):
        self._require_bubblewrap()
        with tempfile.TemporaryDirectory(prefix="oikos-bwrap-") as directory:
            root = Path(directory)
            state = root / "state"
            runtime = root / "runtime"
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            fixture = load_frozen_dataset(Path("tests/fixtures/market.json")).value
            origin = datetime.now(timezone.utc) - timedelta(minutes=7)
            events = tuple(
                (
                    origin + timedelta(minutes=index),
                    event,
                )
                for index, event in enumerate(fixture.events)
            )

            class SequenceMockTransport:
                def __init__(self):
                    self.events = list(events)

                def get(self, request, *, timeout_seconds, max_response_bytes):
                    event_at, event = self.events.pop(0)
                    return Result(json.dumps({
                        "pair": "btc_jpy",
                        "operation": "depth",
                        "source_timestamp": event_at.isoformat(),
                        "available_timestamp": (event_at + timedelta(seconds=1)).isoformat(),
                        "bid": str(event.bid),
                        "ask": str(event.ask),
                        "bid_qty": str(event.bid_qty),
                        "ask_qty": str(event.ask_qty),
                        "close": str(event.close),
                        "closed": True,
                    }).encode())

            policy = json.loads(Path("tests/fixtures/policy.json").read_text(encoding="utf-8"))
            policy["max_age_seconds"] = 900
            (state / "policy.json").write_text(json.dumps(policy), encoding="utf-8")
            (state / "probe-targets.json").write_text(
                json.dumps({"max_polls": len(events)}),
                encoding="utf-8",
            )
            broker = BrokerServer(
                runtime / "broker.sock",
                PublicPolicy(),
                SequenceMockTransport(),
                allowed_uid=os.getuid(),
                max_requests=len(events),
            )
            broker.open()
            thread = threading.Thread(target=broker.serve_requests, args=(len(events),))
            thread.start()
            runner = BubblewrapRunner(
                shutil.which("bwrap"),
                sys.executable,
                Path.cwd(),
                state,
                runtime,
                runtime_roots=_bubblewrap_runtime_roots(),
            )

            result = runner.run_probe(timeout_seconds=10)

            thread.join(timeout=6)
            broker.close()
            self.assertFalse(thread.is_alive())
            self.assertEqual(result.returncode, 0, result.stderr)
            output = json.loads(result.stdout)
            self.assertTrue(output["forward_ok"], output)
            self.assertTrue(output["replay_matches"], output)
            self.assertGreater(output["fill_counts"]["HOLD"], 0, output)
            self.assertGreater(output["fill_counts"]["FIXED"], 0, output)
            self.assertEqual(output["ai_select"], "NOT_RUN")


if __name__ == "__main__":
    unittest.main()
