import unittest
import os
import json
import hashlib
import decimal
import importlib.util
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
from unittest.mock import Mock, patch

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


_PROBE_APP_MODULES = (
    "__init__.py",
    "activation.py",
    "broker.py",
    "clock.py",
    "data.py",
    "domain.py",
    "engine.py",
    "ledger.py",
    "paper.py",
    "observation.py",
    "observation_worker.py",
    "public_data.py",
    "public_policy.py",
    "report.py",
    "sandbox_probe.py",
    "strategy.py",
)


def _native_dependency_files(executable):
    ldd = shutil.which("ldd")
    if ldd is None:
        raise FileNotFoundError("ldd is required to resolve the native runtime closure")
    completed = subprocess.run(
        [ldd, str(executable)],
        check=True,
        close_fds=True,
        capture_output=True,
        text=True,
    )
    paths = set()
    for line in completed.stdout.splitlines():
        fields = line.split()
        if "=>" in fields:
            requested = fields[0]
            target_index = fields.index("=>") + 1
            if target_index >= len(fields):
                continue
            candidate = fields[target_index]
            if requested.startswith("/") and Path(requested).is_file():
                paths.add(Path(requested).absolute())
        elif fields:
            candidate = fields[0]
        else:
            continue
        if candidate.startswith("/") and Path(candidate).is_file():
            paths.add(Path(candidate).absolute())
        elif candidate == "not":
            raise RuntimeError(f"unresolved native dependency: {line}")
    return tuple(sorted(paths, key=str))


def _bubblewrap_runtime_files(app_root, python=sys.executable):
    stdlib_paths = tuple(
        Path(path).resolve()
        for key in ("stdlib", "platstdlib")
        if (path := sysconfig.get_path(key)) is not None
        and Path(path).is_dir()
    )
    application_root = Path(app_root).resolve()
    inventory = subprocess.run(
        [
            str(Path(python).resolve()),
            "-I",
            "-S",
            "-c",
            (
                "import json, sys\n"
                "import codecs, copy, math\n"
                "codecs.lookup('idna')\n"
                "sys.path.insert(0, sys.argv[1])\n"
                "import oikos.sandbox_probe\n"
                "print(json.dumps(sorted({"
                "module.__file__ for module in sys.modules.values() "
                "if getattr(module, '__file__', None)})))\n"
            ),
            str(application_root),
        ],
        check=True,
        close_fds=True,
        capture_output=True,
        text=True,
        env={"PYTHONDONTWRITEBYTECODE": "1"},
    )
    runtime_files = {
        Path(source).absolute()
        for source in json.loads(inventory.stdout)
        if Path(source).is_file()
        and not Path(source).resolve().is_relative_to(application_root)
        and any(Path(source).resolve().is_relative_to(root) for root in stdlib_paths)
    }
    for encoding_module in (
        "__init__.py",
        "aliases.py",
        "ascii.py",
        "idna.py",
        "utf_8.py",
    ):
        runtime_files.add(stdlib_paths[0] / "encodings" / encoding_module)
    runtime_files.add(stdlib_paths[0] / "stringprep.py")
    runtime_files.add(Path(python).resolve())
    native_files = {
        path for path in runtime_files
        if path == Path(python).resolve() or ".so" in path.name
    }
    pending = list(native_files)
    resolved_native = set()
    while pending:
        executable = pending.pop()
        if executable in resolved_native:
            continue
        resolved_native.add(executable)
        dependencies = _native_dependency_files(executable)
        for dependency in dependencies:
            if dependency not in runtime_files:
                runtime_files.add(dependency)
            if ".so" in dependency.name and dependency not in resolved_native:
                pending.append(dependency)
    return tuple(sorted({path.absolute() for path in runtime_files}, key=str))


def _bubblewrap_preflight_command(bubblewrap, executable):
    executable = Path(executable).resolve(strict=True)
    dependencies = _native_dependency_files(executable)
    files = tuple(dict.fromkeys((executable, *dependencies)))
    command = [
        str(bubblewrap),
        "--die-with-parent",
        "--new-session",
        "--unshare-user",
        "--unshare-net",
        "--unshare-pid",
        "--clearenv",
    ]
    parents = dict.fromkeys(
        parent
        for path in files
        for parent in BubblewrapRunner._ensure_parent_directories(str(path))
    )
    for parent in parents:
        command.extend(("--dir", parent))
    for path in files:
        command.extend(("--ro-bind", str(path), str(path)))
    command.extend(("--", str(executable)))
    return command


def _bubblewrap_namespace_unavailable(stderr):
    normalized = stderr.casefold()
    namespace_failure = any(
        marker in normalized
        for marker in (
            "setting up uid map: operation not permitted",
            "creating new namespace: operation not permitted",
            "unshare: operation not permitted",
            "setting up uid map: permission denied",
            "creating new namespace: permission denied",
        )
    )
    if namespace_failure:
        return stderr.strip()
    return None


def _create_positive_outside_fixture(root):
    import socket

    socket_path = root / "outside.sock"
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        listener.bind(str(socket_path))
        listener.listen(1)
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
            client.connect(str(socket_path))
            accepted, _ = listener.accept()
            accepted.close()
        marker_path = root / "host-secret-sentinel"
        marker_path.write_text("synthetic marker", encoding="ascii")
        if marker_path.read_text(encoding="ascii") != "synthetic marker":
            raise AssertionError("host marker positive control failed")
    except BaseException:
        listener.close()
        raise
    return listener


class ActivationProtocolTests(unittest.TestCase):
    def test_ipv6_route_interfaces_include_single_headerless_route(self):
        route = (
            "20010db8000000000000000000000000 40 "
            "00000000000000000000000000000000 00 "
            "00000000000000000000000000000000 "
            "00000001 00000002 00000000 00000001 eth-test\n"
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ipv6_route"
            path.write_text(route, encoding="ascii")

            self.assertEqual(sandbox_probe._interfaces(str(path)), ["eth-test"])
            path.write_text(
                route + route.replace("eth-test", "eth-next"),
                encoding="ascii",
            )

            self.assertEqual(
                sandbox_probe._interfaces(str(path)),
                ["eth-test", "eth-next"],
            )

    def _write_synthetic_probe_app(self, app_root):
        package = app_root / "oikos"
        package.mkdir(parents=True)
        for module in _PROBE_APP_MODULES:
            (package / module).write_text("# synthetic app module\n", encoding="ascii")
        return package

    def _write_synthetic_runner_executables(self):
        directory = tempfile.TemporaryDirectory(prefix="oikos-runner-executables-")
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        executables = (root / "bwrap", root / "python")
        for executable in executables:
            executable.write_text("# synthetic executable\n", encoding="ascii")
            executable.chmod(0o700)
        return tuple(str(executable) for executable in executables)

    def _new_synthetic_runner_fixture(self):
        fixture_directory = tempfile.TemporaryDirectory(prefix="oikos-runner-state-")
        app_directory = tempfile.TemporaryDirectory(prefix="oikos-runner-app-")
        dependency_directory = tempfile.TemporaryDirectory(
            prefix="oikos-runner-dependencies-"
        )
        for directory in (fixture_directory, app_directory, dependency_directory):
            self.addCleanup(directory.cleanup)

        root = Path(fixture_directory.name)
        app = Path(app_directory.name) / "app"
        app.mkdir()
        self._write_synthetic_probe_app(app)
        state = root / "state"
        runtime = root / "runtime"
        state.mkdir(mode=0o700)
        runtime.mkdir(mode=0o700)
        dependency = Path(dependency_directory.name) / "python-runtime"
        dependency.write_bytes(b"synthetic runtime file")
        executables = self._write_synthetic_runner_executables()

        def make_runner(runtime_files=()):
            bwrap, python = executables
            return BubblewrapRunner(
                bwrap,
                python,
                app,
                state,
                runtime,
                runtime_files=runtime_files,
            )

        return root, app, state, runtime, dependency, make_runner

    def _require_bubblewrap(self):
        bubblewrap = shutil.which("bwrap")
        if bubblewrap is None:
            self.skipTest("NOT_RUN: Bubblewrap executable is unavailable")
        if shutil.which("ldd") is None:
            self.fail("ldd is required to validate the Bubblewrap executable")
        binary = Path("/bin/true").resolve()
        command = _bubblewrap_preflight_command(bubblewrap, binary)
        try:
            capability = subprocess.run(
                command,
                check=False,
                close_fds=True,
                capture_output=True,
                text=True,
                timeout=5,
            )
        except OSError as exc:
            self.fail(f"Bubblewrap preflight could not execute: {type(exc).__name__}: {exc}")
        except subprocess.TimeoutExpired:
            self.fail("Bubblewrap preflight timed out")
        if capability.returncode != 0:
            unavailable = _bubblewrap_namespace_unavailable(capability.stderr)
            if unavailable is not None:
                self.skipTest(f"NOT_RUN: namespace creation denied: {unavailable}")
            self.fail(
                "Bubblewrap preflight failed outside namespace creation: "
                f"exit {capability.returncode}: {capability.stderr.strip()}"
            )

    def test_runtime_file_manifest_excludes_unrelated_socket_and_marker(self):
        import socket

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            package = root / "oikos"
            package.mkdir()
            (package / "sandbox_probe.py").write_text("import json\n", encoding="ascii")
            marker = package / "unapproved-marker"
            marker.write_text("synthetic marker", encoding="ascii")
            extra_socket_path = package / "unapproved.sock"
            extra_socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            extra_socket.bind(str(extra_socket_path))
            try:
                runtime_files = _bubblewrap_runtime_files(root)
            finally:
                extra_socket.close()

            self.assertIn(Path(sys.executable).resolve(), runtime_files)
            self.assertTrue(all(path.is_file() for path in runtime_files))
            self.assertIn(
                Path(sysconfig.get_path("stdlib")).resolve() / "copy.py",
                runtime_files,
            )
            self.assertEqual(len(runtime_files), len(set(runtime_files)))
            self.assertNotIn(marker.absolute(), runtime_files)
            self.assertNotIn(extra_socket_path.absolute(), runtime_files)
            self.assertIn(
                Path(sysconfig.get_path("stdlib")).resolve() / "encodings" / "ascii.py",
                runtime_files,
            )
            self.assertIn(
                Path(sysconfig.get_path("stdlib")).resolve() / "encodings" / "utf_8.py",
                runtime_files,
            )
            self.assertIn(
                Path(sysconfig.get_path("stdlib")).resolve() / "encodings" / "idna.py",
                runtime_files,
            )
            self.assertIn(
                Path(sysconfig.get_path("stdlib")).resolve() / "stringprep.py",
                runtime_files,
            )
            if sys.version_info >= (3, 15):
                math_integer = importlib.util.find_spec("_math_integer")
                self.assertIsNotNone(math_integer)
                self.assertIn(Path(math_integer.origin).absolute(), runtime_files)

    def test_runtime_dependency_discovery_includes_observation_worker(self):
        from oikos.activation import discover_runtime_files

        runtime_files = discover_runtime_files(Path.cwd(), sys.executable)

        self.assertIn(Path(sys.executable).resolve(), runtime_files)
        self.assertIn(
            Path(sysconfig.get_path("stdlib")).resolve() / "copy.py",
            runtime_files,
        )
        self.assertIn(
            Path(sysconfig.get_path("stdlib")).resolve() / "encodings" / "utf_8.py",
            runtime_files,
        )
        if sys.version_info >= (3, 15):
            math_integer = importlib.util.find_spec("_math_integer")
            self.assertIsNotNone(math_integer)
            self.assertIn(Path(math_integer.origin).resolve(), runtime_files)
        ldd = subprocess.run(
            [shutil.which("ldd"), str(Path(sys.executable).resolve())],
            check=True,
            close_fds=True,
            capture_output=True,
            text=True,
        )
        interpreter_alias = next(
            Path(fields[0])
            for line in ldd.stdout.splitlines()
            if (fields := line.split())
            and fields[0].startswith("/")
            and Path(fields[0]).is_file()
        )
        self.assertIn(interpreter_alias, runtime_files)
        self.assertNotIn(
            Path.cwd() / "oikos" / "observation_worker.py",
            runtime_files,
        )
        self.assertTrue(all(path.is_file() for path in runtime_files))

    def test_runtime_dependency_discovery_does_not_execute_application_canary(self):
        from oikos.activation import _discover_runtime_modules

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            app = root / "app"
            package = app / "oikos"
            package.mkdir(parents=True)
            for name in _PROBE_APP_MODULES:
                (package / name).write_text("", encoding="utf-8")
            marker = root / "application-imported"
            worker = package / "observation_worker.py"
            worker.write_text(
                "from pathlib import Path\n"
                f"Path({str(marker)!r}).write_text('executed')\n"
                "import json\n",
                encoding="utf-8",
            )
            stdlib_roots = tuple(
                Path(path).resolve()
                for key in ("stdlib", "platstdlib")
                if (path := sysconfig.get_path(key)) is not None
                and Path(path).is_dir()
            )

            _discover_runtime_modules(
                Path(sys.executable).resolve(),
                app.resolve(),
                stdlib_roots,
            )

            self.assertFalse(marker.exists())

    def test_runtime_dependency_discovery_rejects_symlinked_application_before_scan(self):
        from oikos.activation import _discover_runtime_modules

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            app = root / "app"
            package = app / "oikos"
            package.mkdir(parents=True)
            for name in _PROBE_APP_MODULES:
                if name != "observation_worker.py":
                    (package / name).write_text("", encoding="utf-8")
            marker = root / "application-imported"
            canary = root / "canary.py"
            canary.write_text(
                "from pathlib import Path\n"
                f"Path({str(marker)!r}).write_text('executed')\n",
                encoding="utf-8",
            )
            (package / "observation_worker.py").symlink_to(canary)
            stdlib_roots = tuple(
                Path(path).resolve()
                for key in ("stdlib", "platstdlib")
                if (path := sysconfig.get_path(key)) is not None
                and Path(path).is_dir()
            )

            with self.assertRaises(ValueError):
                _discover_runtime_modules(
                    Path(sys.executable).resolve(),
                    app.resolve(),
                    stdlib_roots,
                )

            self.assertFalse(marker.exists())

    def test_runtime_dependency_discovery_has_a_finite_subprocess_timeout(self):
        from oikos.activation import discover_runtime_files

        timed_out = subprocess.TimeoutExpired("runtime-scan", 1)
        with patch("oikos.activation.subprocess.run", side_effect=timed_out) as run:
            with self.assertRaises(TimeoutError):
                discover_runtime_files(Path.cwd(), sys.executable)

        self.assertGreater(run.call_args.kwargs["timeout"], 0)

    def test_native_dependency_discovery_saves_arrow_alias_from_fixed_ldd_output(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            requested = root / "libalias.so"
            target = root / "libtarget.so"
            requested.touch()
            target.touch()
            completed = subprocess.CompletedProcess(
                args=["ldd"],
                returncode=0,
                stdout=f"{requested} => {target} (0x0000)\n",
            )

            with (
                patch("oikos.activation.shutil.which", return_value="/usr/bin/ldd"),
                patch("oikos.activation.subprocess.run", return_value=completed),
            ):
                paths = _native_dependency_files(Path(sys.executable).resolve())

        self.assertIn(requested.absolute(), paths)

    def test_runtime_discovery_ignores_untrusted_math_integer_origins(self):
        from types import SimpleNamespace

        from oikos.activation import discover_runtime_files

        with tempfile.TemporaryDirectory() as directory:
            untrusted_origin = Path(directory) / "foreign-extension.so"
            untrusted_origin.write_bytes(b"synthetic")
            native_inputs = []

            def discover_native(executable, runtime_files, *, deadline):
                native_inputs.append(set(runtime_files))
                return set()

            with (
                patch(
                    "oikos.activation._discover_runtime_modules",
                    return_value=set(),
                ),
                patch(
                    "oikos.activation._discover_native_dependencies",
                    side_effect=discover_native,
                ),
                patch(
                    "oikos.activation.importlib.util.find_spec",
                    return_value=SimpleNamespace(origin=str(untrusted_origin)),
                ),
            ):
                runtime_files = discover_runtime_files(Path.cwd(), sys.executable)

            self.assertNotIn(untrusted_origin.resolve(), runtime_files)
            self.assertNotIn(untrusted_origin.resolve(), native_inputs[0])

    def test_runtime_discovery_distinguishes_builtin_and_missing_math_integer(self):
        from types import SimpleNamespace

        from oikos.activation import discover_runtime_files

        for spec in (SimpleNamespace(origin="built-in"), None):
            with self.subTest(spec=spec):
                native_inputs = []

                def discover_native(executable, runtime_files, *, deadline):
                    native_inputs.append(set(runtime_files))
                    return set()

                with (
                    patch(
                        "oikos.activation._discover_runtime_modules",
                        return_value=set(),
                    ),
                    patch(
                        "oikos.activation._discover_native_dependencies",
                        side_effect=discover_native,
                    ),
                    patch(
                        "oikos.activation.importlib.util.find_spec",
                        return_value=spec,
                    ),
                ):
                    runtime_files = discover_runtime_files(
                        Path.cwd(),
                        sys.executable,
                    )

                self.assertTrue(runtime_files)
                self.assertEqual(
                    native_inputs[0],
                    set(runtime_files),
                )

    def test_bubblewrap_preflight_mounts_dynamic_executable_dependencies(self):
        binary = Path("/bin/true").resolve()
        dependencies = set(_native_dependency_files(binary))

        command = _bubblewrap_preflight_command("/synthetic/bwrap", binary)

        mounted_sources = {
            command[index + 1]
            for index, argument in enumerate(command[:-1])
            if argument == "--ro-bind"
        }
        self.assertEqual(mounted_sources, {str(binary), *(str(path) for path in dependencies)})
        self.assertEqual(command[-2:], ["--", str(binary)])

    def test_bubblewrap_runner_creates_all_mount_parents_before_file_mounts(self):
        with (tempfile.TemporaryDirectory() as directory,
              tempfile.TemporaryDirectory() as app_directory,
              tempfile.TemporaryDirectory() as runtime_directory):
            root = Path(directory)
            app_root = Path(app_directory)
            self._write_synthetic_probe_app(app_root)
            state = root / "state"
            runtime = root / "runtime"
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            dependencies = tuple(
                Path(runtime_directory) / name for name in ("a.py", "b.py")
            )
            for dependency in dependencies:
                dependency.write_text("synthetic", encoding="ascii")
            bwrap, python = self._write_synthetic_runner_executables()
            command = BubblewrapRunner(
                bwrap,
                python,
                app_root,
                state,
                runtime,
                runtime_files=dependencies,
            ).command()
            first_bind = next(
                index for index, argument in enumerate(command) if argument == "--ro-bind"
            )
            last_runtime_bind = max(
                index
                for index in range(len(command) - 2)
                if command[index] == "--ro-bind"
                and command[index + 1] in {str(path) for path in dependencies}
            )

            self.assertFalse("--dir" in command[first_bind:last_runtime_bind])

    def test_bubblewrap_runner_mounts_resolved_python_when_runtime_file_is_symlink(self):
        with (tempfile.TemporaryDirectory() as directory,
              tempfile.TemporaryDirectory() as app_directory):
            root = Path(directory)
            app_root = Path(app_directory)
            self._write_synthetic_probe_app(app_root)
            state = root / "state"
            runtime = root / "runtime"
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            bwrap, python = self._write_synthetic_runner_executables()
            python_path = Path(python)
            python_alias = root / "python-alias"
            python_alias.symlink_to(python_path)

            command = BubblewrapRunner(
                bwrap,
                str(python_alias),
                app_root,
                state,
                runtime,
                runtime_files=(python_alias,),
            ).command()

            mounted_pairs = {
                (command[index + 1], command[index + 2])
                for index, argument in enumerate(command[:-2])
                if argument == "--ro-bind"
            }
            self.assertIn((str(python_path), str(python_path)), mounted_pairs)
            self.assertEqual(command[-4], str(python_path))

    def test_bubblewrap_probe_does_not_inherit_stdin(self):
        runner = object.__new__(BubblewrapRunner)
        runner.app_root = Path.cwd()
        runner.command = lambda: ["/synthetic/bwrap"]
        completed = subprocess.CompletedProcess([], 0, "", "")

        with patch("oikos.activation.subprocess.run", return_value=completed) as run:
            runner.run_probe(timeout_seconds=1)

        self.assertIs(run.call_args.kwargs["stdin"], subprocess.DEVNULL)
        self.assertTrue(run.call_args.kwargs["capture_output"])

    def test_bubblewrap_preflight_only_classifies_namespace_denial_as_not_run(self):
        self.assertIsNotNone(
            _bubblewrap_namespace_unavailable("bwrap: setting up uid map: Operation not permitted")
        )
        self.assertIsNone(
            _bubblewrap_namespace_unavailable("bwrap: execvp /not-mounted: No such file")
        )
        self.assertIsNone(
            _bubblewrap_namespace_unavailable("bwrap: execvp /bin/true: Permission denied")
        )

    def test_outside_fixture_positive_control_reaches_real_synthetic_targets(self):
        with tempfile.TemporaryDirectory(prefix="oikos-bwrap-positive-") as directory:
            root = Path(directory)

            listener = _create_positive_outside_fixture(root)

            self.assertTrue((root / "outside.sock").exists())
            self.assertEqual(
                (root / "host-secret-sentinel").read_text(encoding="ascii"),
                "synthetic marker",
            )
            listener.close()

    def test_probe_loads_state_policy_while_preserving_observation_working_directory(self):
        policy = json.loads(
            Path("tests/fixtures/policy.json").read_text(encoding="utf-8")
        )
        policy["max_age_seconds"] = 900
        with tempfile.TemporaryDirectory(prefix="oikos-probe-policy-") as directory:
            state = Path(directory) / "state"
            state.mkdir()
            policy_path = state / "policy.json"
            policy_path.write_text(json.dumps(policy), encoding="utf-8")
            original_cwd = Path.cwd()

            result = sandbox_probe._load_sandbox_config(
                policy_path, "sandbox-mock", "sandbox-mock-v1"
            )

            self.assertTrue(result.ok, result)
            self.assertEqual(Path.cwd(), original_cwd)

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
        response = (
            '"id":"req-1","ok":true,"code":"OK","body":"","reason":"",'
            '"operation":"ticker","received_at":"2026-01-01T00:00:00Z",'
            '"raw_payload_digest":"' + "a" * 64 + '"'
        )
        duplicate = (
            ('{' + response.replace(
                '"id":"req-1"',
                '"id":"req-1","id":"req-1"',
                1,
            ) + '}').encode()
        )
        mismatched = (
            ('{' + response.replace('"id":"req-1"', '"id":"other"', 1) + '}').encode()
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
            self.assertEqual(client.last_receipt.operation, "depth")
            self.assertEqual(
                client.last_receipt.raw_payload_digest,
                hashlib.sha256(response.value).hexdigest(),
            )
            self.assertFalse(path.exists())

    def test_broker_allows_first_request_before_monotonic_interval(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sock"

            class TestTransport:
                calls = 0

                def get(self, request, *, timeout_seconds, max_response_bytes):
                    self.calls += 1
                    return Result(b"{}")

            transport = TestTransport()
            broker = BrokerServer(
                path,
                PublicPolicy(),
                transport,
                allowed_uid=os.getuid(),
                max_requests=2,
                minimum_interval_seconds=1.0,
            )
            broker.open()
            thread = threading.Thread(target=broker.serve_requests, args=(2,))
            thread.start()
            client = SocketPublicTransport(path, PublicPolicy())
            request = PublicPolicy().resolve(PublicRequest("depth", "btc_jpy")).value

            with patch("oikos.activation.time.monotonic", return_value=0.1):
                first_response = client.get(
                    request, timeout_seconds=2, max_response_bytes=1024
                )
                second_response = client.get(
                    request, timeout_seconds=2, max_response_bytes=1024
                )

            thread.join(timeout=2)
            broker.close()

            self.assertFalse(thread.is_alive())
            self.assertTrue(first_response.ok, first_response)
            self.assertEqual(second_response.code, "RATE_LIMITED")
            self.assertEqual(transport.calls, 1)

    def test_failed_broker_response_with_ok_code_is_invalid(self):
        payload = json.dumps({
            "id": "req-1",
            "ok": False,
            "code": "OK",
            "body": None,
            "reason": "synthetic failure",
        }).encode()

        result = decode_response(payload, "req-1", 10)

        self.assertEqual(result.code, "INVALID_RESPONSE")

    def test_broker_normalizes_failed_transport_result_with_ok_code(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sock"

            class TestTransport:
                def get(self, request, *, timeout_seconds, max_response_bytes):
                    return Result(None, "OK", "synthetic invalid failure")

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
            self.assertEqual(response.code, "INVALID_RESPONSE")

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

    def test_broker_continues_after_temporary_accept_timeout(self):
        import socket

        broker = BrokerServer(
            Path("unused.sock"),
            PublicPolicy(),
            object(),
            allowed_uid=os.getuid(),
            max_requests=1,
        )
        broker._listener = object()
        calls = []

        def serve_one():
            calls.append("accept")
            if len(calls) == 1:
                raise socket.timeout()
            broker.received_requests = 1
            broker.requests = 1

        broker.serve_one = serve_one
        broker.serve_requests(1)

        self.assertEqual(calls, ["accept", "accept"])

    def test_broker_serving_exits_cleanly_when_listener_closes(self):
        broker = BrokerServer(
            Path("unused.sock"),
            PublicPolicy(),
            object(),
            allowed_uid=os.getuid(),
            max_requests=1,
        )
        broker._listener = object()
        calls = []

        def serve_one():
            if broker._listener is None:
                raise RuntimeError("broker is not open")
            calls.append("serve")
            broker._listener = None

        broker.serve_one = serve_one
        broker.serve_requests(1)

        self.assertEqual(calls, ["serve"])

    def test_broker_serving_exits_cleanly_if_listener_closes_before_serve_one(self):
        broker = BrokerServer(
            Path("unused.sock"),
            PublicPolicy(),
            object(),
            allowed_uid=os.getuid(),
            max_requests=1,
        )
        broker._listener = object()

        def serve_one():
            broker._listener = None
            raise RuntimeError("broker is not open")

        broker.serve_one = serve_one
        broker.serve_requests(1)

    def test_runtime_probe_factory_failures_reply_with_runtime_invalid(self):
        class TestConnection:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def settimeout(self, _timeout):
                pass

            def getsockopt(self, *_args):
                import struct

                return struct.pack("3i", os.getpid(), os.getuid(), os.getgid())

        probe = b'{"id":"probe-1","type":"RUNTIME_PROBE"}'
        for error in (OSError("failed"), ValueError("failed"),
                      RuntimeError("failed"), TypeError("failed")):
            with self.subTest(error=type(error).__name__):
                connection = TestConnection()
                broker = BrokerServer(
                    Path("unused.sock"),
                    PublicPolicy(),
                    object(),
                    allowed_uid=os.getuid(),
                    runtime_identity_factory=Mock(side_effect=error),
                    allow_runtime_probe=True,
                )
                broker._listener = Mock()
                broker._listener.accept.return_value = (connection, None)

                with (
                    patch("oikos.activation._receive_frame", return_value=probe),
                    patch.object(broker, "_reply") as reply,
                ):
                    broker.serve_one()

                reply.assert_called_once()
                self.assertEqual(reply.call_args.args[3], "RUNTIME_INVALID")

    def test_broker_rejects_runtime_identity_not_matching_live_peer(self):
        from oikos.observation import RuntimeIdentity

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sock"
            runtime_identity = RuntimeIdentity(
                session_id="stale-session",
                application_identity="sha256:application",
                policy_digest=PublicPolicy().digest,
                broker_pid=os.getpid(),
                broker_start_time="stale",
                sandbox_pid=os.getpid(),
                sandbox_start_time="stale",
                network_namespace="net:[stale]",
                socket_path=str(path),
                socket_device=0,
                socket_inode=0,
                mount_digest="sha256:mounts",
            )

            class TestTransport:
                calls = 0

                def get(self, request, *, timeout_seconds, max_response_bytes):
                    self.calls += 1
                    return Result(b"{}")

            transport = TestTransport()
            broker = BrokerServer(
                path,
                PublicPolicy(),
                transport,
                allowed_uid=os.getuid(),
                max_requests=1,
                runtime_identity=runtime_identity,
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
            self.assertEqual(response.code, "RUNTIME_INVALID")
            self.assertEqual(transport.calls, 0)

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
        root, _, _, _, dependency, make_runner = (
            self._new_synthetic_runner_fixture()
        )
        runner = make_runner(runtime_files=(dependency,))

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
        self.assertIn(str(root), command)
        self.assertEqual(command[command.index("--chdir") + 1], str(root))

    def test_bubblewrap_probe_does_not_receive_host_fixture_path_as_argument(self):
        _, _, _, _, dependency, make_runner = (
            self._new_synthetic_runner_fixture()
        )
        runner = make_runner(runtime_files=(dependency,))

        command = runner.command()

        self.assertEqual(command[-1], "/app/oikos/sandbox_probe.py")

    def test_bubblewrap_rejects_broad_host_runtime_mounts(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("app", "state", "runtime"):
                (root / name).mkdir(mode=0o700)
            bwrap, python = self._write_synthetic_runner_executables()
            with self.assertRaises(ValueError):
                BubblewrapRunner(
                    bwrap,
                    python,
                    root / "app",
                    root / "state",
                    root / "runtime",
                    runtime_files=(Path("/"),),
                )

    def test_bubblewrap_rejects_symlinked_broad_runtime_mount(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("app", "state", "runtime"):
                (root / name).mkdir(mode=0o700)
            broad_alias = root / "broad-runtime"
            broad_alias.symlink_to("/")
            bwrap, python = self._write_synthetic_runner_executables()

            with self.assertRaises(ValueError):
                BubblewrapRunner(
                    bwrap,
                    python,
                    root / "app",
                    root / "state",
                    root / "runtime",
                    runtime_files=(broad_alias,),
                )

    def test_bubblewrap_requires_private_state_and_socket_directories(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ("app", "state", "runtime"):
                (root / name).mkdir(mode=0o700)
            (root / "runtime").chmod(0o755)
            bwrap, python = self._write_synthetic_runner_executables()

            with self.assertRaises(PermissionError):
                BubblewrapRunner(
                    bwrap,
                    python,
                    root / "app",
                    root / "state",
                    root / "runtime",
                    runtime_files=(),
                )

    def test_bubblewrap_rejects_unapproved_state_marker(self):
        _, _, state, _, _, make_runner = (
            self._new_synthetic_runner_fixture()
        )
        positive_control = make_runner()
        self.assertIn("--unshare-net", positive_control.command())
        (state / "unexpected-marker").write_text("synthetic", encoding="ascii")

        with self.assertRaisesRegex(
            ValueError, "sandbox state contains an unapproved fixture entry"
        ):
            make_runner()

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
            dependency = runtime_root / "python-runtime"
            dependency.write_bytes(b"synthetic runtime file")
            bwrap, python = self._write_synthetic_runner_executables()

            with self.assertRaises(ValueError):
                BubblewrapRunner(
                    bwrap,
                    python,
                    app,
                    state,
                    runtime,
                    runtime_files=(dependency,),
                )

    def test_bubblewrap_rejects_unapproved_runtime_socket(self):
        import socket

        _, _, _, runtime, _, make_runner = (
            self._new_synthetic_runner_fixture()
        )
        positive_control = make_runner()
        self.assertIn("--unshare-net", positive_control.command())
        extra_socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        extra_socket.bind(str(runtime / "unexpected.sock"))
        Path(runtime / "unexpected.sock").chmod(0o600)
        try:
            with self.assertRaisesRegex(
                ValueError, "sandbox runtime contains an unapproved fixture entry"
            ):
                make_runner()
        finally:
            extra_socket.close()

    def test_bubblewrap_app_mount_excludes_synthetic_marker_and_socket(self):
        import socket

        with (tempfile.TemporaryDirectory() as directory,
              tempfile.TemporaryDirectory() as app_directory,
              tempfile.TemporaryDirectory() as runtime_directory):
            root = Path(directory)
            app_root = Path(app_directory)
            package = self._write_synthetic_probe_app(app_root)
            state = root / "state"
            runtime = root / "runtime"
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            marker = package / "unapproved-marker"
            marker.write_text("synthetic marker", encoding="ascii")
            extra_socket_path = package / "unapproved.sock"
            extra_socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            extra_socket.bind(str(extra_socket_path))
            dependency = Path(runtime_directory) / "libpython.so"
            dependency.write_bytes(b"synthetic runtime file")
            bwrap, python = self._write_synthetic_runner_executables()
            try:
                runner = BubblewrapRunner(
                    bwrap,
                    python,
                    app_root,
                    state,
                    runtime,
                    runtime_files=(dependency,),
                )
                command = runner.command()
                mounted_sources = {
                    command[index + 1]
                    for index, argument in enumerate(command[:-1])
                    if argument == "--ro-bind"
                }

                self.assertNotIn(str(app_root), mounted_sources)
                self.assertNotIn(str(marker), mounted_sources)
                self.assertNotIn(str(extra_socket_path), mounted_sources)
                self.assertIn(str(package / "sandbox_probe.py"), mounted_sources)
            finally:
                extra_socket.close()

    def test_bubblewrap_rejects_duplicate_runtime_files(self):
        with (tempfile.TemporaryDirectory() as directory,
              tempfile.TemporaryDirectory() as app_directory,
              tempfile.TemporaryDirectory() as runtime_directory):
            root = Path(directory)
            app_root = Path(app_directory)
            self._write_synthetic_probe_app(app_root)
            state = root / "state"
            runtime = root / "runtime"
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            dependency = Path(runtime_directory) / "python-runtime"
            dependency.write_bytes(b"synthetic runtime file")
            bwrap, python = self._write_synthetic_runner_executables()

            with self.assertRaisesRegex(ValueError, "duplicates"):
                BubblewrapRunner(
                    bwrap,
                    python,
                    app_root,
                    state,
                    runtime,
                    runtime_files=(dependency, dependency),
                )

    def test_bubblewrap_runtime_mount_excludes_synthetic_marker_and_socket(self):
        import socket

        with (tempfile.TemporaryDirectory() as directory,
              tempfile.TemporaryDirectory() as app_directory,
              tempfile.TemporaryDirectory() as runtime_directory):
            root = Path(directory)
            app_root = Path(app_directory)
            self._write_synthetic_probe_app(app_root)
            state = root / "state"
            runtime = root / "runtime"
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            runtime_root = Path(runtime_directory)
            dependency = runtime_root / "libpython.so"
            dependency.write_bytes(b"synthetic runtime file")
            marker = runtime_root / "unapproved-marker"
            marker.write_text("synthetic marker", encoding="ascii")
            extra_socket_path = runtime_root / "unapproved.sock"
            extra_socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            extra_socket.bind(str(extra_socket_path))
            bwrap, python = self._write_synthetic_runner_executables()
            try:
                runner = BubblewrapRunner(
                    bwrap,
                    python,
                    app_root,
                    state,
                    runtime,
                    runtime_files=(dependency,),
                )
                command = runner.command()
                mounted_sources = {
                    command[index + 1]
                    for index, argument in enumerate(command[:-1])
                    if argument == "--ro-bind"
                }

                self.assertIn(str(dependency), mounted_sources)
                self.assertNotIn(str(runtime_root), mounted_sources)
                self.assertNotIn(str(marker), mounted_sources)
                self.assertNotIn(str(extra_socket_path), mounted_sources)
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
            outside_socket = None
            broker = None
            thread = None
            broker_closing = threading.Event()
            broker_errors = []

            def cleanup_probe_resources():
                dns_stop.set()
                dns_listener.close()
                dns_thread.join(timeout=2)
                if outside_socket is not None:
                    outside_socket.close()
                host_listener.close()
                ipv6_listener.close()
                if broker is not None:
                    broker_closing.set()
                    broker.close()
                if thread is not None:
                    thread.join(timeout=6)

            self.addCleanup(cleanup_probe_resources)
            outside_socket = _create_positive_outside_fixture(root)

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
            runner = BubblewrapRunner(
                shutil.which("bwrap"),
                sys.executable,
                Path.cwd(),
                state,
                runtime,
                runtime_files=_bubblewrap_runtime_files(Path.cwd()),
            )

            def serve_one():
                try:
                    broker.serve_one()
                except (OSError, RuntimeError, TimeoutError) as exc:
                    if not broker_closing.is_set():
                        broker_errors.append(exc)

            thread = threading.Thread(target=serve_one)
            thread.start()

            assert_dns_listener_responds()
            result = runner.run_probe(timeout_seconds=10)
            assert_dns_listener_responds()
            broker_closing.set()
            broker.close()
            thread.join(timeout=6)
            self.assertFalse(thread.is_alive())
            self.assertEqual(broker_errors, [])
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

            thread = None
            broker_closing = threading.Event()
            broker_errors = []

            def cleanup_broker():
                broker_closing.set()
                broker.close()
                if thread is not None:
                    thread.join(timeout=6)

            self.addCleanup(cleanup_broker)

            def serve_requests():
                try:
                    broker.serve_requests(len(events))
                except (OSError, RuntimeError, TimeoutError) as exc:
                    if not broker_closing.is_set():
                        broker_errors.append(exc)

            runner = BubblewrapRunner(
                shutil.which("bwrap"),
                sys.executable,
                Path.cwd(),
                state,
                runtime,
                runtime_files=_bubblewrap_runtime_files(Path.cwd()),
            )
            thread = threading.Thread(target=serve_requests)
            thread.start()
            result = runner.run_probe(timeout_seconds=10)
            broker_closing.set()
            broker.close()
            thread.join(timeout=6)
            self.assertFalse(thread.is_alive())
            self.assertEqual(broker_errors, [])
            self.assertEqual(result.returncode, 0, result.stderr)
            output = json.loads(result.stdout)
            self.assertTrue(output["forward_ok"], output)
            self.assertTrue(output["replay_matches"], output)
            self.assertGreater(output["fill_counts"]["HOLD"], 0, output)
            self.assertGreater(output["fill_counts"]["FIXED"], 0, output)
            self.assertEqual(output["ai_select"], "NOT_RUN")

    def test_mock_observation_worker_saves_three_operations_inside_bubblewrap(self):
        self._require_bubblewrap()
        with tempfile.TemporaryDirectory(
            prefix="oikos-observation-e2e-", dir=Path.cwd()
        ) as directory:
            root = Path(directory)
            output_parent = root / "observations"
            output_parent.mkdir(mode=0o700)
            output_dir = os.path.relpath(output_parent / "mock-run", Path.cwd())
            completed = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "oikos",
                    "observe",
                    "--mock",
                    "--run-id",
                    "mock-run",
                    "--output-dir",
                    output_dir,
                    "--max-requests",
                    "3",
                    "--max-duration-seconds",
                    "15",
                ],
                cwd=Path.cwd(),
                env={
                    "PATH": os.environ.get("PATH", ""),
                    "PYTHONDONTWRITEBYTECODE": "1",
                },
                check=False,
                close_fds=True,
                capture_output=True,
                text=True,
                timeout=20,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            result = json.loads(completed.stdout)

            manifest = result["manifest"]
            self.assertEqual(result["worker_returncode"], 0, result)
            self.assertEqual(manifest["status"], "COMPLETE", result)
            observations = [
                json.loads(line)
                for line in (
                    output_parent / "mock-run" / "observations.jsonl"
                ).read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual(manifest["status"], "COMPLETE")
            self.assertEqual(manifest["source"], "MOCK")
            self.assertEqual(manifest["saved_count"], 3)
            self.assertEqual(result["broker_requests"], 3)
            self.assertEqual(result["transport_attempts"], 3)
            self.assertEqual(
                manifest["operation_counts"],
                {"circuit_break_info": 1, "depth": 1, "ticker": 1},
            )
            self.assertEqual(
                {item["operation"] for item in observations},
                {"ticker", "depth", "circuit_break_info"},
            )
            self.assertEqual(
                [item["operation"] for item in observations],
                ["ticker", "depth", "circuit_break_info"],
            )
            for item in observations:
                self.assertEqual(
                    item["raw_payload_digest"],
                    hashlib.sha256(item["raw_payload"].encode("utf-8")).hexdigest(),
                )
                self.assertEqual(
                    item["received_timestamp"],
                    item["availability_timestamp"],
                )
                self.assertGreater(
                    datetime.fromisoformat(
                        item["ingestion_timestamp"].replace("Z", "+00:00")
                    ),
                    datetime.fromisoformat(
                        item["received_timestamp"].replace("Z", "+00:00")
                    ),
                )
            self.assertEqual(
                next(item for item in observations if item["operation"] == "ticker")[
                    "validation_result"
                ],
                "NO_TRADE",
            )
            self.assertEqual(manifest["attempts"], 3)
            self.assertEqual(result["worker_returncode"], 0)
            self.assertEqual(list(root.rglob("*.sqlite*")), [])


if __name__ == "__main__":
    unittest.main()
