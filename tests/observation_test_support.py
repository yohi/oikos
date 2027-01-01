"""Shared local-process fixtures for bounded Observation tests."""

from __future__ import annotations

import subprocess
import sys
import shutil
import threading
import time
from pathlib import Path
from typing import Any

from oikos.activation import BubblewrapRunner
from oikos.observation import ObservationBudget, ObservationLimits
from oikos.public_data import HTTPSPublicTransport
from oikos.public_policy import PublicPolicy, PublicRequest


class EnabledPublicPolicy(PublicPolicy):
    boundary_verified = True


class AllowEgressGuard:
    def allow_https(self, method: str, host: str, path: str) -> bool:
        return True


def _native_dependency_files(executable: Path) -> tuple[Path, ...]:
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


def _bubblewrap_preflight_command(
    bubblewrap: str, executable: Path
) -> list[str]:
    executable = Path(executable).resolve(strict=True)
    files = tuple(dict.fromkeys((executable, *_native_dependency_files(executable))))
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


def _bubblewrap_namespace_unavailable(stderr: str) -> str | None:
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
    return stderr.strip() if namespace_failure else None


def require_bubblewrap(test_case: Any) -> str:
    bubblewrap = shutil.which("bwrap")
    if bubblewrap is None:
        test_case.skipTest("NOT_RUN: Bubblewrap executable is unavailable")
    if shutil.which("ldd") is None:
        test_case.fail("ldd is required to validate the Bubblewrap executable")
    try:
        capability = subprocess.run(
            _bubblewrap_preflight_command(bubblewrap, Path("/bin/true").resolve()),
            check=False,
            close_fds=True,
            capture_output=True,
            text=True,
            timeout=5,
        )
    except OSError as exc:
        test_case.fail(
            f"Bubblewrap preflight could not execute: {type(exc).__name__}: {exc}"
        )
    except subprocess.TimeoutExpired:
        test_case.fail("Bubblewrap preflight timed out")
    if capability.returncode != 0:
        unavailable = _bubblewrap_namespace_unavailable(capability.stderr)
        if unavailable is not None:
            test_case.skipTest(f"NOT_RUN: namespace creation denied: {unavailable}")
        test_case.fail(
            "Bubblewrap preflight failed outside namespace creation: "
            f"exit {capability.returncode}: {capability.stderr.strip()}"
        )
    return bubblewrap


class ControlledProcessTransport(HTTPSPublicTransport):
    def __init__(self, command: list[str], *, stdin=subprocess.DEVNULL):
        budget = ObservationBudget(
            ObservationLimits(maximum_http_attempts=1),
            started_at=time.monotonic(),
        )
        super().__init__(EnabledPublicPolicy(), AllowEgressGuard(), budget=budget)
        self.command = command
        self.child_stdin = stdin

    def _start_network_process(
        self, request, *, timeout_seconds, max_response_bytes
    ):
        return subprocess.Popen(
            self.command,
            stdin=self.child_stdin,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            close_fds=True,
        )


def start_transport_request(transport: HTTPSPublicTransport):
    request = transport.policy.resolve(PublicRequest("ticker", "btc_jpy")).value
    result_holder = []
    thread = threading.Thread(
        target=lambda: result_holder.append(
            transport.get(
                request,
                timeout_seconds=30,
                max_response_bytes=1024,
            )
        ),
    )
    thread.start()
    deadline = time.monotonic() + 2
    while transport.active_process is None and time.monotonic() < deadline:
        time.sleep(0.01)
    if transport.active_process is None:
        raise AssertionError("controlled network process did not start")
    return request, thread, transport.active_process, result_holder


def start_sleeping_worker():
    return subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )


def sleeping_process_command() -> list[str]:
    return [sys.executable, "-c", "import time; time.sleep(30)"]


def ticker_payload_bytes() -> bytes:
    import json

    return json.dumps(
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
