"""Shared local-process fixtures for bounded Observation tests."""

from __future__ import annotations

import subprocess
import sys
import threading
import time

from oikos.public_data import HTTPSPublicTransport
from oikos.public_policy import PublicPolicy, PublicRequest


class EnabledPublicPolicy(PublicPolicy):
    boundary_verified = True


class AllowEgressGuard:
    def allow_https(self, method: str, host: str, path: str) -> bool:
        return True


class ControlledProcessTransport(HTTPSPublicTransport):
    def __init__(self, command: list[str], *, stdin=subprocess.DEVNULL):
        super().__init__(EnabledPublicPolicy(), AllowEgressGuard())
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
