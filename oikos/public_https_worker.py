"""One-shot, killable stdlib HTTPS operation for the trusted Host Broker."""

from __future__ import annotations

import base64
import json
import math
import re
import ssl
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import (
    HTTPRedirectHandler,
    HTTPSHandler,
    ProxyHandler,
    Request,
    build_opener,
)


_ALLOWED_PATHS = frozenset(
    {
        "/btc_jpy/ticker",
        "/btc_jpy/depth",
        "/btc_jpy/circuit_break_info",
    }
)


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _failure(code: str, reason: str) -> int:
    sys.stdout.write(json.dumps({"ok": False, "code": code, "reason": reason}))
    return 0


def main() -> int:
    try:
        request = json.loads(sys.stdin.buffer.read(4096).decode("utf-8"))
    except (UnicodeError, json.JSONDecodeError):
        return _failure("INVALID_INPUT", "HTTPS worker input is invalid")
    if (
        not isinstance(request, dict)
        or set(request)
        != {
            "host",
            "path",
            "method",
            "timeout_seconds",
            "maximum_response_bytes",
            "deadline_monotonic",
        }
        or request["host"] != "public.bitbank.cc"
        or request["method"] != "GET"
        or not isinstance(request["path"], str)
        or (
            request["path"] not in _ALLOWED_PATHS
            and re.fullmatch(
                r"/btc_jpy/candlestick/(?:1min|5min|15min|30min|1hour)/[0-9]{8}",
                request["path"],
            )
            is None
        )
        or not isinstance(request["timeout_seconds"], (int, float))
        or isinstance(request["timeout_seconds"], bool)
        or request["timeout_seconds"] <= 0
        or not isinstance(request["maximum_response_bytes"], int)
        or isinstance(request["maximum_response_bytes"], bool)
        or not 0 < request["maximum_response_bytes"] <= 1_000_000
        or not isinstance(request["deadline_monotonic"], (int, float))
        or isinstance(request["deadline_monotonic"], bool)
        or not math.isfinite(request["deadline_monotonic"])
        or request["deadline_monotonic"] < 0
    ):
        return _failure("INVALID_INPUT", "HTTPS worker request is outside fixed policy")

    remaining = request["deadline_monotonic"] - time.monotonic()
    if remaining <= 0:
        return _failure("DEADLINE_EXCEEDED", "observation deadline reached before send")
    url = f"https://{request['host']}{request['path']}"
    context = ssl.create_default_context()
    opener = build_opener(
        ProxyHandler({}),
        HTTPSHandler(context=context, check_hostname=True),
        _NoRedirect(),
    )
    try:
        remaining = request["deadline_monotonic"] - time.monotonic()
        if remaining <= 0:
            return _failure("DEADLINE_EXCEEDED", "observation deadline reached before send")
        with opener.open(
            Request(url, method="GET", headers={"Accept": "application/json"}),
            timeout=min(float(request["timeout_seconds"]), remaining),
        ) as response:
            if response.geturl() != url:
                return _failure("HTTP_REDIRECT_BLOCKED", "response URL changed")
            if response.status != 200:
                return _failure("HTTP_ERROR", f"unexpected HTTP status {response.status}")
            length = response.headers.get("Content-Length")
            if length is not None and int(length) > request["maximum_response_bytes"]:
                return _failure("RESPONSE_TOO_LARGE", "response exceeds configured limit")
            body = response.read(request["maximum_response_bytes"] + 1)
            if len(body) > request["maximum_response_bytes"]:
                return _failure("RESPONSE_TOO_LARGE", "response exceeds configured limit")
            if time.monotonic() >= request["deadline_monotonic"]:
                return _failure(
                    "DEADLINE_EXCEEDED",
                    "response completed after observation deadline",
                )
    except HTTPError as exc:
        if exc.code == 429:
            return _failure("RATE_LIMITED", "public endpoint returned HTTP 429")
        if 300 <= exc.code < 400:
            return _failure("HTTP_REDIRECT_BLOCKED", "redirects are not permitted")
        return _failure("HTTP_ERROR", f"public endpoint returned HTTP {exc.code}")
    except (TimeoutError, URLError, OSError, ValueError) as exc:
        code = "TIMEOUT" if isinstance(exc, TimeoutError) else "UNAVAILABLE"
        return _failure(code, type(exc).__name__)
    sys.stdout.write(
        json.dumps(
            {"ok": True, "body_b64": base64.b64encode(body).decode("ascii")},
            separators=(",", ":"),
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
