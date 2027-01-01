"""Finite, fixed-policy public broker process.

The HTTPS transport is intentionally unconfigured here, so requests fail closed
until a separate, runtime-matched egress proof is supplied by a future launcher.
"""

from __future__ import annotations

import argparse
import os
from pathlib import Path

from .activation import BrokerServer
from .public_data import HTTPSPublicTransport
from .public_policy import PublicPolicy


_IDLE_TIMEOUT_SECONDS = 60.0


def _positive_count(raw: str) -> int:
    try:
        value = int(raw)
    except ValueError as exc:
        raise argparse.ArgumentTypeError("must be a positive integer") from exc
    if not 1 <= value <= 100:
        raise argparse.ArgumentTypeError("must be between 1 and 100")
    return value


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="oikos.public_broker")
    parser.add_argument("--socket", required=True, type=Path)
    parser.add_argument("--max-requests", required=True, type=_positive_count)
    args = parser.parse_args(argv)

    policy = PublicPolicy()
    server = BrokerServer(
        args.socket,
        policy,
        HTTPSPublicTransport(policy),
        allowed_uid=os.getuid(),
        max_requests=args.max_requests,
        timeout_seconds=5.0,
        max_response_bytes=1_000_000,
        minimum_interval_seconds=1.0,
    )
    try:
        server.open()
        server.serve_requests(
            args.max_requests,
            idle_timeout_seconds=_IDLE_TIMEOUT_SECONDS,
        )
    except (OSError, RuntimeError, ValueError):
        return 3
    finally:
        server.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
