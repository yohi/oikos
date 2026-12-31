"""Fixed, non-economic worker for bounded public observations."""

from __future__ import annotations

from dataclasses import asdict, is_dataclass
from datetime import datetime, timezone
from decimal import Decimal
import base64
import json
import os
from pathlib import Path
import sys
import time

sys.path.insert(0, "/app")

from oikos.activation import SocketPublicTransport
from oikos.observation import ObservationProfile
from oikos.public_data import PublicDataAdapter
from oikos.public_policy import PublicPolicy, PublicRequest


def _jsonable(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if is_dataclass(value):
        return _jsonable(asdict(value))
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_jsonable(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    raise TypeError("normalized observation contains an unsupported value")


def main() -> int:
    ready = Path("/run/oikos/launcher.ready")
    ready_deadline = time.monotonic() + 5.0
    while not ready.is_file() and time.monotonic() < ready_deadline:
        time.sleep(0.01)
    if not ready.is_file():
        return 4
    try:
        raw = json.loads(Path("/state/observation.json").read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError):
        return 2
    if (not isinstance(raw, dict)
            or set(raw) != {"max_requests", "minimum_interval_seconds"}
            or isinstance(raw["max_requests"], bool)
            or not isinstance(raw["max_requests"], int)
            or not 1 <= raw["max_requests"] <= 10
            or isinstance(raw["minimum_interval_seconds"], bool)
            or not isinstance(raw["minimum_interval_seconds"], (int, float))
            or raw["minimum_interval_seconds"] != 1.0):
        return 2

    profile = ObservationProfile.initial_public_observation()
    policy = PublicPolicy()
    transport = SocketPublicTransport(
        Path("/run/oikos/broker.sock"),
        policy,
        timeout_seconds=profile.limits.request_timeout_seconds,
    )
    transport.offline_fixture = True
    adapter = PublicDataAdapter(policy, transport, offline_fixture=True)
    for index in range(raw["max_requests"]):
        if index:
            time.sleep(raw["minimum_interval_seconds"] + 0.01)
        operation = profile.operations[index % len(profile.operations)]
        request = PublicRequest(operation, profile.pair)
        received_at = datetime.now(timezone.utc)
        result = adapter.read(request)
        value = result.value
        raw_payload = None if value is None else value.get("raw_payload")
        normalized = None if value is None else {
            key: item for key, item in value.items() if key != "raw_payload"
        }
        row = {
            "operation": operation,
            "code": result.code,
            "reason": result.reason,
            "raw_payload_b64": (
                None if raw_payload is None else base64.b64encode(raw_payload).decode("ascii")
            ),
            "normalized": _jsonable(normalized),
            "received_at": received_at.isoformat().replace("+00:00", "Z"),
        }
        sys.stdout.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
        sys.stdout.flush()
        if not result.ok and not (result.code == "NO_TRADE" and value is not None):
            return 3
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
