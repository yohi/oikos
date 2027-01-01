"""Fixed, non-economic worker for bounded public observations."""

from __future__ import annotations

from dataclasses import asdict, is_dataclass
from datetime import datetime, timezone
from decimal import Decimal
import base64
import json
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
    config = _load_config()
    if config is None:
        return 2
    if config["source"] == "PUBLIC":
        probe = SocketPublicTransport(
            Path("/run/oikos/broker.sock"),
            PublicPolicy(),
        ).probe_runtime()
        if not probe.ok:
            sys.stderr.write(
                f"RUNTIME_PROBE_FAILED: {probe.code}: {probe.reason}\n"
            )
            return 4
    if not _wait_for_launcher():
        sys.stderr.write("LAUNCHER_ABORTED_OR_TIMEOUT\n")
        return 4
    return _run_worker(
        config["max_requests"],
        config["minimum_interval_milliseconds"],
        config["source"],
    )


def _wait_for_launcher() -> bool:
    ready = Path("/run/oikos/launcher.ready")
    abort = Path("/run/oikos/launcher.abort")
    ready_deadline = time.monotonic() + 35.0
    while (not ready.is_file() and not abort.is_file()
           and time.monotonic() < ready_deadline):
        time.sleep(0.01)
    return ready.is_file() and not abort.is_file()


def _load_config() -> dict | None:
    try:
        config = json.loads(Path("/state/observation.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not _valid_config(config):
        return None
    return config


def _valid_config(config: object) -> bool:
    if (not isinstance(config, dict)
            or set(config) != {
                "max_requests",
                "minimum_interval_milliseconds",
                "source",
            }):
        return False
    return _valid_worker_limits(
        config["max_requests"],
        config["minimum_interval_milliseconds"],
    ) and isinstance(config["source"], str) and config["source"] in ("MOCK", "PUBLIC")


def _valid_worker_limits(max_requests: object, interval: object) -> bool:
    return (
        isinstance(max_requests, int)
        and not isinstance(max_requests, bool)
        and 1 <= max_requests <= 10
        and isinstance(interval, int)
        and not isinstance(interval, bool)
        and interval == 1000
    )


def _run_worker(
    max_requests: int,
    minimum_interval_milliseconds: int,
    source: str = "MOCK",
) -> int:
    if (isinstance(max_requests, bool)
            or not isinstance(max_requests, int)
            or not 1 <= max_requests <= 10
            or isinstance(minimum_interval_milliseconds, bool)
            or not isinstance(minimum_interval_milliseconds, int)
            or minimum_interval_milliseconds != 1000
            or source not in {"MOCK", "PUBLIC"}):
        return 2
    profile = ObservationProfile.initial_public_observation()
    policy = PublicPolicy()
    if source == "PUBLIC":
        policy.boundary_verified = True
    transport = SocketPublicTransport(
        Path("/run/oikos/broker.sock"),
        policy,
        timeout_seconds=profile.limits.request_timeout_seconds,
    )
    transport.offline_fixture = source == "MOCK"
    adapter = PublicDataAdapter(
        policy,
        transport,
        offline_fixture=(source == "MOCK"),
    )
    for index in range(max_requests):
        if index:
            time.sleep(minimum_interval_milliseconds / 1000 + 0.01)
        operation = profile.operations[index % len(profile.operations)]
        request = PublicRequest(operation, profile.pair)
        result = adapter.read(request)
        if not _write_observation(operation, result):
            return 3
    return 0


def _write_observation(operation: str, result) -> bool:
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
        "raw_payload_digest": (
            None if value is None else value.get("raw_payload_digest")
        ),
        "receipt_operation": (
            None if value is None else value.get("receipt_operation")
        ),
        "normalized": _jsonable(normalized),
        "received_at": (
            None
            if value is None or not isinstance(value.get("received_at"), datetime)
            else value["received_at"].isoformat().replace("+00:00", "Z")
        ),
    }
    sys.stdout.write(json.dumps(row, sort_keys=True, separators=(",", ":")) + "\n")
    sys.stdout.flush()
    return result.ok or (result.code == "NO_TRADE" and value is not None)


if __name__ == "__main__":
    raise SystemExit(main())
