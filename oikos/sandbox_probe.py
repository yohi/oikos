"""Fixed local probe used only by the Bubblewrap integration test."""

from __future__ import annotations

import json
import ipaddress
import os
import socket
import sys
from pathlib import Path

sys.path.insert(0, "/app")

from oikos.activation import SocketPublicTransport, StorageGuard, StorageLimits
from oikos.data import load_config, load_frozen_dataset, save_frozen_dataset
from oikos.domain import Group, Mode
from oikos.engine import Engine
from oikos.ledger import Ledger
from oikos.paper import PaperLoop
from oikos.public_data import PublicDataAdapter
from oikos.public_policy import PublicPolicy, PublicRequest
from oikos.report import build


_PROBE_TARGET_FIELDS = frozenset({
    "host_ipv4",
    "host_ipv6",
    "dns_listener",
    "max_polls",
})


def _parse_probe_targets(raw: object) -> dict[str, object] | None:
    if not isinstance(raw, dict) or not set(raw).issubset(_PROBE_TARGET_FIELDS):
        return None
    result: dict[str, object] = {}
    for field, family in (
        ("host_ipv4", 4),
        ("host_ipv6", 6),
        ("dns_listener", 4),
    ):
        if field not in raw:
            continue
        endpoint = raw[field]
        if (not isinstance(endpoint, list) or len(endpoint) != 2
                or not isinstance(endpoint[0], str)
                or isinstance(endpoint[1], bool) or not isinstance(endpoint[1], int)
                or not 1 <= endpoint[1] <= 65535):
            return None
        try:
            address = ipaddress.ip_address(endpoint[0])
        except ValueError:
            return None
        if address.version != family or not address.is_loopback:
            return None
        result[field] = [str(address), endpoint[1]]
    if "max_polls" in raw:
        max_polls = raw["max_polls"]
        if isinstance(max_polls, bool) or not isinstance(max_polls, int) or not 1 <= max_polls <= 1000:
            return None
        result["max_polls"] = max_polls
    return result


def _interfaces(path: str) -> list[str]:
    try:
        lines = Path(path).read_text(encoding="ascii").splitlines()
    except OSError:
        return []
    if Path(path).name == "ipv6_route":
        return [fields[-1] for line in lines if (fields := line.split())]
    return [fields[0] for line in lines[1:] if (fields := line.split())]


def _can_connect(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.2):
            return True
    except OSError:
        return False


def _unix_socket_connects(path: str) -> bool:
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.settimeout(0.2)
            connection.connect(path)
            return True
    except OSError:
        return False


def _dns_probe(host: str, port: int) -> bool:
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as connection:
            connection.settimeout(0.2)
            connection.sendto(b"oikos-local-dns-probe", (host, port))
            response, _ = connection.recvfrom(512)
            return response == b"local-dns-listener-ready"
    except OSError:
        return False


def _load_sandbox_config(policy_path: Path, run_id: str, dataset_id: str):
    observation_directory = Path.cwd()
    try:
        os.chdir(policy_path.parent)
        return load_config(Path(policy_path.name), Mode.PAPER, run_id, dataset_id)
    finally:
        os.chdir(observation_directory)


def main() -> int:
    if len(sys.argv) != 1:
        return 7
    outside_socket_path = Path.cwd() / "outside.sock"
    sentinel_path = Path.cwd() / "host-secret-sentinel"
    transport = SocketPublicTransport(Path("/run/oikos/broker.sock"), PublicPolicy())
    targets_path = Path("/state/probe-targets.json")
    raw_targets = (
        json.loads(targets_path.read_text(encoding="utf-8"))
        if targets_path.exists() else {}
    )
    targets = _parse_probe_targets(raw_targets)
    if targets is None:
        return 6
    forward_ok = None
    replay_matches = None
    fill_counts: dict[str, int] = {}
    ai_select = None
    result = None
    observation_directory = Path.cwd()
    policy_path = Path("/state/policy.json")
    if policy_path.exists():
        os.chdir("/state")
        transport.offline_fixture = True
        adapter = PublicDataAdapter(PublicPolicy(), transport, offline_fixture=True)
        config = _load_sandbox_config(
            policy_path, "sandbox-mock", "sandbox-mock-v1"
        )
        if not config.ok or config.value is None:
            return 3
        ledger = Ledger(Path("/state/forward.sqlite3"))
        try:
            initialized = ledger.initialize(config.value, tuple(Group))
            if not initialized.ok:
                return 4
            engine = Engine(config.value, ledger)
            max_polls = targets.get("max_polls")
            if isinstance(max_polls, bool) or not isinstance(max_polls, int) or max_polls <= 0:
                return 5
            loop = PaperLoop(
                engine,
                adapter,
                max_polls=max_polls,
                storage_guard=StorageGuard(
                    StorageLimits(minimum_available_bytes=0)
                ),
            )
            outcomes = [loop.poll_once() for _ in range(max_polls)]
            forward_ok = all(result.ok for result in outcomes)
            if forward_ok:
                forward_report = build(ledger, "sandbox-mock", {})
                fill_counts = {
                    group.value: forward_report["groups"][group.value]["fill_count"]
                    for group in Group
                }
                ai_select = forward_report["groups"]["AI_SELECT"]["execution_status"]
                exported = save_frozen_dataset(
                    Path("/state/frozen.json"),
                    dataset_id="sandbox-mock-frozen",
                    rules=config.value.rules,
                    events=ledger.snapshots("sandbox-mock", Group.CASH),
                    source_identity="sandbox-local-transport",
                )
                loaded = load_frozen_dataset(Path("/state/frozen.json"))
                if exported.ok and loaded.ok and loaded.value is not None:
                    replay_config = load_config(
                        policy_path, Mode.REPLAY, "sandbox-replay", loaded.value.dataset_id
                    )
                    if replay_config.ok and replay_config.value is not None:
                        replay_ledger = Ledger(Path("/state/replay.sqlite3"))
                        try:
                            replay_ledger.initialize(replay_config.value, tuple(Group))
                            replay = Engine(replay_config.value, replay_ledger).run(
                                loaded.value.events,
                                frozen_rules=loaded.value.rules,
                                provenance=dict(loaded.value.provenance or ()),
                                clock_contract=(
                                    None if loaded.value.clock_contract is None
                                    else dict(loaded.value.clock_contract)
                                ),
                            )
                            replay_report = build(replay_ledger, "sandbox-replay", {})
                            replay_matches = replay.ok and all(
                                forward_report["groups"][group.value]["nav_jpy"]
                                == replay_report["groups"][group.value]["nav_jpy"]
                                and forward_report["groups"][group.value]["fill_count"]
                                == replay_report["groups"][group.value]["fill_count"]
                                for group in Group
                            )
                        finally:
                            replay_ledger.close()
        finally:
            ledger.close()
    else:
        resolved = PublicPolicy().resolve(PublicRequest("depth", "btc_jpy"))
        result = transport.get(
            resolved.value,
            timeout_seconds=2,
            max_response_bytes=1024,
        )
    os.chdir(observation_directory)
    if not targets:
        result = None
    network_fds = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            target = os.readlink(f"/proc/self/fd/{fd}")
        except OSError:
            continue
        if target.startswith("socket:"):
            network_fds.append(target)
    sys.stdout.write(json.dumps({
        "network_namespace": os.readlink("/proc/self/ns/net"),
        "ipv4_routes": _interfaces("/proc/net/route"),
        "ipv6_routes": _interfaces("/proc/net/ipv6_route"),
        "socket_ok": None if result is None else result.ok,
        "response_bytes": (
            0 if result is None or result.value is None else len(result.value)
        ),
        "uid": os.getuid(),
        "open_fds": sorted(os.listdir("/proc/self/fd")),
        "network_fds": sorted(network_fds),
        "host_ipv4_connected": (
            _can_connect(*targets["host_ipv4"]) if "host_ipv4" in targets else False
        ),
        "host_ipv6_connected": (
            _can_connect(*targets["host_ipv6"]) if "host_ipv6" in targets else False
        ),
        "host_dns_replied": (
            _dns_probe(*targets["dns_listener"]) if "dns_listener" in targets else False
        ),
        "outside_socket_connected": (
            _unix_socket_connects(str(outside_socket_path))
        ),
        "sentinel_visible": (
            sentinel_path.exists()
        ),
        "forward_ok": forward_ok,
        "replay_matches": replay_matches,
        "fill_counts": fill_counts,
        "ai_select": ai_select,
    }, sort_keys=True) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
