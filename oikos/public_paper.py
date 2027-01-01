"""Public-data evaluation: verified observations, market-state gate, paper feed.

Recorded evaluation and live public paper share ``MarketGate`` so that both
admit exactly the same observations. Nothing here opens a network connection.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from .activation import StorageGuard
from .data import canonical_json, save_frozen_dataset
from .domain import Group, Result, RunConfig, RuntimeState, Snapshot
from .engine import Engine
from .ledger import Ledger
from .observation import _observation_jsonable
from .paper import PaperLoop
from .public_data import normalize
from .public_policy import PublicPolicy
from .public_rules import (
    RULE_RECORD,
    check_public_rules,
    confirmed_at,
    rule_record_digest,
)

# One 60-second collection cadence plus margin between receiving a market state
# and using it.
MAXIMUM_STATE_RECEIPT_AGE = timedelta(seconds=90)
# The documentation gives no update cadence for circuit_break_info. The 59
# recorded samples were 42-283 seconds old at receipt.
MAXIMUM_STATE_SOURCE_AGE = timedelta(seconds=300)
# Recorded depth was 0.9-2.6 seconds old at receipt.
MAXIMUM_DEPTH_AGE = timedelta(seconds=10)
GATE_BOUNDS = {
    "maximum_state_receipt_age_seconds": 90,
    "maximum_state_source_age_seconds": 300,
    "maximum_depth_age_seconds": 10,
}
_OPERATIONS = ("ticker", "depth", "circuit_break_info")
_MAXIMUM_MANIFEST_BYTES = 1_000_000
_MAXIMUM_ROWS_BYTES = 16 * 1024 * 1024
_MAXIMUM_RUNS = 60


def _time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _digest(value: dict) -> str:
    return _sha256(canonical_json(value).encode("utf-8"))


@dataclass(frozen=True)
class _MarketState:
    mode: str
    fee_type: object
    source_at: datetime
    received_at: datetime
    run_id: str
    raw_payload_digest: str


class MarketGate:
    """Admit a depth row only with a normal market state already received.

    Rows must arrive in receipt order. A state received after a depth row (for
    example later in the same run) is never applied to that depth row.
    """

    def __init__(self):
        self.state: _MarketState | None = None
        self.admitted_state: _MarketState | None = None
        self._received_at: datetime | None = None
        self._depth: tuple[datetime, int] | None = None
        self._broken: str | None = None

    def _integrity(self, reason: str) -> Result[Snapshot]:
        self._broken = reason
        return Result(None, "INTEGRITY_ERROR", reason)

    def accept(self, row: dict) -> Result[Snapshot]:
        """Return a snapshot (OK), ``OBSERVED``, a skip code or INTEGRITY_ERROR."""
        if self._broken is not None:
            return Result(None, "INTEGRITY_ERROR", self._broken)
        try:
            operation = row["operation"]
            if (operation not in _OPERATIONS or row["pair"] != "btc_jpy"
                    or row["provider"] != "bitbank"
                    or row["observation_source"] != "PUBLIC"):
                return self._integrity("row provenance is not approved public data")
            raw = row["raw_payload"].encode("utf-8")
            if _sha256(raw) != row["raw_payload_digest"]:
                return self._integrity("raw payload digest mismatch")
            received = _time(row["received_timestamp"])
            if received.utcoffset() != timedelta(0):
                return self._integrity("receipt time is not UTC")
            if self._received_at is not None and received < self._received_at:
                return self._integrity("receipt time regressed")
            self._received_at = received
            normalized = normalize(
                json.loads(raw), received, operation=operation, provider="bitbank"
            )
            if normalized.value is None or normalized.code not in {"OK", "NO_TRADE"}:
                return self._integrity("raw payload no longer passes validation")
            if _observation_jsonable(dict(normalized.value)) != row["normalized_payload"]:
                return self._integrity("stored values differ from the raw payload")
            value = normalized.value
            if operation == "ticker":
                return Result(None, "OBSERVED")
            if operation == "circuit_break_info":
                source_at = _time(value["source_timestamp"])
                if self.state is not None and source_at < self.state.source_at:
                    return self._integrity("market state source time regressed")
                self.state = _MarketState(
                    value["market_mode"], value["fee_type"], source_at, received,
                    row["run_id"], row["raw_payload_digest"],
                )
                return Result(None, "OBSERVED")
            return self._depth_row(value, received)
        except (KeyError, TypeError, ValueError, AttributeError):
            return self._integrity("row is malformed")

    def _depth_row(self, value: dict, received: datetime) -> Result[Snapshot]:
        snapshot = value["snapshot"]
        if snapshot is None:
            return Result(None, "NO_TRADE", "depth has no executable quote")
        current = (snapshot.event_at, int(value["sequence_id"]))
        if self._depth is not None:
            if current[1] == self._depth[1]:
                return Result(None, "DUPLICATE", "depth sequence already used")
            if current[1] < self._depth[1] or current[0] <= self._depth[0]:
                return self._integrity("depth sequence or source time regressed")
        self._depth = current
        state = self.state
        if state is None:
            return Result(None, "MARKET_STATE_MISSING", "no market state received yet")
        if (received - state.received_at > MAXIMUM_STATE_RECEIPT_AGE
                or state.received_at - state.source_at > MAXIMUM_STATE_SOURCE_AGE):
            return Result(None, "MARKET_STATE_STALE", "market state is too old")
        if state.mode != "NONE" or state.fee_type != "NORMAL":
            return Result(
                None, "MARKET_STATE_ABNORMAL",
                f"mode={state.mode} fee_type={state.fee_type}",
            )
        if received - snapshot.event_at > MAXIMUM_DEPTH_AGE:
            return Result(None, "DEPTH_STALE", "depth is too old at receipt")
        self.admitted_state = state
        return Result(snapshot)


@dataclass(frozen=True)
class RecordedRun:
    run_id: str
    rows: tuple[dict, ...]


@dataclass(frozen=True)
class RecordedSession:
    manifest: dict
    runs: tuple[RecordedRun, ...]
    rejected: tuple[dict, ...]


def _read_bounded(path: Path, limit: int) -> bytes:
    if path.is_symlink() or not path.is_file():
        raise ValueError(f"{path.name} is not a regular file")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"{path.name} exceeds its size limit")
    return data


def _signed_json(data: bytes) -> dict:
    manifest = json.loads(data)
    unsigned = dict(manifest)
    digest = unsigned.pop("manifest_digest")
    canonical = json.dumps(
        unsigned, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    if _sha256(canonical) != digest:
        raise ValueError("manifest digest mismatch")
    return manifest


def load_run(run_dir: Path, run_id: str, policy_digest: str) -> Result[RecordedRun]:
    """Verify one COMPLETE public run without modifying it."""
    try:
        manifest = _signed_json(
            _read_bounded(run_dir / "manifest.json", _MAXIMUM_MANIFEST_BYTES)
        )
        if (manifest["run_id"] != run_id or manifest["source"] != "PUBLIC"
                or manifest["status"] != "COMPLETE"
                or manifest["policy_digest"] != policy_digest):
            raise ValueError("run is not a COMPLETE public run of this policy")
        data = _read_bounded(run_dir / "observations.jsonl", _MAXIMUM_ROWS_BYTES)
        metadata = manifest["files"]["observations.jsonl"]
        if metadata["sha256"] != _sha256(data) or metadata["bytes"] != len(data):
            raise ValueError("observation file digest mismatch")
        rows = tuple(json.loads(line) for line in data.decode("utf-8").splitlines())
        counts = ("attempts", "broker_requests", "transport_attempts", "saved_count")
        if (any(manifest[name] != len(_OPERATIONS) for name in counts)
                or manifest["failed_count"] != 0
                or tuple(row["operation"] for row in rows) != _OPERATIONS
                or any(row["run_id"] != run_id for row in rows)):
            raise ValueError("observation rows differ from the run manifest")
        return Result(RecordedRun(run_id, rows))
    except (OSError, UnicodeError, ValueError, KeyError, TypeError) as exc:
        return Result(None, "INTEGRITY_ERROR", str(exc))


def load_session(session_dir: Path) -> Result[RecordedSession]:
    """Verify a collection session; unverifiable runs are excluded, not repaired."""
    try:
        root = Path(session_dir).resolve(strict=True)
        manifest = _signed_json(
            _read_bounded(root / "session-manifest.json", _MAXIMUM_MANIFEST_BYTES)
        )
        entries = manifest["runs"]
        if (manifest["source"] != "PUBLIC" or manifest["provider"] != "bitbank"
                or manifest["pair"] != "btc_jpy"
                or manifest["policy_identity"] != PublicPolicy().digest
                or not isinstance(entries, list) or len(entries) > _MAXIMUM_RUNS):
            raise ValueError("session is not an approved public BTC/JPY collection")
        run_ids = [entry["run_id"] for entry in entries]
        if len(set(run_ids)) != len(run_ids):
            raise ValueError("session lists a run twice")
    except (OSError, UnicodeError, ValueError, KeyError, TypeError) as exc:
        return Result(None, "INTEGRITY_ERROR", str(exc))

    runs: list[RecordedRun] = []
    rejected: list[dict] = []
    for entry in entries:
        run_id = entry["run_id"]
        try:
            path = (root / entry["manifest_path"]).resolve(strict=True)
            if path != root / "runs" / run_id / "manifest.json":
                raise ValueError("run manifest path is outside the session")
            if _sha256(_read_bounded(path, _MAXIMUM_MANIFEST_BYTES)) != entry["manifest_sha256"]:
                raise ValueError("run manifest differs from the session record")
            loaded = load_run(path.parent, run_id, manifest["policy_identity"])
            if not loaded.ok:
                raise ValueError(loaded.reason)
            identity = json.loads(path.read_bytes())["runtime_identity"]
            if entry.get("runtime_identity") not in {None, identity}:
                raise ValueError("runtime identity differs from the session record")
            runs.append(loaded.value)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            rejected.append({"run_id": str(run_id), "reason": str(exc)})
    return Result(RecordedSession(manifest, tuple(runs), tuple(rejected)))


def import_recorded(
    session_dir: Path, config: RunConfig
) -> Result[tuple[tuple[Snapshot, ...], dict]]:
    """Gate a recorded session into one contiguous, causal event series."""
    loaded = load_session(session_dir)
    if not loaded.ok or loaded.value is None:
        return Result(None, loaded.code, loaded.reason)
    session = loaded.value
    gate = MarketGate()
    events: list[Snapshot] = []
    accepted: list[dict] = []
    excluded: list[dict] = []
    maximum_gap = timedelta(seconds=config.policy.max_age_seconds)
    gap_reached = False
    for run in session.runs:
        for row in run.rows:
            result = gate.accept(row)
            if result.code == "INTEGRITY_ERROR":
                return Result(None, result.code, f"{run.run_id}: {result.reason}")
            if row["operation"] != "depth":
                continue
            code = result.code
            if result.ok and (gap_reached or (
                    events and result.value.event_at - events[-1].event_at > maximum_gap)):
                # The engine halts on such a gap, so nothing after it is used.
                gap_reached, code = True, "AFTER_DATA_GAP"
            if code != "OK":
                excluded.append({"run_id": run.run_id, "code": code})
                continue
            event, state = result.value, gate.admitted_state
            events.append(event)
            accepted.append({
                "event_id": event.id,
                "run_id": run.run_id,
                "raw_payload_digest": row["raw_payload_digest"],
                "source_timestamp": row["source_timestamp"],
                "available_at": row["availability_timestamp"],
                "durable_ingestion_at": row["ingestion_timestamp"],
                "market_state": {
                    "run_id": state.run_id,
                    "raw_payload_digest": state.raw_payload_digest,
                    "mode": state.mode,
                    "fee_type": state.fee_type,
                    "source_timestamp": state.source_at.isoformat(),
                    "received_at": state.received_at.isoformat(),
                },
            })
    if not events:
        return Result(None, "NO_TRADE", "no observation passed the market gate")
    manifest = session.manifest
    lineage = {
        "schema_version": 1,
        "session_id": manifest["session_id"],
        "session_manifest_digest": manifest["manifest_digest"],
        "session_status": manifest["status"],
        "session_termination_reason": manifest["termination_reason"],
        "session_gaps": {
            key: manifest.get(key)
            for key in ("failed_runs", "missing_runs", "missed_intervals")
        },
        "rule_id": config.rules.source_id,
        "rule_record_digest": rule_record_digest(),
        "rules_applicability": (
            "CONDITIONAL_SIMULATION"
            if events[0].available_at < confirmed_at()
            else "CONFIRMED_BEFORE_OBSERVATION"
        ),
        "assumed_rule_fields": RULE_RECORD["assumed_fields"],
        "unresolved_rule_fields": RULE_RECORD["unresolved_fields"],
        "gate_bounds": GATE_BOUNDS,
        "accepted_run_count": len(session.runs),
        "rejected_runs": list(session.rejected),
        "accepted": accepted,
        "excluded": excluded,
    }
    return Result((tuple(events), lineage))


def export_recorded(
    session_dir: Path, config: RunConfig, dataset_path: Path, lineage_path: Path
) -> Result[dict]:
    """Write a new Frozen Dataset and its lineage outside the source evidence."""
    try:
        source = Path(session_dir).resolve()
        targets = (Path(dataset_path).resolve(), Path(lineage_path).resolve())
        if (targets[0] == targets[1]
                or any(path.exists() or path.is_relative_to(source) for path in targets)
                or any(not path.is_relative_to(Path.cwd().resolve()) for path in targets)):
            return Result(
                None, "INVALID_INPUT",
                "outputs must be new files inside the working directory and outside the source",
            )
        imported = import_recorded(source, config)
        if not imported.ok or imported.value is None:
            return Result(None, imported.code, imported.reason)
        events, lineage = imported.value
        lineage_digest = _digest(lineage)
        saved = save_frozen_dataset(
            targets[0],
            dataset_id=f"recorded-public:{lineage['session_id']}",
            rules=config.rules,
            events=events,
            source_identity=(
                f"session:{lineage['session_id']}:"
                f"{lineage['session_manifest_digest']};lineage:{lineage_digest}"
            ),
            clock_contract={
                "expected_interval_seconds": None,
                "max_gap_seconds": config.policy.max_age_seconds,
            },
        )
        if not saved.ok:
            return Result(None, saved.code, saved.reason)
        targets[1].parent.mkdir(parents=True, exist_ok=True)
        with targets[1].open("x", encoding="utf-8") as output:
            output.write(canonical_json(lineage) + "\n")
        return Result({
            "dataset_digest": saved.value,
            "lineage_digest": lineage_digest,
            "lineage": lineage,
        })
    except (OSError, ValueError) as exc:
        return Result(None, "INVALID_INPUT", str(exc))


def _stopped(state: RuntimeState) -> Result[None]:
    if state is RuntimeState.PAPER_ACTIVE:
        return Result(None)
    if state is RuntimeState.PAPER_PAUSED:
        return Result(None, "PAPER_PAUSED", "run is durably paused")
    return Result(None, "HALTED", "run is durably halted")


def _stored_state(database: Path, run_id: str) -> RuntimeState | None:
    """Read the durable run state without creating or changing any file."""
    # Without a WAL file everything is in the main file, and immutable mode
    # also keeps SQLite from creating sidecar files.
    wal = database.with_name(database.name + "-wal")
    option = "mode=ro" if wal.exists() else "mode=ro&immutable=1"
    connection = sqlite3.connect(f"{database.resolve().as_uri()}?{option}", uri=True)
    try:
        if connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='run'"
        ).fetchone() is None:
            return None
        row = connection.execute(
            "SELECT runtime_state FROM run WHERE run_id=?", (run_id,)
        ).fetchone()
        return None if row is None else RuntimeState(row[0])
    finally:
        connection.close()


def check_paper_start(
    config: RunConfig, database: Path, *, now: datetime
) -> Result[None]:
    """Refuse an obviously impossible start before asking for approval.

    Writes nothing. ``open_paper_ledger`` is the authoritative check.
    """
    rules = check_public_rules(config.rules, now=now)
    if not rules.ok:
        return rules
    database = Path(database)
    try:
        if database.parent.is_dir():
            StorageGuard().check_ledger(database)
        if not database.exists():
            return Result(None)
        state = _stored_state(database, config.run_id)
    except (OSError, ValueError, sqlite3.Error) as exc:
        return Result(None, "UNAVAILABLE", str(exc))
    return Result(None) if state is None else _stopped(state)


def open_paper_ledger(
    config: RunConfig, database: Path, *, now: datetime
) -> Result[Ledger]:
    """After approval and before any request, recheck and take the writer.

    The caller owns the returned ledger. A failed reconciliation records the
    usual durable halt.
    """
    rules = check_public_rules(config.rules, now=now)
    if not rules.ok:
        return Result(None, rules.code, rules.reason)
    ledger = None
    usable = False
    try:
        database = Path(database)
        if database.parent.is_dir():
            StorageGuard().check_ledger(database)
        ledger = Ledger(database)
        result = ledger.initialize(config, tuple(Group))
        if result.ok:
            result = _stopped(ledger.state(config.run_id))
        for check in (ledger.reconcile, ledger.verify_event_completion):
            if result.ok:
                result = check(config.run_id)
        if not result.ok:
            return Result(None, result.code, result.reason)
        usable = True
        return Result(ledger)
    except (OSError, ValueError, sqlite3.Error) as exc:
        return Result(None, "UNAVAILABLE", str(exc))
    finally:
        if ledger is not None and not usable:
            ledger.close()


class _GatedAdapter:
    """Hands PaperLoop the gate result for one already-collected depth row."""

    enabled = True
    offline_fixture = False

    def __init__(self):
        self.pending: Result[Snapshot] | None = None

    def read(self, request) -> Result[dict]:
        pending, self.pending = self.pending, None
        if pending is None or not pending.ok:
            reason = None if pending is None else pending.reason
            return Result(None, "NO_TRADE", reason or "no admissible observation")
        return Result({"snapshot": pending.value})


class PublicPaperConsumer:
    """Feed verified runs of a live collection session into the paper loop."""

    def __init__(
        self, engine: Engine, *, max_polls: int, storage_guard: StorageGuard | None = None
    ):
        self.engine = engine
        self.gate = MarketGate()
        self.adapter = _GatedAdapter()
        self.loop = PaperLoop(
            engine, self.adapter, max_polls=max_polls, storage_guard=storage_guard
        )
        self.summary: dict = {"accepted": 0, "excluded": {}, "stop_reason": None}

    def _stop(self, reason: str) -> str:
        self.summary["stop_reason"] = reason
        return reason

    def _halt(self, reason: str) -> str:
        halted = self.engine.halt_data(reason)
        if not halted.ok and halted.code != "HALTED":
            return self._stop(f"PAPER_HALT_PERSIST_FAILED: {halted.reason or halted.code}")
        return self._stop(f"PAPER_HALTED_DATA: {reason}")

    def consume(self, rows: tuple[dict, ...]) -> str | None:
        """Process one run; return a stop reason or None to continue."""
        for row in rows:
            result = self.gate.accept(row)
            if result.code == "INTEGRITY_ERROR":
                return self._halt(result.reason)
            if row["operation"] != "depth":
                continue
            self.adapter.pending = result
            outcome = self.loop.poll_once()
            if result.ok and outcome.ok:
                self.summary["accepted"] += 1
            elif not result.ok:
                excluded = self.summary["excluded"]
                excluded[result.code] = excluded.get(result.code, 0) + 1
            if not outcome.ok and outcome.code != "NO_TRADE":
                return self._stop(f"PAPER_{outcome.code}: {outcome.reason}")
        return None

    def after_run(self, run_dir: Path) -> str | None:
        """CollectionSession hook, called only after the run was verified COMPLETE."""
        loaded = load_run(run_dir, run_dir.name, PublicPolicy().digest)
        if not loaded.ok or loaded.value is None:
            return self._halt(f"run verification failed: {loaded.reason}")
        return self.consume(loaded.value.rows)


def decode_lineage(data: bytes) -> dict:
    """Parse a lineage file written by ``export_recorded``."""
    value = json.loads(data)
    if not isinstance(value, dict) or value.get("schema_version") != 1:
        raise ValueError("unsupported lineage")
    return value
