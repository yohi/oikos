from __future__ import annotations

import hashlib
import json
import os
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from . import CATALOG_VERSION, SIMULATOR_VERSION
from .domain import InstrumentRules, Mode, Policy, Result, RunConfig, Snapshot


class InputError(ValueError):
    pass


@dataclass(frozen=True)
class FrozenDataset:
    dataset_id: str
    rules: InstrumentRules
    events: tuple[Snapshot, ...]
    provenance: tuple[tuple[str, str], ...] | None = None
    clock_contract: tuple[tuple[str, int | None], ...] | None = None


def _pairs_no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise InputError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _read(path: Path) -> Any:
    try:
        resolved = Path(path).resolve()
        if not resolved.is_relative_to(Path.cwd().resolve()):
            raise InputError("input path must stay within the current working directory")
        with resolved.open("rb") as source:
            contents = source.read(4_000_001)
        if len(contents) > 4_000_000:
            raise InputError("input exceeds 4 MiB")
        text = contents.decode("utf-8")
        return json.loads(text, object_pairs_hook=_pairs_no_duplicates, parse_constant=_reject_constant)
    except (OSError, UnicodeError, json.JSONDecodeError, InputError) as exc:
        raise InputError(str(exc)) from exc


def _reject_constant(value: str) -> None:
    raise InputError(f"invalid JSON number: {value}")


def _keys(obj: Any, required: set[str], optional: set[str] = frozenset()) -> dict[str, Any]:
    if not isinstance(obj, dict) or set(obj) - required - optional or required - set(obj):
        raise InputError("object has missing or unknown fields")
    return obj


def _decimal(value: Any, name: str, *, positive: bool = False, nonnegative: bool = False) -> Decimal:
    if not isinstance(value, str):
        raise InputError(f"{name} must be an exact decimal string")
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise InputError(f"{name} is not a decimal") from exc
    if not result.is_finite() or (positive and result <= 0) or (nonnegative and result < 0):
        raise InputError(f"{name} is outside its allowed range")
    return result


def _timestamp(value: Any, name: str) -> datetime:
    if not isinstance(value, str):
        raise InputError(f"{name} must be an ISO-8601 timestamp")
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        result = datetime.fromisoformat(text)
    except ValueError as exc:
        raise InputError(f"{name} is invalid") from exc
    if result.tzinfo is None or result.utcoffset() is None:
        raise InputError(f"{name} must include a UTC offset")
    if result.utcoffset().total_seconds() != 0:
        raise InputError(f"{name} must be UTC")
    return result.astimezone(timezone.utc)


def _snapshot(raw: Any, pair: str) -> Snapshot:
    fields = {"id", "event_at", "available_at", "ingested_at", "bid", "ask",
              "bid_qty", "ask_qty", "close", "closed"}
    raw = _keys(raw, fields, {"provenance"})
    if not isinstance(raw["id"], str) or not raw["id"]:
        raise InputError("snapshot id must be a non-empty string")
    if not isinstance(raw["closed"], bool):
        raise InputError("closed must be boolean")
    event_at = _timestamp(raw["event_at"], "event_at")
    available_at = _timestamp(raw["available_at"], "available_at")
    ingested_at = _timestamp(raw["ingested_at"], "ingested_at")
    if available_at < event_at or ingested_at < available_at:
        raise InputError("snapshot timestamps violate event/availability/ingestion order")
    values = _snapshot_values(raw)
    _validate_snapshot_quote(values, raw["closed"])
    provenance = raw.get("provenance", {})
    if isinstance(provenance, list):
        try:
            provenance = dict(provenance)
        except (TypeError, ValueError) as exc:
            raise InputError("snapshot provenance must be key/value pairs") from exc
    if not isinstance(provenance, dict) or any(
        not isinstance(key, str) or (value is not None and not isinstance(value, str))
        for key, value in provenance.items()
    ):
        raise InputError("snapshot provenance must be a string mapping")
    return Snapshot(id=raw["id"], pair=pair, event_at=event_at, available_at=available_at,
                    ingested_at=ingested_at, closed=raw["closed"],
                    provenance=tuple(sorted(provenance.items())), **values)


def _snapshot_values(raw: dict[str, Any]) -> dict[str, Decimal | None]:
    values: dict[str, Decimal | None] = {}
    for name in ("bid", "ask", "bid_qty", "ask_qty", "close"):
        value = raw[name]
        values[name] = None if value is None else _decimal(
            value, name, positive=name in {"bid", "ask", "close"}, nonnegative=name.endswith("_qty")
        )
    return values


def _validate_snapshot_quote(values: dict[str, Decimal | None], closed: bool) -> None:
    if (values["bid"] is None) != (values["ask"] is None):
        raise InputError("bid and ask must both be present or absent")
    if values["bid"] is not None and values["ask"] < values["bid"]:
        raise InputError("ask cannot be below bid")
    if values["bid"] is not None and (values["bid_qty"] is None or values["ask_qty"] is None):
        raise InputError("quote sizes are required when bid/ask are present")
    if values["bid"] is None and (values["close"] is None or not closed):
        raise InputError("candle approximation requires a closed candle close")


def _rules(raw: Any, pair: str) -> InstrumentRules:
    raw = _keys(raw, {"source_id", "effective_at", "min_qty", "qty_step", "price_step",
                      "min_notional", "max_qty", "maker_rate", "taker_rate", "enabled", "order_types"})
    if not isinstance(raw["source_id"], str) or not raw["source_id"]:
        raise InputError("rules source_id is required")
    if not isinstance(raw["enabled"], bool) or not isinstance(raw["order_types"], list):
        raise InputError("invalid instrument rule flags")
    if any(not isinstance(item, str) or item not in {"market", "limit"} for item in raw["order_types"]):
        raise InputError("unsupported order type")
    values = {name: _decimal(raw[name], name, positive=name in {
        "min_qty", "qty_step", "price_step", "min_notional", "max_qty"
    }, nonnegative=name == "maker_rate") for name in (
        "min_qty", "qty_step", "price_step", "min_notional", "max_qty", "maker_rate", "taker_rate"
    )}
    if values["max_qty"] < values["min_qty"]:
        raise InputError("max_qty is below min_qty")
    return InstrumentRules(pair, raw["source_id"], _timestamp(raw["effective_at"], "effective_at"),
                           **values, enabled=raw["enabled"], order_types=tuple(raw["order_types"]))


def _ordered_unique_events(events: tuple[Snapshot, ...]) -> tuple[Snapshot, ...]:
    seen: dict[str, Snapshot] = {}
    unique: list[Snapshot] = []
    prior_event: datetime | None = None
    prior_available: datetime | None = None
    for event in events:
        if event.id in seen:
            if seen[event.id] != event:
                raise InputError(f"conflicting duplicate snapshot id: {event.id}")
            continue
        if prior_event is not None and (event.event_at <= prior_event or event.available_at <= prior_available):
            raise InputError("observations are not strictly chronological")
        seen[event.id] = event
        unique.append(event)
        prior_event, prior_available = event.event_at, event.available_at
    return tuple(unique)


def _schema_version_valid(value: Any) -> bool:
    return not isinstance(value, bool) and isinstance(value, int) and value == 1


def _clock_contract(raw: Any) -> tuple[tuple[str, int | None], ...] | None:
    if raw is None:
        return None
    raw = _keys(raw, {"expected_interval_seconds", "max_gap_seconds"})
    for key, value in raw.items():
        if value is not None and (
            isinstance(value, bool) or not isinstance(value, int) or value <= 0
        ):
            raise InputError(f"clock contract {key} must be a positive integer or null")
    if all(value is None for value in raw.values()):
        raise InputError("clock contract must constrain interval or maximum gap")
    expected_interval = raw["expected_interval_seconds"]
    max_gap = raw["max_gap_seconds"]
    if (
        expected_interval is not None
        and max_gap is not None
        and expected_interval > max_gap
    ):
        raise InputError("expected interval cannot exceed maximum gap")
    return tuple(sorted(raw.items()))


def _validate_clock_events(
    events: tuple[Snapshot, ...],
    clock_contract: tuple[tuple[str, int | None], ...] | None,
) -> None:
    expected_interval = (
        60 if clock_contract is None
        else dict(clock_contract)["expected_interval_seconds"]
    )
    max_gap = None if clock_contract is None else dict(clock_contract)["max_gap_seconds"]
    for previous, event in zip(events, events[1:]):
        elapsed = (event.event_at - previous.event_at).total_seconds()
        if expected_interval is not None and elapsed != expected_interval:
            raise InputError("gap or observation interval differs from clock contract")
        if max_gap is not None and elapsed > max_gap:
            raise InputError("observation gap exceeds clock contract")


def load_frozen_dataset(path: Path) -> Result[FrozenDataset]:
    try:
        raw = _keys(_read(path), {"schema_version", "dataset_id", "pair", "rules", "observations"},
                    {"provenance", "dataset_digest", "clock_contract"})
        if (not _schema_version_valid(raw["schema_version"])
                or not isinstance(raw["dataset_id"], str)
                or not raw["dataset_id"]):
            raise InputError("unsupported schema or missing dataset identity")
        pair = raw["pair"]
        if not isinstance(pair, str) or not pair or not isinstance(raw["observations"], list) or not raw["observations"]:
            raise InputError("pair and non-empty observations are required")
        rules = _rules(raw["rules"], pair)
        events = tuple(_snapshot(item, pair) for item in raw["observations"])
        if any(rules.effective_at > event.available_at for event in events):
            raise InputError("instrument rules are not effective by observation availability")
        provenance = raw.get("provenance")
        if provenance is not None and (not isinstance(provenance, dict) or any(
            not isinstance(key, str) or not isinstance(value, str)
            for key, value in provenance.items()
        )):
            raise InputError("dataset provenance must be a string mapping")
        clock_contract = _clock_contract(raw.get("clock_contract"))
        ordered = _ordered_unique_events(events)
        if clock_contract is not None:
            _validate_clock_events(ordered, clock_contract)
        saved_digest = raw.get("dataset_digest")
        digest = dataset_digest(
            ordered, rules, provenance,
            clock_contract=None if clock_contract is None else dict(clock_contract),
        )
        if saved_digest is not None and saved_digest != digest:
            raise InputError("frozen dataset digest does not match its content")
        dataset = FrozenDataset(
            raw["dataset_id"],
            rules,
            ordered,
            None if provenance is None else tuple(sorted(provenance.items())),
            clock_contract,
        )
        if not rules.enabled:
            return Result(dataset, "NO_TRADE", "instrument rules disabled")
        if any(event.available_at > event.ingested_at for event in events):
            raise InputError("observation is unavailable at ingestion")
        if any(not event.closed for event in events):
            raise InputError("unclosed candle")
        return Result(dataset)
    except (InputError, TypeError, KeyError, ValueError) as exc:
        return Result(None, "INVALID_INPUT", str(exc))


def load_frozen(path: Path) -> Result[tuple[Snapshot, ...]]:
    loaded = load_frozen_dataset(path)
    if loaded.value is None:
        return Result(None, loaded.code, loaded.reason)
    return Result(loaded.value.events, loaded.code, loaded.reason)


def frozen_dataset_id(path: Path) -> Result[str]:
    try:
        raw = _keys(
            _read(path),
            {"schema_version", "dataset_id", "pair", "rules", "observations"},
            {"provenance", "dataset_digest", "clock_contract"},
        )
        if (not _schema_version_valid(raw["schema_version"])
                or not isinstance(raw["dataset_id"], str)
                or not raw["dataset_id"]):
            raise InputError("unsupported schema or missing dataset identity")
        return Result(raw["dataset_id"])
    except (InputError, TypeError, KeyError, ValueError) as exc:
        return Result(None, "INVALID_INPUT", str(exc))


def load_config(path: Path, mode: Mode, run_id: str, dataset_id: str) -> Result[RunConfig]:
    try:
        raw = _keys(_read(path), {"schema_version", "policy_id", "pair", "max_age_seconds",
                                  "max_order_jpy", "max_exposure_jpy", "max_slippage_bps",
                                  "candle_spread_bps", "candle_liquidity_qty", "cancel_on_pause", "rules"})
        if (not _schema_version_valid(raw["schema_version"])
                or not isinstance(raw["policy_id"], str)
                or not raw["policy_id"]):
            raise InputError("invalid policy identity")
        age = raw["max_age_seconds"]
        if isinstance(age, bool) or not isinstance(age, int) or age < 0:
            raise InputError("max_age_seconds must be a nonnegative integer")
        if not isinstance(raw["cancel_on_pause"], bool):
            raise InputError("cancel_on_pause must be boolean")
        pair = raw["pair"]
        if not isinstance(pair, str) or not pair:
            raise InputError("pair is required")
        policy = Policy(raw["policy_id"], age, _decimal(raw["max_order_jpy"], "max_order_jpy", positive=True),
                        _decimal(raw["max_exposure_jpy"], "max_exposure_jpy", positive=True),
                        _decimal(raw["max_slippage_bps"], "max_slippage_bps", nonnegative=True),
                        _decimal(raw["candle_spread_bps"], "candle_spread_bps", nonnegative=True),
                        _decimal(raw["candle_liquidity_qty"], "candle_liquidity_qty", nonnegative=True),
                        raw["cancel_on_pause"])
        rules = _rules(raw["rules"], pair)
        return Result(RunConfig(run_id, mode, dataset_id, rules, policy, CATALOG_VERSION, SIMULATOR_VERSION))
    except (TypeError, KeyError, ValueError) as exc:
        return Result(None, "INVALID_INPUT", str(exc))


def _canonical(value: Any) -> Any:
    if hasattr(value, "__dataclass_fields__"):
        value = asdict(value)
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if isinstance(value, dict):
        return {key: _canonical(item) for key, item in sorted(value.items())}
    if isinstance(value, (list, tuple)):
        return [_canonical(item) for item in value]
    return value


def canonical_json(value: Any) -> str:
    return json.dumps(_canonical(value), sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def dataset_digest(
    events: tuple[Snapshot, ...],
    rules: InstrumentRules | None = None,
    provenance: dict[str, str] | None = None,
    *,
    clock_contract: dict[str, int | None] | None = None,
) -> str:
    observations: Any = tuple(
        {
            "id": event.id,
            "pair": event.pair,
            "event_at": event.event_at,
            "available_at": event.available_at,
            "ingested_at": event.ingested_at,
            "bid": event.bid,
            "ask": event.ask,
            "bid_qty": event.bid_qty,
            "ask_qty": event.ask_qty,
            "close": event.close,
            "closed": event.closed,
        }
        | ({"provenance": dict(event.provenance)} if event.provenance else {})
        for event in events
    )
    payload: Any = observations
    if rules is not None:
        payload = {"rules": rules, "observations": observations}
    if provenance is not None:
        if rules is None:
            payload = {"observations": observations}
        payload["provenance"] = provenance
    if clock_contract is not None:
        if not isinstance(payload, dict):
            payload = {"observations": observations}
        payload["clock_contract"] = clock_contract
    return hashlib.sha256(canonical_json(payload).encode("utf-8")).hexdigest()


def save_frozen_dataset(
    path: Path,
    *,
    dataset_id: str,
    rules: InstrumentRules,
    events: tuple[Snapshot, ...],
    source_identity: str,
    clock_contract: dict[str, int | None] | None = None,
) -> Result[str]:
    try:
        if not dataset_id or not source_identity or not events:
            raise InputError("dataset identity, source identity and observations are required")
        if any(event.pair != rules.pair for event in events):
            raise InputError("dataset observation pair differs from instrument rules")
        ordered = _ordered_unique_events(events)
        if ordered != events:
            raise InputError("dataset observations must be unique and ordered")
        normalized_clock_contract = _clock_contract(clock_contract)
        _validate_clock_events(ordered, normalized_clock_contract)
        if any(rules.effective_at > event.available_at for event in events):
            raise InputError("dataset rules are not effective for every observation")
        intervals = tuple(
            (events[index].event_at - events[index - 1].event_at).total_seconds()
            for index in range(1, len(events))
        )
        providers = tuple(dict(event.provenance).get("provider") for event in events)
        provider = (
            providers[0]
            if providers and providers[0] in {"mock", "bitbank"}
            and all(value == providers[0] for value in providers)
            else "unknown"
        )
        observation_kind = {
            "mock": "synthetic",
            "bitbank": "actual",
            "unknown": "unknown",
        }[provider]
        target = Path(path).resolve()
        if not target.is_relative_to(Path.cwd().resolve()):
            raise InputError("dataset output path must stay within the current working directory")
        provenance = {
            "source_identity": source_identity,
            "provider": provider,
            "observation_kind": observation_kind,
            "coverage_start": events[0].event_at.isoformat(),
            "coverage_end": events[-1].event_at.isoformat(),
            "gap_information": (
                (
                    "observed-contiguous:60s"
                    if all(interval == 60 for interval in intervals)
                    else f"observed-variable:max-gap:{max(intervals)}s"
                )
                if intervals else "unverified-single-observation"
            ),
            "rules_identity": rules.source_id,
        }
        payload = {
            "schema_version": 1,
            "dataset_id": dataset_id,
            "pair": rules.pair,
            "rules": {
                "source_id": rules.source_id,
                "effective_at": rules.effective_at,
                "min_qty": rules.min_qty,
                "qty_step": rules.qty_step,
                "price_step": rules.price_step,
                "min_notional": rules.min_notional,
                "max_qty": rules.max_qty,
                "maker_rate": rules.maker_rate,
                "taker_rate": rules.taker_rate,
                "enabled": rules.enabled,
                "order_types": rules.order_types,
            },
            "observations": tuple({
                "id": event.id,
                "event_at": event.event_at,
                "available_at": event.available_at,
                "ingested_at": event.ingested_at,
                "bid": event.bid,
                "ask": event.ask,
                "bid_qty": event.bid_qty,
                "ask_qty": event.ask_qty,
                "close": event.close,
                "closed": event.closed,
                "provenance": dict(event.provenance),
            } for event in events),
            "provenance": provenance,
        }
        if normalized_clock_contract is not None:
            payload["clock_contract"] = dict(normalized_clock_contract)
        digest = dataset_digest(
            events,
            rules,
            provenance,
            clock_contract=(
                None
                if normalized_clock_contract is None
                else dict(normalized_clock_contract)
            ),
        )
        payload["dataset_digest"] = digest
        serialized = canonical_json(payload) + "\n"
        if len(serialized.encode("utf-8")) > 4_000_000:
            raise InputError("serialized dataset exceeds 4 MiB")
        target.parent.mkdir(parents=True, exist_ok=True)
        created_identity: tuple[int, int] | None = None
        created = False
        try:
            with target.open("x", encoding="utf-8") as output:
                created = True
                file_stat = os.fstat(output.fileno())
                created_identity = file_stat.st_dev, file_stat.st_ino
                output.write(serialized)
        except (OSError, ValueError):
            if created and created_identity is not None:
                try:
                    current = target.stat()
                except FileNotFoundError:
                    pass
                else:
                    if (current.st_dev, current.st_ino) == created_identity:
                        target.unlink()
            raise
        return Result(digest)
    except (InputError, OSError, TypeError, ValueError) as exc:
        return Result(None, "INVALID_INPUT", str(exc))
