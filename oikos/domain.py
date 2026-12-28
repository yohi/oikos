from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Generic, TypeVar


class Mode(str, Enum):
    BACKTEST = "BACKTEST"
    REPLAY = "REPLAY"
    PAPER = "PAPER"


class Group(str, Enum):
    CASH = "CASH"
    HOLD = "HOLD"
    FIXED = "FIXED"
    AI_SELECT = "AI_SELECT"


class Side(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderStatus(str, Enum):
    INTENT_RECORDED = "INTENT_RECORDED"
    OPEN = "OPEN"
    REJECTED = "REJECTED"
    UNKNOWN = "UNKNOWN"
    PARTIAL = "PARTIAL"
    FILLED = "FILLED"
    CANCELED = "CANCELED"


class RuntimeState(str, Enum):
    PAPER_ACTIVE = "PAPER_ACTIVE"
    PAPER_PAUSED = "PAPER_PAUSED"
    HALTED_DATA = "HALTED_DATA"
    HALTED_RECONCILIATION = "HALTED_RECONCILIATION"


T = TypeVar("T")


@dataclass(frozen=True)
class Result(Generic[T]):
    value: T | None
    code: str = "OK"
    reason: str | None = None

    @property
    def ok(self) -> bool:
        return self.code == "OK"


@dataclass(frozen=True)
class Snapshot:
    id: str
    pair: str
    event_at: datetime
    available_at: datetime
    ingested_at: datetime
    bid: Decimal | None
    ask: Decimal | None
    bid_qty: Decimal | None
    ask_qty: Decimal | None
    close: Decimal | None
    closed: bool
    provenance: tuple[tuple[str, str | None], ...] = ()


@dataclass(frozen=True)
class InstrumentRules:
    pair: str
    source_id: str
    effective_at: datetime
    min_qty: Decimal
    qty_step: Decimal
    price_step: Decimal
    min_notional: Decimal
    max_qty: Decimal
    maker_rate: Decimal
    taker_rate: Decimal
    enabled: bool
    order_types: tuple[str, ...]


@dataclass(frozen=True)
class Policy:
    id: str
    max_age_seconds: int
    max_order_jpy: Decimal
    max_exposure_jpy: Decimal
    max_slippage_bps: Decimal
    candle_spread_bps: Decimal
    candle_liquidity_qty: Decimal
    cancel_on_pause: bool


@dataclass(frozen=True)
class RunConfig:
    run_id: str
    mode: Mode
    dataset_id: str
    rules: InstrumentRules
    policy: Policy
    catalog_version: str
    simulator_version: str


@dataclass(frozen=True)
class OrderIntent:
    id: str
    run_id: str
    group: Group
    snapshot_id: str
    side: Side
    qty: Decimal
    limit_price: Decimal | None
    created_at: datetime
    status: OrderStatus = OrderStatus.INTENT_RECORDED


@dataclass(frozen=True)
class Fill:
    id: str
    intent_id: str
    snapshot_id: str
    qty: Decimal
    price: Decimal
    fee_jpy: Decimal
    filled_at: datetime


@dataclass(frozen=True)
class Portfolio:
    cash: Decimal
    inventory: Decimal
    reserved_cash: Decimal
    reserved_qty: Decimal


@dataclass(frozen=True)
class Decision:
    group: Group
    snapshot_id: str
    action: str
    reason: str
    target_fraction: Decimal | None
