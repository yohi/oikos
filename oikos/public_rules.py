"""The one reviewed bitbank BTC/JPY spot rule record used by public-data runs.

Values come from public bitbank documentation, never from a market API call.
Changing any value changes ``source_id``, so an existing ledger run cannot
silently continue under different rules.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from .domain import InstrumentRules, Result

RULE_RECORD: dict[str, object] = {
    "rule_id": "bitbank-btc_jpy-spot",
    "pair": "btc_jpy",
    "market": "spot exchange (order book)",
    "confirmed_at": "2027-01-01T18:30:00Z",
    # Announced as "around 12:00 JST on 2026-02-02".
    "fee_effective_from": "2026-02-02T03:00:00Z",
    "effective_until": None,
    "sources": [
        "https://bitbank.cc/guide/pair (no as-of date published)",
        "https://bitbank.cc/guide/fee (as of 2026-10-16)",
        "https://bitbank.cc/blog/articles/726061459 (published 2026-01-09)",
        "https://bitbank.cc/doc/prior-confirmation (section 8, fee formula)",
        "https://bitbank.cc/guide/circuit-breaker-mode",
        "bitbank-api-docs@a57bd5e7e0460b73baefa22082b892bfb33b4afd public-api.md",
    ],
    "maker_rate": "0",
    "taker_rate": "0.001",
    "min_qty": "0.0001",
    "qty_step": "0.0001",
    "price_step": "1",
    # Market-order maximum; only market orders are simulated (limit: 1000 BTC).
    "max_qty": "10",
    # Not a published exchange rule. The model floor never binds because the
    # minimum quantity is worth far more than JPY 1.
    "min_notional": "1",
    "order_types": ["market"],
    "fee_currency": "JPY",
    "fee_formula": "price * quantity * rate",
    "rounding": (
        "Oikos assumption: buy notional and positive fees round up to JPY 1, "
        "sell proceeds round down"
    ),
    # Backed by the official sources above.
    "verified_fields": [
        "min_qty",
        "qty_step",
        "price_step",
        "max_qty",
        "maker_rate",
        "taker_rate",
        "fee_formula",
    ],
    # Human Owner approved simulation assumptions, not exchange rules.
    "assumed_fields": [
        "min_notional",
        "fee_and_notional_rounding",
    ],
    # UNKNOWN.
    "unresolved_fields": [
        "pair_unit_effective_date",
        "historical_applicability_before_confirmed_at",
        "candlestick_timestamp_boundary_and_confirmation",
        "circuit_break_info_update_cadence",
    ],
}

MAXIMUM_CONFIRMATION_AGE = timedelta(days=7)

# The Owner approved exactly these two assumptions; adding one needs a new approval.
_APPROVED_ASSUMPTIONS = frozenset({"min_notional", "fee_and_notional_rounding"})
# Every value the simulator applies to an order.
_TRADED_FIELDS = (
    "min_qty", "qty_step", "price_step", "max_qty", "maker_rate", "taker_rate",
    "min_notional", "fee_and_notional_rounding",
)


def _utc(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc)


def rule_record_digest() -> str:
    canonical = json.dumps(RULE_RECORD, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def confirmed_at() -> datetime:
    return _utc(RULE_RECORD["confirmed_at"])


def source_id() -> str:
    return f"{RULE_RECORD['rule_id']}@sha256:{rule_record_digest()[:16]}"


def verified_rules() -> InstrumentRules:
    return InstrumentRules(
        pair=RULE_RECORD["pair"],
        source_id=source_id(),
        effective_at=_utc(RULE_RECORD["fee_effective_from"]),
        min_qty=Decimal(RULE_RECORD["min_qty"]),
        qty_step=Decimal(RULE_RECORD["qty_step"]),
        price_step=Decimal(RULE_RECORD["price_step"]),
        min_notional=Decimal(RULE_RECORD["min_notional"]),
        max_qty=Decimal(RULE_RECORD["max_qty"]),
        maker_rate=Decimal(RULE_RECORD["maker_rate"]),
        taker_rate=Decimal(RULE_RECORD["taker_rate"]),
        enabled=True,
        order_types=tuple(RULE_RECORD["order_types"]),
    )


def rule_field_status() -> dict[str, list[str]]:
    """Classify the record; EXPIRED is a time check, see check_public_rules."""
    return {
        "VERIFIED": list(RULE_RECORD["verified_fields"]),
        "ASSUMED": list(RULE_RECORD["assumed_fields"]),
        "UNKNOWN": list(RULE_RECORD["unresolved_fields"]),
    }


def check_public_rules(rules: InstrumentRules, *, now: datetime) -> Result[None]:
    """Fail closed unless ``rules`` are the reviewed record and still current."""
    if rules != verified_rules():
        return Result(None, "RULES_UNVERIFIED", "rules differ from the reviewed record")
    verified = set(RULE_RECORD["verified_fields"])
    assumed = set(RULE_RECORD["assumed_fields"]) & _APPROVED_ASSUMPTIONS
    if any(name not in verified | assumed for name in _TRADED_FIELDS):
        return Result(
            None, "RULES_UNVERIFIED",
            "a traded rule value is neither verified nor an approved assumption",
        )
    if now < rules.effective_at or now > confirmed_at() + MAXIMUM_CONFIRMATION_AGE:
        return Result(
            None,
            "RULES_EXPIRED",
            "rules are outside their effective or 7-day confirmation window; re-verify",
        )
    return Result(None)
