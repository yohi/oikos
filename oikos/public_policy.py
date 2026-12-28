from __future__ import annotations

import re
import hashlib
import json
from dataclasses import dataclass

from .domain import Result


@dataclass(frozen=True)
class PublicRequest:
    operation: str
    pair: str | None = None
    date: str | None = None
    interval: str | None = None


@dataclass(frozen=True)
class ResolvedRequest:
    method: str
    host: str
    path: str


_PAIR = "btc_jpy"
_DATE = re.compile(r"^[0-9]{8}$")
_INTERVALS = frozenset({"1min", "5min", "15min", "30min", "1hour"})
PUBLIC_API_SCHEMA_ID = "bitbank-api-docs@a57bd5e7e0460b73baefa22082b892bfb33b4afd"
ADAPTER_VERSION = "oikos-public-v2"


class PublicPolicy:
    """Static request mapping. It does not establish a network boundary."""

    artifact_verified = True
    boundary_verified = False

    @property
    def enabled(self) -> bool:
        return True

    @property
    def digest(self) -> str:
        mapping = {
            "pair": _PAIR,
            "host": "public.bitbank.cc",
            "operations": ["ticker", "depth", "candlestick", "circuit_break_info"],
            "intervals": sorted(_INTERVALS),
            "schema": PUBLIC_API_SCHEMA_ID,
        }
        return hashlib.sha256(
            json.dumps(mapping, sort_keys=True, separators=(",", ":")).encode()
        ).hexdigest()

    @property
    def identity(self) -> dict[str, str]:
        return {
            "adapter_version": ADAPTER_VERSION,
            "policy_digest": self.digest,
            "api_schema_id": PUBLIC_API_SCHEMA_ID,
        }

    def resolve(self, request: PublicRequest) -> Result[ResolvedRequest]:
        if not isinstance(request, PublicRequest):
            return Result(None, "INVALID_INPUT", "request type is not approved")
        if request.pair != _PAIR:
            return Result(None, "INVALID_INPUT", "only btc_jpy is approved")
        if request.operation == "ticker" and request.date is None and request.interval is None:
            return Result(ResolvedRequest("GET", "public.bitbank.cc", "/btc_jpy/ticker"))
        if request.operation == "depth" and request.date is None and request.interval is None:
            return Result(ResolvedRequest("GET", "public.bitbank.cc", "/btc_jpy/depth"))
        if request.operation == "circuit_break_info" and request.date is None and request.interval is None:
            return Result(ResolvedRequest(
                "GET", "public.bitbank.cc", "/btc_jpy/circuit_break_info"
            ))
        if request.operation == "candlestick":
            interval = request.interval or "1min"
            if (not isinstance(request.date, str) or not _DATE.fullmatch(request.date)
                    or not isinstance(interval, str) or interval not in _INTERVALS):
                return Result(None, "INVALID_INPUT", "date must be YYYYMMDD")
            return Result(ResolvedRequest("GET", "public.bitbank.cc",
                                          f"/btc_jpy/candlestick/{interval}/{request.date}"))
        return Result(None, "INVALID_INPUT", "operation is not on the fixed public allowlist")
