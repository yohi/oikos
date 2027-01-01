from __future__ import annotations

import hashlib
import base64
import json
import ssl
import subprocess
import sys
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Protocol
from urllib.error import HTTPError, URLError
from urllib.request import (
    HTTPRedirectHandler,
    HTTPSHandler,
    ProxyHandler,
    Request,
    build_opener,
)

from .domain import Result, Snapshot
from .public_policy import PublicPolicy, PublicRequest, ResolvedRequest


class PublicTransport(Protocol):
    def get(self, request: ResolvedRequest, *, timeout_seconds: float,
            max_response_bytes: int) -> Result[bytes]: ...


class EgressGuard(Protocol):
    def allow_https(self, method: str, host: str, path: str) -> bool: ...


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class HTTPSPublicTransport:
    """stdlib HTTPS client; refuses to open sockets without an injected guard."""

    def __init__(
        self,
        policy: PublicPolicy,
        boundary: EgressGuard | None = None,
        *,
        budget=None,
    ):
        self.policy = policy
        self.boundary = boundary
        self.budget = budget
        self.calls = 0
        self.offline_fixture = False
        self._opener = self._build_opener()
        self._safe_opener = self._opener
        self._active_process: subprocess.Popen[bytes] | None = None
        self._active_lock = threading.Lock()

    @property
    def active_process(self) -> subprocess.Popen[bytes] | None:
        with self._active_lock:
            return self._active_process

    def _start_network_process(
        self, request: ResolvedRequest, *, timeout_seconds: float, max_response_bytes: int
    ) -> subprocess.Popen[bytes]:
        worker = Path(__file__).with_name("public_https_worker.py")
        return subprocess.Popen(
            [sys.executable, "-I", str(worker)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env={},
            close_fds=True,
        )

    def stop_active(
        self, *, grace_seconds: float = 0.25, force_seconds: float = 1.0
    ) -> bool:
        """Stop only this transport's active direct child and confirm its exit."""
        with self._active_lock:
            process = self._active_process
            if process is None:
                return True
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=grace_seconds)
                except subprocess.TimeoutExpired:
                    if process.poll() is None:
                        process.kill()
                    try:
                        process.wait(timeout=force_seconds)
                    except subprocess.TimeoutExpired:
                        return False
            return process.poll() is not None

    @staticmethod
    def _build_opener():
        context = ssl.create_default_context()
        context.check_hostname = True
        context.verify_mode = ssl.CERT_REQUIRED
        return build_opener(
            ProxyHandler({}),
            HTTPSHandler(context=context, check_hostname=True),
            _NoRedirect(),
        )

    def get(
        self,
        request: ResolvedRequest,
        *,
        timeout_seconds: float,
        max_response_bytes: int,
    ) -> Result[bytes]:
        if (self.boundary is None or not self.policy.artifact_verified
                or not self.policy.boundary_verified):
            return Result(None, "PAPER_BLOCKED", "independent egress boundary is unavailable")
        resolved = self.policy.resolve(PublicRequest(
            operation=_operation_for(request.path),
            pair="btc_jpy",
            date=_date_for(request.path),
            interval=_interval_for(request.path),
        ))
        if (not resolved.ok or resolved.value != request or request.method != "GET"
                or not self.boundary.allow_https(request.method, request.host, request.path)):
            return Result(None, "PAPER_BLOCKED", "request is outside the verified egress policy")
        url = f"https://{request.host}{request.path}"
        attempts = 1 if self.budget is not None else 2
        for attempt in range(attempts):
            attempt_timeout = timeout_seconds
            if self.budget is not None:
                now = time.monotonic()
                started = self.budget.begin_attempt(now=now)
                if not started.ok:
                    return Result(None, started.code, started.reason)
                attempt_timeout = min(
                    timeout_seconds,
                    self.budget.attempt_timeout(now=now),
                )
                if attempt_timeout <= 0:
                    return Result(None, "DEADLINE_EXCEEDED", "observation deadline reached")
                self.calls += 1
            else:
                self.calls += 1
            try:
                if self._opener is self._safe_opener:
                    result = self._get_in_network_process(
                        request,
                        timeout_seconds=attempt_timeout,
                        max_response_bytes=max_response_bytes,
                    )
                    if (result.ok or result.code not in {"TIMEOUT", "UNAVAILABLE"}
                            or attempt == attempts - 1):
                        return result
                    continue
                http_request = Request(url, method="GET", headers={"Accept": "application/json"})
                with self._opener.open(http_request, timeout=attempt_timeout) as response:
                    if response.geturl() != url:
                        return Result(None, "HTTP_REDIRECT_BLOCKED", "response URL changed")
                    if response.status != 200:
                        return Result(None, "HTTP_ERROR", f"unexpected HTTP status {response.status}")
                    length = response.headers.get("Content-Length")
                    if length is not None and int(length) > max_response_bytes:
                        return Result(None, "RESPONSE_TOO_LARGE", "response exceeds configured limit")
                    body = response.read(max_response_bytes + 1)
                    if len(body) > max_response_bytes:
                        return Result(None, "RESPONSE_TOO_LARGE", "response exceeds configured limit")
                    if (self.budget is not None
                            and time.monotonic() >= self.budget.deadline):
                        return Result(
                            None,
                            "DEADLINE_EXCEEDED",
                            "response completed after observation deadline",
                        )
                    return Result(body)
            except HTTPError as exc:
                if exc.code == 429:
                    return Result(None, "RATE_LIMITED", "public endpoint returned HTTP 429")
                if 300 <= exc.code < 400:
                    return Result(None, "HTTP_REDIRECT_BLOCKED", "redirects are not permitted")
                return Result(None, "HTTP_ERROR", f"public endpoint returned HTTP {exc.code}")
            except (TimeoutError, URLError, OSError, ValueError) as exc:
                if attempt == attempts - 1:
                    return Result(None, "TIMEOUT" if isinstance(exc, TimeoutError) else "UNAVAILABLE",
                                  type(exc).__name__)
        return Result(None, "UNAVAILABLE", "bounded public request attempts exhausted")

    def _get_in_network_process(
        self,
        request: ResolvedRequest,
        *,
        timeout_seconds: float,
        max_response_bytes: int,
    ) -> Result[bytes]:
        deadline = (
            self.budget.deadline
            if self.budget is not None
            else time.monotonic() + timeout_seconds
        )
        if time.monotonic() >= deadline:
            return Result(None, "DEADLINE_EXCEEDED", "observation deadline reached")
        with self._active_lock:
            if self._active_process is not None:
                return Result(None, "BROKER_BUSY", "network process is already active")
            process = self._start_network_process(
                request,
                timeout_seconds=timeout_seconds,
                max_response_bytes=max_response_bytes,
            )
            self._active_process = process
        payload = json.dumps(
            {
                "host": request.host,
                "path": request.path,
                "method": request.method,
                "timeout_seconds": timeout_seconds,
                "maximum_response_bytes": max_response_bytes,
                "deadline_monotonic": deadline,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        try:
            if time.monotonic() >= deadline:
                self.stop_active(grace_seconds=0.05, force_seconds=1.0)
                return Result(None, "DEADLINE_EXCEEDED", "observation deadline reached")
            if (self.boundary is None
                    or not self.boundary.allow_https(
                        request.method, request.host, request.path
                    )):
                self.stop_active(grace_seconds=0.05, force_seconds=1.0)
                return Result(None, "RUNTIME_INVALID", "runtime guard rejected request")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                self.stop_active(grace_seconds=0.05, force_seconds=1.0)
                return Result(None, "DEADLINE_EXCEEDED", "observation deadline reached")
            try:
                stdout, _ = process.communicate(
                    input=payload,
                    timeout=min(timeout_seconds, remaining),
                )
            except subprocess.TimeoutExpired:
                deadline_expired = (
                    self.budget is not None
                    and time.monotonic() >= self.budget.deadline
                )
                self.stop_active(grace_seconds=0.05, force_seconds=1.0)
                return Result(
                    None,
                    "DEADLINE_EXCEEDED" if deadline_expired else "TIMEOUT",
                    "HTTPS process exceeded its absolute deadline"
                    if deadline_expired
                    else "HTTPS request timed out",
                )
            if self.budget is not None and time.monotonic() >= self.budget.deadline:
                return Result(None, "DEADLINE_EXCEEDED", "response completed after observation deadline")
            try:
                response = json.loads(stdout.decode("utf-8"))
            except (UnicodeError, json.JSONDecodeError):
                return Result(None, "UNAVAILABLE", "HTTPS worker returned invalid output")
            if process.returncode != 0:
                return Result(None, "UNAVAILABLE", "HTTPS worker exited unsuccessfully")
            if not isinstance(response, dict) or response.get("ok") is not True:
                code = response.get("code") if isinstance(response, dict) else None
                reason = response.get("reason") if isinstance(response, dict) else None
                return Result(
                    None,
                    code if isinstance(code, str) else "UNAVAILABLE",
                    reason if isinstance(reason, str) else "HTTPS request failed",
                )
            try:
                body = base64.b64decode(response["body_b64"], validate=True)
            except (KeyError, ValueError, TypeError):
                return Result(None, "INVALID_RESPONSE", "HTTPS worker payload is invalid")
            if len(body) > max_response_bytes:
                return Result(None, "RESPONSE_TOO_LARGE", "response exceeds configured limit")
            return Result(body)
        finally:
            if process.poll() is None:
                self.stop_active(grace_seconds=0.05, force_seconds=1.0)
            try:
                process.communicate(timeout=1.0)
            except subprocess.TimeoutExpired:
                if process.poll() is None:
                    process.kill()
                try:
                    process.communicate(timeout=1.0)
                except subprocess.TimeoutExpired as exc:
                    raise RuntimeError(
                        "HTTPS communication process could not be reaped"
                    ) from exc
            with self._active_lock:
                if self._active_process is process:
                    self._active_process = None


def _operation_for(path: str) -> str:
    if path.endswith("/ticker"):
        return "ticker"
    if path.endswith("/depth"):
        return "depth"
    if path.endswith("/circuit_break_info"):
        return "circuit_break_info"
    if "/candlestick/" in path:
        return "candlestick"
    return "invalid"


def _date_for(path: str) -> str | None:
    return path.rsplit("/", 1)[-1] if "/candlestick/" in path else None


def _interval_for(path: str) -> str | None:
    return path.split("/")[-2] if "/candlestick/" in path else None


class PublicDataAdapter:
    """Maps fixed requests to a transport; fixture transport stays offline-only."""

    def __init__(
        self,
        policy: PublicPolicy,
        transport: PublicTransport | None = None,
        *,
        offline_fixture: bool = False,
    ):
        self.policy = policy
        self.transport = transport
        self.offline_fixture = offline_fixture

    @property
    def enabled(self) -> bool:
        if self.offline_fixture:
            return bool(self.transport is not None and getattr(self.transport, "offline_fixture", False))
        return bool(
            self.transport is not None
            and self.policy.artifact_verified
            and self.policy.boundary_verified
            and self.policy.enabled
        )

    def read(self, request: PublicRequest) -> Result[dict]:
        resolved = self.policy.resolve(request)
        if not resolved.ok or resolved.value is None:
            return Result(None, resolved.code, resolved.reason)
        if not self.enabled:
            return Result(None, "PAPER_BLOCKED", "public execution boundary is unverified")
        response = self.transport.get(
            resolved.value, timeout_seconds=5.0, max_response_bytes=1_000_000
        )
        if not response.ok or response.value is None:
            return Result(None, response.code, response.reason)
        raw_payload = response.value if isinstance(response.value, bytes) else None
        payload = response.value
        if isinstance(payload, bytes):
            if len(payload) > 1_000_000:
                return Result(None, "INVALID_INPUT", "public response exceeds size limit")
            try:
                payload = json.loads(payload.decode("utf-8"))
            except (UnicodeError, json.JSONDecodeError):
                return Result(None, "INVALID_INPUT", "public response is not valid UTF-8 JSON")
        receipt = getattr(self.transport, "last_receipt", None)
        if receipt is None:
            received_at = getattr(
                self.transport, "received_at", datetime.now(timezone.utc)
            )
            receipt_operation = None
            raw_payload_digest = (
                None if raw_payload is None else hashlib.sha256(raw_payload).hexdigest()
            )
        else:
            if (raw_payload is None
                    or receipt.operation != request.operation
                    or receipt.raw_payload_digest != hashlib.sha256(raw_payload).hexdigest()
                    or not isinstance(receipt.received_at, datetime)
                    or receipt.received_at.tzinfo is None
                    or receipt.received_at.utcoffset() != timedelta(0)):
                return Result(None, "INVALID_RESPONSE", "broker receipt does not match response")
            received_at = receipt.received_at
            receipt_operation = receipt.operation
            raw_payload_digest = receipt.raw_payload_digest
        normalized = normalize(
            payload,
            received_at,
            operation=request.operation,
            provider="mock" if self.offline_fixture else "bitbank",
        )
        if normalized.value is not None and raw_payload is not None:
            value = dict(normalized.value)
            value["raw_payload"] = raw_payload
            value["received_at"] = received_at
            value["receipt_operation"] = receipt_operation
            value["raw_payload_digest"] = raw_payload_digest
            return Result(value, normalized.code, normalized.reason)
        return normalized


def normalize(
    response: dict,
    received_at: datetime,
    *,
    operation: str | None = None,
    provider: str = "bitbank",
) -> Result[dict]:
    if not isinstance(response, dict):
        return Result(None, "INVALID_INPUT", "public response must be an object")
    if received_at.tzinfo is None or received_at.utcoffset() is None:
        return Result(None, "INVALID_INPUT", "receipt timestamp must be offset-aware")
    if received_at.utcoffset().total_seconds() != 0:
        return Result(None, "INVALID_INPUT", "receipt timestamp must be UTC")
    if set(response) == {"success", "data"}:
        return _normalize_official(response, received_at, operation, provider)
    fields = {
        "pair", "operation", "source_timestamp", "bid", "ask", "bid_qty",
        "ask_qty", "close", "closed",
    }
    if set(response) not in {frozenset(fields), frozenset(fields | {"available_timestamp"})}:
        return Result(None, "INVALID_INPUT", "canonical response fields or pair are invalid")
    if response["pair"] != "btc_jpy":
        return Result(None, "INVALID_INPUT", "canonical response fields or pair are invalid")
    selected_operation = operation or response["operation"]
    if (not isinstance(selected_operation, str)
            or selected_operation not in {"ticker", "depth", "candlestick"}):
        return Result(None, "INVALID_INPUT", "canonical response operation is invalid")
    if response["operation"] != selected_operation:
        return Result(None, "INVALID_INPUT", "response operation does not match request")
    if not isinstance(response["closed"], bool):
        return Result(None, "INVALID_INPUT", "closed must be boolean")
    # A missing source timestamp is anchored to the first receipt; the payload-based
    # event ID lets Engine treat later reads of the same payload as that observation.
    source_at = received_at
    raw_source_at = response["source_timestamp"]
    if raw_source_at is not None:
        if not isinstance(raw_source_at, str):
            return Result(None, "INVALID_INPUT", "source timestamp must be ISO-8601")
        try:
            parsed = datetime.fromisoformat(
                raw_source_at[:-1] + "+00:00" if raw_source_at.endswith("Z") else raw_source_at
            )
        except ValueError:
            return Result(None, "INVALID_INPUT", "source timestamp is invalid")
        if parsed.tzinfo is None or parsed.utcoffset() is None or parsed > received_at:
            return Result(None, "INVALID_INPUT", "source timestamp is not a valid past UTC instant")
        source_at = parsed.astimezone(timezone.utc)
    available_at = received_at
    if "available_timestamp" in response:
        raw_available_at = response["available_timestamp"]
        if not isinstance(raw_available_at, str):
            return Result(None, "INVALID_INPUT", "availability timestamp must be ISO-8601")
        try:
            available_at = datetime.fromisoformat(
                raw_available_at[:-1] + "+00:00" if raw_available_at.endswith("Z") else raw_available_at
            )
        except ValueError:
            return Result(None, "INVALID_INPUT", "availability timestamp is invalid")
        if (available_at.tzinfo is None or available_at.utcoffset() is None
                or available_at > received_at or available_at < source_at):
            return Result(None, "INVALID_INPUT", "availability timestamp is outside causal bounds")
        available_at = available_at.astimezone(timezone.utc)

    values: dict[str, Decimal | None] = {}
    try:
        for key in ("bid", "ask", "bid_qty", "ask_qty", "close"):
            raw_value = response[key]
            if raw_value is None:
                values[key] = None
                continue
            if not isinstance(raw_value, str):
                raise ValueError
            decimal_value = Decimal(raw_value)
            if (not decimal_value.is_finite()
                    or (key in {"bid", "ask", "close"} and decimal_value <= 0)
                    or (key.endswith("_qty") and decimal_value < 0)):
                raise ValueError
            values[key] = decimal_value
    except (InvalidOperation, ValueError):
        return Result(None, "INVALID_INPUT", "canonical decimal values are invalid")
    if (values["bid"] is None) != (values["ask"] is None):
        return Result(None, "INVALID_INPUT", "bid and ask must both be present or absent")
    if values["bid"] is not None and (
        values["ask"] < values["bid"] or values["bid_qty"] is None or values["ask_qty"] is None
    ):
        return Result(None, "INVALID_INPUT", "quote values are inconsistent")
    if values["bid"] is None and (values["close"] is None or not response["closed"]):
        return Result(None, "INVALID_INPUT", "closed candle close is required")
    source_bytes = json.dumps(
        response, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    source_digest = hashlib.sha256(source_bytes).hexdigest()
    event_id = hashlib.sha256(
        f"bitbank:{response['operation']}:{response['pair']}:{source_digest}".encode()
    ).hexdigest()
    provenance = tuple(sorted({
        "provider": provider,
        "operation": selected_operation,
        "source_payload_digest": source_digest,
        "adapter_version": "oikos-public-v1",
        "source_timestamp": raw_source_at,
    }.items()))
    snapshot = Snapshot(
        event_id, "btc_jpy", source_at, available_at, received_at,
        values["bid"], values["ask"], values["bid_qty"], values["ask_qty"],
        values["close"], response["closed"], provenance,
    )
    normalized_digest = hashlib.sha256(
        repr(snapshot).encode("utf-8")
    ).hexdigest()
    return Result({
        "snapshot": snapshot,
        "provider": provider,
        "source_timestamp": raw_source_at,
        "source_payload_digest": source_digest,
        "normalized_payload_digest": normalized_digest,
        "adapter_version": "oikos-public-v1",
        "instrument_rules_identity": None,
        "dataset_identity": None,
        "timestamp_note": (
            "source timestamp unavailable; receipt timestamp used"
            if raw_source_at is None else None
        ),
    })


def _normalize_official(
    response: dict,
    received_at: datetime,
    operation: str | None,
    provider: str,
) -> Result[dict]:
    if isinstance(response["success"], bool) or response["success"] != 1:
        return Result(None, "INVALID_INPUT", "bitbank public API returned an error")
    data = response["data"]
    if not isinstance(data, dict):
        return Result(None, "INVALID_INPUT", "bitbank data must be an object")
    source_bytes = json.dumps(
        response, sort_keys=True, separators=(",", ":"), ensure_ascii=False
    ).encode("utf-8")
    source_digest = hashlib.sha256(source_bytes).hexdigest()

    def source_time(raw: object) -> datetime | None:
        if isinstance(raw, bool) or not isinstance(raw, int) or raw <= 0:
            return None
        try:
            return datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=raw)
        except (OverflowError, ValueError):
            return None

    if operation == "ticker":
        required = {"sell", "buy", "high", "low", "open", "last", "vol", "timestamp"}
        if set(data) != required:
            return Result(None, "INVALID_INPUT", "bitbank ticker schema mismatch")
        timestamp = source_time(data["timestamp"])
        if timestamp is None or timestamp > received_at:
            return Result(None, "INVALID_INPUT", "bitbank ticker timestamp is invalid or future")
        try:
            ticker = {key: Decimal(data[key]) for key in (
                "sell", "buy", "high", "low", "open", "last", "vol"
            ) if isinstance(data[key], str)}
            if len(ticker) != 7 or any(not value.is_finite() or value < 0 for value in ticker.values()):
                raise ValueError
        except (InvalidOperation, ValueError):
            return Result(None, "INVALID_INPUT", "bitbank ticker decimal is invalid")
        if ticker["sell"] <= ticker["buy"]:
            return Result(None, "NO_TRADE", "ticker is crossed or locked")
        return Result({
            "snapshot": None,
            "provider": provider,
            "operation": "ticker",
            "source_timestamp": timestamp.isoformat(),
            "source_payload_digest": source_digest,
            "normalized_payload_digest": hashlib.sha256(
                json.dumps({key: str(value) for key, value in sorted(ticker.items())},
                           separators=(",", ":")).encode()
            ).hexdigest(),
            "adapter_version": "oikos-public-v2",
            "ticker": ticker,
            "rules_identity": None,
        }, "NO_TRADE", "ticker does not provide quote quantities")

    if operation == "depth":
        allowed = {
            "asks", "bids", "asks_over", "bids_under", "asks_under", "bids_over",
            "ask_market", "bid_market", "timestamp", "sequenceId",
        }
        required = {"asks", "bids", "timestamp", "sequenceId"}
        if set(data) - allowed or required - set(data):
            return Result(None, "INVALID_INPUT", "bitbank depth schema mismatch")
        timestamp = source_time(data["timestamp"])
        if timestamp is None or timestamp > received_at:
            return Result(None, "INVALID_INPUT", "bitbank depth timestamp is invalid or future")
        if not isinstance(data["sequenceId"], (str, int)) or isinstance(data["sequenceId"], bool):
            return Result(None, "INVALID_INPUT", "bitbank sequenceId is invalid")
        try:
            asks = _depth_levels(data["asks"], ascending=True)
            bids = _depth_levels(data["bids"], ascending=False)
        except (InvalidOperation, TypeError, ValueError):
            return Result(None, "INVALID_INPUT", "bitbank depth levels are invalid")
        if not asks or not bids:
            return Result(None, "NO_TRADE", "bitbank depth is missing a side")
        ask, ask_qty = asks[0]
        bid, bid_qty = bids[0]
        if ask <= bid:
            return Result(None, "NO_TRADE", "crossed bitbank depth requires market-state verification")
        event_id = hashlib.sha256(
            f"{provider}:depth:btc_jpy:{source_digest}".encode()
        ).hexdigest()
        provenance = tuple(sorted({
            "provider": provider,
            "operation": "depth",
            "source_payload_digest": source_digest,
            "adapter_version": "oikos-public-v2",
            "source_timestamp": timestamp.isoformat(),
            "sequence_id": str(data["sequenceId"]),
        }.items()))
        snapshot = Snapshot(
            event_id, "btc_jpy", timestamp, received_at, received_at,
            bid, ask, bid_qty, ask_qty, None, True, provenance,
        )
        normalized = repr(snapshot).encode("utf-8")
        return Result({
            "snapshot": snapshot,
            "provider": provider,
            "operation": "depth",
            "source_timestamp": timestamp.isoformat(),
            "source_payload_digest": source_digest,
            "normalized_payload_digest": hashlib.sha256(normalized).hexdigest(),
            "adapter_version": "oikos-public-v2",
            "rules_identity": None,
            "sequence_id": str(data["sequenceId"]),
        })

    if operation == "circuit_break_info":
        required = {
            "mode", "estimated_itayose_price", "estimated_itayose_amount",
            "itayose_upper_price", "itayose_lower_price", "upper_trigger_price",
            "lower_trigger_price", "fee_type", "reopen_timestamp", "timestamp",
        }
        if (
            set(data) != required
            or not isinstance(data["mode"], str)
            or data["mode"] not in {
                "NONE",
                "CIRCUIT_BREAK",
                "FULL_RANGE_CIRCUIT_BREAK",
                "RESUMPTION",
                "LISTING",
            }
        ):
            return Result(None, "INVALID_INPUT", "bitbank circuit-break schema mismatch")
        timestamp = source_time(data["timestamp"])
        if timestamp is None or timestamp > received_at:
            return Result(None, "INVALID_INPUT", "bitbank circuit-break timestamp is invalid")
        return Result({
            "snapshot": None,
            "provider": provider,
            "operation": "circuit_break_info",
            "source_timestamp": timestamp.isoformat(),
            "source_payload_digest": source_digest,
            "market_mode": data["mode"],
            "fee_type": data["fee_type"],
            "rules_identity": None,
        })

    if operation == "candlestick":
        return Result(
            None, "NO_TRADE",
            "official documentation does not establish candle timestamp boundary semantics",
        )
    return Result(None, "INVALID_INPUT", "operation is not supported by the official schema adapter")


def _depth_levels(raw: object, *, ascending: bool) -> list[tuple[Decimal, Decimal]]:
    if not isinstance(raw, list):
        raise ValueError("depth side must be a list")
    levels: list[tuple[Decimal, Decimal]] = []
    for item in raw:
        if (not isinstance(item, list) or len(item) != 2
                or not all(isinstance(value, str) for value in item)):
            raise ValueError("invalid depth level")
        price, quantity = Decimal(item[0]), Decimal(item[1])
        if not price.is_finite() or not quantity.is_finite() or price <= 0 or quantity <= 0:
            raise ValueError("invalid depth decimal")
        levels.append((price, quantity))
    if any(
        (levels[index][0] > levels[index + 1][0] if ascending
         else levels[index][0] < levels[index + 1][0])
        for index in range(len(levels) - 1)
    ):
        raise ValueError("depth levels are not in documented best-first order")
    return levels


def utc_received_at(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("receipt timestamp must be offset-aware")
    return value.astimezone(timezone.utc)
