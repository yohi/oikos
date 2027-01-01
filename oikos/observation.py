from __future__ import annotations

from dataclasses import asdict, dataclass, is_dataclass, replace
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import secrets
import stat
import time
import re
import select

from .activation import StorageGuard, StorageLimits
from .domain import Result

_RUNTIME_STARTUP_TIMEOUT_SECONDS = 40.0
_WORKER_STOP_TIMEOUT_SECONDS = 2.0


def _fsync_directory(path: Path) -> None:
    descriptor = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@dataclass(frozen=True)
class ObservationLimits:
    maximum_http_attempts: int = 10
    maximum_duration_seconds: float = 120.0
    minimum_request_interval_seconds: float = 1.0
    request_timeout_seconds: float = 5.0
    maximum_response_bytes: int = 1_000_000
    maximum_storage_bytes: int = 16 * 1024 * 1024

    def __post_init__(self) -> None:
        if (isinstance(self.maximum_http_attempts, bool)
                or not isinstance(self.maximum_http_attempts, int)
                or self.maximum_http_attempts <= 0):
            raise ValueError("maximum HTTP attempts must be a positive integer")
        for name in (
            "maximum_duration_seconds",
            "minimum_request_interval_seconds",
            "request_timeout_seconds",
        ):
            value = getattr(self, name)
            if (isinstance(value, bool) or not isinstance(value, (int, float))
                    or not math.isfinite(value) or value <= 0):
                raise ValueError(f"{name} must be positive")
        for name in ("maximum_response_bytes", "maximum_storage_bytes"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")


@dataclass(frozen=True)
class ObservationProfile:
    name: str
    provider: str
    pair: str
    scheme: str
    host: str
    port: int
    method: str
    operations: tuple[str, ...]
    limits: ObservationLimits

    @classmethod
    def initial_public_observation(cls) -> ObservationProfile:
        return cls(
            name="initial_public_observation",
            provider="bitbank",
            pair="btc_jpy",
            scheme="https",
            host="public.bitbank.cc",
            port=443,
            method="GET",
            operations=("ticker", "depth", "circuit_break_info"),
            limits=ObservationLimits(),
        )


class ObservationBudget:
    """A monotonic, finite HTTP-attempt budget shared by a runtime."""

    def __init__(
        self,
        limits: ObservationLimits,
        *,
        started_at: float,
        absolute_deadline: float | None = None,
    ):
        if isinstance(started_at, bool) or not isinstance(started_at, (int, float)):
            raise ValueError("start time must be a nonnegative monotonic value")
        try:
            start_time = float(started_at)
        except (OverflowError, ValueError) as exc:
            raise ValueError(
                "start time must be a nonnegative monotonic value"
            ) from exc
        if not math.isfinite(start_time) or start_time < 0:
            raise ValueError("start time must be a nonnegative monotonic value")
        if absolute_deadline is not None:
            if (
                isinstance(absolute_deadline, bool)
                or not isinstance(absolute_deadline, (int, float))
                or not math.isfinite(absolute_deadline)
                or absolute_deadline < 0
            ):
                raise ValueError("absolute deadline must be a nonnegative monotonic value")
            absolute_deadline = float(absolute_deadline)
        self.limits = limits
        self.started_at = start_time
        self.absolute_deadline = absolute_deadline
        self.attempts = 0
        self._last_attempt_at: float | None = None

    @property
    def deadline(self) -> float:
        run_deadline = self.started_at + self.limits.maximum_duration_seconds
        if self.absolute_deadline is None:
            return run_deadline
        return min(run_deadline, self.absolute_deadline)

    def begin_attempt(self, *, now: float) -> Result[int]:
        if isinstance(now, bool) or not isinstance(now, (int, float)) or now < 0:
            return Result(None, "INVALID_INPUT", "attempt time is invalid")
        current = float(now)
        if not math.isfinite(current):
            return Result(None, "INVALID_INPUT", "attempt time is invalid")
        if current < self.started_at:
            return Result(None, "INVALID_INPUT", "attempt precedes runtime start")
        if current >= self.deadline:
            return Result(None, "DEADLINE_EXCEEDED", "observation deadline reached")
        if self.attempts >= self.limits.maximum_http_attempts:
            return Result(None, "BUDGET_EXHAUSTED", "HTTP attempt limit reached")
        if (self._last_attempt_at is not None
                and current - self._last_attempt_at
                < self.limits.minimum_request_interval_seconds):
            return Result(None, "RATE_LIMITED", "minimum request interval not elapsed")
        self.attempts += 1
        self._last_attempt_at = current
        return Result(self.attempts)

    def remaining_seconds(self, *, now: float) -> float:
        return max(0.0, self.deadline - now)

    def attempt_timeout(self, *, now: float) -> float:
        remaining = self.remaining_seconds(now=now)
        if remaining <= 0:
            return 0.0
        return min(self.limits.request_timeout_seconds, remaining)


@dataclass(frozen=True)
class RuntimeIdentity:
    session_id: str
    application_identity: str
    policy_digest: str
    broker_pid: int
    broker_start_time: str
    sandbox_pid: int
    sandbox_start_time: str
    network_namespace: str
    socket_path: str
    socket_device: int
    socket_inode: int
    mount_digest: str

    @staticmethod
    def _process_start_time(pid: int) -> str | None:
        try:
            raw = Path(f"/proc/{pid}/stat").read_text(encoding="ascii")
            fields = raw[raw.rfind(")") + 2:].split()
            return fields[19]
        except (OSError, IndexError):
            return None

    @classmethod
    def capture(
        cls,
        *,
        session_id: str,
        application_identity: str,
        policy_digest: str,
        broker_pid: int,
        sandbox_pid: int,
        socket_path: Path,
        mount_configuration: tuple[str, ...],
    ) -> RuntimeIdentity:
        if (not session_id or not application_identity or not policy_digest
                or not mount_configuration):
            raise ValueError("runtime identity fields are required")
        broker_start = cls._process_start_time(broker_pid)
        sandbox_start = cls._process_start_time(sandbox_pid)
        info = Path(socket_path).lstat()
        if (broker_start is None or sandbox_start is None
                or not stat.S_ISSOCK(info.st_mode)):
            raise ValueError("runtime process or dedicated socket is unavailable")
        namespace = os.readlink(f"/proc/{sandbox_pid}/ns/net")
        mount_digest = hashlib.sha256(
            json.dumps(mount_configuration, separators=(",", ":")).encode()
        ).hexdigest()
        return cls(
            session_id=session_id,
            application_identity=application_identity,
            policy_digest=policy_digest,
            broker_pid=broker_pid,
            broker_start_time=broker_start,
            sandbox_pid=sandbox_pid,
            sandbox_start_time=sandbox_start,
            network_namespace=namespace,
            socket_path=str(Path(socket_path)),
            socket_device=info.st_dev,
            socket_inode=info.st_ino,
            mount_digest=mount_digest,
        )

    @property
    def digest(self) -> str:
        payload = json.dumps(
            self.__dict__, sort_keys=True, separators=(",", ":")
        ).encode()
        return hashlib.sha256(payload).hexdigest()

    def is_current(self) -> bool:
        if (self._process_start_time(self.broker_pid) != self.broker_start_time
                or self._process_start_time(self.sandbox_pid) != self.sandbox_start_time):
            return False
        try:
            namespace = os.readlink(f"/proc/{self.sandbox_pid}/ns/net")
            broker_namespace = os.readlink(f"/proc/{self.broker_pid}/ns/net")
            info = Path(self.socket_path).lstat()
        except OSError:
            return False
        return (
            namespace == self.network_namespace
            and namespace != broker_namespace
            and stat.S_ISSOCK(info.st_mode)
            and (info.st_dev, info.st_ino) == (self.socket_device, self.socket_inode)
        )

@dataclass(frozen=True)
class OwnerApproval:
    runtime_digest: str
    run_id: str
    output_dir: str
    profile_digest: str
    host: str
    port: int
    method: str
    paths: tuple[str, ...]
    maximum_attempts: int
    expires_at: float
    maximum_storage_bytes: int
    signature: str


class OwnerApprovalAuthority:
    """Issues ephemeral approvals only after an exact controlling-terminal response."""

    def __init__(
        self,
        identity: RuntimeIdentity,
        profile: ObservationProfile,
        *,
        run_id: str,
        output_dir: Path,
    ):
        if (not isinstance(run_id, str)
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", run_id)):
            raise ValueError("owner approval run id is invalid")
        normalized_output = Path(output_dir).resolve()
        self.identity = identity
        self.profile = profile
        self.run_id = run_id
        self.output_dir = str(normalized_output)
        self._key = secrets.token_bytes(32)

    @staticmethod
    def _profile_digest(profile: ObservationProfile) -> str:
        return hashlib.sha256(json.dumps(
            asdict(profile), sort_keys=True, separators=(",", ":")
        ).encode()).hexdigest()

    @staticmethod
    def _profile_identity_digest(profile: ObservationProfile) -> str:
        payload = asdict(profile)
        for key in (
            "maximum_http_attempts",
            "maximum_duration_seconds",
            "maximum_storage_bytes",
        ):
            payload["limits"].pop(key)
        return hashlib.sha256(json.dumps(
            payload, sort_keys=True, separators=(",", ":")
        ).encode()).hexdigest()

    @staticmethod
    def _payload(approval: OwnerApproval) -> bytes:
        return json.dumps(
            {
                "runtime_digest": approval.runtime_digest,
                "run_id": approval.run_id,
                "output_dir": approval.output_dir,
                "profile_digest": approval.profile_digest,
                "host": approval.host,
                "port": approval.port,
                "method": approval.method,
                "paths": approval.paths,
                "maximum_attempts": approval.maximum_attempts,
                "expires_at": approval.expires_at,
                "maximum_storage_bytes": approval.maximum_storage_bytes,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()

    def confirm_from_terminal(
        self, *, timeout_seconds: float = 30.0
    ) -> OwnerApproval | None:
        if (isinstance(timeout_seconds, bool)
                or not isinstance(timeout_seconds, (int, float))
                or not math.isfinite(timeout_seconds)
                or timeout_seconds <= 0):
            return None
        if not self.identity.is_current():
            return None
        expected = f"AUTHORIZE {self.identity.digest[:16]}"
        deadline = time.monotonic() + float(timeout_seconds)
        try:
            descriptor = os.open("/dev/tty", os.O_RDWR | os.O_NOCTTY)
        except OSError:
            return None
        approved_paths = ", ".join(
            f"/{self.profile.pair}/{operation}"
            for operation in self.profile.operations
        )
        prompt = (
            "Public Observation approval request\n"
            f"Runtime: {self.identity.digest}\n"
            f"Run ID: {self.run_id}\n"
            f"Target: {self.profile.method} https://{self.profile.host}:"
            f"{self.profile.port}\n"
            f"Pair: {self.profile.pair}; operations: {', '.join(self.profile.operations)}\n"
            f"Paths: {approved_paths}\n"
            f"Maximum attempts: {self.profile.limits.maximum_http_attempts}\n"
            f"Deadline seconds: {self.profile.limits.maximum_duration_seconds:g}\n"
            f"Storage: {self.output_dir} (maximum "
            f"{self.profile.limits.maximum_storage_bytes} bytes)\n"
            f"Minimum free storage: {10 * 1024**3} bytes\n"
            "No real or virtual orders and no LLM inference will run.\n"
            f"To approve this exact runtime, type: {expected}\n> "
        ).encode("utf-8")
        try:
            written = 0
            while written < len(prompt):
                count = os.write(descriptor, prompt[written:])
                if count <= 0:
                    return None
                written += count
            response_bytes = bytearray()
            while len(response_bytes) <= 256:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return None
                ready, _, _ = select.select([descriptor], [], [], remaining)
                if not ready:
                    return None
                chunk = os.read(descriptor, min(257 - len(response_bytes), 256))
                if not chunk:
                    return None
                response_bytes.extend(chunk)
                if b"\n" in chunk:
                    break
            if len(response_bytes) > 256 or b"\n" not in response_bytes:
                return None
            response = response_bytes.decode("utf-8").strip()
        except (OSError, UnicodeError, ValueError):
            return None
        finally:
            os.close(descriptor)
        if not self.identity.is_current():
            return None
        if not hmac.compare_digest(response, expected):
            return None
        unsigned = OwnerApproval(
            runtime_digest=self.identity.digest,
            run_id=self.run_id,
            output_dir=self.output_dir,
            profile_digest=self._profile_digest(self.profile),
            host=self.profile.host,
            port=self.profile.port,
            method=self.profile.method,
            paths=tuple(
                f"/{self.profile.pair}/{operation}"
                for operation in self.profile.operations
            ),
            maximum_attempts=self.profile.limits.maximum_http_attempts,
            expires_at=(
                time.monotonic() + self.profile.limits.maximum_duration_seconds
            ),
            maximum_storage_bytes=self.profile.limits.maximum_storage_bytes,
            signature="",
        )
        signature = hmac.new(self._key, self._payload(unsigned), hashlib.sha256).hexdigest()
        return OwnerApproval(**{**unsigned.__dict__, "signature": signature})

    def verifies(self, approval: OwnerApproval) -> bool:
        if (not isinstance(approval, OwnerApproval)
                or approval.runtime_digest != self.identity.digest
                or approval.run_id != self.run_id
                or approval.output_dir != self.output_dir
                or approval.profile_digest != self._profile_digest(self.profile)
                or approval.host != self.profile.host
                or approval.port != self.profile.port
                or approval.method != self.profile.method
                or approval.paths != tuple(
                    f"/{self.profile.pair}/{operation}"
                    for operation in self.profile.operations
                )
                or approval.maximum_attempts != self.profile.limits.maximum_http_attempts
                or approval.maximum_storage_bytes
                != self.profile.limits.maximum_storage_bytes):
            return False
        expected = hmac.new(self._key, self._payload(approval), hashlib.sha256).hexdigest()
        return hmac.compare_digest(approval.signature, expected)

    def approve_from_collection_session(
        self,
        session_authority,
        session_approval,
        *,
        session_deadline: float,
        run_number: int,
        reserved_run_output_dir: Path,
        reserved_maximum_attempts: int,
        reserved_maximum_storage_bytes: int,
    ) -> OwnerApproval | None:
        """Mint a one-runtime approval only under a live in-memory session grant."""
        from .collection import CollectionOwnerApprovalAuthority, SessionApproval

        now = time.monotonic()
        if not isinstance(session_authority, CollectionOwnerApprovalAuthority):
            return None
        session_profile_digest = (
            session_approval.profile_digest
            if isinstance(session_approval, SessionApproval)
            else ""
        )
        session_run_profile_digest = (
            session_approval.run_profile_digest
            if isinstance(session_approval, SessionApproval)
            else ""
        )
        try:
            expected_run_dir = (
                Path(session_authority.output_dir) / "runs" / self.run_id
            ).resolve()
            actual_run_dir = Path(self.output_dir).resolve()
            reserved_run_dir = Path(reserved_run_output_dir).resolve()
        except (OSError, RuntimeError, TypeError, ValueError):
            return None
        base_profile = ObservationProfile.initial_public_observation()
        expected_profile = replace(
            base_profile,
            limits=replace(
                base_profile.limits,
                maximum_http_attempts=reserved_maximum_attempts,
                maximum_duration_seconds=self.profile.limits.maximum_duration_seconds,
                maximum_storage_bytes=reserved_maximum_storage_bytes,
            ),
        )
        if (
                actual_run_dir != expected_run_dir
                or reserved_run_dir != expected_run_dir
                or reserved_maximum_attempts != self.profile.limits.maximum_http_attempts
                or reserved_maximum_storage_bytes
                != self.profile.limits.maximum_storage_bytes
                or self.profile.limits.maximum_duration_seconds
                > base_profile.limits.maximum_duration_seconds
                or self.profile != expected_profile
                or self._profile_identity_digest(self.profile)
                != session_authority.run_profile_digest
                or session_run_profile_digest != session_authority.run_profile_digest
                or not self.identity.is_current()
                or now >= session_deadline
                or not session_authority.permits_run(
                    session_approval,
                    run_id=self.run_id,
                    output_dir=Path(session_authority.output_dir) / "runs",
                    profile_digest=session_profile_digest,
                    run_number=run_number,
                    maximum_attempts=reserved_maximum_attempts,
                    maximum_storage_bytes=reserved_maximum_storage_bytes,
                    now=now,
                )
        ):
            return None
        unsigned = OwnerApproval(
            runtime_digest=self.identity.digest,
            run_id=self.run_id,
            output_dir=self.output_dir,
            profile_digest=self._profile_digest(self.profile),
            host=self.profile.host,
            port=self.profile.port,
            method=self.profile.method,
            paths=tuple(
                f"/{self.profile.pair}/{operation}"
                for operation in self.profile.operations
            ),
            maximum_attempts=self.profile.limits.maximum_http_attempts,
            expires_at=min(
                now + self.profile.limits.maximum_duration_seconds,
                session_deadline,
                session_approval.expires_at,
            ),
            maximum_storage_bytes=self.profile.limits.maximum_storage_bytes,
            signature="",
        )
        signature = hmac.new(
            self._key, self._payload(unsigned), hashlib.sha256
        ).hexdigest()
        return OwnerApproval(**{**unsigned.__dict__, "signature": signature})


class RuntimeBoundEgressGuard:
    """Requires an exact live runtime identity and an in-memory owner grant."""

    def __init__(
        self,
        identity: RuntimeIdentity,
        approval: OwnerApproval | None,
        *,
        authority: OwnerApprovalAuthority | None = None,
        profile: ObservationProfile | None = None,
        now=time.monotonic,
    ):
        self.identity = identity
        self.approval = approval
        self.authority = authority
        self.profile = profile or ObservationProfile.initial_public_observation()
        self._now = now

    def allow_https(self, method: str, host: str, path: str) -> bool:
        approval = self.approval
        if (approval is None or self.authority is None
                or not self.authority.verifies(approval)
                or not self.identity.is_current()
                or approval.runtime_digest != self.identity.digest
                or self._now() >= approval.expires_at
                or method != approval.method
                or host != approval.host
                or host != self.profile.host
                or path not in approval.paths
                or path not in {
                    "/btc_jpy/ticker",
                    "/btc_jpy/depth",
                    "/btc_jpy/circuit_break_info",
                }
                or approval.port != 443
                or approval.maximum_attempts <= 0
                or approval.maximum_storage_bytes <= 0):
            return False
        return True


def _resolve_observation_output_path(output_dir: Path) -> Path:
    output_root = Path.cwd().resolve()
    requested_output = Path(output_dir)
    if requested_output.is_symlink():
        raise FileExistsError("observation output must not be a symlink")
    if not requested_output.is_absolute():
        requested_output = output_root / requested_output
    try:
        resolved_output = requested_output.resolve()
    except (OSError, RuntimeError) as exc:
        raise ValueError("observation output path cannot be resolved") from exc
    if resolved_output == output_root or not resolved_output.is_relative_to(output_root):
        raise ValueError("observation output must stay within the current working directory")
    return resolved_output


def _validate_store_identity(
    run_id: str,
    *,
    source: str,
    policy_digest: str,
    runtime_identity: str,
    run_id_pattern: re.Pattern,
) -> None:
    if not isinstance(run_id, str) or not run_id_pattern.fullmatch(run_id):
        raise ValueError("observation run id is invalid")
    if source not in {"MOCK", "PUBLIC"}:
        raise ValueError("observation source is invalid")
    if not policy_digest or not runtime_identity:
        raise ValueError("observation runtime and policy identities are required")


class ObservationStore:
    """Append-only JSONL observations with a digest-bound completion manifest."""

    _RUN_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
    _OBSERVATIONS_FILE = "observations.jsonl"
    _MANIFEST_FILE = "manifest.json"
    _MANIFEST_TEMP_FILE = "manifest.tmp"

    def __init__(
        self,
        output_dir: Path,
        *,
        run_id: str,
        source: str,
        policy_digest: str,
        runtime_identity: str,
        limits: ObservationLimits | None = None,
        storage_guard: StorageGuard | None = None,
        expected_output_dir: Path | None = None,
    ):
        _validate_store_identity(
            run_id,
            source=source,
            policy_digest=policy_digest,
            runtime_identity=runtime_identity,
            run_id_pattern=self._RUN_ID,
        )
        self.output_dir = _resolve_observation_output_path(output_dir)
        if expected_output_dir is not None:
            expected_output = Path(expected_output_dir)
            if not expected_output.is_absolute() or self.output_dir != expected_output:
                raise ValueError("observation output does not match approved output")
        if self.output_dir.exists() or self.output_dir.is_symlink():
            raise FileExistsError("observation output already exists")
        parent = self.output_dir.parent
        if not parent.is_dir():
            raise ValueError("observation parent directory must already exist")
        self.output_dir.mkdir(mode=0o700)
        _fsync_directory(parent)
        info = self.output_dir.stat()
        if (info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) & 0o077):
            raise PermissionError("observation directory must be owner-only")
        self.run_id = run_id
        self.source = source
        self.policy_digest = policy_digest
        self.runtime_identity = runtime_identity
        self.limits = limits or ObservationLimits()
        self.storage_guard = storage_guard or StorageGuard(
            StorageLimits(
                maximum_run_storage_bytes=self.limits.maximum_storage_bytes,
            )
        )
        self.started_at = datetime.now(timezone.utc)
        self.attempts = 0
        self.broker_requests = 0
        self.transport_attempts = 0
        self.saved_count = 0
        self.failed_count = 0
        self.operation_counts: dict[str, int] = {}
        self.operation_sequence: list[str] = []
        self._failed = False
        self._terminal_written = False
        self._write_manifest("RUNNING", None, 0)

    @staticmethod
    def _utc(value: datetime) -> str:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("observation timestamp must be timezone-aware")
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")

    @staticmethod
    def _canonical(value: object) -> bytes:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    def _measured_bytes(self) -> int:
        total = 0
        for name in (
            self._OBSERVATIONS_FILE,
            self._MANIFEST_FILE,
            self._MANIFEST_TEMP_FILE,
        ):
            path = self.output_dir / name
            try:
                total += path.stat().st_size
            except FileNotFoundError:
                pass
        return total

    def _write_manifest(self, status: str, reason: str | None, attempts: int) -> dict:
        observations = self.output_dir / self._OBSERVATIONS_FILE
        payload_digest = (
            hashlib.sha256(observations.read_bytes()).hexdigest()
            if observations.exists() else hashlib.sha256(b"").hexdigest()
        )
        manifest = {
            "schema_version": 1,
            "run_id": self.run_id,
            "runtime_identity": self.runtime_identity,
            "policy_digest": self.policy_digest,
            "source": self.source,
            "status": status,
            "started_at": self._utc(self.started_at),
            "ended_at": (
                self._utc(datetime.now(timezone.utc)) if status != "RUNNING" else None
            ),
            "attempts": attempts,
            "broker_requests": self.broker_requests,
            "transport_attempts": self.transport_attempts,
            "operation_counts": dict(sorted(self.operation_counts.items())),
            "saved_count": self.saved_count,
            "failed_count": self.failed_count,
            "termination_reason": reason,
            "files": {
                self._OBSERVATIONS_FILE: {
                    "bytes": observations.stat().st_size if observations.exists() else 0,
                    "sha256": payload_digest,
                },
            },
        }
        manifest["manifest_digest"] = hashlib.sha256(
            self._canonical(manifest)
        ).hexdigest()
        encoded = self._canonical(manifest) + b"\n"
        self.storage_guard.check(self.output_dir, self._measured_bytes() + len(encoded))
        temp = self.output_dir / self._MANIFEST_TEMP_FILE
        with temp.open("xb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, self.output_dir / self._MANIFEST_FILE)
        _fsync_directory(self.output_dir)
        return manifest

    def append(
        self,
        *,
        operation: str,
        provider: str,
        pair: str,
        raw_payload: bytes,
        normalized_payload: dict | None,
        source_timestamp: str | None,
        received_at: datetime,
        availability_at: datetime,
        schema_identity: str,
        adapter_version: str,
        validation_result: str,
    ) -> Result[dict]:
        if self._failed:
            return Result(None, "HALTED", "observation store has failed")
        if (not isinstance(raw_payload, bytes)
                or len(raw_payload) > self.limits.maximum_response_bytes
                or self.source not in {"MOCK", "PUBLIC"}
                or provider != ("mock" if self.source == "MOCK" else "bitbank")):
            self.failed_count += 1
            self._failed = True
            return Result(None, "INVALID_INPUT", "observation provenance or raw payload is invalid")
        try:
            received = self._utc(received_at)
            available = self._utc(availability_at)
            if not schema_identity or not adapter_version or not validation_result:
                raise ValueError
            raw_digest = hashlib.sha256(raw_payload).hexdigest()
            normalized_bytes = (
                None if normalized_payload is None else self._canonical(normalized_payload)
            )
            normalized_digest = (
                None if normalized_bytes is None
                else hashlib.sha256(normalized_bytes).hexdigest()
            )
            observation_id = hashlib.sha256(
                f"{self.run_id}:{self.saved_count + 1}:{raw_digest}".encode()
            ).hexdigest()
            row = {
                "run_id": self.run_id,
                "observation_id": observation_id,
                "provider": provider,
                "pair": pair,
                "operation": operation,
                "ingestion_timestamp": self._utc(datetime.now(timezone.utc)),
                "source_timestamp": source_timestamp,
                "received_timestamp": received,
                "availability_timestamp": available,
                "raw_payload": raw_payload.decode("utf-8"),
                "raw_payload_digest": raw_digest,
                "normalized_payload": normalized_payload,
                "normalized_payload_digest": normalized_digest,
                "schema_identity": schema_identity,
                "adapter_version": adapter_version,
                "validation_result": validation_result,
                "observation_source": self.source,
            }
            encoded = self._canonical(row) + b"\n"
            self.storage_guard.check(
                self.output_dir, self._measured_bytes() + len(encoded)
            )
            observations = self.output_dir / self._OBSERVATIONS_FILE
            created = not observations.exists()
            with observations.open("ab") as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
            if created:
                _fsync_directory(self.output_dir)
        except (OSError, ValueError, TypeError) as exc:
            self.failed_count += 1
            self._failed = True
            return Result(None, "STORAGE_ERROR", type(exc).__name__)
        self.saved_count += 1
        self.operation_counts[operation] = self.operation_counts.get(operation, 0) + 1
        self.operation_sequence.append(operation)
        return Result(row)

    def record_failure(self, operation: str) -> None:
        self.failed_count += 1
        self.operation_counts[operation] = self.operation_counts.get(operation, 0) + 1
        self._failed = True

    def finish(
        self,
        *,
        reason: str,
        attempts: int,
        broker_requests: int,
        transport_attempts: int,
        expected_operations: tuple[str, ...],
    ) -> dict:
        if self._terminal_written:
            raise RuntimeError("observation manifest is already terminal")
        if not isinstance(attempts, int) or isinstance(attempts, bool) or attempts < 0:
            raise ValueError("attempt count is invalid")
        if any(
            not isinstance(count, int) or isinstance(count, bool) or count < 0
            for count in (broker_requests, transport_attempts)
        ):
            raise ValueError("broker and transport counts are invalid")
        self.attempts = attempts
        self.broker_requests = broker_requests
        self.transport_attempts = transport_attempts
        complete = (
            reason == "REQUEST_BUDGET_EXHAUSTED"
            and attempts == self.limits.maximum_http_attempts
            and broker_requests == attempts
            and transport_attempts == attempts
            and self.saved_count == attempts
            and self.failed_count == 0
            and not self._failed
            and len(expected_operations) == attempts
            and tuple(self.operation_sequence) == expected_operations
        )
        status = "COMPLETE" if complete else "INCOMPLETE"
        terminal_reason = (
            reason
            if complete or reason != "REQUEST_BUDGET_EXHAUSTED"
            else "OBSERVATION_INTEGRITY_MISMATCH"
        )
        manifest = self._write_manifest(status, terminal_reason, attempts)
        self._terminal_written = True
        return manifest


def run_mock_observation(
    *,
    output_dir: Path,
    run_id: str,
    max_requests: int,
    max_duration_seconds: float,
    app_root: Path,
    python: str,
    bubblewrap: str,
    runtime_files: tuple[Path, ...],
    maximum_storage_bytes: int | None = None,
) -> dict:
    """Run the fixed Mock Observation Worker inside an actual Bubblewrap runtime."""
    import base64
    import tempfile
    from dataclasses import replace

    from .activation import _no_duplicate_keys
    from .public_policy import PublicPolicy
    from .public_data import normalize

    base_profile = ObservationProfile.initial_public_observation()
    profile, limits = _mock_observation_profile(
        base_profile,
        max_requests=max_requests,
        max_duration_seconds=max_duration_seconds,
        maximum_storage_bytes=maximum_storage_bytes,
        replace=replace,
    )
    _validate_observation_output(output_dir)
    started_at = time.monotonic()
    startup_deadline = min(
        started_at + limits.maximum_duration_seconds,
        started_at + _RUNTIME_STARTUP_TIMEOUT_SECONDS,
    )
    budget = ObservationBudget(limits, started_at=started_at)
    policy = PublicPolicy()
    transport = _MockObservationTransport(budget, _mock_public_payloads())
    with tempfile.TemporaryDirectory(prefix="oikos-observe-runtime-") as temp_dir:
        context = _start_mock_runtime(
            root=Path(temp_dir),
            app_root=app_root,
            python=python,
            bubblewrap=bubblewrap,
            runtime_files=runtime_files,
            policy=policy,
            transport=transport,
            max_requests=max_requests,
            limits=limits,
            startup_deadline=startup_deadline,
        )
        store = None
        expected_operations = tuple(
            profile.operations[index % len(profile.operations)]
            for index in range(max_requests)
        )
        try:
            context.identity = _wait_for_runtime_identity(
                context.server,
                context.worker,
                deadline=min(
                    started_at + limits.maximum_duration_seconds,
                    startup_deadline,
                ),
            )
            store = ObservationStore(
                output_dir,
                run_id=run_id,
                source="MOCK",
                policy_digest=policy.digest,
                runtime_identity=context.identity.digest,
                limits=limits,
            )
            stdout, stderr, reason = _collect_mock_worker_output(
                context.worker,
                started_at=started_at,
                maximum_duration_seconds=limits.maximum_duration_seconds,
            )
            _store_worker_rows(
                stdout,
                store=store,
                profile=profile,
                policy=policy,
                expected_receipts=context.server.response_receipts,
                base64_module=base64,
                normalize=normalize,
                no_duplicate_keys=_no_duplicate_keys,
            )
            if context.server_errors:
                reason = "BROKER_ERROR"
                store.record_failure("broker")
            if context.worker.returncode != 0 and reason == "REQUEST_BUDGET_EXHAUSTED":
                reason = "WORKER_ERROR"
            context.close()
            manifest = store.finish(
                reason=reason,
                attempts=budget.attempts,
                broker_requests=context.server.requests,
                transport_attempts=transport.calls,
                expected_operations=expected_operations,
            )
            return {
                "manifest": manifest,
                "transport_attempts": transport.calls,
                "broker_requests": context.server.requests,
                "elapsed_seconds": time.monotonic() - started_at,
                "worker_returncode": context.worker.returncode,
                "worker_stdout": stdout,
                "worker_stderr": stderr,
                "runtime_identity": context.identity.digest,
            }
        except BaseException as exc:
            _handle_observation_failure(
                store,
                context,
                budget=budget,
                transport=transport,
                expected_operations=expected_operations,
                cause=exc,
            )
            raise
        finally:
            context.close()


def run_public_observation(
    *,
    output_dir: Path,
    run_id: str,
    max_requests: int,
    max_duration_seconds: float,
    app_root: Path,
    python: str,
    bubblewrap: str,
    runtime_files: tuple[Path, ...],
    maximum_storage_bytes: int | None = None,
    _controlled_responses: dict[str, bytes] | None = None,
    _approval_provider=None,
    _session_authority=None,
    _session_approval=None,
    _session_deadline: float | None = None,
    _session_run_number: int | None = None,
    _session_reserved_run_output_dir: Path | None = None,
    _session_reserved_attempts: int | None = None,
    _session_reserved_storage_bytes: int | None = None,
) -> dict:
    """Run the guarded PUBLIC source path; controlled bytes are test-only."""
    import base64
    import tempfile
    from dataclasses import replace

    from .activation import _no_duplicate_keys
    from .public_data import HTTPSPublicTransport, normalize
    from .public_policy import PublicPolicy

    profile = ObservationProfile.initial_public_observation()
    profile, limits = _mock_observation_profile(
        profile,
        max_requests=max_requests,
        max_duration_seconds=max_duration_seconds,
        maximum_storage_bytes=maximum_storage_bytes,
        replace=replace,
    )
    _validate_observation_output(output_dir)
    started_at = time.monotonic()
    absolute_deadline = started_at + limits.maximum_duration_seconds
    if _session_authority is not None:
        if _session_deadline is None or _session_approval is None:
            raise PermissionError("OWNER_APPROVAL_REQUIRED: session deadline is missing")
        absolute_deadline = min(
            absolute_deadline,
            _session_deadline,
            _session_approval.expires_at,
        )
    startup_deadline = min(
        started_at + limits.maximum_duration_seconds,
        started_at + _RUNTIME_STARTUP_TIMEOUT_SECONDS,
        absolute_deadline,
    )
    budget = ObservationBudget(
        limits,
        started_at=started_at,
        absolute_deadline=absolute_deadline,
    )
    policy = PublicPolicy()
    transport = (
        HTTPSPublicTransport(policy, budget=budget)
        if _controlled_responses is None
        else _ControlledPublicObservationTransport(budget, _controlled_responses)
    )
    store_holder: list[ObservationStore | None] = [None]

    def authorize_runtime(context):
        identity = context.identity
        if identity is None or not identity.is_current():
            raise RuntimeError(
                "RUNTIME_BOUNDARY_UNAVAILABLE: "
                f"broker={None if identity is None else identity.broker_pid}; "
                f"sandbox={None if identity is None else identity.sandbox_pid}; "
                f"worker_exit={context.worker.poll()}"
            )
        authority = OwnerApprovalAuthority(
            identity,
            profile,
            run_id=run_id,
            output_dir=_resolve_observation_output_path(output_dir),
        )
        if _session_authority is not None:
            if (
                _session_deadline is None
                or _session_run_number is None
                or _session_reserved_run_output_dir is None
                or _session_reserved_attempts is None
                or _session_reserved_storage_bytes is None
            ):
                approval = None
            else:
                approval = authority.approve_from_collection_session(
                    _session_authority,
                    _session_approval,
                    session_deadline=_session_deadline,
                    run_number=_session_run_number,
                    reserved_run_output_dir=_session_reserved_run_output_dir,
                    reserved_maximum_attempts=_session_reserved_attempts,
                    reserved_maximum_storage_bytes=_session_reserved_storage_bytes,
                )
        elif _approval_provider is None:
            approval = authority.confirm_from_terminal(
                timeout_seconds=min(
                    30.0,
                    budget.remaining_seconds(now=time.monotonic()),
                )
            )
        else:
            approval = _approval_provider(authority, identity, profile)
        if approval is None:
            raise PermissionError("OWNER_APPROVAL_REQUIRED: approval was absent")
        if not identity.is_current():
            raise PermissionError("RUNTIME_BOUNDARY_UNAVAILABLE: runtime expired")
        if not authority.verifies(approval):
            raise PermissionError("OWNER_APPROVAL_REQUIRED: approval binding failed")
        if approval.expires_at <= time.monotonic():
            raise PermissionError("OWNER_APPROVAL_REQUIRED: approval expired")
        guard = RuntimeBoundEgressGuard(
            identity,
            approval,
            authority=authority,
            profile=profile,
        )
        first_path = f"/{profile.pair}/{profile.operations[0]}"
        if not guard.allow_https("GET", profile.host, first_path):
            raise PermissionError("OWNER_APPROVAL_REQUIRED")
        transport.boundary = guard
        policy.boundary_verified = True
        context.identity = identity
        context.server.runtime_identity = identity
        store_holder[0] = ObservationStore(
            output_dir,
            run_id=run_id,
            source="PUBLIC",
            policy_digest=policy.digest,
            runtime_identity=identity.digest,
            limits=limits,
            expected_output_dir=Path(approval.output_dir),
        )

    expected_operations = tuple(
        profile.operations[index % len(profile.operations)]
        for index in range(max_requests)
    )
    with tempfile.TemporaryDirectory(prefix="oikos-observe-runtime-") as temp_dir:
        try:
            context = _start_mock_runtime(
                root=Path(temp_dir),
                app_root=app_root,
                python=python,
                bubblewrap=bubblewrap,
                runtime_files=runtime_files,
                policy=policy,
                transport=transport,
                max_requests=max_requests,
                limits=limits,
                startup_deadline=startup_deadline,
                worker_source="PUBLIC",
                before_worker_release=authorize_runtime,
            )
        except BaseException as exc:
            _finish_incomplete_after_error(
                store_holder[0],
                attempts=budget.attempts,
                broker_requests=0,
                transport_attempts=getattr(transport, "calls", 0),
                expected_operations=expected_operations,
                cause=exc,
            )
            raise
        store = store_holder[0]
        try:
            stdout, stderr, reason = _collect_mock_worker_output(
                context.worker,
                started_at=started_at,
                maximum_duration_seconds=limits.maximum_duration_seconds,
                absolute_deadline=budget.deadline,
                stop_active_transport=lambda: _stop_active_transport(transport),
                runtime_is_current=lambda: (
                    context.identity is not None and context.identity.is_current()
                ),
            )
            if time.monotonic() >= budget.deadline:
                reason = "DEADLINE_EXCEEDED"
            _store_worker_rows(
                stdout,
                store=store,
                profile=profile,
                policy=policy,
                expected_receipts=context.server.response_receipts,
                base64_module=base64,
                normalize=normalize,
                no_duplicate_keys=_no_duplicate_keys,
                source="PUBLIC",
            )
            if context.server_errors:
                reason = "BROKER_ERROR"
                store.record_failure("broker")
            if context.worker.returncode != 0 and reason == "REQUEST_BUDGET_EXHAUSTED":
                reason = "WORKER_ERROR"
            context.close()
            attempts = getattr(transport, "calls", 0)
            manifest = store.finish(
                reason=reason,
                attempts=budget.attempts,
                broker_requests=context.server.requests,
                transport_attempts=attempts,
                expected_operations=expected_operations,
            )
            return {
                "manifest": manifest,
                "transport_attempts": attempts,
                "broker_requests": context.server.requests,
                "elapsed_seconds": time.monotonic() - started_at,
                "worker_returncode": context.worker.returncode,
                "worker_stdout": stdout,
                "worker_stderr": stderr,
                "runtime_identity": context.identity.digest,
            }
        except BaseException as exc:
            _handle_observation_failure(
                store,
                context,
                budget=budget,
                transport=transport,
                expected_operations=expected_operations,
                cause=exc,
            )
            raise
        finally:
            context.close()


def _finish_incomplete_after_error(
    store: ObservationStore | None,
    *,
    attempts: int,
    broker_requests: int,
    transport_attempts: int,
    expected_operations: tuple[str, ...],
    cause: BaseException,
) -> None:
    if store is None or store._terminal_written:
        return
    store.record_failure("worker")
    try:
        store.finish(
            reason="WORKER_ERROR",
            attempts=attempts,
            broker_requests=broker_requests,
            transport_attempts=transport_attempts,
            expected_operations=expected_operations,
        )
    except Exception as persist_error:
        raise RuntimeError(
            "TERMINAL_MANIFEST_PERSIST_FAILED: "
            f"cause={type(cause).__name__}; persistence={type(persist_error).__name__}"
        ) from persist_error


def _handle_observation_failure(
    store: ObservationStore | None,
    context: _MockRuntimeContext,
    *,
    budget: ObservationBudget,
    transport: _MockObservationTransport,
    expected_operations: tuple[str, ...],
    cause: BaseException,
) -> None:
    failures = []
    try:
        context.close()
    except BaseException as exc:
        failures.append(("cleanup", exc))
    if store is not None and not store._terminal_written:
        try:
            _finish_incomplete_after_error(
                store,
                attempts=budget.attempts,
                broker_requests=context.server.requests,
                transport_attempts=transport.calls,
                expected_operations=expected_operations,
                cause=cause,
            )
        except BaseException as exc:
            failures.append(("persistence", exc))
    if failures:
        details = "; ".join(
            f"{kind}={type(exc).__name__}" for kind, exc in failures
        )
        raise RuntimeError(
            f"OBSERVATION_FAILURE_UNRESOLVED: cause={type(cause).__name__}; {details}"
        ) from failures[0][1]


def _mock_observation_profile(
    base_profile: ObservationProfile,
    *,
    max_requests: int,
    max_duration_seconds: float,
    maximum_storage_bytes: int | None = None,
    replace,
) -> tuple[ObservationProfile, ObservationLimits]:
    if (isinstance(max_requests, bool) or not isinstance(max_requests, int)
            or not 1 <= max_requests <= base_profile.limits.maximum_http_attempts
            or isinstance(max_duration_seconds, bool)
            or not isinstance(max_duration_seconds, (int, float))
            or not math.isfinite(max_duration_seconds)
            or not 0 < max_duration_seconds <= base_profile.limits.maximum_duration_seconds):
        raise ValueError("observation request or duration limit is invalid")
    storage_limit = (
        base_profile.limits.maximum_storage_bytes
        if maximum_storage_bytes is None else maximum_storage_bytes
    )
    if (isinstance(storage_limit, bool) or not isinstance(storage_limit, int)
            or not 1 <= storage_limit <= base_profile.limits.maximum_storage_bytes):
        raise ValueError("observation storage limit is invalid")
    limits = replace(
        base_profile.limits,
        maximum_http_attempts=max_requests,
        maximum_duration_seconds=float(max_duration_seconds),
        maximum_storage_bytes=storage_limit,
    )
    return replace(base_profile, limits=limits), limits


def _validate_observation_output(output_dir: Path) -> None:
    requested = Path(output_dir)
    if requested.is_symlink():
        raise FileExistsError("observation output must not be a symlink")
    output = requested.resolve()
    root = Path.cwd().resolve()
    if output == root or not output.is_relative_to(root):
        raise ValueError("observation output must stay within the current working directory")
    if output.exists() or output.is_symlink():
        raise FileExistsError("observation output already exists")
    if not output.parent.is_dir():
        raise ValueError("observation output parent must already exist")


class _MockObservationTransport:
    offline_fixture = True

    def __init__(self, budget: ObservationBudget, responses: dict[str, bytes]):
        self.budget = budget
        self.responses = responses
        self.calls = 0

    def get(self, request, *, timeout_seconds, max_response_bytes):
        if timeout_seconds <= 0:
            return Result(None, "INVALID_INPUT", "timeout must be positive")
        attempt = self.budget.begin_attempt(now=time.monotonic())
        if not attempt.ok:
            return Result(None, attempt.code, attempt.reason)
        self.calls += 1
        payload = self.responses.get(request.path)
        if payload is None:
            return Result(None, "REQUEST_REJECTED", "operation is not in mock profile")
        if len(payload) > max_response_bytes:
            return Result(None, "RESPONSE_TOO_LARGE", "mock payload exceeds response limit")
        return Result(payload)


class _ControlledPublicObservationTransport:
    """Networkless transport double used only to verify the PUBLIC source path."""

    def __init__(self, budget: ObservationBudget, responses: dict[str, bytes]):
        if not isinstance(responses, dict) or any(
            path not in {
                "/btc_jpy/ticker",
                "/btc_jpy/depth",
                "/btc_jpy/circuit_break_info",
            }
            or not isinstance(payload, bytes)
            or len(payload) > budget.limits.maximum_response_bytes
            for path, payload in responses.items()
        ):
            raise ValueError("controlled public responses are invalid")
        self.budget = budget
        self.responses = dict(responses)
        self.boundary = None
        self.calls = 0

    def get(self, request, *, timeout_seconds, max_response_bytes):
        if (self.boundary is None
                or not self.boundary.allow_https(
                    request.method, request.host, request.path
                )):
            return Result(None, "PAPER_BLOCKED", "runtime guard rejected request")
        if timeout_seconds <= 0:
            return Result(None, "INVALID_INPUT", "timeout must be positive")
        attempt = self.budget.begin_attempt(now=time.monotonic())
        if not attempt.ok:
            return Result(None, attempt.code, attempt.reason)
        self.calls += 1
        payload = self.responses.get(request.path)
        if payload is None:
            return Result(None, "REQUEST_REJECTED", "controlled response is unavailable")
        if len(payload) > max_response_bytes:
            return Result(None, "RESPONSE_TOO_LARGE", "response exceeds configured limit")
        return Result(payload)


@dataclass
class _MockRuntimeContext:
    server: object
    worker: object
    server_thread: object
    server_errors: list[Exception]
    identity: RuntimeIdentity | None
    transport: object = None
    closed: bool = False
    cleanup_error: RuntimeError | None = None

    def close(self) -> None:
        if self.closed:
            return
        cleanup_errors = []
        try:
            _stop_active_transport(self.transport)
        except Exception as exc:
            cleanup_errors.append(exc)
        try:
            if self.worker.poll() is None:
                _stop_worker_and_collect(self.worker)
        except Exception as exc:
            cleanup_errors.append(exc)
        for cleanup in (
            lambda: self.worker.stdout.close()
            if self.worker.stdout is not None else None,
            lambda: self.worker.stderr.close()
            if self.worker.stderr is not None else None,
            self.server.close,
            lambda: self.server_thread.join(timeout=6),
        ):
            try:
                cleanup()
            except Exception as exc:
                cleanup_errors.append(exc)
        self.closed = True
        if self.server_thread.is_alive():
            cleanup_errors.append(
                RuntimeError("observation broker thread did not stop")
            )
        if cleanup_errors:
            self.cleanup_error = RuntimeError(
                "observation runtime cleanup failed: "
                + ", ".join(type(error).__name__ for error in cleanup_errors)
            )
            raise self.cleanup_error from cleanup_errors[0]


def _start_mock_runtime(
    *,
    root: Path,
    app_root: Path,
    python: str,
    bubblewrap: str,
    runtime_files: tuple[Path, ...],
    policy,
    transport,
    max_requests: int,
    limits: ObservationLimits,
    startup_deadline: float,
    worker_source: str = "MOCK",
    before_worker_release=None,
) -> _MockRuntimeContext:
    import subprocess
    import threading

    from .activation import (
        BrokerServer,
        BubblewrapRunner,
        _OBSERVATION_WORKER_ENTRYPOINT,
        discover_runtime_files,
    )

    state = root / "state"
    runtime = root / "runtime"
    state.mkdir(mode=0o700)
    runtime.mkdir(mode=0o700)
    config = {
        "max_requests": max_requests,
        "minimum_interval_milliseconds": 1000,
        "source": worker_source,
    }
    (state / "observation.json").write_text(
        json.dumps(config, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    if not runtime_files:
        runtime_files = discover_runtime_files(
            app_root,
            python,
            timeout_seconds=_remaining_seconds(startup_deadline),
        )
    server = BrokerServer(
        runtime / "broker.sock",
        policy,
        transport,
        allowed_uid=os.getuid(),
        max_requests=max_requests,
        timeout_seconds=limits.request_timeout_seconds,
        max_response_bytes=limits.maximum_response_bytes,
        minimum_interval_seconds=limits.minimum_request_interval_seconds,
        allow_runtime_probe=(worker_source == "PUBLIC"),
    )
    runner = BubblewrapRunner(
        bubblewrap,
        python,
        app_root,
        state,
        runtime,
        runtime_files=runtime_files,
        entrypoint=_OBSERVATION_WORKER_ENTRYPOINT,
    )
    server.open()
    session_id = secrets.token_hex(16)
    worker_holder: list[subprocess.Popen[str] | None] = [None]
    server_errors: list[Exception] = []
    server_thread = threading.Thread(
        target=_serve_mock_requests,
        args=(server, max_requests, server_errors),
    )
    server.runtime_identity_factory = _runtime_identity_factory(
        worker_holder,
        session_id=session_id,
        app_root=app_root,
        policy=policy,
        socket_path=runtime / "broker.sock",
        runner=runner,
    )
    thread_started = False
    worker = None
    context = None
    try:
        _remaining_seconds(startup_deadline)
        worker = runner.start_probe()
        worker_holder[0] = worker
        server_thread.start()
        thread_started = True
        context = _MockRuntimeContext(
            server,
            worker,
            server_thread,
            server_errors,
            identity=None,
            transport=transport,
        )
        if worker_source == "PUBLIC":
            context.identity = _wait_for_runtime_identity(
                server,
                worker,
                deadline=startup_deadline,
            )
        if before_worker_release is not None:
            before_worker_release(context)
        _remaining_seconds(startup_deadline)
        ready_path = runtime / "launcher.ready"
        with ready_path.open("x", encoding="ascii") as handle:
            handle.write(session_id)
            handle.flush()
            os.fsync(handle.fileno())
        _remaining_seconds(startup_deadline)
        return context
    except BaseException:
        try:
            abort_path = runtime / "launcher.abort"
            with abort_path.open("x", encoding="ascii") as handle:
                handle.write("abort")
        except OSError:
            pass
        if context is not None:
            context.close()
        elif worker is not None:
            _stop_worker_and_collect(worker)
            server.close()
            if thread_started:
                server_thread.join(timeout=6)
        else:
            server.close()
            if thread_started:
                server_thread.join(timeout=6)
        if thread_started and server_thread.is_alive():
            raise RuntimeError("observation broker thread did not stop during startup cleanup")
        raise


def _runtime_identity_factory(
    worker_holder,
    *,
    session_id: str,
    app_root: Path,
    policy,
    socket_path: Path,
    runner,
):
    def capture_runtime(peer_pid: int) -> RuntimeIdentity:
        worker = worker_holder[0]
        if worker is None or peer_pid not in _process_descendants(worker.pid):
            raise RuntimeError("broker peer is not a launched worker descendant")
        identity = RuntimeIdentity.capture(
            session_id=session_id,
            application_identity=_application_digest(app_root),
            policy_digest=policy.digest,
            broker_pid=os.getpid(),
            sandbox_pid=peer_pid,
            socket_path=socket_path,
            mount_configuration=tuple(runner.command()),
        )
        if not identity.is_current():
            raise RuntimeError("runtime identity did not prove active isolation")
        return identity

    return capture_runtime


def _serve_mock_requests(server, max_requests: int, errors: list[Exception]) -> None:
    try:
        server.serve_requests(max_requests)
    except (OSError, RuntimeError, ValueError, TypeError) as exc:
        errors.append(exc)


def _wait_for_runtime_identity(server, worker, *, deadline: float) -> RuntimeIdentity:
    while (server.runtime_identity is None
           and worker.poll() is None
           and time.monotonic() < deadline):
        time.sleep(0.01)
    if server.runtime_identity is None or time.monotonic() >= deadline:
        stdout, stderr = _stop_worker_and_collect(worker)
        raise RuntimeError(
            "RUNTIME_BOUNDARY_UNAVAILABLE: "
            f"exit={worker.returncode}; stderr={stderr.strip()}; stdout={stdout.strip()}"
        )
    return server.runtime_identity


def _collect_mock_worker_output(
    worker,
    *,
    started_at: float,
    maximum_duration_seconds: float,
    absolute_deadline: float | None = None,
    stop_active_transport=None,
    runtime_is_current=None,
):
    import subprocess

    deadline = started_at + maximum_duration_seconds
    if absolute_deadline is not None:
        deadline = min(deadline, absolute_deadline)
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if stop_active_transport is not None:
                stop_active_transport()
            try:
                stdout, stderr = worker.communicate(timeout=0)
            except subprocess.TimeoutExpired:
                pass
            else:
                return stdout, stderr, "DEADLINE_EXCEEDED"
            stdout, stderr = _stop_worker_and_collect(worker)
            return stdout, stderr, "DEADLINE_EXCEEDED"
        try:
            stdout, stderr = worker.communicate(timeout=min(remaining, 0.1))
        except subprocess.TimeoutExpired:
            if runtime_is_current is not None and not runtime_is_current():
                if stop_active_transport is not None:
                    stop_active_transport()
                stdout, stderr = _stop_worker_and_collect(worker)
                return stdout, stderr, "RUNTIME_INVALID"
            continue
        if time.monotonic() >= deadline:
            return stdout, stderr, "DEADLINE_EXCEEDED"
        reason = "REQUEST_BUDGET_EXHAUSTED" if worker.returncode == 0 else "WORKER_ERROR"
        return stdout, stderr, reason


def _stop_active_transport(transport) -> None:
    stop_active = getattr(transport, "stop_active", None)
    if stop_active is None:
        return
    if not stop_active(grace_seconds=0.25, force_seconds=1.0):
        raise RuntimeError("HTTPS communication process did not stop or reap")


def _stop_worker_and_collect(worker) -> tuple[str, str]:
    import subprocess

    if worker.poll() is None:
        worker.terminate()
    try:
        return worker.communicate(timeout=_WORKER_STOP_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired:
        worker.kill()
    try:
        return worker.communicate(timeout=_WORKER_STOP_TIMEOUT_SECONDS)
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError("observation worker did not stop after kill") from exc


def _remaining_seconds(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("observation startup deadline expired")
    return remaining


def _store_worker_rows(
    stdout: str,
    *,
    store: ObservationStore,
    profile: ObservationProfile,
    policy,
    expected_receipts,
    base64_module,
    normalize,
    no_duplicate_keys,
    source: str = "MOCK",
) -> None:
    lines = stdout.splitlines()
    for index, line in enumerate(lines):
        if index >= len(expected_receipts):
            store.record_failure("unknown")
            continue
        try:
            row = json.loads(line)
        except ValueError:
            store.record_failure("unknown")
            continue
        _store_worker_row(
            row,
            store=store,
            profile=profile,
            policy=policy,
            expected_receipt=expected_receipts[index],
            base64_module=base64_module,
            normalize=normalize,
            no_duplicate_keys=no_duplicate_keys,
            source=source,
        )
    if len(lines) != len(expected_receipts):
        for receipt in expected_receipts[len(lines):]:
            store.record_failure(receipt.operation)


def _store_worker_row(
    row: dict,
    *,
    store: ObservationStore,
    profile: ObservationProfile,
    policy,
    expected_receipt,
    base64_module,
    normalize,
    no_duplicate_keys,
    source: str = "MOCK",
) -> None:
    if not isinstance(row, dict):
        store.record_failure("unknown")
        return
    operation = row.get("operation", "unknown")
    if (operation not in profile.operations
            or not isinstance(row.get("raw_payload_b64"), str)):
        store.record_failure(operation)
        return
    try:
        raw_payload = base64_module.b64decode(row["raw_payload_b64"], validate=True)
        received_at = _parse_worker_receipt(
            row,
            operation,
            raw_payload,
            expected_receipt=expected_receipt,
        )
        payload = json.loads(
            raw_payload.decode("utf-8"),
            object_pairs_hook=no_duplicate_keys,
        )
        normalized = normalize(
            payload,
            received_at,
            operation=operation,
            provider="mock" if source == "MOCK" else "bitbank",
        )
        if normalized.value is None or normalized.code not in {"OK", "NO_TRADE"}:
            store.record_failure(operation)
            return
        normalized_payload = _observation_jsonable(dict(normalized.value))
        store.append(
            operation=operation,
            provider="mock" if source == "MOCK" else "bitbank",
            pair=profile.pair,
            raw_payload=raw_payload,
            normalized_payload=normalized_payload,
            source_timestamp=normalized_payload.get("source_timestamp"),
            received_at=received_at,
            availability_at=received_at,
            schema_identity=policy.identity["api_schema_id"],
            adapter_version=policy.identity["adapter_version"],
            validation_result=normalized.code,
        )
    except (ValueError, TypeError):
        store.record_failure(operation)


def _parse_worker_receipt(
    row: dict,
    operation: str,
    raw_payload: bytes,
    *,
    expected_receipt,
) -> datetime:
    raw_timestamp = row.get("received_at")
    digest = row.get("raw_payload_digest")
    if (row.get("receipt_operation") != operation
            or expected_receipt.operation != operation
            or not isinstance(raw_timestamp, str)
            or not isinstance(digest, str)
            or hashlib.sha256(raw_payload).hexdigest() != digest
            or digest != expected_receipt.raw_payload_digest):
        raise ValueError("worker receipt does not match its operation or payload")
    try:
        received_at = datetime.fromisoformat(
            raw_timestamp[:-1] + "+00:00"
            if raw_timestamp.endswith("Z")
            else raw_timestamp
        )
    except ValueError as exc:
        raise ValueError("worker receipt timestamp is invalid") from exc
    if (received_at.tzinfo is None
            or received_at.utcoffset() != timedelta(0)
            or received_at > datetime.now(timezone.utc) + timedelta(seconds=1)
            or received_at != expected_receipt.received_at):
        raise ValueError("worker receipt timestamp must be a current UTC instant")
    return received_at


def _application_digest(app_root: Path) -> str:
    digest = hashlib.sha256()
    for name in (
        "activation.py",
        "observation.py",
        "observation_worker.py",
        "public_data.py",
        "public_policy.py",
    ):
        digest.update(name.encode())
        digest.update((Path(app_root) / "oikos" / name).read_bytes())
    return digest.hexdigest()


def _process_descendants(root_pid: int) -> tuple[int, ...]:
    found: list[int] = []
    pending = [root_pid]
    seen = {root_pid}
    while pending:
        parent_pid = pending.pop()
        try:
            children = Path(
                f"/proc/{parent_pid}/task/{parent_pid}/children"
            ).read_text(encoding="ascii").split()
        except OSError:
            continue
        for raw_pid in children:
            try:
                child_pid = int(raw_pid)
            except ValueError:
                continue
            if child_pid in seen:
                continue
            seen.add(child_pid)
            found.append(child_pid)
            pending.append(child_pid)
    return tuple(found)


def _observation_jsonable(value):
    from decimal import Decimal
    from datetime import datetime

    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
    if is_dataclass(value):
        return _observation_jsonable(asdict(value))
    if isinstance(value, dict):
        return {str(key): _observation_jsonable(item) for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_observation_jsonable(item) for item in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    raise TypeError("normalized observation contains an unsupported value")


def _mock_public_payloads() -> dict[str, bytes]:
    now_ms = int(time.time() * 1000)
    payloads = {
        "/btc_jpy/ticker": {
            "success": 1,
            "data": {
                "sell": "101",
                "buy": "100",
                "high": "110",
                "low": "90",
                "open": "95",
                "last": "100.5",
                "vol": "12.3",
                "timestamp": now_ms,
            },
        },
        "/btc_jpy/depth": {
            "success": 1,
            "data": {
                "asks": [["101", "0.3"]],
                "bids": [["100", "0.2"]],
                "timestamp": now_ms,
                "sequenceId": "mock-seq-1",
            },
        },
        "/btc_jpy/circuit_break_info": {
            "success": 1,
            "data": {
                "mode": "NONE",
                "estimated_itayose_price": None,
                "estimated_itayose_amount": None,
                "itayose_upper_price": None,
                "itayose_lower_price": None,
                "upper_trigger_price": None,
                "lower_trigger_price": None,
                "fee_type": "normal",
                "reopen_timestamp": None,
                "timestamp": now_ms,
            },
        },
    }
    return {
        path: json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
        for path, value in payloads.items()
    }
