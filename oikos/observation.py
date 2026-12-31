from __future__ import annotations

from dataclasses import asdict, dataclass, is_dataclass
from datetime import datetime, timezone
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

from .activation import StorageGuard, StorageLimits
from .domain import Result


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

    def __init__(self, limits: ObservationLimits, *, started_at: float):
        if (isinstance(started_at, bool) or not isinstance(started_at, (int, float))
                or started_at < 0):
            raise ValueError("start time must be a nonnegative monotonic value")
        self.limits = limits
        self.started_at = float(started_at)
        self.attempts = 0
        self._last_attempt_at: float | None = None

    @property
    def deadline(self) -> float:
        return self.started_at + self.limits.maximum_duration_seconds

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

    def __init__(self, identity: RuntimeIdentity, profile: ObservationProfile):
        self.identity = identity
        self.profile = profile
        self._key = secrets.token_bytes(32)

    @staticmethod
    def _payload(approval: OwnerApproval) -> bytes:
        return json.dumps(
            {
                "runtime_digest": approval.runtime_digest,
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

    def confirm_from_terminal(self) -> OwnerApproval | None:
        if not self.identity.is_current():
            return None
        expected = f"AUTHORIZE {self.identity.digest[:16]}"
        try:
            descriptor = os.open("/dev/tty", os.O_RDWR | os.O_NOCTTY)
        except OSError:
            return None
        with os.fdopen(descriptor, "r+", encoding="utf-8") as terminal:
            terminal.write(
                "Public Observation approval request\n"
                f"Runtime: {self.identity.digest}\n"
                f"Target: {self.profile.method} https://{self.profile.host}:"
                f"{self.profile.port}\n"
                f"Pair: {self.profile.pair}; operations: {', '.join(self.profile.operations)}\n"
                f"Maximum attempts: {self.profile.limits.maximum_http_attempts}\n"
                f"Deadline seconds: {self.profile.limits.maximum_duration_seconds:g}\n"
                f"Storage bytes: {self.profile.limits.maximum_storage_bytes}\n"
                f"To approve this exact runtime, type: {expected}\n> "
            )
            terminal.flush()
            response = terminal.readline().strip()
        if not hmac.compare_digest(response, expected):
            return None
        unsigned = OwnerApproval(
            runtime_digest=self.identity.digest,
            host=self.profile.host,
            port=self.profile.port,
            method=self.profile.method,
            paths=tuple(
                f"/{self.profile.pair}/{operation}"
                for operation in self.profile.operations
            ),
            maximum_attempts=self.profile.limits.maximum_http_attempts,
            expires_at=time.monotonic() + self.profile.limits.maximum_duration_seconds,
            maximum_storage_bytes=self.profile.limits.maximum_storage_bytes,
            signature="",
        )
        signature = hmac.new(self._key, self._payload(unsigned), hashlib.sha256).hexdigest()
        return OwnerApproval(**{**unsigned.__dict__, "signature": signature})

    def verifies(self, approval: OwnerApproval) -> bool:
        expected = hmac.new(self._key, self._payload(approval), hashlib.sha256).hexdigest()
        return hmac.compare_digest(approval.signature, expected)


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


class ObservationStore:
    """Append-only JSONL observations with a digest-bound completion manifest."""

    _RUN_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")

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
    ):
        if not isinstance(run_id, str) or not self._RUN_ID.fullmatch(run_id):
            raise ValueError("observation run id is invalid")
        if source not in {"MOCK", "PUBLIC"}:
            raise ValueError("observation source is invalid")
        if not policy_digest or not runtime_identity:
            raise ValueError("observation runtime and policy identities are required")
        self.output_dir = Path(output_dir)
        if self.output_dir.exists() or self.output_dir.is_symlink():
            raise FileExistsError("observation output already exists")
        parent = self.output_dir.parent
        if not parent.is_dir() or parent.is_symlink():
            raise ValueError("observation parent directory must already exist")
        self.output_dir.mkdir(mode=0o700)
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
        self.saved_count = 0
        self.failed_count = 0
        self.operation_counts: dict[str, int] = {}
        self._failed = False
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
        for name in ("observations.jsonl", "manifest.json", "manifest.tmp"):
            path = self.output_dir / name
            try:
                total += path.stat().st_size
            except FileNotFoundError:
                pass
        return total

    def _write_manifest(self, status: str, reason: str | None, attempts: int) -> dict:
        observations = self.output_dir / "observations.jsonl"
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
            "operation_counts": dict(sorted(self.operation_counts.items())),
            "saved_count": self.saved_count,
            "failed_count": self.failed_count,
            "termination_reason": reason,
            "files": {
                "observations.jsonl": {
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
        temp = self.output_dir / "manifest.tmp"
        with temp.open("xb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, self.output_dir / "manifest.json")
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
            with (self.output_dir / "observations.jsonl").open("ab") as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
        except (OSError, ValueError, UnicodeError, TypeError) as exc:
            self.failed_count += 1
            self._failed = True
            return Result(None, "STORAGE_ERROR", type(exc).__name__)
        self.saved_count += 1
        self.operation_counts[operation] = self.operation_counts.get(operation, 0) + 1
        return Result(row)

    def record_failure(self, operation: str) -> None:
        self.failed_count += 1
        self.operation_counts[operation] = self.operation_counts.get(operation, 0) + 1
        self._failed = True

    def finish(self, *, reason: str, attempts: int) -> dict:
        if not isinstance(attempts, int) or isinstance(attempts, bool) or attempts < 0:
            raise ValueError("attempt count is invalid")
        self.attempts = attempts
        status = (
            "COMPLETE"
            if not self._failed and reason == "REQUEST_BUDGET_EXHAUSTED"
            else "INCOMPLETE"
        )
        return self._write_manifest(status, reason, attempts)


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
) -> dict:
    """Run the fixed Mock Observation Worker inside an actual Bubblewrap runtime."""
    import base64
    import subprocess
    import threading
    import tempfile
    from dataclasses import replace

    from .activation import (
        BrokerServer,
        BubblewrapRunner,
        _no_duplicate_keys,
        discover_runtime_files,
    )
    from .public_policy import PublicPolicy
    from .public_data import normalize

    base_profile = ObservationProfile.initial_public_observation()
    if (isinstance(max_requests, bool) or not isinstance(max_requests, int)
            or not 1 <= max_requests <= base_profile.limits.maximum_http_attempts
            or isinstance(max_duration_seconds, bool)
            or not isinstance(max_duration_seconds, (int, float))
            or not 0 < max_duration_seconds <= base_profile.limits.maximum_duration_seconds):
        raise ValueError("observation request or duration limit is invalid")
    limits = replace(
        base_profile.limits,
        maximum_http_attempts=max_requests,
        maximum_duration_seconds=float(max_duration_seconds),
    )
    profile = replace(base_profile, limits=limits)
    output_dir = Path(output_dir)
    if output_dir.exists() or output_dir.is_symlink():
        raise FileExistsError("observation output already exists")
    if not output_dir.parent.is_dir() or output_dir.parent.is_symlink():
        raise ValueError("observation output parent must already exist")
    started_at = time.monotonic()
    budget = ObservationBudget(limits, started_at=started_at)
    policy = PublicPolicy()
    responses = _mock_public_payloads()

    class MockTransport:
        offline_fixture = True
        calls = 0

        def get(self, request, *, timeout_seconds, max_response_bytes):
            attempt = budget.begin_attempt(now=time.monotonic())
            if not attempt.ok:
                return Result(None, attempt.code, attempt.reason)
            self.calls += 1
            payload = responses.get(request.path)
            if payload is None:
                return Result(None, "REQUEST_REJECTED", "operation is not in mock profile")
            if len(payload) > max_response_bytes:
                return Result(None, "RESPONSE_TOO_LARGE", "mock payload exceeds response limit")
            return Result(payload)

    transport = MockTransport()
    result: dict | None = None
    store: ObservationStore | None = None
    server: BrokerServer | None = None
    worker: subprocess.Popen[str] | None = None
    server_thread: threading.Thread | None = None
    server_errors: list[BaseException] = []
    termination_reason = "WORKER_ERROR"
    try:
        with tempfile.TemporaryDirectory(prefix="oikos-observe-runtime-") as temp_dir:
            root = Path(temp_dir)
            state = root / "state"
            runtime = root / "runtime"
            state.mkdir(mode=0o700)
            runtime.mkdir(mode=0o700)
            config = {
                "max_requests": max_requests,
                "minimum_interval_seconds": 1.0,
            }
            (state / "observation.json").write_text(
                json.dumps(config, sort_keys=True, separators=(",", ":")),
                encoding="utf-8",
            )
            if not runtime_files:
                runtime_files = discover_runtime_files(app_root, python)
            server = BrokerServer(
                runtime / "broker.sock",
                policy,
                transport,
                allowed_uid=os.getuid(),
                max_requests=max_requests,
                timeout_seconds=limits.request_timeout_seconds,
                max_response_bytes=limits.maximum_response_bytes,
                minimum_interval_seconds=limits.minimum_request_interval_seconds,
            )
            server.open()
            runner = BubblewrapRunner(
                bubblewrap,
                python,
                app_root,
                state,
                runtime,
                runtime_files=runtime_files,
                entrypoint="observation_worker.py",
            )

            session_id = secrets.token_hex(16)
            worker_holder: list[subprocess.Popen[str] | None] = [None]

            def capture_runtime(peer_pid: int) -> RuntimeIdentity:
                launched = worker_holder[0]
                if launched is None or peer_pid not in _process_descendants(launched.pid):
                    raise RuntimeError("broker peer is not a launched worker descendant")
                identity = RuntimeIdentity.capture(
                    session_id=session_id,
                    application_identity=_application_digest(app_root),
                    policy_digest=policy.digest,
                    broker_pid=os.getpid(),
                    sandbox_pid=peer_pid,
                    socket_path=runtime / "broker.sock",
                    mount_configuration=tuple(runner.command()),
                )
                if not identity.is_current():
                    raise RuntimeError("runtime identity did not prove active isolation")
                return identity

            server.runtime_identity_factory = capture_runtime

            def serve() -> None:
                try:
                    server.serve_requests(max_requests)
                except BaseException as exc:
                    server_errors.append(exc)

            server_thread = threading.Thread(target=serve)
            server_thread.start()
            worker = runner.start_probe()
            worker_holder[0] = worker
            ready_path = runtime / "launcher.ready"
            with ready_path.open("x", encoding="ascii") as handle:
                handle.write(session_id)
                handle.flush()
                os.fsync(handle.fileno())
            identity_deadline = min(
                started_at + limits.maximum_duration_seconds,
                time.monotonic() + 5.0,
            )
            while (server.runtime_identity is None
                   and worker.poll() is None
                   and time.monotonic() < identity_deadline):
                time.sleep(0.01)
            identity = server.runtime_identity
            if identity is None:
                termination_reason = "RUNTIME_BOUNDARY_UNAVAILABLE"
                worker_stdout, worker_stderr = worker.communicate(timeout=2)
                raise RuntimeError(
                    f"{termination_reason}: exit={worker.returncode}; "
                    f"stderr={worker_stderr.strip()}; stdout={worker_stdout.strip()}"
                )
            store = ObservationStore(
                output_dir,
                run_id=run_id,
                source="MOCK",
                policy_digest=policy.digest,
                runtime_identity=identity.digest,
                limits=limits,
            )
            remaining = max(0.0, started_at + limits.maximum_duration_seconds - time.monotonic())
            try:
                stdout, stderr = worker.communicate(timeout=remaining)
            except subprocess.TimeoutExpired:
                termination_reason = "DEADLINE_EXCEEDED"
                worker.terminate()
                stdout, stderr = worker.communicate(timeout=2)
            if termination_reason != "DEADLINE_EXCEEDED" and worker.returncode == 0:
                termination_reason = "REQUEST_BUDGET_EXHAUSTED"
            elif termination_reason != "DEADLINE_EXCEEDED":
                termination_reason = "WORKER_ERROR"

            rows = []
            for line in stdout.splitlines():
                try:
                    rows.append(json.loads(line))
                except json.JSONDecodeError:
                    store.record_failure("unknown")
            for row in rows:
                operation = row.get("operation", "unknown")
                if (operation not in profile.operations
                        or not isinstance(row.get("raw_payload_b64"), str)):
                    store.record_failure(operation)
                    continue
                try:
                    raw_payload = base64.b64decode(
                        row["raw_payload_b64"], validate=True
                    )
                    payload = json.loads(
                        raw_payload.decode("utf-8"),
                        object_pairs_hook=_no_duplicate_keys,
                    )
                    received_at = datetime.now(timezone.utc)
                    normalized = normalize(
                        payload,
                        received_at,
                        operation=operation,
                        provider="mock",
                    )
                    if normalized.value is None or normalized.code not in {"OK", "NO_TRADE"}:
                        store.record_failure(operation)
                        continue
                    normalized_payload = dict(normalized.value)
                    normalized_payload = _observation_jsonable(normalized_payload)
                    source_timestamp = normalized_payload.get("source_timestamp")
                    availability_at = received_at
                    observation = store.append(
                        operation=operation,
                        provider="mock",
                        pair=profile.pair,
                        raw_payload=raw_payload,
                        normalized_payload=normalized_payload,
                        source_timestamp=source_timestamp,
                        received_at=received_at,
                        availability_at=availability_at,
                        schema_identity=policy.identity["api_schema_id"],
                        adapter_version=policy.identity["adapter_version"],
                        validation_result=normalized.code,
                    )
                except (ValueError, TypeError, UnicodeError, json.JSONDecodeError):
                    store.record_failure(operation)
            if server_errors:
                termination_reason = "BROKER_ERROR"
                store.record_failure("broker")
            if worker.returncode != 0 and termination_reason == "REQUEST_BUDGET_EXHAUSTED":
                termination_reason = "WORKER_ERROR"
            manifest = store.finish(
                reason=termination_reason,
                attempts=budget.attempts,
            )
            result = {
                "manifest": manifest,
                "transport_attempts": transport.calls,
                "broker_requests": server.requests,
                "elapsed_seconds": time.monotonic() - started_at,
                "worker_returncode": worker.returncode,
                "worker_stdout": stdout,
                "worker_stderr": stderr,
                "runtime_identity": identity.digest,
            }
    finally:
        if worker is not None and worker.poll() is None:
            worker.terminate()
            try:
                worker.wait(timeout=2)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait(timeout=2)
        if worker is not None:
            if worker.stdout is not None:
                worker.stdout.close()
            if worker.stderr is not None:
                worker.stderr.close()
        if server is not None:
            server.close()
        if server_thread is not None:
            server_thread.join(timeout=6)
    if result is None:
        raise RuntimeError(termination_reason)
    return result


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
