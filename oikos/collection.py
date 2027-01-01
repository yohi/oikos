"""Finite, foreground collection sessions composed from bounded observations."""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import math
import os
import re
import secrets
import select
import shutil
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable


_LOGGER = logging.getLogger(__name__)
_MARKET_OPERATIONS = frozenset({"ticker", "depth", "circuit_break_info"})
_OPERATION_LABEL = re.compile(r"[a-z][a-z0-9_]{0,63}\Z")


def _classify_operation(operation: object) -> str | None:
    if not isinstance(operation, str) or not _OPERATION_LABEL.fullmatch(operation):
        return None
    return "market" if operation in _MARKET_OPERATIONS else "failure"


@dataclass(frozen=True)
class SessionApproval:
    session_id: str
    source: str
    profile_digest: str
    output_dir: str
    expires_at: float
    maximum_runs: int
    maximum_total_attempts: int
    maximum_storage_bytes: int
    signature: str
    run_profile_digest: str = ""


class CollectionOwnerApprovalAuthority:
    """In-memory owner approval for one finite collection session."""

    def __init__(
        self,
        *,
        session_id: str,
        source: str,
        profile_digest: str,
        output_dir: Path,
        expires_at: float,
        maximum_runs: int,
        maximum_total_attempts: int,
        maximum_storage_bytes: int,
        application_identity: str = "oikos.collection.v1",
        policy_identity: str = "oikos.public-policy.v1",
        run_profile_digest: str = "",
        virtual_order_notice: str | None = None,
    ):
        if not isinstance(session_id, str) or not re.fullmatch(
            r"[A-Za-z0-9_-]{1,52}", session_id
        ):
            raise ValueError("collection approval session id is invalid")
        if source != "PUBLIC":
            raise ValueError("collection owner approval is only for PUBLIC source")
        if not isinstance(profile_digest, str) or not profile_digest:
            raise ValueError("collection profile digest is required")
        if not isinstance(run_profile_digest, str) or (
            run_profile_digest
            and not re.fullmatch(r"[0-9a-f]{64}", run_profile_digest)
        ):
            raise ValueError("run profile digest is invalid")
        if (isinstance(expires_at, bool) or not isinstance(expires_at, (int, float))
                or not math.isfinite(expires_at) or expires_at <= 0):
            raise ValueError("collection approval deadline is invalid")
        for value, maximum, label in (
            (maximum_runs, 60, "maximum runs"),
            (maximum_total_attempts, 180, "maximum total attempts"),
            (maximum_storage_bytes, 16 * 1024 * 1024, "maximum storage"),
        ):
            if (isinstance(value, bool) or not isinstance(value, int)
                    or not 1 <= value <= maximum):
                raise ValueError(f"collection approval {label} is invalid")
        if maximum_total_attempts > maximum_runs * 3:
            raise ValueError("collection approval attempts exceed run reservations")
        requested_output = Path(output_dir)
        if requested_output.is_symlink():
            raise ValueError("collection approval output cannot be a symlink")
        resolved_output = requested_output.resolve()
        cwd = Path.cwd().resolve()
        if resolved_output == cwd or not resolved_output.is_relative_to(cwd):
            raise ValueError("collection approval output must stay in the working directory")
        self.session_id = session_id
        self.source = source
        self.profile_digest = profile_digest
        self.run_profile_digest = run_profile_digest
        self.output_dir = str(resolved_output)
        self.expires_at = expires_at
        self.maximum_runs = maximum_runs
        self.maximum_total_attempts = maximum_total_attempts
        self.maximum_storage_bytes = maximum_storage_bytes
        self.application_identity = application_identity
        self.policy_identity = policy_identity
        self.virtual_order_notice = virtual_order_notice
        self._key = secrets.token_bytes(32)

    @staticmethod
    def _payload(approval: SessionApproval) -> bytes:
        return json.dumps(
            {
                "session_id": approval.session_id,
                "source": approval.source,
                "profile_digest": approval.profile_digest,
                "output_dir": approval.output_dir,
                "expires_at": approval.expires_at,
                "maximum_runs": approval.maximum_runs,
                "maximum_total_attempts": approval.maximum_total_attempts,
                "maximum_storage_bytes": approval.maximum_storage_bytes,
                "run_profile_digest": approval.run_profile_digest,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()

    def confirm_from_terminal(
        self,
        *,
        timeout_seconds: float = 30.0,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> SessionApproval | None:
        if (isinstance(timeout_seconds, bool)
                or not isinstance(timeout_seconds, (int, float))
                or not math.isfinite(timeout_seconds)
                or timeout_seconds <= 0):
            return None
        expected = (
            f"AUTHORIZE SESSION {self.session_id} "
            f"{self.profile_digest[:16]}"
        )
        deadline = min(self.expires_at, monotonic() + float(timeout_seconds))
        try:
            descriptor = os.open("/dev/tty", os.O_RDWR | os.O_NOCTTY)
        except OSError:
            return None
        prompt = (
            "Finite Collection Session approval request\n"
            f"Session ID: {self.session_id}\n"
            f"Execution identity: {self.application_identity}\n"
            f"Application/Policy identity: {self.policy_identity}\n"
            f"Storage path: {self.output_dir}\n"
            f"Source: {self.source}\n"
            "Provider/pair: bitbank BTC/JPY\n"
            "Target: GET https://public.bitbank.cc:443\n"
            "Paths: /btc_jpy/ticker, /btc_jpy/depth, "
            "/btc_jpy/circuit_break_info\n"
            "Collection interval: 60 seconds\n"
            f"Maximum session duration: {self.expires_at - monotonic():g} seconds\n"
            f"Maximum runs: {self.maximum_runs}\n"
            f"Maximum total HTTP attempts: {self.maximum_total_attempts}\n"
            f"Maximum storage: {self.maximum_storage_bytes} bytes\n"
            "Minimum free storage: 10737418240 bytes\n"
            "Stop: press Ctrl-C in this foreground terminal.\n"
            + (
                "No real orders, virtual orders, or LLM inference.\n"
                if self.virtual_order_notice is None else
                "No real orders or LLM inference.\n"
                f"VIRTUAL orders will be simulated: {self.virtual_order_notice}\n"
            )
            +
            f"To approve this exact session, type: {expected}\n> "
        ).encode("utf-8")
        try:
            view = memoryview(prompt)
            while view:
                count = os.write(descriptor, view)
                if count <= 0:
                    return None
                view = view[count:]
            response = bytearray()
            while len(response) <= 256:
                remaining = deadline - monotonic()
                if remaining <= 0:
                    return None
                ready, _, _ = select.select([descriptor], [], [], remaining)
                if not ready:
                    return None
                chunk = os.read(descriptor, min(256 - len(response), 256))
                if not chunk:
                    return None
                response.extend(chunk)
                if b"\n" in chunk:
                    break
            if len(response) > 256 or b"\n" not in response:
                return None
            actual = response.decode("utf-8").strip()
        except (OSError, UnicodeError, ValueError):
            return None
        finally:
            os.close(descriptor)
        if not hmac.compare_digest(
            actual.encode("utf-8"), expected.encode("utf-8")
        ) or monotonic() >= deadline:
            return None
        unsigned = SessionApproval(
            session_id=self.session_id,
            source=self.source,
            profile_digest=self.profile_digest,
            output_dir=self.output_dir,
            expires_at=self.expires_at,
            maximum_runs=self.maximum_runs,
            maximum_total_attempts=self.maximum_total_attempts,
            maximum_storage_bytes=self.maximum_storage_bytes,
            signature="",
            run_profile_digest=self.run_profile_digest,
        )
        return SessionApproval(
            **{
                **unsigned.__dict__,
                "signature": hmac.new(
                    self._key, self._payload(unsigned), hashlib.sha256
                ).hexdigest(),
            }
        )

    def permits_run(
        self,
        approval: SessionApproval,
        *,
        run_id: str,
        output_dir: Path,
        profile_digest: str,
        run_number: int,
        maximum_attempts: int,
        maximum_storage_bytes: int,
        now: float,
    ) -> bool:
        if not isinstance(approval, SessionApproval):
            return False
        if not self.verifies(approval):
            return False
        runs_root = (Path(self.output_dir) / "runs").resolve()
        requested = Path(output_dir).resolve()
        return (
            approval.session_id == self.session_id
            and approval.source == self.source
            and approval.profile_digest == self.profile_digest == profile_digest
            and approval.output_dir == self.output_dir
            and approval.expires_at == self.expires_at
            and now < approval.expires_at
            and 1 <= run_number <= approval.maximum_runs
            and run_id == f"{self.session_id}-run-{run_number:03d}"
            and isinstance(maximum_attempts, int)
            and not isinstance(maximum_attempts, bool)
            and 1 <= maximum_attempts <= 3
            and isinstance(maximum_storage_bytes, int)
            and not isinstance(maximum_storage_bytes, bool)
            and 1 <= maximum_storage_bytes <= approval.maximum_storage_bytes
            and requested == runs_root
            and requested.is_relative_to(Path(self.output_dir))
            and approval.maximum_total_attempts <= 180
            and approval.maximum_storage_bytes <= 16 * 1024 * 1024
        )

    def verifies(self, approval: SessionApproval) -> bool:
        if not isinstance(approval, SessionApproval):
            return False
        expected = hmac.new(
            self._key, self._payload(approval), hashlib.sha256
        ).hexdigest()
        return (
            hmac.compare_digest(approval.signature, expected)
            and approval.session_id == self.session_id
            and approval.source == self.source
            and approval.profile_digest == self.profile_digest
            and approval.output_dir == self.output_dir
            and approval.expires_at == self.expires_at
            and approval.maximum_runs == self.maximum_runs
            and approval.maximum_total_attempts == self.maximum_total_attempts
            and approval.maximum_storage_bytes == self.maximum_storage_bytes
            and approval.run_profile_digest == self.run_profile_digest
        )


@dataclass(frozen=True)
class CollectionLimits:
    collection_interval_seconds: float = 60.0
    maximum_session_duration_seconds: float = 3600.0
    maximum_observation_runs: int = 60
    maximum_attempts_per_run: int = 3
    maximum_total_http_attempts: int = 180
    maximum_storage_bytes: int = 16 * 1024 * 1024
    minimum_free_storage_bytes: int = 10 * 1024 * 1024 * 1024

    def __post_init__(self) -> None:
        for name in (
            "collection_interval_seconds",
            "maximum_session_duration_seconds",
        ):
            value = getattr(self, name)
            if (isinstance(value, bool) or not isinstance(value, (int, float))
                    or not math.isfinite(value) or value <= 0):
                raise ValueError(f"{name} must be positive")
        if self.collection_interval_seconds != 60:
            raise ValueError("initial collection interval is fixed at 60 seconds")
        for name, maximum in (
            ("maximum_session_duration_seconds", 3600),
            ("maximum_observation_runs", 60),
            ("maximum_attempts_per_run", 3),
            ("maximum_total_http_attempts", 180),
            ("maximum_storage_bytes", 16 * 1024 * 1024),
            ("minimum_free_storage_bytes", 10 * 1024 * 1024 * 1024),
        ):
            value = getattr(self, name)
            accepted_types = (int, float) if name == "maximum_session_duration_seconds" else (int,)
            if (isinstance(value, bool) or not isinstance(value, accepted_types)
                    or value <= 0 or value > maximum):
                raise ValueError(f"{name} exceeds the initial collection profile")
        if self.maximum_attempts_per_run > 3:
            raise ValueError("a collection run cannot exceed 3 HTTP attempts")
        if self.maximum_total_http_attempts > (
            self.maximum_observation_runs * self.maximum_attempts_per_run
        ):
            raise ValueError("total attempts exceed run reservations")


def collection_profile(
    limits: CollectionLimits, policy_identity: str, extension: dict | None = None
) -> tuple[dict, str]:
    """The fixed session profile and the digest the owner approves.

    ``extension`` is only present for virtual paper trading.
    """
    profile = {
        "provider": "bitbank",
        "pair": "btc_jpy",
        "operations": ["ticker", "depth", "circuit_break_info"],
        "scheme": "https",
        "host": "public.bitbank.cc",
        "port": 443,
        "method": "GET",
        "limits": asdict(limits),
        "application_identity": "oikos.collection.v1",
        "policy_identity": policy_identity,
        "real_orders": False,
        "virtual_orders": extension is not None,
        "llm_inference": False,
        "paid_fallback": False,
        **(extension or {}),
    }
    return profile, hashlib.sha256(CollectionSession._canonical(profile)).hexdigest()


class CollectionSession:
    """Runs one observation at a time under monotonic aggregate limits."""

    def __init__(
        self,
        *,
        session_id: str,
        output_dir: Path,
        source: str,
        limits: CollectionLimits,
        run_one: Callable,
        monotonic: Callable[[], float] = time.monotonic,
        wait: Callable[[float], None] = time.sleep,
        utc_now: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        minimum_free_storage_bytes: int | None = None,
        approval_authority: CollectionOwnerApprovalAuthority | None = None,
        approval: SessionApproval | None = None,
        policy_identity: str = "oikos.public-policy.v1",
        profile_extension: dict | None = None,
        after_run: Callable[[Path], str | None] | None = None,
    ):
        if not isinstance(session_id, str) or not re.fullmatch(
            r"[A-Za-z0-9_-]{1,52}", session_id
        ):
            raise ValueError("collection session id is invalid")
        if source not in {"MOCK", "PUBLIC"}:
            raise ValueError("collection source must be MOCK or PUBLIC")
        if not isinstance(limits, CollectionLimits):
            raise ValueError("collection limits are invalid")
        self.session_id = session_id
        self.output_dir = Path(output_dir)
        self.source = source
        self.limits = limits
        self.run_one = run_one
        self.monotonic = monotonic
        self.wait = wait
        self.utc_now = utc_now
        self.minimum_free_storage_bytes = (
            limits.minimum_free_storage_bytes
            if minimum_free_storage_bytes is None
            else minimum_free_storage_bytes
        )
        self.approval_authority = approval_authority
        self.approval = approval
        self.policy_identity = policy_identity
        self.profile_extension = profile_extension
        self.after_run = after_run

    @staticmethod
    def _canonical(value: object) -> bytes:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")

    @staticmethod
    def _tree_size(root: Path) -> int:
        total = 0
        for path in root.rglob("*"):
            if path.is_file() and not path.is_symlink():
                total += path.stat().st_size
        return total

    def _prepare_output(self) -> None:
        requested = self.output_dir
        if requested.is_symlink():
            raise FileExistsError("collection output must not be a symlink")
        resolved = requested.resolve()
        cwd = Path.cwd().resolve()
        if resolved == cwd or not resolved.is_relative_to(cwd):
            raise ValueError("collection output must stay within the current working directory")
        if requested.exists():
            raise FileExistsError("collection output already exists")
        if not requested.parent.is_dir():
            raise ValueError("collection output parent must already exist")
        free = shutil.disk_usage(requested.parent).free
        if free < self.minimum_free_storage_bytes:
            raise OSError("minimum free storage threshold not met")
        requested.mkdir(mode=0o700)
        (requested / "runs").mkdir(mode=0o700)

    def _write_manifest(self, manifest: dict) -> dict:
        path = self.output_dir / "session-manifest.json"
        old_size = path.stat().st_size if path.exists() else 0
        other_size = self._tree_size(self.output_dir) - old_size
        for _ in range(4):
            manifest.pop("manifest_digest", None)
            digest = hashlib.sha256(self._canonical(manifest)).hexdigest()
            data = self._canonical(manifest | {"manifest_digest": digest}) + b"\n"
            measured = other_size + len(data)
            if manifest["storage_bytes"] == measured:
                break
            manifest["storage_bytes"] = measured
        manifest.pop("manifest_digest", None)
        manifest["manifest_digest"] = hashlib.sha256(
            self._canonical(manifest)
        ).hexdigest()
        data = self._canonical(manifest) + b"\n"
        measured = other_size + len(data)
        if measured > self.limits.maximum_storage_bytes:
            raise OSError("collection session storage limit exceeded")
        if other_size + old_size + len(data) > self.limits.maximum_storage_bytes:
            raise OSError("collection manifest durability reserve exceeded")
        temporary = path.with_name(f".{path.name}.tmp")
        descriptor = os.open(
            temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
        )
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(data)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
            directory_fd = os.open(self.output_dir, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        except BaseException:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass
            raise
        return manifest

    def _verified_run_manifest(
        self,
        run_dir: Path,
        result: dict | None,
        run_id: str,
        expected_attempts: int,
    ) -> dict | None:
        path = run_dir / "manifest.json"
        try:
            disk_manifest = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            return None
        if not isinstance(disk_manifest, dict):
            return None
        reported = result.get("manifest") if isinstance(result, dict) else None
        if ((result is not None
                and (not isinstance(reported, dict) or reported != disk_manifest))
                or disk_manifest.get("run_id") != run_id
                or disk_manifest.get("source") != self.source):
            return None
        counts = (
            disk_manifest.get("attempts"),
            disk_manifest.get("broker_requests"),
            disk_manifest.get("transport_attempts"),
            disk_manifest.get("saved_count"),
            disk_manifest.get("failed_count"),
        )
        if any(
            not isinstance(count, int) or isinstance(count, bool) or count < 0
            for count in counts
        ):
            return None
        attempts, broker_requests, transport_attempts, saved_count, _failed = counts
        if max(attempts, broker_requests, transport_attempts, saved_count) > expected_attempts:
            return None
        operation_counts = disk_manifest.get("operation_counts")
        if (not isinstance(operation_counts, dict)
                or any(
                    _classify_operation(operation) is None
                    or not isinstance(count, int)
                    or isinstance(count, bool)
                    or count < 0
                    for operation, count in operation_counts.items()
                )
                or sum(operation_counts.values())
                != saved_count + disk_manifest.get("failed_count", 0)
                or sum(operation_counts.values()) > expected_attempts):
            return None
        if disk_manifest.get("status") == "COMPLETE" and (
            attempts != expected_attempts
            or broker_requests != attempts
            or transport_attempts != attempts
            or saved_count != attempts
            or disk_manifest.get("failed_count") != 0
        ):
            return None
        digest = disk_manifest.get("manifest_digest")
        unsigned = dict(disk_manifest)
        unsigned.pop("manifest_digest", None)
        if (not isinstance(digest, str)
                or hashlib.sha256(self._canonical(unsigned)).hexdigest() != digest):
            return None
        files = disk_manifest.get("files")
        observation_file = run_dir / "observations.jsonl"
        metadata = files.get("observations.jsonl") if isinstance(files, dict) else None
        if not isinstance(metadata, dict) or not observation_file.is_file():
            return None
        if (metadata.get("sha256")
                != hashlib.sha256(observation_file.read_bytes()).hexdigest()
                or metadata.get("bytes") != observation_file.stat().st_size):
            return None
        return disk_manifest

    def run(self) -> dict:
        configured = asdict(self.limits)
        _, profile_digest = collection_profile(
            self.limits, self.policy_identity, self.profile_extension
        )
        if self.source == "PUBLIC" and (
            self.approval_authority is None
            or self.approval is None
            or self.approval.profile_digest != profile_digest
            or self.approval.expires_at <= self.monotonic()
            or not self.approval_authority.verifies(self.approval)
        ):
            raise PermissionError("collection session owner approval is required")
        self._prepare_output()
        started = self.monotonic()
        deadline = started + self.limits.maximum_session_duration_seconds
        if self.source == "PUBLIC":
            deadline = min(deadline, self.approval.expires_at)
        started_at = self.utc_now().astimezone(timezone.utc).isoformat()
        manifest = {
            "schema_version": 1,
            "session_id": self.session_id,
            "source": self.source,
            "provider": "bitbank",
            "pair": "btc_jpy",
            "operations": ["ticker", "depth", "circuit_break_info"],
            "profile_digest": profile_digest,
            "application_identity": "oikos.collection.v1",
            "policy_identity": self.policy_identity,
            "started_at": started_at,
            "ended_at": None,
            "limits": configured,
            "started_runs": 0,
            "completed_runs": 0,
            "http_attempts": 0,
            "reserved_http_attempts": 0,
            "broker_requests": 0,
            "transport_attempts": 0,
            "saved_count": 0,
            "failed_observation_count": 0,
            "operation_counts": {},
            "failed_runs": 0,
            "missing_runs": 0,
            "missed_intervals": 0,
            "storage_bytes": 0,
            "runs": [],
            "status": "RUNNING",
            "termination_reason": None,
            "real_orders": False,
            "virtual_orders": self.profile_extension is not None,
            "llm_inference": False,
            "paid_fallback": False,
        }
        next_start = started
        reason = "RUN_BUDGET_EXHAUSTED"
        status = "COMPLETE"
        reserved_total = 0

        def persist_manifest() -> dict:
            nonlocal reason, status
            try:
                return self._write_manifest(manifest)
            except BaseException:
                status = "INCOMPLETE"
                reason = "SESSION_MANIFEST_WRITE_FAILED"
                raise

        def record_missed_intervals(
            scheduled_start: float,
            observed_at: float,
            *,
            include_scheduled_start: bool = True,
        ) -> None:
            latest_eligible_start = deadline - 60
            schedulable_until = min(observed_at, latest_eligible_start)
            elapsed_intervals = 0
            if schedulable_until >= scheduled_start:
                elapsed_intervals = (
                    int(
                        (schedulable_until - scheduled_start)
                        // self.limits.collection_interval_seconds
                    )
                    + int(include_scheduled_start)
                )
            available_followup_runs = max(
                0,
                min(
                    self.limits.maximum_observation_runs - manifest["started_runs"],
                    (
                        self.limits.maximum_total_http_attempts
                        - manifest["http_attempts"]
                        - reserved_total
                        + self.limits.maximum_attempts_per_run
                        - 1
                    )
                    // self.limits.maximum_attempts_per_run,
                ),
            )
            missed = min(elapsed_intervals, available_followup_runs)
            manifest["missed_intervals"] += missed
            manifest["missing_runs"] += missed

        try:
            persist_manifest()
            while manifest["started_runs"] < self.limits.maximum_observation_runs:
                now = self.monotonic()
                if now >= deadline:
                    reason, status = "DEADLINE_EXCEEDED", "INCOMPLETE"
                    break
                if deadline - now < 60:
                    reason, status = "DEADLINE_RUN_WINDOW_TOO_SHORT", "INCOMPLETE"
                    break
                if manifest["http_attempts"] + reserved_total >= (
                    self.limits.maximum_total_http_attempts
                ):
                    reason = "REQUEST_BUDGET_EXHAUSTED"
                    break
                if manifest["started_runs"] and now < next_start:
                    self.wait(min(next_start - now, deadline - now))
                    now = self.monotonic()
                    if now > next_start:
                        record_missed_intervals(
                            next_start, now, include_scheduled_start=False
                        )
                        persist_manifest()
                    if now >= deadline:
                        reason, status = "DEADLINE_EXCEEDED", "INCOMPLETE"
                        break
                    if deadline - now < self.limits.collection_interval_seconds:
                        reason, status = (
                            "DEADLINE_RUN_WINDOW_TOO_SHORT",
                            "INCOMPLETE",
                        )
                        break
                remaining = (
                    self.limits.maximum_total_http_attempts
                    - manifest["http_attempts"]
                    - reserved_total
                )
                run_attempts = min(self.limits.maximum_attempts_per_run, remaining)
                run_number = manifest["started_runs"] + 1
                run_id = f"{self.session_id}-run-{run_number:03d}"
                run_dir = self.output_dir / "runs" / run_id
                if run_dir.exists():
                    raise FileExistsError("collection run directory already exists")
                if shutil.disk_usage(self.output_dir).free < self.minimum_free_storage_bytes:
                    reason, status = "STORAGE_GUARD", "INCOMPLETE"
                    break
                if manifest["storage_bytes"] >= self.limits.maximum_storage_bytes:
                    reason, status = "STORAGE_GUARD", "INCOMPLETE"
                    break
                run_storage_limit = min(
                    16 * 1024 * 1024,
                    self.limits.maximum_storage_bytes
                    - manifest["storage_bytes"]
                    - 64 * 1024,
                )
                if run_storage_limit <= 0:
                    reason, status = "STORAGE_GUARD", "INCOMPLETE"
                    break
                if self.source == "PUBLIC" and not self.approval_authority.permits_run(
                    self.approval,
                    run_id=run_id,
                    output_dir=self.output_dir / "runs",
                    profile_digest=profile_digest,
                    run_number=run_number,
                    maximum_attempts=run_attempts,
                    maximum_storage_bytes=run_storage_limit,
                    now=self.monotonic(),
                ):
                    reason, status = "OWNER_APPROVAL_EXPIRED", "INCOMPLETE"
                    break
                reserved_total += run_attempts
                manifest["started_runs"] += 1
                manifest["reserved_http_attempts"] = reserved_total
                persist_manifest()
                now = self.monotonic()
                if now >= deadline:
                    manifest["missing_runs"] += 1
                    reason, status = "DEADLINE_EXCEEDED", "INCOMPLETE"
                    break
                if deadline - now < self.limits.collection_interval_seconds:
                    manifest["missing_runs"] += 1
                    reason, status = (
                        "DEADLINE_RUN_WINDOW_TOO_SHORT",
                        "INCOMPLETE",
                    )
                    break
                try:
                    run_kwargs = dict(
                        output_dir=run_dir,
                        run_id=run_id,
                        max_requests=run_attempts,
                        max_duration_seconds=min(
                            120.0, max(0.001, deadline - now)
                        ),
                        maximum_storage_bytes=run_storage_limit,
                    )
                    if self.source == "PUBLIC":
                        run_kwargs.update(
                            {
                                "session_authority": self.approval_authority,
                                "session_approval": self.approval,
                                "session_deadline": deadline,
                                "session_run_number": run_number,
                                "session_reserved_run_output_dir": run_dir,
                                "session_reserved_attempts": run_attempts,
                                "session_reserved_storage_bytes": run_storage_limit,
                            }
                        )
                    run_started_at = self.monotonic()
                    if run_started_at >= deadline:
                        manifest["missing_runs"] += 1
                        reason, status = "DEADLINE_EXCEEDED", "INCOMPLETE"
                        break
                    if (
                        deadline - run_started_at
                        < self.limits.collection_interval_seconds
                    ):
                        manifest["missing_runs"] += 1
                        reason, status = (
                            "DEADLINE_RUN_WINDOW_TOO_SHORT",
                            "INCOMPLETE",
                        )
                        break
                    run_kwargs["max_duration_seconds"] = min(
                        120.0, deadline - run_started_at
                    )
                    result = self.run_one(**run_kwargs)
                except BaseException:
                    manifest["failed_runs"] += 1
                    manifest["http_attempts"] += run_attempts
                    reserved_total -= run_attempts
                    manifest["reserved_http_attempts"] = reserved_total
                    reason, status = "RUN_FAILED", "INCOMPLETE"
                    run_manifest_path = run_dir / "manifest.json"
                    try:
                        run_manifest = self._verified_run_manifest(
                            run_dir, None, run_id, run_attempts
                        )
                        if run_manifest is None or not run_manifest_path.is_file():
                            raise ValueError("terminal run manifest is unavailable")
                        run_record = {
                            "run_id": run_id,
                            "status": run_manifest.get("status"),
                            "attempts": run_manifest["attempts"],
                            "broker_requests": run_manifest["broker_requests"],
                            "transport_attempts": run_manifest["transport_attempts"],
                            "saved_count": run_manifest["saved_count"],
                            "failed_count": run_manifest["failed_count"],
                            "failure_reason": run_manifest.get(
                                "termination_reason"
                            ),
                            "runtime_identity": run_manifest.get("runtime_identity"),
                            "worker_returncode": None,
                            "manifest_path": str(
                                run_manifest_path.relative_to(self.output_dir)
                            ),
                            "manifest_sha256": hashlib.sha256(
                                run_manifest_path.read_bytes()
                            ).hexdigest(),
                            "storage_bytes": self._tree_size(run_dir),
                        }
                        storage_bytes = self._tree_size(self.output_dir)
                    except BaseException:
                        manifest["missing_runs"] += 1
                    else:
                        manifest["broker_requests"] += run_manifest["broker_requests"]
                        manifest["transport_attempts"] += run_manifest[
                            "transport_attempts"
                        ]
                        manifest["saved_count"] += run_manifest["saved_count"]
                        manifest["failed_observation_count"] += run_manifest[
                            "failed_count"
                        ]
                        for operation, count in run_manifest[
                            "operation_counts"
                        ].items():
                            manifest["operation_counts"][operation] = (
                                manifest["operation_counts"].get(operation, 0) + count
                            )
                        manifest["storage_bytes"] = storage_bytes
                        manifest["runs"].append(run_record)
                    raise
                run_manifest_path = run_dir / "manifest.json"
                run_manifest = self._verified_run_manifest(
                    run_dir, result, run_id, run_attempts
                )
                if run_manifest is None or not run_manifest_path.is_file():
                    manifest["failed_runs"] += 1
                    manifest["missing_runs"] += 1
                    manifest["http_attempts"] += run_attempts
                    reserved_total -= run_attempts
                    manifest["reserved_http_attempts"] = reserved_total
                    reason, status = "RUN_MANIFEST_INVALID", "INCOMPLETE"
                    break
                actual_attempts = run_manifest.get("attempts")
                if (not isinstance(actual_attempts, int)
                        or isinstance(actual_attempts, bool)
                        or actual_attempts < 0 or actual_attempts > run_attempts):
                    actual_attempts = run_attempts
                    reason, status = "ATTEMPT_COUNT_INVALID", "INCOMPLETE"
                if run_manifest.get("status") == "COMPLETE" and (
                    actual_attempts != run_attempts
                    or run_manifest.get("broker_requests") != actual_attempts
                    or run_manifest.get("transport_attempts") != actual_attempts
                    or run_manifest.get("saved_count") != actual_attempts
                ):
                    actual_attempts = run_attempts
                    reason, status = "ATTEMPT_COUNT_INVALID", "INCOMPLETE"
                manifest["http_attempts"] += actual_attempts
                manifest["broker_requests"] += int(
                    run_manifest.get("broker_requests", actual_attempts)
                )
                manifest["transport_attempts"] += int(
                    run_manifest.get("transport_attempts", actual_attempts)
                )
                reserved_total -= run_attempts
                manifest["reserved_http_attempts"] = reserved_total
                run_bytes = self._tree_size(run_dir)
                manifest["storage_bytes"] = self._tree_size(self.output_dir)
                run_record = {
                    "run_id": run_id,
                    "status": run_manifest.get("status"),
                    "attempts": actual_attempts,
                    "broker_requests": run_manifest.get("broker_requests"),
                    "transport_attempts": run_manifest.get("transport_attempts"),
                    "saved_count": run_manifest.get("saved_count", 0),
                    "failed_count": run_manifest.get("failed_count", 0),
                    "runtime_identity": (
                        result.get("runtime_identity")
                        if isinstance(result, dict)
                        else None
                    ),
                    "worker_returncode": (
                        result.get("worker_returncode")
                        if isinstance(result, dict)
                        else None
                    ),
                    "manifest_path": str(run_manifest_path.relative_to(self.output_dir)),
                    "manifest_sha256": hashlib.sha256(
                        run_manifest_path.read_bytes()
                    ).hexdigest(),
                    "storage_bytes": run_bytes,
                }
                manifest["runs"].append(run_record)
                if run_manifest.get("status") != "COMPLETE":
                    manifest["failed_runs"] += 1
                    reason, status = "RUN_INCOMPLETE", "INCOMPLETE"
                else:
                    manifest["completed_runs"] += 1
                manifest["saved_count"] += int(run_manifest.get("saved_count", 0))
                manifest["failed_observation_count"] += int(
                    run_manifest.get("failed_count", 0)
                )
                operation_counts = run_manifest.get("operation_counts", {})
                if not isinstance(operation_counts, dict):
                    reason, status = "RUN_MANIFEST_INVALID", "INCOMPLETE"
                else:
                    for operation, count in operation_counts.items():
                        if (_classify_operation(operation) is None
                                or not isinstance(count, int)
                                or isinstance(count, bool) or count < 0):
                            reason, status = "RUN_MANIFEST_INVALID", "INCOMPLETE"
                            break
                        manifest["operation_counts"][operation] = (
                            manifest["operation_counts"].get(operation, 0) + count
                        )
                if manifest["storage_bytes"] > self.limits.maximum_storage_bytes:
                    reason, status = "STORAGE_GUARD", "INCOMPLETE"
                persist_manifest()
                if status != "COMPLETE":
                    break
                if self.after_run is not None:
                    stop = self.after_run(run_dir)
                    if stop is not None:
                        reason, status = stop, "INCOMPLETE"
                        break
                run_ended_at = self.monotonic()
                scheduled_next = (
                    run_started_at + self.limits.collection_interval_seconds
                )
                if run_ended_at > scheduled_next:
                    record_missed_intervals(scheduled_next, run_ended_at)
                    next_start = (
                        run_ended_at + self.limits.collection_interval_seconds
                    )
                else:
                    next_start = scheduled_next
            else:
                reason = "RUN_BUDGET_EXHAUSTED"
        except KeyboardInterrupt:
            reason, status = "OWNER_STOPPED", "INCOMPLETE"
        except BaseException:
            if status == "COMPLETE":
                reason, status = "SESSION_EXCEPTION", "INCOMPLETE"
            raise
        finally:
            if status == "COMPLETE" and manifest["missed_intervals"]:
                status = "INCOMPLETE"
                reason = "SCHEDULED_RUN_MISSED"
            manifest["ended_at"] = self.utc_now().astimezone(timezone.utc).isoformat()
            manifest["status"] = status
            manifest["termination_reason"] = reason
            try:
                persist_manifest()
            except BaseException:
                status = "INCOMPLETE"
                reason = "SESSION_MANIFEST_WRITE_FAILED"
                manifest["status"] = status
                manifest["termination_reason"] = reason
                try:
                    self._write_manifest(manifest)
                except OSError:
                    _LOGGER.exception("Fallback session manifest write failed")
                raise
        return manifest
