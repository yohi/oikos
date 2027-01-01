from __future__ import annotations

import json
import hashlib
import importlib.util
import math
import os
import re
import shutil
import stat
import socket
import struct
import subprocess
import sysconfig
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from .domain import Result
from .public_data import PublicTransport
from .public_policy import PublicRequest


MAX_REQUEST_BYTES = 4096
_REQUEST_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
_OPERATIONS = frozenset({"ticker", "depth", "candlestick", "circuit_break_info"})
_FIELDS = frozenset({"id", "operation", "pair", "date", "interval"})
MAX_RESPONSE_BYTES = 1_000_000
_HEADER = struct.Struct("!I")
_PROBE_APP_FILES = (
    "__init__.py",
    "activation.py",
    "broker.py",
    "clock.py",
    "data.py",
    "domain.py",
    "engine.py",
    "ledger.py",
    "paper.py",
    "observation.py",
    "observation_worker.py",
    "public_data.py",
    "public_policy.py",
    "report.py",
    "sandbox_probe.py",
    "strategy.py",
)
_SANDBOX_PROBE_ENTRYPOINT = "sandbox_probe.py"
_OBSERVATION_WORKER_ENTRYPOINT = "observation_worker.py"
_LD_LIBRARY_COMMAND = "ldd"
_PYTHON_BOOTSTRAP_FILES = (
    "encodings/__init__.py",
    "encodings/aliases.py",
    "encodings/ascii.py",
    "encodings/idna.py",
    "encodings/utf_8.py",
    "stringprep.py",
)
_RUNTIME_DISCOVERY_TIMEOUT_SECONDS = 10.0


def _no_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate request field")
        result[key] = value
    return result


def encode_operation(request_id: str, request: PublicRequest) -> bytes:
    if not isinstance(request, PublicRequest):
        raise ValueError("request type is not approved")
    if not isinstance(request_id, str) or not _REQUEST_ID.fullmatch(request_id):
        raise ValueError("request id is invalid")
    if request.operation not in _OPERATIONS or request.pair != "btc_jpy":
        raise ValueError("operation or pair is not approved")
    if any(value is not None and not isinstance(value, str)
           for value in (request.date, request.interval)):
        raise ValueError("request parameters must be strings")
    payload = json.dumps(
        {
            "id": request_id,
            "operation": request.operation,
            "pair": request.pair,
            "date": request.date,
            "interval": request.interval,
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    if len(payload) > MAX_REQUEST_BYTES:
        raise ValueError("request exceeds size limit")
    return payload


def decode_operation(payload: bytes) -> tuple[str, PublicRequest]:
    if not isinstance(payload, bytes) or len(payload) > MAX_REQUEST_BYTES:
        raise ValueError("request exceeds size limit")
    try:
        raw = json.loads(payload.decode("utf-8"), object_pairs_hook=_no_duplicate_keys)
    except (UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError("request is not valid JSON") from exc
    if not isinstance(raw, dict) or set(raw) != _FIELDS:
        raise ValueError("request schema is invalid")
    request_id = raw["id"]
    operation = raw["operation"]
    pair = raw["pair"]
    date = raw["date"]
    interval = raw["interval"]
    if (not isinstance(request_id, str) or not _REQUEST_ID.fullmatch(request_id)
            or not isinstance(operation, str) or operation not in _OPERATIONS
            or pair != "btc_jpy"
            or any(value is not None and not isinstance(value, str)
                   for value in (date, interval))):
        raise ValueError("request values are invalid")
    return request_id, PublicRequest(operation, pair, date, interval)


@dataclass(frozen=True)
class BrokerReceipt:
    operation: str
    received_at: datetime
    raw_payload_digest: str


@dataclass(frozen=True)
class BrokerResponse:
    payload: bytes
    receipt: BrokerReceipt


def decode_response(
    payload: bytes,
    expected_id: str,
    max_response_bytes: int,
    expected_operation: str | None = None,
) -> Result[BrokerResponse]:
    try:
        response = json.loads(
            payload.decode("utf-8"), object_pairs_hook=_no_duplicate_keys
        )
    except (UnicodeError, json.JSONDecodeError, ValueError):
        return Result(None, "INVALID_RESPONSE", "broker response is not strict JSON")
    if (not isinstance(response, dict)
            or set(response) != {
                "id",
                "ok",
                "code",
                "body",
                "reason",
                "operation",
                "received_at",
                "raw_payload_digest",
            }
            or response["id"] != expected_id
            or not isinstance(response["ok"], bool)
            or not isinstance(response["code"], str)
            or not isinstance(response["reason"], str)):
        return Result(None, "INVALID_RESPONSE", "broker response schema or id is invalid")
    if not response["ok"]:
        if (response["body"] is not None
                or response["operation"] is not None
                or response["received_at"] is not None
                or response["raw_payload_digest"] is not None):
            return Result(None, "INVALID_RESPONSE", "failed broker response contains a body")
        if response["code"] == "OK":
            return Result(None, "INVALID_RESPONSE", "failed broker response has success code")
        return Result(None, response["code"], response["reason"])
    if response["code"] != "OK" or response["reason"] != "" or not isinstance(response["body"], str):
        return Result(None, "INVALID_RESPONSE", "successful broker response is invalid")
    try:
        raw_body = bytes.fromhex(response["body"])
    except ValueError:
        return Result(None, "INVALID_RESPONSE", "broker response encoding is invalid")
    if len(raw_body) > max_response_bytes:
        return Result(None, "RESPONSE_TOO_LARGE", "response exceeds configured limit")
    operation = response["operation"]
    timestamp = response["received_at"]
    digest = response["raw_payload_digest"]
    if (not isinstance(operation, str)
            or (expected_operation is not None and operation != expected_operation)
            or not isinstance(timestamp, str)
            or not isinstance(digest, str)
            or not re.fullmatch(r"[0-9a-f]{64}", digest)
            or hashlib.sha256(raw_body).hexdigest() != digest):
        return Result(None, "INVALID_RESPONSE", "broker receipt does not match its payload")
    try:
        received_at = datetime.fromisoformat(
            timestamp[:-1] + "+00:00" if timestamp.endswith("Z") else timestamp
        )
    except ValueError:
        return Result(None, "INVALID_RESPONSE", "broker receipt timestamp is invalid")
    if received_at.tzinfo is None or received_at.utcoffset() != timezone.utc.utcoffset(received_at):
        return Result(None, "INVALID_RESPONSE", "broker receipt timestamp must be UTC")
    return Result(BrokerResponse(raw_body, BrokerReceipt(operation, received_at, digest)))


def discover_runtime_files(
    app_root: Path,
    python: str,
    *,
    timeout_seconds: float = _RUNTIME_DISCOVERY_TIMEOUT_SECONDS,
) -> tuple[Path, ...]:
    """Resolve only imported stdlib files and their native runtime dependencies."""
    if (isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0):
        raise ValueError("runtime discovery timeout must be positive and finite")
    deadline = time.monotonic() + timeout_seconds
    app = Path(app_root).resolve()
    executable = Path(python).resolve(strict=True)
    stdlib_roots = _stdlib_roots()
    files = _discover_runtime_modules(
        executable,
        app,
        stdlib_roots,
        deadline=deadline,
    )
    for root in stdlib_roots:
        files.update(
            (root / name).resolve()
            for name in _PYTHON_BOOTSTRAP_FILES
            if (root / name).is_file()
        )
    math_integer = importlib.util.find_spec("_math_integer")
    if math_integer is not None:
        origin = math_integer.origin
        if origin not in (None, "built-in", "frozen"):
            candidate = Path(origin).resolve()
            if candidate.is_file() and any(
                candidate.is_relative_to(root) for root in stdlib_roots
            ):
                files.add(candidate)
    files.add(executable)
    files.update(_discover_native_dependencies(executable, files, deadline=deadline))
    return tuple(sorted(files, key=str))


def _stdlib_roots() -> tuple[Path, ...]:
    return tuple(
        Path(path).resolve()
        for key in ("stdlib", "platstdlib")
        if (path := sysconfig.get_path(key)) is not None and Path(path).is_dir()
    )


def _discover_runtime_modules(
    executable: Path,
    app_root: Path,
    stdlib_roots: tuple[Path, ...],
    *,
    deadline: float | None = None,
) -> set[Path]:
    _validate_runtime_application_files(app_root)
    if deadline is None:
        deadline = time.monotonic() + _RUNTIME_DISCOVERY_TIMEOUT_SECONDS
    command = (
        "import json, modulefinder, sys\n"
        "finder = modulefinder.ModuleFinder(path=[sys.argv[1], *sys.path])\n"
        "finder.import_hook('oikos.observation_worker')\n"
        "print(json.dumps(sorted({"
        "module.__file__ for module in finder.modules.values() "
        "if module.__file__})))\n"
    )
    try:
        completed = subprocess.run(
            [str(executable), "-I", "-S", "-c", command, str(app_root)],
            check=True,
            close_fds=True,
            capture_output=True,
            text=True,
            env={"PYTHONDONTWRITEBYTECODE": "1"},
            timeout=_remaining_runtime_seconds(deadline),
        )
    except subprocess.TimeoutExpired as exc:
        raise TimeoutError("runtime module discovery exceeded its deadline") from exc
    return {
        Path(source).resolve()
        for source in json.loads(completed.stdout)
        if Path(source).is_file()
        and not Path(source).resolve().is_relative_to(app_root)
        and any(Path(source).resolve().is_relative_to(root) for root in stdlib_roots)
    }


def _validate_runtime_application_files(app_root: Path) -> None:
    package_root = app_root / "oikos"
    try:
        package_info = package_root.lstat()
    except OSError as exc:
        raise FileNotFoundError(package_root) from exc
    if not stat.S_ISDIR(package_info.st_mode):
        raise ValueError("application package must be a regular directory")
    for name in _PROBE_APP_FILES:
        app_file = package_root / name
        try:
            info = app_file.lstat()
        except OSError as exc:
            raise FileNotFoundError(app_file) from exc
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("application files must be regular files")


def _discover_native_dependencies(
    executable: Path,
    runtime_files: set[Path],
    *,
    deadline: float,
) -> set[Path]:
    native = {path for path in runtime_files if path == executable or ".so" in path.name}
    ldd = shutil.which(_LD_LIBRARY_COMMAND)
    if ldd is None:
        raise FileNotFoundError("ldd is required for the isolated Python runtime")
    checked: set[Path] = set()
    dependencies: set[Path] = set()
    pending = list(native)
    while pending:
        binary = pending.pop()
        if binary in checked:
            continue
        checked.add(binary)
        for dependency in _native_dependencies_for_binary(binary, ldd, deadline=deadline):
            dependencies.add(dependency)
            if ".so" in dependency.name and dependency not in checked:
                pending.append(dependency)
    return dependencies


def _native_dependencies_for_binary(
    binary: Path,
    ldd: str,
    *,
    deadline: float | None = None,
) -> tuple[Path, ...]:
    if deadline is None:
        deadline = time.monotonic() + _RUNTIME_DISCOVERY_TIMEOUT_SECONDS
    try:
        result = subprocess.run(
            [ldd, str(binary)],
            check=True,
            close_fds=True,
            capture_output=True,
            text=True,
            timeout=_remaining_runtime_seconds(deadline),
        )
    except subprocess.TimeoutExpired as exc:
        raise TimeoutError("native dependency discovery exceeded its deadline") from exc
    dependencies: list[Path] = []
    for line in result.stdout.splitlines():
        fields = line.split()
        requested_path, resolved_path = _parse_ldd_line(fields, line)
        for candidate in (requested_path, resolved_path):
            if candidate is not None and candidate.is_file():
                dependencies.append(candidate.absolute())
    return tuple(dependencies)


def _remaining_runtime_seconds(deadline: float) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("runtime discovery deadline expired")
    return remaining


def _parse_ldd_line(
    fields: list[str],
    line: str,
) -> tuple[Path | None, Path | None]:
    if "=>" not in fields:
        return (Path(fields[0]) if fields and fields[0].startswith("/") else None, None)
    requested = fields[0]
    index = fields.index("=>") + 1
    if index >= len(fields):
        return (Path(requested) if requested.startswith("/") else None, None)
    candidate = fields[index]
    if candidate == "not":
        raise RuntimeError(f"unresolved native dependency: {line}")
    return (
        Path(requested) if requested.startswith("/") else None,
        Path(candidate) if candidate.startswith("/") else None,
    )


class BubblewrapRunner:
    """Launches only the fixed offline probe in an isolated namespace."""

    def __init__(
        self,
        bubblewrap: str,
        python: str,
        app_root: Path,
        state_dir: Path,
        runtime_dir: Path,
        *,
        runtime_files: tuple[Path, ...],
        entrypoint: str = _SANDBOX_PROBE_ENTRYPOINT,
    ):
        self.bubblewrap = str(Path(bubblewrap).resolve())
        self.python = str(Path(python).resolve())
        self.app_root = Path(app_root).resolve()
        self.state_dir = Path(state_dir).resolve()
        self.runtime_dir = Path(runtime_dir).resolve()
        self.runtime_files = tuple(Path(path).absolute() for path in runtime_files)
        if entrypoint not in {
            _SANDBOX_PROBE_ENTRYPOINT,
            _OBSERVATION_WORKER_ENTRYPOINT,
        }:
            raise ValueError("sandbox entrypoint is not approved")
        self.entrypoint = entrypoint
        forbidden_roots = (
            Path("/run"),
            Path("/var"),
            Path("/etc"),
            Path("/root"),
            Path("/proc"),
            Path("/sys"),
            Path("/dev"),
        )
        for path in (self.app_root, self.state_dir, self.runtime_dir, *self.runtime_files):
            if not path.exists():
                raise FileNotFoundError(path)
        for private_dir in (self.state_dir, self.runtime_dir):
            info = private_dir.stat()
            if (not stat.S_ISDIR(info.st_mode)
                    or info.st_uid != os.getuid()
                    or stat.S_IMODE(info.st_mode) & 0o077):
                raise PermissionError("sandbox state and runtime directories must be owner-only")
        fixture_root = self.state_dir.parent
        fixture_info = fixture_root.stat()
        if (not stat.S_ISDIR(fixture_info.st_mode)
                or fixture_info.st_uid != os.getuid()
                or stat.S_IMODE(fixture_info.st_mode) & 0o077):
            raise PermissionError("sandbox fixture root must be owner-only")
        protected_roots = (self.app_root, self.python, *self.runtime_files)
        if any(
            fixture_root == Path(root).resolve()
            or fixture_root.is_relative_to(Path(root).resolve())
            or Path(root).resolve().is_relative_to(fixture_root)
            for root in protected_roots
        ):
            raise ValueError("sandbox fixture root overlaps an application or runtime mount")
        allowed_state_files = {
            "policy.json",
            "probe-targets.json",
            "observation.json",
        }
        for entry in self.state_dir.iterdir():
            if (entry.name not in allowed_state_files
                    or not stat.S_ISREG(entry.lstat().st_mode)):
                raise ValueError("sandbox state contains an unapproved fixture entry")
        for entry in self.runtime_dir.iterdir():
            info = entry.lstat()
            if (entry.name != "broker.sock" or not stat.S_ISSOCK(info.st_mode)
                    or info.st_uid != os.getuid()
                    or stat.S_IMODE(info.st_mode) & 0o077):
                raise ValueError("sandbox runtime contains an unapproved fixture entry")
        roots = (self.app_root, self.state_dir, self.runtime_dir)
        if any(
            left == right or left.is_relative_to(right) or right.is_relative_to(left)
            for index, left in enumerate(roots)
            for right in roots[index + 1:]
        ):
            raise ValueError("sandbox code, state and runtime directories must be separate")
        if len(set(self.runtime_files)) != len(self.runtime_files):
            raise ValueError("runtime dependency file list contains duplicates")
        for path in self.runtime_files:
            if not path.is_file():
                raise ValueError("runtime dependencies must be individual files")
            resolved_path = path.resolve(strict=True)
            if (resolved_path == Path("/")
                    or resolved_path == Path.home()
                    or resolved_path.is_relative_to(Path.home())
                    or resolved_path == Path("/home")
                    or any(resolved_path == blocked or resolved_path.is_relative_to(blocked)
                           for blocked in forbidden_roots)):
                raise ValueError("runtime dependency file is outside approved runtime paths")
        self.app_files = tuple(
            self.app_root / "oikos" / module for module in _PROBE_APP_FILES
        )
        for app_file in self.app_files:
            try:
                info = app_file.lstat()
            except OSError as exc:
                raise FileNotFoundError(app_file) from exc
            if not stat.S_ISREG(info.st_mode):
                raise ValueError("probe application files must be regular files")
        if not Path(self.bubblewrap).is_file() or not Path(self.python).is_file():
            raise FileNotFoundError("Bubblewrap or Python executable is unavailable")
        if any(path.is_relative_to(self.app_root) for path in self.runtime_files):
            raise ValueError("runtime dependency files cannot come from the application root")

    @staticmethod
    def _ensure_parent_directories(path: str) -> list[str]:
        parents = []
        current = Path(path).parent
        while str(current) not in {"/", "."}:
            parents.append(str(current))
            current = current.parent
        return [item for item in reversed(parents) if item != "/"]

    def command(self) -> list[str]:
        command = [
            self.bubblewrap,
            "--die-with-parent",
            "--new-session",
            "--unshare-user",
            "--unshare-net",
            "--unshare-pid",
            "--unshare-ipc",
            "--unshare-uts",
            "--disable-userns",
            "--assert-userns-disabled",
            "--cap-drop",
            "ALL",
            "--clearenv",
            "--proc",
            "/proc",
            "--dev",
            "/dev",
        ]
        for path in ("/app", "/state", "/run", "/run/oikos"):
            command.extend(("--dir", path))
        fixture_root = str(self.state_dir.parent)
        for parent in self._ensure_parent_directories(fixture_root):
            command.extend(("--dir", parent))
        command.extend(("--dir", fixture_root))
        runtime_files = list(self.runtime_files)
        runtime_files.append(Path(self.python))
        runtime_files = tuple(dict.fromkeys(runtime_files))
        runtime_parents = dict.fromkeys(
            parent
            for runtime_file in runtime_files
            for parent in self._ensure_parent_directories(str(runtime_file))
        )
        for parent in runtime_parents:
            command.extend(("--dir", parent))
        for runtime_file in runtime_files:
            target = str(runtime_file)
            command.extend(("--ro-bind", str(runtime_file), target))
        command.extend(("--dir", "/app/oikos"))
        for app_file in self.app_files:
            command.extend((
                "--ro-bind",
                str(app_file),
                f"/app/oikos/{app_file.name}",
            ))
        command.extend(("--bind", str(self.state_dir), "/state"))
        command.extend(("--ro-bind", str(self.runtime_dir), "/run/oikos"))
        command.extend((
            "--chdir", fixture_root,
            "--setenv", "HOME", "/state",
            "--setenv", "PYTHONPATH", "/app",
            "--setenv", "PYTHONDONTWRITEBYTECODE", "1",
            "--",
            self.python,
            "-I",
            "-S",
            f"/app/oikos/{self.entrypoint}",
        ))
        return command

    def start_probe(self) -> subprocess.Popen[str]:
        return subprocess.Popen(
            self.command(),
            cwd=self.app_root,
            env={},
            stdin=subprocess.DEVNULL,
            close_fds=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def run_probe(self, *, timeout_seconds: float) -> subprocess.CompletedProcess[str]:
        if timeout_seconds <= 0:
            raise ValueError("timeout must be positive")
        return subprocess.run(
            self.command(),
            cwd=self.app_root,
            env={},
            stdin=subprocess.DEVNULL,
            close_fds=True,
            check=False,
            capture_output=True,
            text=True,
            timeout=timeout_seconds,
        )


def _read_exact(connection: socket.socket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        block = connection.recv(size - len(chunks))
        if not block:
            raise ConnectionError("socket closed before complete message")
        chunks.extend(block)
    return bytes(chunks)


def _send_frame(connection: socket.socket, payload: bytes, limit: int) -> None:
    if len(payload) > limit:
        raise ValueError("message exceeds size limit")
    connection.sendall(_HEADER.pack(len(payload)) + payload)


def _receive_frame(connection: socket.socket, limit: int) -> bytes:
    size = _HEADER.unpack(_read_exact(connection, _HEADER.size))[0]
    if size == 0 or size > limit:
        raise ValueError("message size is invalid")
    return _read_exact(connection, size)


class SocketPublicTransport:
    """Typed adapter client; it never accepts URLs, headers or methods from callers."""

    offline_fixture = False

    def __init__(self, socket_path: Path, policy, *, timeout_seconds: float = 5.0):
        self.socket_path = Path(socket_path)
        self.policy = policy
        self.timeout_seconds = timeout_seconds
        self._request_number = 0
        self.last_receipt: BrokerReceipt | None = None

    def get(self, request, *, timeout_seconds: float, max_response_bytes: int) -> Result[bytes]:
        self.last_receipt = None
        if not isinstance(timeout_seconds, (int, float)) or timeout_seconds <= 0:
            return Result(None, "INVALID_INPUT", "timeout must be positive")
        if (isinstance(max_response_bytes, bool) or not isinstance(max_response_bytes, int)
                or not 0 < max_response_bytes <= MAX_RESPONSE_BYTES):
            return Result(None, "INVALID_INPUT", "response limit is invalid")
        mapped = _typed_request(request, self.policy)
        if mapped is None:
            return Result(None, "PAPER_BLOCKED", "request is outside the public allowlist")
        self._request_number += 1
        request_id = f"r{os.getpid()}_{self._request_number}"
        try:
            payload = encode_operation(request_id, mapped)
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
                connection.settimeout(min(float(timeout_seconds), self.timeout_seconds))
                connection.connect(str(self.socket_path))
                _send_frame(connection, payload, MAX_REQUEST_BYTES)
                response = _receive_frame(connection, 2 * MAX_RESPONSE_BYTES + 4096)
        except (OSError, TimeoutError, ValueError, UnicodeError, json.JSONDecodeError) as exc:
            return Result(None, "BROKER_UNAVAILABLE", type(exc).__name__)
        decoded = decode_response(
            response,
            request_id,
            max_response_bytes,
            expected_operation=mapped.operation,
        )
        if not decoded.ok or decoded.value is None:
            return Result(None, decoded.code, decoded.reason)
        self.last_receipt = decoded.value.receipt
        return Result(decoded.value.payload)

    def probe_runtime(self, *, timeout_seconds: float = 5.0) -> Result[None]:
        """Ask the host broker to capture peer identity without an operation."""
        self._request_number += 1
        request_id = f"p{os.getpid()}_{self._request_number}"
        payload = json.dumps(
            {"id": request_id, "type": "RUNTIME_PROBE"},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        try:
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
                connection.settimeout(timeout_seconds)
                connection.connect(str(self.socket_path))
                _send_frame(connection, payload, MAX_REQUEST_BYTES)
                response = json.loads(
                    _receive_frame(connection, 4096).decode("utf-8"),
                    object_pairs_hook=_no_duplicate_keys,
                )
        except (OSError, TimeoutError, ValueError, UnicodeError) as exc:
            return Result(None, "BROKER_UNAVAILABLE", type(exc).__name__)
        if (not isinstance(response, dict)
                or response.get("id") != request_id
                or response.get("code") != "RUNTIME_READY"
                or response.get("ok") is not False):
            return Result(None, "RUNTIME_INVALID", "broker rejected runtime probe")
        return Result(None)


def _typed_request(resolved, policy) -> PublicRequest | None:
    from .public_policy import ResolvedRequest

    if not isinstance(resolved, ResolvedRequest) or resolved.method != "GET":
        return None
    path = resolved.path
    if path == "/btc_jpy/ticker":
        request = PublicRequest("ticker", "btc_jpy")
    elif path == "/btc_jpy/depth":
        request = PublicRequest("depth", "btc_jpy")
    elif path == "/btc_jpy/circuit_break_info":
        request = PublicRequest("circuit_break_info", "btc_jpy")
    else:
        match = re.fullmatch(r"/btc_jpy/candlestick/([a-z0-9]+)/([0-9]{8})", path)
        if match is None:
            return None
        request = PublicRequest("candlestick", "btc_jpy", match.group(2), match.group(1))
    result = policy.resolve(request)
    return request if result.ok and result.value == resolved else None


class BrokerServer:
    """Single-request-at-a-time Unix broker with an independent policy check."""

    def __init__(
        self,
        socket_path: Path,
        policy,
        transport: PublicTransport,
        *,
        allowed_uid: int,
        max_requests: int = 100,
        timeout_seconds: float = 5.0,
        max_response_bytes: int = MAX_RESPONSE_BYTES,
        minimum_interval_seconds: float = 0.0,
        runtime_identity=None,
        runtime_identity_factory=None,
        allow_runtime_probe: bool = False,
    ):
        if (isinstance(max_requests, bool) or not isinstance(max_requests, int)
                or max_requests <= 0):
            raise ValueError("max_requests must be positive")
        if (not isinstance(allowed_uid, int) or isinstance(allowed_uid, bool)
                or allowed_uid < 0):
            raise ValueError("allowed uid is invalid")
        if not 0 < max_response_bytes <= MAX_RESPONSE_BYTES:
            raise ValueError("response limit is invalid")
        if timeout_seconds <= 0 or minimum_interval_seconds < 0:
            raise ValueError("timeout and rate limit are invalid")
        self.socket_path = Path(socket_path)
        self.policy = policy
        self.transport = transport
        self.allowed_uid = allowed_uid
        self.max_requests = max_requests
        self.timeout_seconds = timeout_seconds
        self.max_response_bytes = max_response_bytes
        self.minimum_interval_seconds = minimum_interval_seconds
        self.runtime_identity = runtime_identity
        self.runtime_identity_factory = runtime_identity_factory
        self.allow_runtime_probe = allow_runtime_probe
        self.requests = 0
        self.received_requests = 0
        self.response_receipts: list[BrokerReceipt] = []
        self._last_request_at: float | None = None
        self._listener: socket.socket | None = None
        self._socket_identity: tuple[int, int] | None = None

    def open(self) -> None:
        if self._listener is not None:
            raise RuntimeError("broker is already open")
        if self.socket_path.exists() or self.socket_path.is_symlink():
            raise FileExistsError("broker socket path already exists")
        if not self.socket_path.parent.is_dir():
            raise FileNotFoundError("broker runtime directory is missing")
        parent = self.socket_path.parent.stat()
        if (parent.st_uid != os.getuid()
                or not stat.S_ISDIR(parent.st_mode)
                or stat.S_IMODE(parent.st_mode) & 0o077):
            raise PermissionError("broker runtime directory must be owner-only")
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            listener.bind(str(self.socket_path))
            os.chmod(self.socket_path, 0o600)
            listener.listen(1)
            listener.settimeout(self.timeout_seconds)
            info = self.socket_path.lstat()
            self._socket_identity = (info.st_dev, info.st_ino)
            self._listener = listener
        except BaseException:
            listener.close()
            raise

    def serve_one(self) -> None:
        if self._listener is None:
            raise RuntimeError("broker is not open")
        try:
            connection, _ = self._listener.accept()
        except OSError:
            if self._listener is None or self._listener.fileno() < 0:
                return
            raise
        with connection:
            connection.settimeout(self.timeout_seconds)
            request_id = "invalid"
            try:
                peer = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12)
                peer_pid, uid, _ = struct.unpack("3i", peer)
                if uid != self.allowed_uid:
                    raise PermissionError("peer uid is not approved")
                request_payload = _receive_frame(connection, MAX_REQUEST_BYTES)
                if self.allow_runtime_probe:
                    try:
                        probe = json.loads(
                            request_payload.decode("utf-8"),
                            object_pairs_hook=_no_duplicate_keys,
                        )
                    except (UnicodeError, json.JSONDecodeError, ValueError):
                        probe = None
                    if (isinstance(probe, dict)
                            and set(probe) == {"id", "type"}
                            and probe.get("type") == "RUNTIME_PROBE"
                            and isinstance(probe.get("id"), str)):
                        request_id = probe["id"]
                        if self.runtime_identity is None and self.runtime_identity_factory is not None:
                            try:
                                self.runtime_identity = self.runtime_identity_factory(peer_pid)
                            except (OSError, ValueError, RuntimeError, TypeError):
                                self._reply(
                                    connection, request_id, False, "RUNTIME_INVALID", None,
                                    "runtime identity could not be established",
                                )
                                return
                        if (self.runtime_identity is None
                                or peer_pid != self.runtime_identity.sandbox_pid
                                or not self.runtime_identity.is_current()):
                            self._reply(
                                connection, request_id, False, "RUNTIME_INVALID", None,
                                "runtime identity could not be established",
                            )
                        else:
                            self._reply(
                                connection, request_id, False, "RUNTIME_READY", None,
                                "runtime identity captured; no operation was executed",
                            )
                        return
                request_id, request = decode_operation(request_payload)
                self.received_requests += 1
                if self.runtime_identity is None and self.runtime_identity_factory is not None:
                    try:
                        self.runtime_identity = self.runtime_identity_factory(peer_pid)
                    except (OSError, ValueError, RuntimeError, TypeError):
                        self._reply(
                            connection, request_id, False, "RUNTIME_INVALID", None,
                            "runtime identity could not be established",
                        )
                        return
                if self.runtime_identity is not None:
                    runtime_current = self.runtime_identity.is_current()
                    if peer_pid != self.runtime_identity.sandbox_pid or not runtime_current:
                        self._reply(
                            connection, request_id, False, "RUNTIME_INVALID", None,
                            (
                                (
                                    f"sandbox peer pid mismatch: "
                                    f"expected {self.runtime_identity.sandbox_pid}, got {peer_pid}"
                                )
                                if peer_pid != self.runtime_identity.sandbox_pid
                                else "runtime process, namespace, or socket identity changed"
                            ),
                        )
                        return
                resolved = self.policy.resolve(request)
                if not resolved.ok or resolved.value is None:
                    raise ValueError("operation is outside the broker allowlist")
                if self.requests >= self.max_requests:
                    self._reply(connection, request_id, False, "RATE_LIMITED", None,
                                "broker request limit reached")
                    return
                now = time.monotonic()
                if (self._last_request_at is not None
                        and now - self._last_request_at < self.minimum_interval_seconds):
                    self._reply(connection, request_id, False, "RATE_LIMITED", None,
                                "broker request interval limit reached")
                    return
                self.requests += 1
                self._last_request_at = now
                result = self.transport.get(
                    resolved.value,
                    timeout_seconds=self.timeout_seconds,
                    max_response_bytes=self.max_response_bytes,
                )
                if not result.ok or result.value is None:
                    code = "INVALID_RESPONSE" if result.code == "OK" else result.code
                    self._reply(connection, request_id, False, code, None,
                                result.reason or "public request failed")
                    return
                if not isinstance(result.value, bytes) or len(result.value) > self.max_response_bytes:
                    self._reply(connection, request_id, False, "RESPONSE_TOO_LARGE", None,
                                "response exceeds broker limit")
                    return
                receipt = BrokerReceipt(
                    request.operation,
                    datetime.now(timezone.utc),
                    hashlib.sha256(result.value).hexdigest(),
                )
                self.response_receipts.append(receipt)
                self._reply(connection, request_id, True, "OK", result.value, "", receipt)
            except (ConnectionError, OSError, PermissionError, ValueError, TypeError):
                try:
                    self._reply(connection, request_id, False, "REQUEST_REJECTED", None,
                                "broker rejected request")
                except OSError:
                    pass

    def serve_requests(
        self, count: int, *, idle_timeout_seconds: float | None = None
    ) -> None:
        if (isinstance(count, bool) or not isinstance(count, int)
                or count <= 0 or count > self.max_requests):
            raise ValueError("serve count is outside configured request limit")
        if (idle_timeout_seconds is not None
                and (isinstance(idle_timeout_seconds, bool)
                     or not isinstance(idle_timeout_seconds, (int, float))
                     or not math.isfinite(idle_timeout_seconds)
                     or idle_timeout_seconds <= 0)):
            raise ValueError("idle timeout must be a positive finite number")
        if self._listener is None:
            raise RuntimeError("broker is not open")
        idle_deadline = (
            None
            if idle_timeout_seconds is None
            else time.monotonic() + idle_timeout_seconds
        )
        received_at_start = self.received_requests
        while (
            self._listener is not None
            and self.received_requests - received_at_start < count
        ):
            accept_timeout = self.timeout_seconds
            if idle_deadline is not None:
                remaining = idle_deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("broker idle deadline exceeded")
                accept_timeout = min(accept_timeout, remaining)
            self._listener.settimeout(accept_timeout)
            received_before = self.received_requests
            try:
                self.serve_one()
            except socket.timeout:
                if self._listener is None:
                    return
                if idle_deadline is not None and time.monotonic() >= idle_deadline:
                    raise TimeoutError("broker idle deadline exceeded")
            except RuntimeError:
                if self._listener is None:
                    return
                raise
            else:
                if idle_deadline is not None:
                    if self.received_requests > received_before:
                        idle_deadline = time.monotonic() + idle_timeout_seconds
                    elif time.monotonic() >= idle_deadline:
                        raise TimeoutError("broker idle deadline exceeded")

    @staticmethod
    def _reply(connection, request_id, ok, code, body, reason, receipt=None) -> None:
        envelope = json.dumps(
            {
                "id": request_id,
                "ok": ok,
                "code": code,
                "body": None if body is None else body.hex(),
                "reason": reason,
                "operation": None if receipt is None else receipt.operation,
                "received_at": (
                    None
                    if receipt is None
                    else receipt.received_at.isoformat().replace("+00:00", "Z")
                ),
                "raw_payload_digest": (
                    None if receipt is None else receipt.raw_payload_digest
                ),
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        _send_frame(connection, envelope, 2 * MAX_RESPONSE_BYTES + 4096)

    def close(self) -> None:
        if self._listener is not None:
            self._listener.close()
            self._listener = None
        try:
            info = self.socket_path.lstat()
        except FileNotFoundError:
            return
        if self._socket_identity == (info.st_dev, info.st_ino) and self.socket_path.is_socket():
            self.socket_path.unlink()


@dataclass(frozen=True)
class StorageLimits:
    minimum_available_bytes: int = 10 * 1024**3
    maximum_run_storage_bytes: int = 1024**3


class StorageGuard:
    def __init__(self, limits: StorageLimits = StorageLimits()):
        if (isinstance(limits.minimum_available_bytes, bool)
                or not isinstance(limits.minimum_available_bytes, int)
                or limits.minimum_available_bytes < 0
                or isinstance(limits.maximum_run_storage_bytes, bool)
                or not isinstance(limits.maximum_run_storage_bytes, int)
                or limits.maximum_run_storage_bytes <= 0):
            raise ValueError("storage limits are invalid")
        self.limits = limits

    def check(self, path: Path, run_storage_bytes: int) -> None:
        import shutil

        if (isinstance(run_storage_bytes, bool) or not isinstance(run_storage_bytes, int)
                or run_storage_bytes < 0):
            raise ValueError("run storage size is invalid")
        usage = shutil.disk_usage(path)
        if usage.free < self.limits.minimum_available_bytes:
            raise OSError("minimum free storage threshold reached")
        if run_storage_bytes > self.limits.maximum_run_storage_bytes:
            raise OSError("run storage limit reached")

    def check_ledger(self, ledger_path: Path, *, reserve_bytes: int = MAX_RESPONSE_BYTES) -> None:
        if isinstance(reserve_bytes, bool) or not isinstance(reserve_bytes, int) or reserve_bytes < 0:
            raise ValueError("storage reserve is invalid")
        base = Path(ledger_path)
        storage = 0
        for candidate in (base, Path(f"{base}-wal"), Path(f"{base}-shm"), Path(f"{base}-journal")):
            try:
                storage += candidate.stat().st_size
            except FileNotFoundError:
                continue
        self.check(base.parent, storage + reserve_bytes)
