from __future__ import annotations

from .activation import StorageGuard
from .domain import Result, RuntimeState
from .public_policy import PublicRequest


class PaperLoop:
    def __init__(self, engine, adapter, *, max_polls: int = 1,
                 storage_guard: StorageGuard | None = None):
        if isinstance(max_polls, bool) or not isinstance(max_polls, int) or max_polls <= 0:
            raise ValueError("max_polls must be a positive finite integer")
        self.engine = engine
        self.adapter = adapter
        self.max_polls = max_polls
        self.poll_count = 0
        self.storage_guard = storage_guard or StorageGuard()
        self._storage_guard_failure: str | None = None

    def poll_once(self) -> Result:
        if self.poll_count >= self.max_polls:
            return Result(None, "HALTED", "poll limit reached")
        if self._storage_guard_failure is not None:
            return Result(None, "HALTED", self._storage_guard_failure)
        if not self.adapter.enabled:
            return Result(None, "PAPER_BLOCKED", "public execution boundary is unverified")
        try:
            state = self.engine.ledger.state(self.engine.config.run_id)
        except KeyError:
            return Result(None, "INVALID_INPUT", "paper run is not initialized")
        if state is RuntimeState.PAPER_PAUSED:
            return Result(None, "PAPER_PAUSED", "run is durably paused")
        if state in {RuntimeState.HALTED_DATA, RuntimeState.HALTED_RECONCILIATION}:
            return Result(None, "HALTED", "run is durably halted")
        try:
            self.storage_guard.check_ledger(self.engine.ledger.path)
        except (OSError, ValueError) as exc:
            reason = f"storage guard: {type(exc).__name__}"
            self._storage_guard_failure = f"{reason}; recovery required"
            halted = self.engine.halt_data(reason)
            if not halted.ok:
                self._storage_guard_failure = (
                    f"{reason}; durable halt failed: "
                    f"{halted.reason or halted.code}; recovery required"
                )
                return Result(None, "HALTED", self._storage_guard_failure)
            self._storage_guard_failure = f"{reason}; durable halt recorded; recovery required"
            return Result(None, "STORAGE_GUARD", reason)
        self.poll_count += 1
        received = self.adapter.read(PublicRequest("depth", self.engine.config.rules.pair))
        if not received.ok or received.value is None:
            if received.code not in {"PAPER_BLOCKED", "NO_TRADE"}:
                halted = self.engine.halt_data(
                    received.reason or f"public adapter returned {received.code}"
                )
                if not halted.ok:
                    return halted
            if received.code == "OK":
                return Result(None, "INVALID_INPUT", "adapter returned no data")
            return Result(None, received.code, received.reason)
        event = received.value.get("snapshot")
        if event is None:
            reason = "adapter response has no executable market observation"
            halted = self.engine.halt_data(reason)
            if not halted.ok:
                return halted
            return Result(None, "INVALID_INPUT", reason)
        if (not self.adapter.offline_fixture
                and self.engine.config.rules.source_id.startswith("synthetic-")):
            return Result(None, "NO_TRADE", "synthetic instrument rules cannot enable public trading")
        return self.engine.run_forward(event)
