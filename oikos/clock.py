from __future__ import annotations

from datetime import datetime

from .domain import Result, Snapshot


class SimulationClock:
    def __init__(
        self,
        start: datetime,
        expected_interval_seconds: int | None = None,
        max_age_seconds: int | None = None,
        max_gap_seconds: int | None = None,
    ):
        if start.tzinfo is None or start.utcoffset() is None:
            raise ValueError("clock start must be timezone-aware")
        if expected_interval_seconds is not None and (
            isinstance(expected_interval_seconds, bool)
            or not isinstance(expected_interval_seconds, int)
            or expected_interval_seconds <= 0
        ):
            raise ValueError("expected interval must be a positive integer")
        if max_age_seconds is not None and max_age_seconds < 0:
            raise ValueError("maximum age must be nonnegative")
        if max_gap_seconds is not None and (
            isinstance(max_gap_seconds, bool)
            or not isinstance(max_gap_seconds, int)
            or max_gap_seconds <= 0
        ):
            raise ValueError("maximum gap must be a positive integer")
        if (
            expected_interval_seconds is not None
            and max_gap_seconds is not None
            and expected_interval_seconds > max_gap_seconds
        ):
            raise ValueError("expected interval cannot exceed maximum gap")
        self.now = start
        self.expected_interval_seconds = expected_interval_seconds
        self.max_age_seconds = max_age_seconds
        self.max_gap_seconds = max_gap_seconds
        self._events: dict[str, Snapshot] = {}
        self._last_event_at: datetime | None = None
        self._last_available_at: datetime | None = None
        self._halted = False

    def advance(self, event: Snapshot) -> Result[datetime]:
        if self._halted:
            return Result(None, "HALTED", "clock is halted")
        previous = self._events.get(event.id)
        if previous is not None:
            if previous == event:
                return Result(self.now)
            return self._halt("CONFLICT", "duplicate event id has a different payload")
        validation = self._validate_event(event)
        if validation is not None:
            return self._halt(*validation)
        self._events[event.id] = event
        self._last_event_at = event.event_at
        self._last_available_at = event.available_at
        self.now = event.available_at
        return Result(self.now)

    def _validate_event(self, event: Snapshot) -> tuple[str, str] | None:
        timestamps = (event.event_at, event.available_at, event.ingested_at)
        if any(value.tzinfo is None or value.utcoffset() is None for value in timestamps):
            return "INVALID_INPUT", "event timestamps must be offset-aware"
        if not event.closed or event.available_at > event.ingested_at:
            return "INVALID_INPUT", "event is unclosed or unavailable at ingestion"
        if event.available_at < event.event_at or event.ingested_at < event.available_at:
            return "INVALID_INPUT", "event timestamps violate causal order"
        if self._is_stale(event):
            return "DATA_STALE", "event is older than the configured maximum age"
        return self._order_error(event)

    def _is_stale(self, event: Snapshot) -> bool:
        return (
            self.max_age_seconds is not None
            and (event.ingested_at - event.event_at).total_seconds() > self.max_age_seconds
        )

    def _order_error(self, event: Snapshot) -> tuple[str, str] | None:
        if self._last_event_at is None:
            if event.available_at < self.now:
                return "DATA_GAP", "event is earlier than the simulation start time"
            return None
        if event.event_at <= self._last_event_at or event.available_at <= self._last_available_at:
            return "DATA_GAP", "event order is not strictly increasing"
        if self.expected_interval_seconds is not None:
            elapsed = (event.event_at - self._last_event_at).total_seconds()
            if elapsed != self.expected_interval_seconds:
                return "DATA_GAP", "expected observation is missing"
        if self.max_gap_seconds is not None:
            elapsed = (event.event_at - self._last_event_at).total_seconds()
            if elapsed > self.max_gap_seconds:
                return "DATA_GAP", "observation gap exceeds configured maximum"
        return None

    def _halt(self, code: str, reason: str) -> Result[datetime]:
        self._halted = True
        return Result(None, code, reason)
