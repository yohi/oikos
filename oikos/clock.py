from __future__ import annotations

from datetime import datetime

from .domain import Result, Snapshot


class SimulationClock:
    def __init__(
        self,
        start: datetime,
        expected_interval_seconds: int | None = None,
        max_age_seconds: int | None = None,
    ):
        if start.tzinfo is None or start.utcoffset() is None:
            raise ValueError("clock start must be timezone-aware")
        if expected_interval_seconds is not None and expected_interval_seconds <= 0:
            raise ValueError("expected interval must be positive")
        if max_age_seconds is not None and max_age_seconds < 0:
            raise ValueError("maximum age must be nonnegative")
        self.now = start
        self.expected_interval_seconds = expected_interval_seconds
        self.max_age_seconds = max_age_seconds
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
            self._halted = True
            return Result(None, "CONFLICT", "duplicate event id has a different payload")
        if not event.closed or event.available_at > event.ingested_at:
            self._halted = True
            return Result(None, "INVALID_INPUT", "event is unclosed or unavailable at ingestion")
        if event.event_at.tzinfo is None or event.available_at.tzinfo is None or event.ingested_at.tzinfo is None:
            self._halted = True
            return Result(None, "INVALID_INPUT", "event timestamps must be offset-aware")
        if event.available_at < event.event_at or event.ingested_at < event.available_at:
            self._halted = True
            return Result(None, "INVALID_INPUT", "event timestamps violate causal order")
        if (
            self.max_age_seconds is not None
            and (event.ingested_at - event.event_at).total_seconds() > self.max_age_seconds
        ):
            self._halted = True
            return Result(None, "DATA_STALE", "event is older than the configured maximum age")
        if self._last_event_at is not None:
            if event.event_at <= self._last_event_at or event.available_at <= self._last_available_at:
                self._halted = True
                return Result(None, "DATA_GAP", "event order is not strictly increasing")
            if self.expected_interval_seconds is not None:
                elapsed = (event.event_at - self._last_event_at).total_seconds()
                if elapsed != self.expected_interval_seconds:
                    self._halted = True
                    return Result(None, "DATA_GAP", "expected observation is missing")
        self._events[event.id] = event
        self._last_event_at = event.event_at
        self._last_available_at = event.available_at
        self.now = event.available_at
        return Result(self.now)
