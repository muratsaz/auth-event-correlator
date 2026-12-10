from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from src.models import Alert, CorrelationStats, LoginEvent, iter_jsonl_events


class LateEventCorrelator:
    """Correlates out-of-order and late-arriving login events using watermark gating."""

    def __init__(
        self,
        window: timedelta = timedelta(minutes=5),
        allowed_lateness: timedelta = timedelta(minutes=2),
        min_failures: int = 3,
    ) -> None:
        if window < timedelta(0):
            raise ValueError("window must be non-negative")
        if allowed_lateness < timedelta(0):
            raise ValueError("allowed_lateness must be non-negative")
        if min_failures < 1:
            raise ValueError("min_failures must be at least 1")

        self.window = window
        self.allowed_lateness = allowed_lateness
        self.min_failures = min_failures

        self._seen_event_ids: set[str] = set()
        self._max_event_time: datetime | None = None
        self._failures_by_account: dict[str, list[LoginEvent]] = defaultdict(list)
        self._pending_successes: list[LoginEvent] = []
        self._alerts: list[Alert] = []
        self._stats = CorrelationStats()

    @property
    def max_event_time(self) -> datetime | None:
        return self._max_event_time

    @property
    def watermark(self) -> datetime | None:
        if self._max_event_time is None:
            return None
        return self._max_event_time - self.allowed_lateness

    @property
    def stats(self) -> CorrelationStats:
        return self._stats

    @property
    def alerts(self) -> list[Alert]:
        return list(self._alerts)

    @property
    def stored_failure_count(self) -> int:
        return sum(len(failures) for failures in self._failures_by_account.values())

    def process_event(self, event: LoginEvent) -> list[Alert]:
        """Process a single incoming event and return any newly emitted alerts."""
        self._stats.total_events += 1

        # 1. Deduplication by event_id
        if event.event_id in self._seen_event_ids:
            self._stats.duplicate_events += 1
            return []

        # 2. Lateness check (strictly greater than allowed_lateness is dropped)
        if (
            self._max_event_time is not None
            and (self._max_event_time - event.event_time) > self.allowed_lateness
        ):
            self._stats.late_dropped_events += 1
            self._seen_event_ids.add(event.event_id)
            return []

        # 3. Accept event and update watermark state
        self._seen_event_ids.add(event.event_id)
        self._stats.accepted_events += 1

        max_time_advanced = (
            self._max_event_time is None or event.event_time > self._max_event_time
        )
        if max_time_advanced:
            self._max_event_time = event.event_time

        if event.outcome == "failure":
            self._failures_by_account[event.account].append(event)
        elif event.outcome == "success":
            self._pending_successes.append(event)

        # 4. Evaluate pending successes whose evaluation point has passed the watermark
        alerts = self._evaluate_ready_successes()

        # 5. Prune failures that can no longer fall within any future/pending success window
        if max_time_advanced:
            self._prune_expired_failures()

        return alerts

    def flush(self) -> list[Alert]:
        """Evaluate all remaining pending successes at end-of-stream."""
        if not self._pending_successes:
            return []

        ready = sorted(
            self._pending_successes,
            key=lambda ev: (ev.event_time, ev.event_id),
        )
        self._pending_successes.clear()
        return self._emit_for_successes(ready)

    def process_file(self, path: Path | str) -> list[Alert]:
        """Stream all events from a JSONL file, flush pending state, and return all alerts."""
        for event in iter_jsonl_events(path):
            self.process_event(event)
        self.flush()
        return list(self._alerts)

    def _prune_expired_failures(self) -> int:
        wm = self.watermark
        if wm is None:
            return 0

        cutoff = wm - self.window
        pruned = 0
        for account, failures in list(self._failures_by_account.items()):
            remaining = [f for f in failures if f.event_time >= cutoff]
            pruned += len(failures) - len(remaining)
            if remaining:
                self._failures_by_account[account] = remaining
            else:
                del self._failures_by_account[account]
        return pruned

    def _evaluate_ready_successes(self) -> list[Alert]:
        wm = self.watermark
        if wm is None or not self._pending_successes:
            return []

        ready: list[LoginEvent] = []
        remaining: list[LoginEvent] = []
        for success in self._pending_successes:
            if wm > success.event_time:
                ready.append(success)
            else:
                remaining.append(success)

        if not ready:
            return []

        self._pending_successes = remaining
        ready.sort(key=lambda ev: (ev.event_time, ev.event_id))
        return self._emit_for_successes(ready)

    def _emit_for_successes(self, successes: list[LoginEvent]) -> list[Alert]:
        new_alerts: list[Alert] = []
        for success in successes:
            alert = self._evaluate_success(success)
            if alert is not None:
                new_alerts.append(alert)

        if new_alerts:
            self._alerts.extend(new_alerts)
            self._stats.alerts_generated += len(new_alerts)
        return new_alerts

    def _evaluate_success(self, success: LoginEvent) -> Alert | None:
        window_start = success.event_time - self.window
        failures = self._failures_by_account.get(success.account, [])
        matching_failures = [
            failure
            for failure in failures
            if window_start <= failure.event_time <= success.event_time
        ]

        if len(matching_failures) < self.min_failures:
            return None

        evidence_events = sorted(
            [*matching_failures, success],
            key=lambda ev: (ev.event_time, ev.event_id),
        )
        return Alert(
            account=success.account,
            trigger_event_id=success.event_id,
            trigger_event_time=success.event_time,
            event_ids=tuple(ev.event_id for ev in evidence_events),
        )
