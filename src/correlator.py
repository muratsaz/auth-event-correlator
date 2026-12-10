from __future__ import annotations

from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

from src.models import Alert, CorrelationStats, LoginEvent, parse_event_line
from src.state_store import SQLiteStateStore


class LateEventCorrelator:
    """Correlates out-of-order and late-arriving login events using watermark gating."""

    def __init__(
        self,
        window: timedelta = timedelta(minutes=5),
        allowed_lateness: timedelta = timedelta(minutes=2),
        min_failures: int = 3,
        state_store: SQLiteStateStore | None = None,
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
        self._state_store = state_store

        self._seen_event_ids: set[str] = set()
        self._max_event_time: datetime | None = None
        self._failures_by_account: dict[str, list[LoginEvent]] = defaultdict(list)
        self._pending_successes: list[LoginEvent] = []
        self._emitted_alert_ids: set[str] = set()
        self._alerts: list[Alert] = []
        self._stats = CorrelationStats()
        self._read_offset: int = 0
        self._line_number: int = 0

        if self._state_store is not None:
            persisted = self._state_store.load_state()
            self._max_event_time = persisted.max_event_time
            self._stats = persisted.stats
            self._read_offset = persisted.read_offset
            self._line_number = persisted.line_number
            self._seen_event_ids = set(persisted.seen_event_ids)
            for failure in persisted.active_failures:
                self._failures_by_account[failure.account].append(failure)
            self._pending_successes = list(persisted.pending_successes)
            self._emitted_alert_ids = set(persisted.emitted_alert_ids)

    @property
    def read_offset(self) -> int:
        return self._read_offset

    @property
    def line_number(self) -> int:
        return self._line_number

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

    def process_event(
        self,
        event: LoginEvent,
        *,
        read_offset: int | None = None,
        line_number: int | None = None,
    ) -> list[Alert]:
        """Process a single incoming event and return any newly emitted alerts."""
        if read_offset is not None:
            self._read_offset = read_offset
        if line_number is not None:
            self._line_number = line_number

        self._stats.total_events += 1

        # 1. Deduplication by event_id
        if event.event_id in self._seen_event_ids:
            self._stats.duplicate_events += 1
            if self._state_store is not None:
                self._state_store.record_event_step(
                    new_seen_event_id=None,
                    added_failure=None,
                    added_pending_success=None,
                    evaluated_success_ids=(),
                    emitted_alerts=(),
                    prune_cutoff=None,
                    max_event_time=self._max_event_time,
                    stats=self._stats,
                    read_offset=self._read_offset,
                    line_number=self._line_number,
                )
            return []

        # 2. Lateness check (strictly greater than allowed_lateness is dropped)
        if (
            self._max_event_time is not None
            and (self._max_event_time - event.event_time) > self.allowed_lateness
        ):
            self._stats.late_dropped_events += 1
            self._seen_event_ids.add(event.event_id)
            if self._state_store is not None:
                self._state_store.record_event_step(
                    new_seen_event_id=event.event_id,
                    added_failure=None,
                    added_pending_success=None,
                    evaluated_success_ids=(),
                    emitted_alerts=(),
                    prune_cutoff=None,
                    max_event_time=self._max_event_time,
                    stats=self._stats,
                    read_offset=self._read_offset,
                    line_number=self._line_number,
                )
            return []

        # 3. Accept event and update watermark state
        self._seen_event_ids.add(event.event_id)
        self._stats.accepted_events += 1

        max_time_advanced = (
            self._max_event_time is None or event.event_time > self._max_event_time
        )
        if max_time_advanced:
            self._max_event_time = event.event_time

        added_failure: LoginEvent | None = None
        added_pending_success: LoginEvent | None = None
        if event.outcome == "failure":
            self._failures_by_account[event.account].append(event)
            added_failure = event
        elif event.outcome == "success":
            self._pending_successes.append(event)
            added_pending_success = event

        # 4. Evaluate pending successes whose evaluation point has passed the watermark
        evaluated_success_ids, new_alerts = self._evaluate_ready_successes()

        # 5. Prune failures that can no longer fall within any future/pending success window
        prune_cutoff: datetime | None = None
        if max_time_advanced:
            wm = self.watermark
            if wm is not None:
                prune_cutoff = wm - self.window
            self._prune_expired_failures()

        if self._state_store is not None:
            self._state_store.record_event_step(
                new_seen_event_id=event.event_id,
                added_failure=added_failure,
                added_pending_success=added_pending_success,
                evaluated_success_ids=evaluated_success_ids,
                emitted_alerts=new_alerts,
                prune_cutoff=prune_cutoff,
                max_event_time=self._max_event_time,
                stats=self._stats,
                read_offset=self._read_offset,
                line_number=self._line_number,
            )

        return new_alerts

    def flush(self) -> list[Alert]:
        """Evaluate all remaining pending successes at end-of-stream."""
        if not self._pending_successes:
            return []

        ready = sorted(
            self._pending_successes,
            key=lambda ev: (ev.event_time, ev.event_id),
        )
        self._pending_successes.clear()
        evaluated_success_ids = [ev.event_id for ev in ready]
        new_alerts = self._emit_for_successes(ready)

        if self._state_store is not None:
            self._state_store.record_flush_step(
                evaluated_success_ids=evaluated_success_ids,
                emitted_alerts=new_alerts,
                stats=self._stats,
                max_event_time=self._max_event_time,
                read_offset=self._read_offset,
                line_number=self._line_number,
            )

        return new_alerts

    def process_file(
        self,
        path: Path | str,
        *,
        max_events: int | None = None,
        flush_on_eof: bool = True,
    ) -> list[Alert]:
        """Stream events from a JSONL file from the current offset and return alerts emitted in this run."""
        if max_events is not None and max_events < 0:
            raise ValueError("max_events must be non-negative")

        file_path = Path(path)
        processed_in_run = 0
        reached_eof = False

        with file_path.open("rb") as handle:
            handle.seek(self._read_offset)
            while True:
                if max_events is not None and processed_in_run >= max_events:
                    break

                line_start_offset = handle.tell()
                raw_bytes = handle.readline()
                if not raw_bytes:
                    reached_eof = True
                    break

                next_offset = handle.tell()
                next_line_number = self._line_number + 1

                if line_start_offset == 0 and raw_bytes.startswith(b"\xef\xbb\xbf"):
                    raw_bytes = raw_bytes[3:]

                text = raw_bytes.decode("utf-8")
                if not text.strip():
                    self._read_offset = next_offset
                    self._line_number = next_line_number
                    continue

                event = parse_event_line(text, line_number=next_line_number)
                self.process_event(
                    event,
                    read_offset=next_offset,
                    line_number=next_line_number,
                )
                processed_in_run += 1

        if reached_eof and flush_on_eof:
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

    def _evaluate_ready_successes(self) -> tuple[list[str], list[Alert]]:
        wm = self.watermark
        if wm is None or not self._pending_successes:
            return [], []

        ready: list[LoginEvent] = []
        remaining: list[LoginEvent] = []
        for success in self._pending_successes:
            if wm > success.event_time:
                ready.append(success)
            else:
                remaining.append(success)

        if not ready:
            return [], []

        self._pending_successes = remaining
        ready.sort(key=lambda ev: (ev.event_time, ev.event_id))
        evaluated_ids = [ev.event_id for ev in ready]
        return evaluated_ids, self._emit_for_successes(ready)

    def _emit_for_successes(self, successes: list[LoginEvent]) -> list[Alert]:
        new_alerts: list[Alert] = []
        for success in successes:
            alert = self._evaluate_success(success)
            if alert is not None and alert.alert_id not in self._emitted_alert_ids:
                self._emitted_alert_ids.add(alert.alert_id)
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
