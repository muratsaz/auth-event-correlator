from __future__ import annotations

import json
import sqlite3
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import TracebackType

from src.models import Alert, CorrelationStats, LoginEvent, format_utc_timestamp

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def _datetime_to_us(dt: datetime) -> int:
    """Convert a timezone-aware datetime to integer microseconds since UTC epoch."""
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware")
    return (dt.astimezone(timezone.utc) - EPOCH) // timedelta(microseconds=1)


def _parse_iso_utc(raw: str) -> datetime:
    normalized = raw.strip()
    if normalized.endswith(("Z", "z")):
        normalized = normalized[:-1] + "+00:00"
    return datetime.fromisoformat(normalized).astimezone(timezone.utc)


@dataclass
class PersistedState:
    max_event_time: datetime | None = None
    stats: CorrelationStats = field(default_factory=CorrelationStats)
    read_offset: int = 0
    line_number: int = 0
    seen_event_ids: set[str] = field(default_factory=set)
    active_failures: list[LoginEvent] = field(default_factory=list)
    pending_successes: list[LoginEvent] = field(default_factory=list)
    emitted_alert_ids: set[str] = field(default_factory=set)


class SQLiteStateStore:
    """SQLite-backed transactional state store for checkpoint and resume."""

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        if str(db_path) != ":memory:" and self.db_path.parent:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self._conn = sqlite3.connect(str(db_path), isolation_level=None)
        self._closed = False
        self._conn.execute("PRAGMA journal_mode = WAL;")
        self._conn.execute("PRAGMA synchronous = NORMAL;")
        self._init_schema()

    def _init_schema(self) -> None:
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS correlator_meta (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    max_event_time_iso TEXT,
                    total_events INTEGER NOT NULL,
                    accepted_events INTEGER NOT NULL,
                    duplicate_events INTEGER NOT NULL,
                    late_dropped_events INTEGER NOT NULL,
                    alerts_generated INTEGER NOT NULL,
                    read_offset INTEGER NOT NULL,
                    line_number INTEGER NOT NULL
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS seen_events (
                    event_id TEXT PRIMARY KEY
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS active_failures (
                    event_id TEXT PRIMARY KEY,
                    account TEXT NOT NULL,
                    event_time_iso TEXT NOT NULL,
                    event_time_us INTEGER NOT NULL
                )
                """
            )
            self._conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_active_failures_time
                ON active_failures(event_time_us)
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS pending_successes (
                    event_id TEXT PRIMARY KEY,
                    account TEXT NOT NULL,
                    event_time_iso TEXT NOT NULL,
                    event_time_us INTEGER NOT NULL
                )
                """
            )
            self._conn.execute(
                """
                CREATE TABLE IF NOT EXISTS emitted_alerts (
                    alert_id TEXT PRIMARY KEY,
                    rule TEXT NOT NULL,
                    account TEXT NOT NULL,
                    trigger_event_id TEXT NOT NULL UNIQUE,
                    trigger_event_time_iso TEXT NOT NULL,
                    event_ids_json TEXT NOT NULL
                )
                """
            )
            self._conn.execute("COMMIT")
        except BaseException:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def load_state(self) -> PersistedState:
        """Load the full persisted correlator state from SQLite."""
        meta_row = self._conn.execute(
            """
            SELECT
                max_event_time_iso,
                total_events,
                accepted_events,
                duplicate_events,
                late_dropped_events,
                alerts_generated,
                read_offset,
                line_number
            FROM correlator_meta
            WHERE id = 1
            """
        ).fetchone()

        if meta_row is None:
            return PersistedState()

        (
            max_event_time_iso,
            total_events,
            accepted_events,
            duplicate_events,
            late_dropped_events,
            alerts_generated,
            read_offset,
            line_number,
        ) = meta_row

        max_event_time = (
            _parse_iso_utc(max_event_time_iso)
            if max_event_time_iso is not None
            else None
        )
        stats = CorrelationStats(
            total_events=total_events,
            accepted_events=accepted_events,
            duplicate_events=duplicate_events,
            late_dropped_events=late_dropped_events,
            alerts_generated=alerts_generated,
        )

        seen_event_ids = {
            row[0]
            for row in self._conn.execute("SELECT event_id FROM seen_events")
        }

        active_failures = [
            LoginEvent(
                event_id=row[0],
                account=row[1],
                event_time=_parse_iso_utc(row[2]),
                outcome="failure",
            )
            for row in self._conn.execute(
                """
                SELECT event_id, account, event_time_iso
                FROM active_failures
                ORDER BY event_time_us ASC, event_id ASC
                """
            )
        ]

        pending_successes = [
            LoginEvent(
                event_id=row[0],
                account=row[1],
                event_time=_parse_iso_utc(row[2]),
                outcome="success",
            )
            for row in self._conn.execute(
                """
                SELECT event_id, account, event_time_iso
                FROM pending_successes
                ORDER BY event_time_us ASC, event_id ASC
                """
            )
        ]

        emitted_alert_ids = {
            row[0]
            for row in self._conn.execute("SELECT alert_id FROM emitted_alerts")
        }

        return PersistedState(
            max_event_time=max_event_time,
            stats=stats,
            read_offset=read_offset,
            line_number=line_number,
            seen_event_ids=seen_event_ids,
            active_failures=active_failures,
            pending_successes=pending_successes,
            emitted_alert_ids=emitted_alert_ids,
        )

    def _upsert_meta(
        self,
        max_event_time: datetime | None,
        stats: CorrelationStats,
        read_offset: int,
        line_number: int,
    ) -> None:
        max_time_iso = (
            format_utc_timestamp(max_event_time)
            if max_event_time is not None
            else None
        )
        self._conn.execute(
            """
            INSERT INTO correlator_meta (
                id,
                max_event_time_iso,
                total_events,
                accepted_events,
                duplicate_events,
                late_dropped_events,
                alerts_generated,
                read_offset,
                line_number
            ) VALUES (1, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                max_event_time_iso = excluded.max_event_time_iso,
                total_events = excluded.total_events,
                accepted_events = excluded.accepted_events,
                duplicate_events = excluded.duplicate_events,
                late_dropped_events = excluded.late_dropped_events,
                alerts_generated = excluded.alerts_generated,
                read_offset = excluded.read_offset,
                line_number = excluded.line_number
            """,
            (
                max_time_iso,
                stats.total_events,
                stats.accepted_events,
                stats.duplicate_events,
                stats.late_dropped_events,
                stats.alerts_generated,
                read_offset,
                line_number,
            ),
        )

    def _insert_emitted_alerts(self, emitted_alerts: Sequence[Alert]) -> None:
        if not emitted_alerts:
            return
        self._conn.executemany(
            """
            INSERT INTO emitted_alerts (
                alert_id,
                rule,
                account,
                trigger_event_id,
                trigger_event_time_iso,
                event_ids_json
            ) VALUES (?, ?, ?, ?, ?, ?)
            """,
            [
                (
                    alert.alert_id,
                    alert.rule,
                    alert.account,
                    alert.trigger_event_id,
                    format_utc_timestamp(alert.trigger_event_time),
                    json.dumps(list(alert.event_ids)),
                )
                for alert in emitted_alerts
            ],
        )

    def record_event_step(
        self,
        new_seen_event_id: str | None,
        added_failure: LoginEvent | None,
        added_pending_success: LoginEvent | None,
        evaluated_success_ids: Sequence[str],
        emitted_alerts: Sequence[Alert],
        prune_cutoff: datetime | None,
        max_event_time: datetime | None,
        stats: CorrelationStats,
        read_offset: int,
        line_number: int,
    ) -> None:
        """Atomically persist all state transitions for a single processed event."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            if new_seen_event_id is not None:
                self._conn.execute(
                    "INSERT OR IGNORE INTO seen_events (event_id) VALUES (?)",
                    (new_seen_event_id,),
                )

            if added_failure is not None:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO active_failures (
                        event_id, account, event_time_iso, event_time_us
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (
                        added_failure.event_id,
                        added_failure.account,
                        format_utc_timestamp(added_failure.event_time),
                        _datetime_to_us(added_failure.event_time),
                    ),
                )

            if added_pending_success is not None:
                self._conn.execute(
                    """
                    INSERT OR IGNORE INTO pending_successes (
                        event_id, account, event_time_iso, event_time_us
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (
                        added_pending_success.event_id,
                        added_pending_success.account,
                        format_utc_timestamp(added_pending_success.event_time),
                        _datetime_to_us(added_pending_success.event_time),
                    ),
                )

            if evaluated_success_ids:
                self._conn.executemany(
                    "DELETE FROM pending_successes WHERE event_id = ?",
                    [(event_id,) for event_id in evaluated_success_ids],
                )

            self._insert_emitted_alerts(emitted_alerts)

            if prune_cutoff is not None:
                self._conn.execute(
                    "DELETE FROM active_failures WHERE event_time_us < ?",
                    (_datetime_to_us(prune_cutoff),),
                )

            self._upsert_meta(
                max_event_time=max_event_time,
                stats=stats,
                read_offset=read_offset,
                line_number=line_number,
            )
            self._conn.execute("COMMIT")
        except BaseException:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def record_flush_step(
        self,
        evaluated_success_ids: Sequence[str],
        emitted_alerts: Sequence[Alert],
        stats: CorrelationStats,
        max_event_time: datetime | None,
        read_offset: int,
        line_number: int,
    ) -> None:
        """Atomically persist all state transitions for a flush() call."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            if evaluated_success_ids:
                self._conn.executemany(
                    "DELETE FROM pending_successes WHERE event_id = ?",
                    [(event_id,) for event_id in evaluated_success_ids],
                )

            self._insert_emitted_alerts(emitted_alerts)

            self._upsert_meta(
                max_event_time=max_event_time,
                stats=stats,
                read_offset=read_offset,
                line_number=line_number,
            )
            self._conn.execute("COMMIT")
        except BaseException:
            if self._conn.in_transaction:
                self._conn.execute("ROLLBACK")
            raise

    def get_emitted_alerts(self) -> list[Alert]:
        """Return all persisted alerts in emission order."""
        rows = self._conn.execute(
            """
            SELECT
                alert_id,
                rule,
                account,
                trigger_event_id,
                trigger_event_time_iso,
                event_ids_json
            FROM emitted_alerts
            ORDER BY rowid ASC
            """
        ).fetchall()
        return [
            Alert(
                account=row[2],
                trigger_event_id=row[3],
                trigger_event_time=_parse_iso_utc(row[4]),
                event_ids=tuple(json.loads(row[5])),
                rule=row[1],
                alert_id=row[0],
            )
            for row in rows
        ]

    def close(self) -> None:
        if not self._closed:
            self._conn.close()
            self._closed = True

    def __enter__(self) -> SQLiteStateStore:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()
