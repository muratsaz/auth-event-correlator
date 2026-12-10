from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

VALID_OUTCOMES = frozenset({"failure", "success"})


def format_utc_timestamp(dt: datetime) -> str:
    """Format a timezone-aware datetime as an ISO-8601 UTC string with trailing 'Z'."""
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError("Timestamp must be timezone-aware")
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


@dataclass(frozen=True)
class LoginEvent:
    event_id: str
    account: str
    event_time: datetime
    outcome: str

    def __post_init__(self) -> None:
        if not isinstance(self.event_id, str) or not self.event_id.strip():
            raise ValueError("event_id must be a non-empty string")
        if not isinstance(self.account, str) or not self.account.strip():
            raise ValueError("account must be a non-empty string")
        if not isinstance(self.event_time, datetime):
            raise ValueError("event_time must be a datetime instance")
        if self.event_time.tzinfo is None or self.event_time.utcoffset() is None:
            raise ValueError("event_time must be timezone-aware")
        if self.outcome not in VALID_OUTCOMES:
            raise ValueError(f"outcome must be one of {sorted(VALID_OUTCOMES)}, got {self.outcome!r}")
        object.__setattr__(self, "event_time", self.event_time.astimezone(timezone.utc))

    def to_dict(self) -> dict[str, str]:
        return {
            "event_id": self.event_id,
            "account": self.account,
            "event_time": format_utc_timestamp(self.event_time),
            "outcome": self.outcome,
        }


def compute_alert_id(
    rule: str,
    account: str,
    trigger_event_id: str,
    event_ids: Sequence[str],
) -> str:
    """Compute a deterministic, content-addressed identifier for an alert."""
    raw = f"{rule}|{account}|{trigger_event_id}|{','.join(event_ids)}"
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]
    return f"alert-{digest}"


@dataclass(frozen=True)
class Alert:
    account: str
    trigger_event_id: str
    trigger_event_time: datetime
    event_ids: tuple[str, ...]
    rule: str = "failed_logins_before_success"
    alert_id: str = ""

    def __post_init__(self) -> None:
        if not self.alert_id:
            object.__setattr__(
                self,
                "alert_id",
                compute_alert_id(
                    self.rule,
                    self.account,
                    self.trigger_event_id,
                    self.event_ids,
                ),
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "alert_id": self.alert_id,
            "rule": self.rule,
            "account": self.account,
            "trigger_event_id": self.trigger_event_id,
            "trigger_event_time": format_utc_timestamp(self.trigger_event_time),
            "event_ids": list(self.event_ids),
        }


@dataclass
class CorrelationStats:
    total_events: int = 0
    accepted_events: int = 0
    duplicate_events: int = 0
    late_dropped_events: int = 0
    alerts_generated: int = 0

    def to_dict(self) -> dict[str, int]:
        return {
            "total_events": self.total_events,
            "accepted_events": self.accepted_events,
            "duplicate_events": self.duplicate_events,
            "late_dropped_events": self.late_dropped_events,
            "alerts_generated": self.alerts_generated,
        }


def _require_non_empty_str(data: dict[str, Any], field: str, line_number: int) -> str:
    value = data.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"Line {line_number}: field '{field}' must be a non-empty string")
    return value


def _parse_iso_utc(raw: str, line_number: int) -> datetime:
    normalized = raw.strip()
    if normalized.endswith(("Z", "z")):
        normalized = normalized[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(
            f"Line {line_number}: invalid ISO-8601 timestamp for 'event_time': {raw!r}"
        ) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(
            f"Line {line_number}: 'event_time' must include timezone information: {raw!r}"
        )
    return parsed.astimezone(timezone.utc)


def parse_event_line(line: str, line_number: int = 1) -> LoginEvent:
    """Parse and validate a single JSONL line into a LoginEvent."""
    try:
        payload = json.loads(line)
    except json.JSONDecodeError as exc:
        raise ValueError(f"Line {line_number}: invalid JSON ({exc.msg})") from exc

    if not isinstance(payload, dict):
        raise ValueError(f"Line {line_number}: expected a JSON object")

    event_id = _require_non_empty_str(payload, "event_id", line_number)
    account = _require_non_empty_str(payload, "account", line_number)
    event_time_raw = _require_non_empty_str(payload, "event_time", line_number)
    outcome = _require_non_empty_str(payload, "outcome", line_number)

    if outcome not in VALID_OUTCOMES:
        raise ValueError(
            f"Line {line_number}: invalid 'outcome' {outcome!r}; expected 'failure' or 'success'"
        )

    event_time = _parse_iso_utc(event_time_raw, line_number)
    return LoginEvent(
        event_id=event_id,
        account=account,
        event_time=event_time,
        outcome=outcome,
    )


def iter_jsonl_events(path: Path | str) -> Iterator[LoginEvent]:
    """Stream LoginEvent records from a UTF-8 JSONL file, skipping blank lines."""
    file_path = Path(path)
    with file_path.open("r", encoding="utf-8-sig") as handle:
        for line_number, raw_line in enumerate(handle, start=1):
            if not raw_line.strip():
                continue
            yield parse_event_line(raw_line, line_number=line_number)
