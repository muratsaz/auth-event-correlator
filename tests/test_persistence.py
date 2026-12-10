from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.compare_pruning import generate_synthetic_stream
from src.models import LoginEvent


def _format_iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _make_event(
    event_id: str,
    account: str,
    iso_time: str,
    outcome: str,
) -> LoginEvent:
    event_time = datetime.fromisoformat(iso_time.replace("Z", "+00:00"))
    return LoginEvent(
        event_id=event_id,
        account=account,
        event_time=event_time,
        outcome=outcome,
    )


def write_events_jsonl(events: list[LoginEvent], path: Path) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for event in events:
            record = {
                "event_id": event.event_id,
                "account": event.account,
                "event_time": _format_iso_utc(event.event_time),
                "outcome": event.outcome,
            }
            handle.write(json.dumps(record, ensure_ascii=False) + "\n")


def _run_cli_json(args: list[str]) -> dict:
    cmd = [sys.executable, "-m", "src.cli", *args]
    completed = subprocess.run(
        cmd,
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )
    if completed.returncode != 0:
        raise AssertionError(
            f"CLI exited with code {completed.returncode}\n"
            f"CMD: {' '.join(cmd)}\n"
            f"STDOUT:\n{completed.stdout}\n"
            f"STDERR:\n{completed.stderr}"
        )
    return json.loads(completed.stdout)


class TestSQLitePersistenceAndResume(unittest.TestCase):
    def test_seed42_10k_uninterrupted_vs_two_process_resume(self) -> None:
        events = generate_synthetic_stream(total_events=10_000, seed=42)
        self.assertEqual(len(events), 10_000)

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            jsonl_path = tmp_path / "stream_10k_seed42.jsonl"
            db_uninterrupted = tmp_path / "uninterrupted.db"
            db_resumed = tmp_path / "resumed.db"

            write_events_jsonl(events, jsonl_path)

            # 1. Uninterrupted baseline process
            uninterrupted_payload = _run_cli_json(
                [
                    str(jsonl_path),
                    "--state-db",
                    str(db_uninterrupted),
                    "--json",
                ]
            )
            uninterrupted_alerts = uninterrupted_payload["alerts"]

            # 2. Interrupted Process 1: commit first 5,000 events, no flush
            part1_payload = _run_cli_json(
                [
                    str(jsonl_path),
                    "--state-db",
                    str(db_resumed),
                    "--max-events",
                    "5000",
                    "--no-flush",
                    "--json",
                ]
            )
            part1_alerts = part1_payload["alerts"]

            # 3. Resumed Process 2: same DB, continue to EOF and flush
            part2_payload = _run_cli_json(
                [
                    str(jsonl_path),
                    "--state-db",
                    str(db_resumed),
                    "--json",
                ]
            )
            part2_alerts = part2_payload["alerts"]

            combined_alerts = part1_alerts + part2_alerts

            self.assertEqual(len(uninterrupted_alerts), 356)
            self.assertGreater(len(part1_alerts), 0)
            self.assertGreater(len(part2_alerts), 0)
            self.assertEqual(len(combined_alerts), 356)

            part1_ids = {alert["alert_id"] for alert in part1_alerts}
            part2_ids = {alert["alert_id"] for alert in part2_alerts}
            combined_ids = {alert["alert_id"] for alert in combined_alerts}

            self.assertEqual(len(combined_ids), 356)
            self.assertEqual(len(part1_ids & part2_ids), 0)
            self.assertEqual(combined_alerts, uninterrupted_alerts)

            # 4. Third subprocess on already-finished DB must emit 0 alerts
            part3_payload = _run_cli_json(
                [
                    str(jsonl_path),
                    "--state-db",
                    str(db_resumed),
                    "--json",
                ]
            )
            self.assertEqual(part3_payload["alerts"], [])

    def test_resume_preserves_pending_success_and_duplicates(self) -> None:
        events = [
            _make_event("evt-1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
            _make_event("evt-2", "ayse.yilmaz", "2026-01-15T10:00:30Z", "failure"),
            _make_event("evt-3", "ayse.yilmaz", "2026-01-15T10:01:00Z", "failure"),
            _make_event("evt-4", "ayse.yilmaz", "2026-01-15T10:01:30Z", "success"),
            # Duplicate of evt-1 arriving after restart
            _make_event("evt-1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
        ]

        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            jsonl_path = tmp_path / "pending_and_dup.jsonl"
            state_db = tmp_path / "state.db"

            write_events_jsonl(events, jsonl_path)

            # Process 1: stop after event 4 without flushing (success remains pending)
            part1_payload = _run_cli_json(
                [
                    str(jsonl_path),
                    "--state-db",
                    str(state_db),
                    "--max-events",
                    "4",
                    "--no-flush",
                    "--json",
                ]
            )
            self.assertEqual(part1_payload["alerts"], [])

            # Process 2: resume, detect duplicate evt-1, flush pending success
            part2_payload = _run_cli_json(
                [
                    str(jsonl_path),
                    "--state-db",
                    str(state_db),
                    "--json",
                ]
            )
            part2_alerts = part2_payload["alerts"]
            self.assertEqual(len(part2_alerts), 1)
            self.assertEqual(part2_alerts[0]["account"], "ayse.yilmaz")
            self.assertEqual(
                part2_alerts[0]["event_ids"],
                ["evt-1", "evt-2", "evt-3", "evt-4"],
            )
            self.assertEqual(part2_payload["stats"]["duplicate_events"], 1)


if __name__ == "__main__":
    unittest.main()
