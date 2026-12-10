from datetime import datetime, timedelta
from pathlib import Path
import unittest

from src.correlator import LateEventCorrelator
from src.models import LoginEvent

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"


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


class TestLateEventCorrelator(unittest.TestCase):
    def test_demo_in_order(self) -> None:
        correlator = LateEventCorrelator()
        alerts = correlator.process_file(DATA_DIR / "demo_in_order.jsonl")

        self.assertEqual(len(alerts), 1)
        alert = alerts[0]
        self.assertEqual(alert.account, "ayse.yilmaz")
        self.assertEqual(alert.event_ids, ("evt-1", "evt-2", "evt-3", "evt-4"))
        self.assertEqual(correlator.stats.duplicate_events, 0)
        self.assertEqual(correlator.stats.late_dropped_events, 0)
        self.assertEqual(correlator.stats.alerts_generated, 1)

    def test_demo_success_first(self) -> None:
        correlator = LateEventCorrelator()
        alerts = correlator.process_file(DATA_DIR / "demo_success_first.jsonl")

        self.assertEqual(len(alerts), 1)
        alert = alerts[0]
        self.assertEqual(alert.account, "ayse.yilmaz")
        self.assertEqual(alert.event_ids, ("evt-1", "evt-2", "evt-3", "evt-4"))
        self.assertEqual(correlator.stats.duplicate_events, 0)
        self.assertEqual(correlator.stats.late_dropped_events, 0)

    def test_demo_duplicate_failure(self) -> None:
        correlator = LateEventCorrelator()
        alerts = correlator.process_file(DATA_DIR / "demo_duplicate_failure.jsonl")

        self.assertEqual(len(alerts), 1)
        alert = alerts[0]
        self.assertEqual(alert.account, "ayse.yilmaz")
        self.assertEqual(alert.event_ids, ("evt-1", "evt-2", "evt-3", "evt-4"))
        self.assertEqual(correlator.stats.duplicate_events, 1)
        self.assertEqual(correlator.stats.accepted_events, 4)
        self.assertEqual(correlator.stats.late_dropped_events, 0)

    def test_all_three_demos_produce_identical_alert(self) -> None:
        demo_files = [
            DATA_DIR / "demo_in_order.jsonl",
            DATA_DIR / "demo_success_first.jsonl",
            DATA_DIR / "demo_duplicate_failure.jsonl",
        ]
        results = []
        for path in demo_files:
            correlator = LateEventCorrelator()
            alerts = correlator.process_file(path)
            self.assertEqual(len(alerts), 1)
            results.append(alerts[0].to_dict())

        self.assertEqual(results[0], results[1])
        self.assertEqual(results[1], results[2])

    def test_different_accounts_do_not_merge(self) -> None:
        correlator = LateEventCorrelator()
        events = [
            _make_event("e1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
            _make_event("e2", "ayse.yilmaz", "2026-01-15T10:00:20Z", "failure"),
            _make_event("e3", "mehmet.demir", "2026-01-15T10:00:40Z", "failure"),
            _make_event("e4", "mehmet.demir", "2026-01-15T10:01:00Z", "failure"),
            _make_event("e5", "ayse.yilmaz", "2026-01-15T10:01:20Z", "success"),
        ]
        alerts = []
        for event in events:
            alerts.extend(correlator.process_event(event))
        alerts.extend(correlator.flush())

        self.assertEqual(alerts, [])
        self.assertEqual(correlator.stats.alerts_generated, 0)

    def test_two_failures_not_enough(self) -> None:
        correlator = LateEventCorrelator()
        events = [
            _make_event("e1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
            _make_event("e2", "ayse.yilmaz", "2026-01-15T10:00:30Z", "failure"),
            _make_event("e2", "ayse.yilmaz", "2026-01-15T10:00:30Z", "failure"),
            _make_event("e3", "ayse.yilmaz", "2026-01-15T10:01:00Z", "success"),
        ]
        alerts = []
        for event in events:
            alerts.extend(correlator.process_event(event))
        alerts.extend(correlator.flush())

        self.assertEqual(alerts, [])
        self.assertEqual(correlator.stats.duplicate_events, 1)
        self.assertEqual(correlator.stats.accepted_events, 3)

    def test_exact_two_minute_lateness_accepted(self) -> None:
        correlator = LateEventCorrelator(
            window=timedelta(minutes=5),
            allowed_lateness=timedelta(minutes=2),
            min_failures=3,
        )
        events = [
            _make_event("e4", "ayse.yilmaz", "2026-01-15T10:02:00Z", "success"),
            _make_event("e1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
            _make_event("e2", "ayse.yilmaz", "2026-01-15T10:00:30Z", "failure"),
            _make_event("e3", "ayse.yilmaz", "2026-01-15T10:01:00Z", "failure"),
        ]
        alerts = []
        for event in events:
            alerts.extend(correlator.process_event(event))
        alerts.extend(correlator.flush())

        self.assertEqual(correlator.stats.late_dropped_events, 0)
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0].event_ids, ("e1", "e2", "e3", "e4"))

    def test_beyond_two_minute_lateness_rejected(self) -> None:
        correlator = LateEventCorrelator(
            window=timedelta(minutes=5),
            allowed_lateness=timedelta(minutes=2),
            min_failures=3,
        )
        events = [
            _make_event("e4", "ayse.yilmaz", "2026-01-15T10:02:01Z", "success"),
            _make_event("e1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
            _make_event("e2", "ayse.yilmaz", "2026-01-15T10:00:30Z", "failure"),
            _make_event("e3", "ayse.yilmaz", "2026-01-15T10:01:00Z", "failure"),
        ]
        alerts = []
        for event in events:
            alerts.extend(correlator.process_event(event))
        alerts.extend(correlator.flush())

        self.assertEqual(correlator.stats.late_dropped_events, 1)
        self.assertEqual(alerts, [])

    def test_five_minute_window_boundary(self) -> None:
        # Failure strictly older than 5 minutes before success (09:59:59 vs 10:05:00) is excluded.
        correlator_outside = LateEventCorrelator(
            window=timedelta(minutes=5),
            allowed_lateness=timedelta(minutes=2),
            min_failures=3,
        )
        outside_events = [
            _make_event("f1", "ayse.yilmaz", "2026-01-15T09:59:59Z", "failure"),
            _make_event("f2", "ayse.yilmaz", "2026-01-15T10:02:00Z", "failure"),
            _make_event("f3", "ayse.yilmaz", "2026-01-15T10:03:00Z", "failure"),
            _make_event("s1", "ayse.yilmaz", "2026-01-15T10:05:00Z", "success"),
        ]
        outside_alerts = []
        for event in outside_events:
            outside_alerts.extend(correlator_outside.process_event(event))
        outside_alerts.extend(correlator_outside.flush())
        self.assertEqual(outside_alerts, [])

        # Failure at exact 5-minute boundary (10:00:00 vs 10:05:00) is included.
        correlator_exact = LateEventCorrelator(
            window=timedelta(minutes=5),
            allowed_lateness=timedelta(minutes=2),
            min_failures=3,
        )
        exact_events = [
            _make_event("f1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
            _make_event("f2", "ayse.yilmaz", "2026-01-15T10:02:00Z", "failure"),
            _make_event("f3", "ayse.yilmaz", "2026-01-15T10:03:00Z", "failure"),
            _make_event("s1", "ayse.yilmaz", "2026-01-15T10:05:00Z", "success"),
        ]
        exact_alerts = []
        for event in exact_events:
            exact_alerts.extend(correlator_exact.process_event(event))
        exact_alerts.extend(correlator_exact.flush())
        self.assertEqual(len(exact_alerts), 1)
        self.assertEqual(exact_alerts[0].event_ids, ("f1", "f2", "f3", "s1"))

    def test_watermark_triggers_mid_stream_and_eof_flushes(self) -> None:
        correlator = LateEventCorrelator(
            window=timedelta(minutes=5),
            allowed_lateness=timedelta(minutes=2),
            min_failures=3,
        )

        # First account's events: watermark reaches 09:59:30, so 10:01:30 success stays pending.
        initial_events = [
            _make_event("a1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
            _make_event("a2", "ayse.yilmaz", "2026-01-15T10:00:30Z", "failure"),
            _make_event("a3", "ayse.yilmaz", "2026-01-15T10:01:00Z", "failure"),
            _make_event("a4", "ayse.yilmaz", "2026-01-15T10:01:30Z", "success"),
        ]
        for event in initial_events:
            self.assertEqual(correlator.process_event(event), [])

        # Advancing max_event_time to 10:03:31 pushes watermark to 10:01:31 (> 10:01:30),
        # evaluating ayse.yilmaz's success mid-stream before flush().
        advancing_event = _make_event(
            "m1", "mehmet.demir", "2026-01-15T10:03:31Z", "failure"
        )
        mid_stream_alerts = correlator.process_event(advancing_event)
        self.assertEqual(len(mid_stream_alerts), 1)
        self.assertEqual(mid_stream_alerts[0].account, "ayse.yilmaz")
        self.assertEqual(mid_stream_alerts[0].event_ids, ("a1", "a2", "a3", "a4"))

        # Second account's events arrive with event_time >= watermark (10:01:31)
        # and success at 10:03:30 (> watermark), so it remains pending until flush().
        pending_events = [
            _make_event("c1", "can.kaya", "2026-01-15T10:02:00Z", "failure"),
            _make_event("c2", "can.kaya", "2026-01-15T10:02:30Z", "failure"),
            _make_event("c3", "can.kaya", "2026-01-15T10:03:00Z", "failure"),
            _make_event("c4", "can.kaya", "2026-01-15T10:03:30Z", "success"),
        ]
        for event in pending_events:
            self.assertEqual(correlator.process_event(event), [])

        flushed_alerts = correlator.flush()
        self.assertEqual(len(flushed_alerts), 1)
        self.assertEqual(flushed_alerts[0].account, "can.kaya")
        self.assertEqual(flushed_alerts[0].event_ids, ("c1", "c2", "c3", "c4"))
        self.assertEqual(correlator.stats.alerts_generated, 2)

    def test_prune_preserves_exact_boundary_and_removes_older(self) -> None:
        correlator = LateEventCorrelator(
            window=timedelta(minutes=5),
            allowed_lateness=timedelta(minutes=2),
            min_failures=3,
        )
        failures = [
            _make_event("f1", "ayse.yilmaz", "2026-01-15T09:59:59Z", "failure"),
            _make_event("f2", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
            _make_event("f3", "ayse.yilmaz", "2026-01-15T10:00:01Z", "failure"),
        ]
        for event in failures:
            correlator.process_event(event)
        self.assertEqual(correlator.stored_failure_count, 3)

        # Advance max_event_time to 10:07:00 -> wm = 10:05:00, cutoff = 10:00:00.
        # 09:59:59 is strictly < cutoff and pruned; 10:00:00 and 10:00:01 remain.
        correlator.process_event(
            _make_event("s-other-1", "mehmet.demir", "2026-01-15T10:07:00Z", "success")
        )
        self.assertEqual(correlator.stored_failure_count, 2)
        remaining_ids = [
            ev.event_id for ev in correlator._failures_by_account["ayse.yilmaz"]
        ]
        self.assertEqual(remaining_ids, ["f2", "f3"])

        # Advance max_event_time to 10:07:01 -> wm = 10:05:01, cutoff = 10:00:01.
        # 10:00:00 is now pruned; 10:00:01 remains.
        correlator.process_event(
            _make_event("s-other-2", "mehmet.demir", "2026-01-15T10:07:01Z", "success")
        )
        self.assertEqual(correlator.stored_failure_count, 1)
        remaining_ids = [
            ev.event_id for ev in correlator._failures_by_account["ayse.yilmaz"]
        ]
        self.assertEqual(remaining_ids, ["f3"])

    def test_pending_alert_evidence_not_pruned_early(self) -> None:
        correlator = LateEventCorrelator(
            window=timedelta(minutes=5),
            allowed_lateness=timedelta(minutes=2),
            min_failures=3,
        )
        events = [
            _make_event("f1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"),
            _make_event("f2", "ayse.yilmaz", "2026-01-15T10:00:30Z", "failure"),
            _make_event("f3", "ayse.yilmaz", "2026-01-15T10:01:00Z", "failure"),
            _make_event("s1", "ayse.yilmaz", "2026-01-15T10:05:00Z", "success"),
        ]
        for event in events:
            self.assertEqual(correlator.process_event(event), [])

        # Advance max_event_time to 10:07:00 -> wm = 10:05:00 (success still pending),
        # cutoff = 10:00:00 (f1 at 10:00:00 is preserved).
        alerts_at_boundary = correlator.process_event(
            _make_event("s-other-1", "mehmet.demir", "2026-01-15T10:07:00Z", "success")
        )
        self.assertEqual(alerts_at_boundary, [])
        self.assertEqual(correlator.stored_failure_count, 3)

        # Advance max_event_time to 10:07:01 -> wm = 10:05:01 > 10:05:00, cutoff = 10:00:01.
        # Pending success at 10:05:00 must be evaluated BEFORE f1 (10:00:00) is pruned.
        alerts_after = correlator.process_event(
            _make_event("s-other-2", "mehmet.demir", "2026-01-15T10:07:01Z", "success")
        )
        self.assertEqual(len(alerts_after), 1)
        self.assertEqual(alerts_after[0].account, "ayse.yilmaz")
        self.assertEqual(alerts_after[0].event_ids, ("f1", "f2", "f3", "s1"))
        # After evaluation, f1 (10:00:00 < 10:00:01) has been pruned.
        self.assertEqual(correlator.stored_failure_count, 2)

    def test_pruned_failure_duplicate_still_counted_as_duplicate(self) -> None:
        correlator = LateEventCorrelator(
            window=timedelta(minutes=5),
            allowed_lateness=timedelta(minutes=2),
            min_failures=3,
        )
        original_failure = _make_event(
            "f1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure"
        )
        correlator.process_event(original_failure)
        self.assertEqual(correlator.stored_failure_count, 1)

        # Advance max_event_time past 10:07:00 so f1 is pruned (cutoff = 10:01:00).
        correlator.process_event(
            _make_event("s-other", "mehmet.demir", "2026-01-15T10:08:00Z", "success")
        )
        self.assertEqual(correlator.stored_failure_count, 0)

        accepted_before = correlator.stats.accepted_events
        late_dropped_before = correlator.stats.late_dropped_events
        duplicates_before = correlator.stats.duplicate_events

        # Re-sending the pruned failure's exact event_id counts as a duplicate.
        correlator.process_event(original_failure)
        self.assertEqual(correlator.stats.duplicate_events, duplicates_before + 1)
        self.assertEqual(correlator.stats.late_dropped_events, late_dropped_before)
        self.assertEqual(correlator.stats.accepted_events, accepted_before)

    def test_empty_account_keys_removed_on_prune(self) -> None:
        correlator = LateEventCorrelator(
            window=timedelta(minutes=5),
            allowed_lateness=timedelta(minutes=2),
            min_failures=3,
        )
        correlator.process_event(
            _make_event("f1", "ayse.yilmaz", "2026-01-15T10:00:00Z", "failure")
        )
        correlator.process_event(
            _make_event("f2", "ayse.yilmaz", "2026-01-15T10:00:30Z", "failure")
        )
        self.assertIn("ayse.yilmaz", correlator._failures_by_account)
        self.assertEqual(correlator.stored_failure_count, 2)

        # Advance max_event_time so cutoff = 10:01:00, expiring all ayse.yilmaz failures.
        correlator.process_event(
            _make_event("s-other", "mehmet.demir", "2026-01-15T10:08:00Z", "success")
        )
        self.assertNotIn("ayse.yilmaz", correlator._failures_by_account)
        self.assertEqual(correlator.stored_failure_count, 0)


if __name__ == "__main__":
    unittest.main()
