from __future__ import annotations

import argparse
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.correlator import LateEventCorrelator
from src.models import LoginEvent


class UnboundedLateEventCorrelator(LateEventCorrelator):
    """Budama (pruning) eklenmeden önceki sınırsız bellekli sürümü temsil eder."""

    def _prune_expired_failures(self) -> int:
        return 0


def generate_synthetic_stream(
    total_events: int = 12_000,
    num_accounts: int = 20,
    seed: int = 42,
) -> list[LoginEvent]:
    """Deterministik, sırasız, mükerrer ve geç olaylar içeren sentetik akış üretir."""
    if total_events < 1:
        raise ValueError("total_events must be at least 1")
    if num_accounts < 1:
        raise ValueError("num_accounts must be at least 1")

    rng = random.Random(seed)
    base_time = datetime(2026, 1, 15, 10, 0, 0, tzinfo=timezone.utc)
    accounts = [f"user-{idx:02d}" for idx in range(1, num_accounts + 1)]

    events: list[LoginEvent] = []
    seen_history: list[LoginEvent] = []
    scheduled_delayed: dict[int, LoginEvent] = {}
    next_id = 1

    def make_event(account: str, offset_seconds: int, outcome: str) -> LoginEvent:
        nonlocal next_id
        ev = LoginEvent(
            event_id=f"evt-{next_id:06d}",
            account=account,
            event_time=base_time + timedelta(seconds=max(0, offset_seconds)),
            outcome=outcome,
        )
        next_id += 1
        return ev

    for idx in range(total_events):
        now_sec = idx

        # 1. Önceden planlanmış sırasız (2 dk tolerans içi gecikmeli) olayları yayınla
        if idx in scheduled_delayed:
            ev = scheduled_delayed.pop(idx)
            events.append(ev)
            seen_history.append(ev)
            continue

        # 2. >2 dakika geç gelen olaylar (late_dropped_events kapsamı)
        if idx >= 200 and idx % 60 == 17:
            late_delay = rng.randint(150, 480)
            account = accounts[rng.randrange(num_accounts)]
            outcome = "failure" if rng.random() < 0.8 else "success"
            ev = make_event(account, now_sec - late_delay, outcome)
            events.append(ev)
            seen_history.append(ev)
            continue

        # 3. Mükerrer (duplicate) olaylar (hem yakın hem uzak geçmişten)
        if idx >= 30 and idx % 50 == 23 and seen_history:
            if (idx // 50) % 2 == 0:
                dup_source = seen_history[-rng.randint(1, min(25, len(seen_history)))]
            else:
                dup_source = seen_history[rng.randrange(len(seen_history))]
            events.append(dup_source)
            continue

        # 4. Düzenli saldırı desenleri (5 dk içinde >=3 failure + 1 success)
        burst_offset = idx % 80
        if idx >= 80 and burst_offset in (0, 1, 2, 3):
            burst_num = idx // 80
            burst_base = burst_num * 80
            account = accounts[burst_num % num_accounts]

            if burst_num % 2 == 0:
                # Sıralı saldırı deseni: 3 failure ardından 1 success
                if burst_offset == 0:
                    ev = make_event(account, burst_base - 45, "failure")
                elif burst_offset == 1:
                    ev = make_event(account, burst_base - 30, "failure")
                elif burst_offset == 2:
                    ev = make_event(account, burst_base - 15, "failure")
                else:
                    ev = make_event(account, burst_base + 3, "success")
            else:
                # Sırasız saldırı deseni: success, 3. failure'dan önce gelir
                if burst_offset == 0:
                    ev = make_event(account, burst_base - 40, "failure")
                elif burst_offset == 1:
                    ev = make_event(account, burst_base - 20, "failure")
                elif burst_offset == 2:
                    ev = make_event(account, burst_base + 2, "success")
                else:
                    delayed_failure = make_event(account, burst_base - 10, "failure")
                    deliver_at = idx + 25
                    if deliver_at < total_events and deliver_at not in scheduled_delayed:
                        scheduled_delayed[deliver_at] = delayed_failure
                        other_account = accounts[(burst_num + 5) % num_accounts]
                        ev = make_event(other_account, now_sec - rng.randint(0, 60), "failure")
                    else:
                        ev = delayed_failure

            events.append(ev)
            seen_history.append(ev)
            continue

        # 5. Olağan başarılı girişler (alarm tetiklemeyebilen)
        if idx % 37 == 5:
            account = accounts[rng.randrange(num_accounts)]
            ev = make_event(account, now_sec - rng.randint(0, 30), "success")
            events.append(ev)
            seen_history.append(ev)
            continue

        # 6. Arka plan başarısız girişleri (0-90 sn arası hafif gecikme / sırasızlık)
        account = accounts[rng.randrange(num_accounts)]
        jitter = rng.randint(0, 90)
        ev = make_event(account, now_sec - jitter, "failure")
        events.append(ev)
        seen_history.append(ev)

    return events


def run_comparison(
    total_events: int = 12_000,
    checkpoint_step: int = 2_000,
    seed: int = 42,
) -> dict[str, Any]:
    events = generate_synthetic_stream(total_events=total_events, seed=seed)

    old_correlator = UnboundedLateEventCorrelator()
    new_correlator = LateEventCorrelator()

    old_peak = 0
    new_peak = 0
    checkpoints: list[tuple[int, int, int]] = []

    for count, event in enumerate(events, start=1):
        old_correlator.process_event(event)
        new_correlator.process_event(event)

        old_stored = old_correlator.stored_failure_count
        new_stored = new_correlator.stored_failure_count

        if old_stored > old_peak:
            old_peak = old_stored
        if new_stored > new_peak:
            new_peak = new_stored

        if count % checkpoint_step == 0 or count == total_events:
            checkpoints.append((count, old_stored, new_stored))

    old_correlator.flush()
    new_correlator.flush()

    old_final = old_correlator.stored_failure_count
    new_final = new_correlator.stored_failure_count
    old_peak = max(old_peak, old_final)
    new_peak = max(new_peak, new_final)

    old_alerts = [alert.to_dict() for alert in old_correlator.alerts]
    new_alerts = [alert.to_dict() for alert in new_correlator.alerts]
    old_stats = old_correlator.stats.to_dict()
    new_stats = new_correlator.stats.to_dict()

    alerts_match = old_alerts == new_alerts
    stats_match = old_stats == new_stats

    min_time = min(ev.event_time for ev in events)
    max_time = max(ev.event_time for ev in events)
    duration_minutes = (max_time - min_time).total_seconds() / 60.0

    return {
        "total_events": len(events),
        "duration_minutes": duration_minutes,
        "checkpoints": checkpoints,
        "old_peak": old_peak,
        "new_peak": new_peak,
        "old_final": old_final,
        "new_final": new_final,
        "old_alerts": old_alerts,
        "new_alerts": new_alerts,
        "old_stats": old_stats,
        "new_stats": new_stats,
        "alerts_match": alerts_match,
        "stats_match": stats_match,
    }


def print_report(result: dict[str, Any]) -> None:
    stats = result["new_stats"]
    old_peak = result["old_peak"]
    new_peak = result["new_peak"]
    old_final = result["old_final"]
    new_final = result["new_final"]

    peak_reduction = ((old_peak - new_peak) / old_peak * 100.0) if old_peak else 0.0
    final_reduction = ((old_final - new_final) / old_final * 100.0) if old_final else 0.0

    print("=== Sınırlı Bellek (Budama) Karşılaştırma Raporu ===")
    print(f"İşlenen toplam olay sayısı : {result['total_events']}")
    print(f"Akış olay-zamanı süresi    : {result['duration_minutes']:.1f} dakika")
    print(f"Üretilen alarm sayısı      : {stats['alerts_generated']}")
    print(f"Mükerrer (duplicate) olay  : {stats['duplicate_events']}")
    print(f"Geç (late dropped) olay    : {stats['late_dropped_events']}")
    print()
    print("Kontrol Noktaları (Bellekte Saklanan Başarısız Giriş Sayısı):")
    print(f"{'Olay Sayısı':>12} | {'Eski Sürüm Saklanan':>20} | {'Yeni Sürüm Saklanan':>20}")
    print("-" * 58)
    for count, old_stored, new_stored in result["checkpoints"]:
        print(f"{count:>12} | {old_stored:>20} | {new_stored:>20}")
    print()
    print("Özet (Önce / Sonra):")
    print(
        f"- Tepe (Peak) saklanan kayıt : Eski = {old_peak} | Yeni = {new_peak} "
        f"(%{peak_reduction:.1f} azalma)"
    )
    print(
        f"- Son (Final) saklanan kayıt : Eski = {old_final} | Yeni = {new_final} "
        f"(%{final_reduction:.1f} azalma)"
    )
    print()
    if result["alerts_match"] and result["stats_match"]:
        print(
            "Doğrulama: BAŞARILI — Eski ve yeni sürümlerin ürettiği tüm alarmlar "
            "(destekleyici event_ids dahil) ve tüm istatistikler %100 birebir eşleşiyor."
        )
    else:
        print("Doğrulama: BAŞARISIZ — Eski ve yeni sürümler arasında tutarsızlık tespit edildi!")
        if not result["alerts_match"]:
            print(
                f"  Alarm uyuşmazlığı: eski={len(result['old_alerts'])}, "
                f"yeni={len(result['new_alerts'])}"
            )
        if not result["stats_match"]:
            print(f"  İstatistik uyuşmazlığı: eski={result['old_stats']}, yeni={result['new_stats']}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Sınırsız bellekli eski sürüm ile watermark tabanlı budama yapan yeni sürümü "
            "aynı sentetik olay akışı üzerinde karşılaştırır."
        )
    )
    parser.add_argument(
        "--events",
        type=int,
        default=12_000,
        help="Üretilecek sentetik olay sayısı (varsayılan: 12000).",
    )
    parser.add_argument(
        "--checkpoint-step",
        type=int,
        default=2_000,
        help="Kontrol noktası aralığı (varsayılan: 2000).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Deterministik akış üretimi için rastgelelik tohumu (varsayılan: 42).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")

    args = parse_args(argv)
    if args.events < 1:
        print("Hata: --events en az 1 olmalıdır.", file=sys.stderr)
        return 2
    if args.checkpoint_step < 1:
        print("Hata: --checkpoint-step en az 1 olmalıdır.", file=sys.stderr)
        return 2

    result = run_comparison(
        total_events=args.events,
        checkpoint_step=args.checkpoint_step,
        seed=args.seed,
    )
    print_report(result)

    if not (result["alerts_match"] and result["stats_match"]):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
