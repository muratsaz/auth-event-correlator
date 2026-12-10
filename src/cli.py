from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from datetime import timedelta
from pathlib import Path

from src.correlator import LateEventCorrelator
from src.models import Alert, CorrelationStats, format_utc_timestamp
from src.state_store import SQLiteStateStore


def _ensure_utf8_streams() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            try:
                reconfigure(encoding="utf-8")
            except (OSError, ValueError):
                pass


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m src.cli",
        description="Geç gelen ve sırasız güvenlik olaylarını korele eder.",
    )
    parser.add_argument(
        "input_jsonl",
        type=Path,
        help="Giriş JSONL olay dosyasının yolu.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="as_json",
        help="Sonuçları JSON formatında yazdır.",
    )
    parser.add_argument(
        "--window-minutes",
        type=float,
        default=5.0,
        help="Başarısız girişlerin aranacağı korelasyon penceresi (dakika, varsayılan: 5).",
    )
    parser.add_argument(
        "--lateness-minutes",
        type=float,
        default=2.0,
        help="İzin verilen maksimum olay gecikmesi (dakika, varsayılan: 2).",
    )
    parser.add_argument(
        "--min-failures",
        type=int,
        default=3,
        help="Alarm için gereken minimum başarısız giriş sayısı (varsayılan: 3).",
    )
    parser.add_argument(
        "--state-db",
        type=Path,
        default=None,
        help="SQLite durum (checkpoint/resume) dosyası yolu.",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Bu çalıştırmada en fazla N olay işleyip flush yapmadan dur.",
    )
    parser.add_argument(
        "--no-flush",
        action="store_true",
        help="Dosya sonuna ulaşılsa bile flush çağırma.",
    )
    return parser


def format_summary(
    input_path: Path,
    stats: CorrelationStats,
    alerts: list[Alert],
) -> str:
    lines = [
        f"Dosya: {input_path.name}",
        "İstatistikler:",
        f"  Toplam kayıt           : {stats.total_events}",
        f"  Kabul edilen           : {stats.accepted_events}",
        f"  Tekrarlanan (göz ardı) : {stats.duplicate_events}",
        f"  Geç kalıp reddedilen   : {stats.late_dropped_events}",
        f"  Üretilen alarm         : {stats.alerts_generated}",
        "Alarmlar:",
    ]

    if not alerts:
        lines.append("  Alarm üretilmedi.")
    else:
        for index, alert in enumerate(alerts, start=1):
            trigger_ts = format_utc_timestamp(alert.trigger_event_time)
            evidence = ", ".join(alert.event_ids)
            lines.append(
                f"  {index}. [{alert.alert_id}] Hesap: {alert.account} | "
                f"Tetikleyen: {alert.trigger_event_id} ({trigger_ts}) | "
                f"Dayanak olaylar: {evidence}"
            )

    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    _ensure_utf8_streams()
    parser = build_parser()
    args = parser.parse_args(argv)

    state_store: SQLiteStateStore | None = None
    try:
        if args.state_db is not None:
            state_store = SQLiteStateStore(args.state_db)
        correlator = LateEventCorrelator(
            window=timedelta(minutes=args.window_minutes),
            allowed_lateness=timedelta(minutes=args.lateness_minutes),
            min_failures=args.min_failures,
            state_store=state_store,
        )
        alerts = correlator.process_file(
            args.input_jsonl,
            max_events=args.max_events,
            flush_on_eof=not args.no_flush,
        )
    except FileNotFoundError:
        print(f"Hata: Dosya bulunamadı: {args.input_jsonl}", file=sys.stderr)
        return 1
    except ValueError as exc:
        print(f"Hata: {exc}", file=sys.stderr)
        return 1
    finally:
        if state_store is not None:
            state_store.close()

    if args.as_json:
        payload = {
            "file": str(args.input_jsonl),
            "stats": correlator.stats.to_dict(),
            "alerts": [alert.to_dict() for alert in alerts],
        }
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(format_summary(args.input_jsonl, correlator.stats, alerts))

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
