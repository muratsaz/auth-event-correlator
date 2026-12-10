from __future__ import annotations

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import sys
import tempfile
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from scripts.compare_pruning import generate_synthetic_stream
from src.models import LoginEvent


def _format_iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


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


def run_cli_process(args: list[str]) -> dict[str, Any]:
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
        raise RuntimeError(
            f"Alt süreç hata ile sonlandı (kod={completed.returncode}): {' '.join(cmd)}\n"
            f"STDOUT:\n{completed.stdout}\n"
            f"STDERR:\n{completed.stderr}"
        )
    return json.loads(completed.stdout)


def run_verification(
    total_events: int = 10_000,
    split_at: int = 5_000,
    seed: int = 42,
) -> dict[str, Any]:
    events = generate_synthetic_stream(total_events=total_events, seed=seed)

    with tempfile.TemporaryDirectory() as tmp_dir:
        tmp_path = Path(tmp_dir)
        jsonl_path = tmp_path / "synthetic_stream.jsonl"
        uninterrupted_db = tmp_path / "uninterrupted.db"
        resumed_db = tmp_path / "resumed.db"

        write_events_jsonl(events, jsonl_path)

        # 1. Kesintisiz referans çalışma (Process 0)
        uninterrupted_payload = run_cli_process(
            [
                str(jsonl_path),
                "--state-db",
                str(uninterrupted_db),
                "--json",
            ]
        )

        # 2. Kesintili Çalışma — 1. Süreç (split_at olay sonra flush yapmadan dur)
        part1_payload = run_cli_process(
            [
                str(jsonl_path),
                "--state-db",
                str(resumed_db),
                "--max-events",
                str(split_at),
                "--no-flush",
                "--json",
            ]
        )

        # 3. Kesintili Çalışma — 2. Süreç (aynı SQLite DB'den devam et, EOF + flush)
        part2_payload = run_cli_process(
            [
                str(jsonl_path),
                "--state-db",
                str(resumed_db),
                "--json",
            ]
        )

    uninterrupted_alerts: list[dict[str, Any]] = uninterrupted_payload["alerts"]
    part1_alerts: list[dict[str, Any]] = part1_payload["alerts"]
    part2_alerts: list[dict[str, Any]] = part2_payload["alerts"]
    combined_alerts = part1_alerts + part2_alerts

    part1_ids = {a["alert_id"] for a in part1_alerts}
    part2_ids = {a["alert_id"] for a in part2_alerts}
    combined_ids = {a["alert_id"] for a in combined_alerts}
    reemitted_ids = part1_ids & part2_ids

    expected_default_ok = True
    if total_events == 10_000 and seed == 42:
        expected_default_ok = len(uninterrupted_alerts) == 356

    exact_match = combined_alerts == uninterrupted_alerts
    unique_count_match = len(combined_ids) == len(combined_alerts)
    zero_reemitted = len(reemitted_ids) == 0

    passed = (
        expected_default_ok
        and exact_match
        and unique_count_match
        and zero_reemitted
    )

    return {
        "total_events": len(events),
        "split_at": split_at,
        "seed": seed,
        "uninterrupted_count": len(uninterrupted_alerts),
        "part1_count": len(part1_alerts),
        "part2_count": len(part2_alerts),
        "combined_count": len(combined_alerts),
        "unique_alert_ids": len(combined_ids),
        "reemitted_count": len(reemitted_ids),
        "exact_match": exact_match,
        "unique_count_match": unique_count_match,
        "zero_reemitted": zero_reemitted,
        "expected_default_ok": expected_default_ok,
        "passed": passed,
    }


def print_report(result: dict[str, Any]) -> None:
    print("=== SQLite Kalıcılık ve Kaldığı Yerden Devam Doğrulama Raporu ===")
    print(f"Toplam olay sayısı            : {result['total_events']}")
    print(f"Kesinti noktası (--split-at)  : {result['split_at']}")
    print(f"Rastgelelik tohumu (--seed)   : {result['seed']}")
    print()
    print("Üretilen Alarm Çıktıları (Gerçek Alt Süreçler):")
    print(f"- Kesintisiz süreç (referans) : {result['uninterrupted_count']} alarm")
    print(f"- 1. Süreç (kesinti öncesi)   : {result['part1_count']} alarm")
    print(f"- 2. Süreç (devam + flush)    : {result['part2_count']} alarm")
    print(f"- 1. + 2. Süreç birleşik      : {result['combined_count']} alarm")
    print(f"- Benzersiz alert_id sayısı   : {result['unique_alert_ids']}")
    print(f"- Tekrar yayınlanan eski alarm: {result['reemitted_count']}")
    print()
    if result["passed"]:
        print(
            "Doğrulama: BAŞARILI — 1. ve 2. süreçlerin birleşik alarm çıktıları, "
            "kesintisiz referans çalışma ile sıra, alert_id ve event_ids bazında %100 eşleşiyor; "
            "tekrar yayınlanan eski alarm sayısı 0."
        )
    else:
        print("Doğrulama: BAŞARISIZ — Kesintisiz ve kesintili çalışmalar arasında tutarsızlık bulundu!")
        if not result["expected_default_ok"]:
            print(
                f"  Beklenen alarm sayısı (seed=42, 10000 olay): 356, "
                f"bulunan: {result['uninterrupted_count']}"
            )
        if not result["exact_match"]:
            print("  Birleşik alarm listesi kesintisiz referans çıktı ile birebir eşleşmiyor.")
        if not result["unique_count_match"]:
            print(
                f"  Benzersiz alert_id sayısı ({result['unique_alert_ids']}) "
                f"toplam yayınlanan alarm sayısına ({result['combined_count']}) eşit değil."
            )
        if not result["zero_reemitted"]:
            print(f"  Tekrar yayınlanan eski alarm tespit edildi: {result['reemitted_count']}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Kesintisiz çalışma ile iki aşamalı kesintili/devamlı (SQLite checkpoint) "
            "çalışmayı gerçek alt süreçler üzerinden karşılaştırıp doğrular."
        )
    )
    parser.add_argument(
        "--events",
        type=int,
        default=10_000,
        help="Üretilecek sentetik olay sayısı (varsayılan: 10000).",
    )
    parser.add_argument(
        "--split-at",
        type=int,
        default=5_000,
        help="1. sürecin flush yapmadan duracağı olay sayısı (varsayılan: 5000).",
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
    if hasattr(sys.stderr, "reconfigure"):
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")

    args = parse_args(argv)
    if args.events < 1:
        print("Hata: --events en az 1 olmalıdır.", file=sys.stderr)
        return 2
    if args.split_at < 1 or args.split_at > args.events:
        print("Hata: --split-at 1 ile --events arasında olmalıdır.", file=sys.stderr)
        return 2

    try:
        result = run_verification(
            total_events=args.events,
            split_at=args.split_at,
            seed=args.seed,
        )
    except Exception as exc:
        print(f"Doğrulama çalıştırılırken hata oluştu: {exc}", file=sys.stderr)
        return 1

    print_report(result)
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
