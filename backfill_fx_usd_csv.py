#!/usr/bin/env python3
"""
Backfill USD/THB daily exchange rates from BOT CSV into `eod_fx_daily`.

Safety guarantees:
- Dry-run is the default mode; passing `--apply` is required to write.
- Parses Thai BE dates (`งวด`, e.g. `17 ธ.ค. 2569` -> `2026-12-17`).
- Detects duplicate `trade_date` rows inside the CSV before any DB work.
- Bounded diff check (`WHERE trade_date BETWEEN ? AND ?`, never a full-table scan).
- Chunked idempotent `INSERT ... ON CONFLICT(trade_date) DO UPDATE` only for
  new or changed rows.
"""

import argparse
import csv
import datetime
import math
import os
import sqlite3
import sys
from typing import Any, Optional

from tfex_common.constants import BKK_TZ
from tfex_common.turso import execute_pipeline, parse_result
from tfex_common.turso import normalize_url as normalize_turso_url
from tfex_common.turso import to_arg as to_turso_arg

from eod_collector import ensure_auxiliary_ddl, load_dotenv

THAI_MONTHS = {
    "ม.ค.": 1, "มกราคม": 1,
    "ก.พ.": 2, "กุมภาพันธ์": 2,
    "มี.ค.": 3, "มีนาคม": 3,
    "เม.ย.": 4, "เมษายน": 4,
    "พ.ค.": 5, "พฤษภาคม": 5,
    "มิ.ย.": 6, "มิถุนายน": 6,
    "ก.ค.": 7, "กรกฎาคม": 7,
    "ส.ค.": 8, "สิงหาคม": 8,
    "ก.ย.": 9, "กันยายน": 9,
    "ต.ค.": 10, "ตุลาคม": 10,
    "พ.ย.": 11, "พฤศจิกายน": 11,
    "ธ.ค.": 12, "ธันวาคม": 12,
}


def parse_thai_date_be(raw: Any) -> Optional[str]:
    """Convert Thai Buddhist-Era date (e.g. '17 ธ.ค. 2569') to 'YYYY-MM-DD'."""
    if raw is None:
        return None
    parts = str(raw).strip().split()
    if len(parts) != 3:
        return None
    day_s, month_s, year_s = parts
    month = THAI_MONTHS.get(month_s)
    if month is None:
        return None
    try:
        day = int(day_s)
        be_year = int(year_s)
    except ValueError:
        return None
    ad_year = be_year - 543
    try:
        return datetime.date(ad_year, month, day).isoformat()
    except ValueError:
        return None


def _parse_rate(raw: Any) -> Optional[float]:
    if raw is None:
        return None
    s = str(raw).replace(",", "").strip()
    if s in ("", "-", "N/A", "null", "None"):
        return None
    try:
        val = float(s)
        return val if math.isfinite(val) else None
    except ValueError:
        return None


def parse_fx_csv(csv_path: str, currency: str = "USD", source: str = "BOT_CSV_BACKFILL") -> dict:
    """Parse BOT pipe-delimited USD/THB CSV and detect duplicate trade_dates."""
    rows_by_date: dict[str, dict] = {}
    duplicate_dates: list[str] = []
    skipped_non_data = 0
    now_iso = datetime.datetime.now(BKK_TZ).strftime("%Y-%m-%d %H:%M:%S")

    with open(csv_path, "r", encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f, delimiter="|")
        for parts in reader:
            if not parts or all(not p.strip() for p in parts):
                skipped_non_data += 1
                continue
            if len(parts) < 4:
                skipped_non_data += 1
                continue
            trade_date = parse_thai_date_be(parts[0])
            if not trade_date:
                skipped_non_data += 1
                continue

            bill_buy = _parse_rate(parts[1])
            transfer_buy = _parse_rate(parts[2])
            sell = _parse_rate(parts[3])
            if bill_buy is None and transfer_buy is None and sell is None:
                skipped_non_data += 1
                continue

            if trade_date in rows_by_date:
                duplicate_dates.append(trade_date)
                continue

            rows_by_date[trade_date] = {
                "trade_date": trade_date,
                "currency": currency,
                "bill_buy": bill_buy,
                "transfer_buy": transfer_buy,
                "sell": sell,
                "source": source,
                "updated_at": now_iso,
            }

    sorted_dates = sorted(rows_by_date.keys())
    rows = [rows_by_date[d] for d in sorted_dates]
    return {
        "rows": rows,
        "duplicate_dates": duplicate_dates,
        "skipped_non_data": skipped_non_data,
        "min_date": sorted_dates[0] if sorted_dates else None,
        "max_date": sorted_dates[-1] if sorted_dates else None,
    }


def _rate_equal(a: Optional[float], b: Optional[float]) -> bool:
    if a is None and b is None:
        return True
    if a is None or b is None:
        return False
    return abs(float(a) - float(b)) <= 1e-9


def _extract_pipeline_results(resp: Any) -> list[dict]:
    """Normalize execute_pipeline return value (list in tfex_common, or dict envelope)."""
    if isinstance(resp, list):
        return resp
    if isinstance(resp, dict):
        results = resp.get("results", [])
        return results if isinstance(results, list) else []
    return []


def fetch_existing_fx_bounded(
    min_date: str,
    max_date: str,
    pipeline_url: Optional[str] = None,
    auth_token: Optional[str] = None,
    db_path: Optional[str] = None,
) -> tuple[dict[str, dict], int]:
    """Bounded range query on PK `trade_date` (no full-table scan)."""
    sql = (
        "SELECT trade_date, currency, bill_buy, transfer_buy, sell "
        "FROM eod_fx_daily WHERE trade_date BETWEEN ? AND ?;"
    )
    existing: dict[str, dict] = {}
    if pipeline_url and auth_token:
        try:
            resp = execute_pipeline(
                pipeline_url,
                auth_token,
                payload={
                    "requests": [
                        {
                            "type": "execute",
                            "stmt": {
                                "sql": sql,
                                "args": [to_turso_arg(min_date), to_turso_arg(max_date)],
                            },
                        },
                        {"type": "close"},
                    ]
                },
                timeout=20,
            )
            results = _extract_pipeline_results(resp)
            if results and isinstance(results[0], dict) and results[0].get("type") == "ok":
                _, rows = parse_result(results[0])
                for r in rows:
                    existing[r[0]] = {
                        "currency": r[1],
                        "bill_buy": float(r[2]) if r[2] is not None else None,
                        "transfer_buy": float(r[3]) if r[3] is not None else None,
                        "sell": float(r[4]) if r[4] is not None else None,
                    }
        except Exception as e:
            if "no such table" not in str(e).lower():
                raise
    elif db_path:
        if os.path.exists(db_path):
            conn = sqlite3.connect(db_path)
            try:
                cur = conn.cursor()
                cur.execute(sql, [min_date, max_date])
                for r in cur.fetchall():
                    existing[r[0]] = {
                        "currency": r[1],
                        "bill_buy": float(r[2]) if r[2] is not None else None,
                        "transfer_buy": float(r[3]) if r[3] is not None else None,
                        "sell": float(r[4]) if r[4] is not None else None,
                    }
            except sqlite3.OperationalError as e:
                if "no such table" not in str(e).lower():
                    raise
            finally:
                conn.close()
    return existing, len(existing)


def compute_fx_diff(parsed_rows: list[dict], existing: dict[str, dict]) -> dict:
    """Split parsed rows into new, changed, and unchanged (skipped)."""
    new_rows: list[dict] = []
    changed_rows: list[dict] = []
    unchanged_rows: list[dict] = []

    for row in parsed_rows:
        prev = existing.get(row["trade_date"])
        if prev is None:
            new_rows.append(row)
        elif (
            prev.get("currency") == row.get("currency")
            and _rate_equal(prev.get("bill_buy"), row.get("bill_buy"))
            and _rate_equal(prev.get("transfer_buy"), row.get("transfer_buy"))
            and _rate_equal(prev.get("sell"), row.get("sell"))
        ):
            unchanged_rows.append(row)
        else:
            changed_rows.append(row)

    return {
        "new_rows": new_rows,
        "changed_rows": changed_rows,
        "unchanged_rows": unchanged_rows,
        "rows_to_write": new_rows + changed_rows,
    }


def apply_fx_upsert(
    rows_to_write: list[dict],
    batch_size: int = 50,
    pipeline_url: Optional[str] = None,
    auth_token: Optional[str] = None,
    db_path: Optional[str] = None,
) -> int:
    """Idempotent chunked ON CONFLICT upsert for new/changed FX rows."""
    if not rows_to_write:
        return 0
    if not (1 <= batch_size <= 100):
        raise ValueError("batch_size must be between 1 and 100")

    target_key = pipeline_url or db_path or "local"
    ensure_auxiliary_ddl(
        target_key=target_key,
        pipeline_url=pipeline_url,
        auth_token=auth_token,
        db_path=db_path,
    )

    sql = """
    INSERT INTO eod_fx_daily (
        trade_date, currency, bill_buy, transfer_buy, sell, source, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trade_date) DO UPDATE SET
        currency = excluded.currency,
        bill_buy = excluded.bill_buy,
        transfer_buy = excluded.transfer_buy,
        sell = excluded.sell,
        source = excluded.source,
        updated_at = excluded.updated_at
    WHERE currency IS NOT excluded.currency
       OR bill_buy IS NOT excluded.bill_buy
       OR transfer_buy IS NOT excluded.transfer_buy
       OR sell IS NOT excluded.sell
       OR source IS NOT excluded.source;
    """.strip()

    written = 0
    for i in range(0, len(rows_to_write), batch_size):
        chunk = rows_to_write[i:i + batch_size]
        if pipeline_url and auth_token:
            reqs = [
                {
                    "type": "execute",
                    "stmt": {
                        "sql": sql,
                        "args": [
                            to_turso_arg(r["trade_date"]),
                            to_turso_arg(r["currency"]),
                            to_turso_arg(r["bill_buy"]),
                            to_turso_arg(r["transfer_buy"]),
                            to_turso_arg(r["sell"]),
                            to_turso_arg(r["source"]),
                            to_turso_arg(r["updated_at"]),
                        ],
                    },
                }
                for r in chunk
            ]
            reqs.append({"type": "close"})
            resp = execute_pipeline(
                pipeline_url,
                auth_token,
                payload={"requests": reqs},
                timeout=30,
                retry_on_read_timeout=False,
            )
            for res in _extract_pipeline_results(resp):
                if not isinstance(res, dict) or res.get("type") != "ok":
                    continue
                response_obj = res.get("response") or {}
                if response_obj.get("type") == "close" or "result" not in response_obj:
                    continue
                affected = (response_obj.get("result") or {}).get("affected_row_count")
                written += int(affected) if affected is not None else 1
        elif db_path:
            conn = sqlite3.connect(db_path)
            try:
                cur = conn.cursor()
                for r in chunk:
                    cur.execute(
                        sql,
                        [
                            r["trade_date"],
                            r["currency"],
                            r["bill_buy"],
                            r["transfer_buy"],
                            r["sell"],
                            r["source"],
                            r["updated_at"],
                        ],
                    )
                    written += cur.rowcount if cur.rowcount >= 0 else 1
                conn.commit()
            finally:
                conn.close()
        else:
            raise ValueError("Either Turso credentials or --local-db must be provided.")
    return written


def main(argv: Optional[list[str]] = None) -> int:
    load_dotenv()
    parser = argparse.ArgumentParser(description="Backfill USD/THB CSV into eod_fx_daily (Dry-Run by default)")
    parser.add_argument("--csv", required=True, help="Path to BOT USD/THB CSV file")
    parser.add_argument("--apply", action="store_true", help="Actually write changes (default is --dry-run)")
    parser.add_argument("--dry-run", action="store_true", help="Preview diff without writing (default)")
    parser.add_argument("--batch-size", type=int, default=50, help="Chunk size (1-100, default 50)")
    parser.add_argument("--allow-duplicates", action="store_true", help="Allow --apply even when CSV contains duplicate trade_dates")
    parser.add_argument("--local-db", default=None, help="Local SQLite DB path when Turso env vars are absent")
    args = parser.parse_args(argv)

    if not (1 <= args.batch_size <= 100):
        print(f"[ERROR] --batch-size must be between 1 and 100 (got {args.batch_size}).")
        return 2

    parsed = parse_fx_csv(args.csv)
    rows = parsed["rows"]
    if not rows:
        print("[DRY-RUN] Parsed 0 valid FX rows. Nothing to do.")
        return 0

    turso_url = os.environ.get("TURSO_DATABASE_URL")
    turso_token = os.environ.get("TURSO_AUTH_TOKEN")
    pipeline_url = normalize_turso_url(turso_url) if (turso_url and turso_token) else None
    db_path = None if pipeline_url else (args.local_db or "eod_tfex.db")

    existing, rows_read = fetch_existing_fx_bounded(
        parsed["min_date"],
        parsed["max_date"],
        pipeline_url=pipeline_url,
        auth_token=turso_token,
        db_path=db_path,
    )
    diff = compute_fx_diff(rows, existing)

    print("=" * 70)
    print("USD/THB CSV BACKFILL REPORT" + (" [APPLY]" if args.apply and not args.dry_run else " [DRY-RUN]"))
    print("=" * 70)
    print(f"CSV file              : {args.csv}")
    print(f"Parsed unique rows    : {len(rows)} (skipped header/blank: {parsed['skipped_non_data']})")
    print(f"Date range            : {parsed['min_date']} .. {parsed['max_date']}")
    print(f"Duplicate dates in CSV: {len(parsed['duplicate_dates'])} {parsed['duplicate_dates'][:10]}")
    print(f"Existing in DB (range): {len(existing)} (rows_read={rows_read})")
    print(f"New rows              : {len(diff['new_rows'])}")
    print(f"Changed rows          : {len(diff['changed_rows'])}")
    print(f"Unchanged (skipped)   : {len(diff['unchanged_rows'])}")
    print(f"rows_to_write         : {len(diff['rows_to_write'])}")
    print(f"batch_size            : {args.batch_size}")

    if not args.apply or args.dry_run:
        print("[DRY-RUN] Halted before write. Re-run with --apply to commit.")
        return 0

    if parsed["duplicate_dates"] and not args.allow_duplicates:
        print(
            f"[ERROR] Refusing --apply: CSV contains {len(parsed['duplicate_dates'])} duplicate trade_date(s). "
            "Deduplicate the CSV or pass --allow-duplicates."
        )
        return 2

    written = apply_fx_upsert(
        diff["rows_to_write"],
        batch_size=args.batch_size,
        pipeline_url=pipeline_url,
        auth_token=turso_token,
        db_path=db_path,
    )
    print(f"[APPLY] Completed: rows_read={rows_read}, rows_written={written}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
