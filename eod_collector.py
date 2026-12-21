#!/usr/bin/env python3
"""
Stateless EOD Data Collector for TFEX & BOT THOR Rates.
Collects End-of-Day market data from 5 sources:
1. Investor Types (eod_investor_types)
2. Market Statistics (eod_market_stats)
3. Active Futures Series (eod_futures_series)
4. Active Options Series (eod_options_series)
5. BOT THOR Interest Rates (eod_thor_rates)

Persists records idempotently via Turso Cloud SQLite HTTP Pipeline API (/v2/pipeline)
or local SQLite database fallback.
"""

import os
import sys
import re
import csv
import html
import math
import time
import contextlib
import argparse
import datetime
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading
import sqlite3
from typing import Optional, Dict, Any

import requests
from bs4 import BeautifulSoup
import pytz

# ==============================================================================
# CONFIGURATION & CONSTANTS
# ==============================================================================

BKK_TZ = pytz.timezone("Asia/Bangkok")

# Trading calendar (holidays + quarterly expiry) has a single source of truth in
# tfex_common.calendar. This file previously carried a private copy that drifted out
# of sync with the greeks engine's copy.
from tfex_common.calendar import (  # noqa: E402
    get_penultimate_business_day,
    is_trading_day,
)
from tfex_common.telegram import send_alert  # noqa: E402
from tfex_common.turso import execute_pipeline  # noqa: E402
from tfex_common.turso import normalize_url as normalize_turso_url  # noqa: E402
from tfex_common.turso import parse_result  # noqa: E402
from tfex_common.turso import to_arg as to_turso_arg  # noqa: E402

BASE_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
    "Accept-Language": "en-US,en;q=0.9,th;q=0.8",
    "Referer": "https://www.tfex.co.th/en/market-data/historical-data/trading-statistics-by-series",
}

# ==============================================================================
# ENVIRONMENT & HELPER FUNCTIONS
# ==============================================================================

def load_dotenv(path: str = ".env"):
    """Lightweight .env loader without external dependencies."""
    search_paths = [path, os.path.join(os.path.dirname(__file__), path)]
    for p in search_paths:
        if os.path.exists(p):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    for line in f:
                        line = line.strip()
                        if not line or line.startswith("#"):
                            continue
                        if "=" in line:
                            k, v = line.split("=", 1)
                            k = k.strip()
                            v = v.strip().strip("'\"")
                            if k not in os.environ:
                                os.environ[k] = v
                break
            except Exception as e:
                print(f"[WARN] Could not parse .env at {p}: {e}")

def get_active_quarterly_series(ref_time: datetime.datetime | datetime.date = None) -> list[str]:
    """
    Calculate the 2 active quarterly SET50 series (H: Mar, M: Jun, U: Sep, Z: Dec).
    Expiry: Penultimate business day of the quarter month at 16:30 ICT.
    """
    if ref_time is None:
        ref_time = datetime.datetime.now(BKK_TZ)
    elif isinstance(ref_time, datetime.date) and not isinstance(ref_time, datetime.datetime):
        ref_time = BKK_TZ.localize(datetime.datetime.combine(ref_time, datetime.time(16, 0, 0)))
    elif ref_time.tzinfo is None:
        ref_time = BKK_TZ.localize(ref_time)
    else:
        ref_time = ref_time.astimezone(BKK_TZ)

    quarter_months = [3, 6, 9, 12]
    month_codes = {3: "H", 6: "M", 9: "U", 12: "Z"}
    active_series = []

    for yr in range(ref_time.year, ref_time.year + 3):
        for m in quarter_months:
            penult_day = get_penultimate_business_day(yr, m)
            expiry_dt = BKK_TZ.localize(datetime.datetime(penult_day.year, penult_day.month, penult_day.day, 16, 30, 0))
            if ref_time <= expiry_dt:
                series_code = f"S50{month_codes[m]}{str(yr)[-2:]}"
                active_series.append(series_code)
                if len(active_series) == 2:
                    return active_series
    return active_series

def options_collection_failure(
    opt_records: list,
    discovered_count: int,
    fetch_error_count: int = 0,
    no_data_count: int = 0,
) -> Optional[str]:
    """Reason a run must not be reported as successful, or None when it is fine.

    The date invariant says nothing about Section 4: futures can arrive normally
    while every option contract fails, and the run still printed SUCCESS and
    exited 0 — which is exactly how a total options outage goes unnoticed.
    """
    if not opt_records:
        if discovered_count == 0:
            return "discovered 0 option contracts (market page layout changed?)"
        return (
            f"discovered {discovered_count} contracts but collected 0 rows "
            f"(fetch errors: {fetch_error_count}, no data: {no_data_count})"
        )
    if discovered_count > 0 and fetch_error_count > discovered_count * 0.5:
        return (
            f"excessive option fetch errors: {fetch_error_count}/{discovered_count} "
            f"contracts failed ({len(opt_records)} rows collected)"
        )
    return None


def resolve_target_trade_date(
    ref_time: datetime.datetime = None,
) -> tuple[datetime.date, bool, str]:
    """
    Resolve the trade session this run is supposed to collect.

    Before 09:00 ICT the relevant session is the previous trading day (Monday
    morning looks back three days to Friday); at or after 09:00 it is the same
    day. README states this date invariant explicitly — the fetched rows carry
    their real trade_date and the clock's date is never used to label them.

    Returns (target_date, is_non_trading, reason). `is_non_trading` means the
    target date is itself a weekend or SET holiday, so there is no session to
    collect for it.
    """
    if ref_time is None:
        ref_time = datetime.datetime.now(BKK_TZ)
    elif ref_time.tzinfo is None:
        ref_time = BKK_TZ.localize(ref_time)
    else:
        ref_time = ref_time.astimezone(BKK_TZ)

    if ref_time.hour < 9:
        # On Monday morning before 09:00 ICT, the relevant trade session is Friday (T-3)
        if ref_time.weekday() == 0:
            target_date = (ref_time - datetime.timedelta(days=3)).date()
        else:
            target_date = (ref_time - datetime.timedelta(days=1)).date()
    else:
        target_date = ref_time.date()

    target_str = target_date.strftime("%Y-%m-%d")
    weekday_name = target_date.strftime("%A")

    if target_date.weekday() >= 5:
        return target_date, True, f"Target trade date {target_str} is a weekend ({weekday_name})"
    if not is_trading_day(target_date):
        return target_date, True, f"Target trade date {target_str} is an official SET holiday"

    return target_date, False, f"Target trade date {target_str} is a valid trading session"


def clean_int(val) -> int:
    """Safe integer parser handling commas, signs, and blanks."""
    if val is None or isinstance(val, bool):
        return 0
    s = str(val).replace(",", "").replace("+", "").strip()
    if s in ("", "-", "None", "null"):
        return 0
    try:
        num = float(s)
        if not math.isfinite(num):
            return 0
        return int(num)
    except (ValueError, TypeError, OverflowError):
        return 0

def clean_float(val) -> float | None:
    """Safe float parser handling commas and blanks."""
    if val is None or isinstance(val, bool):
        return None
    s = str(val).replace(",", "").strip()
    if s in ("", "-", "None", "null"):
        return None
    try:
        num = float(s)
        return num if math.isfinite(num) else None
    except (ValueError, TypeError, OverflowError):
        return None

# ==============================================================================
# DATA COLLECTORS (SECTIONS 1 - 5)
# ==============================================================================

def init_tfex_session() -> requests.Session:
    """Initialize a requests session and visit TFEX page to acquire cookies."""
    session = requests.Session()
    session.headers.update(BASE_HEADERS)
    init_url = "https://www.tfex.co.th/en/market-data/historical-data/trading-statistics-by-series"
    try:
        resp = get_with_retry(session, init_url, timeout=15)
        if resp.status_code == 200:
            print("[TFEX Session] Initialized successfully. Cookies established.")
        else:
            print(f"[TFEX Session] Warning: Initial page status {resp.status_code}")
    except Exception as e:
        print(f"[TFEX Session] Warning: Failed to pre-fetch cookies: {type(e).__name__}: {e}")
    return session


_thread_local = threading.local()


def _worker_session(cookies=None) -> requests.Session:
    """One requests.Session per worker thread.

    requests.Session is not thread-safe (shared connection pool and cookie jar)
    and fetch_options_series fans out over ThreadPoolExecutor(max_workers=8), so
    each thread needs its own session.

    `cookies` is the snapshot of the warmed-up session's jar: TFEX sits behind
    Imperva/Incapsula and answers 403 to any series request that arrives without
    the `visid_incap_*` / `incap_ses_*` cookies it handed out on the landing
    page. A bare Session per thread (headers only) is therefore rejected.
    """
    session = getattr(_thread_local, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update(BASE_HEADERS)
        _thread_local.session = session
    if cookies is not None:
        session.cookies.update(cookies)
    return session


RETRY_STATUS = frozenset({429, 500, 502, 503, 504})


def _retry_delay(resp: requests.Response, base_delay: float, attempt: int) -> float:
    header = resp.headers.get("Retry-After") if resp is not None else None
    if header:
        try:
            parsed = float(header)
            if math.isfinite(parsed):
                return max(0.0, min(parsed, 30.0))
        except (TypeError, ValueError):
            pass
    return max(0.0, min(base_delay * (2 ** attempt), 30.0))


def get_with_retry(
    session: requests.Session,
    url: str,
    *,
    headers: Optional[dict] = None,
    attempts: int = 3,
    base_delay: float = 1.5,
    timeout: int = 15,
) -> requests.Response:
    """GET with bounded exponential backoff.

    TFEX throttles bursts (Section 4 runs 8 workers) and intermittently answers
    5xx. Without retries a throttled request just produced silently-missing
    contracts, indistinguishable from a strike that never traded.
    """
    last_error: Optional[Exception] = None
    for attempt in range(attempts):
        try:
            resp = session.get(url, headers=headers, timeout=timeout)
            if resp.status_code in RETRY_STATUS or resp.status_code >= 500:
                last_error = RuntimeError(f"HTTP {resp.status_code}")
                if attempt + 1 < attempts:
                    delay = _retry_delay(resp, base_delay, attempt)
                    print(f"[retry] {attempt + 1}/{attempts} HTTP {resp.status_code} -> sleep {delay:.1f}s")
                    time.sleep(delay)
                continue
            return resp
        except requests.RequestException as exc:
            last_error = exc
            if attempt + 1 < attempts:
                delay = max(0.0, min(base_delay * (2 ** attempt), 30.0))
                print(f"[retry] {attempt + 1}/{attempts} {type(exc).__name__} -> sleep {delay:.1f}s")
                time.sleep(delay)
    raise RuntimeError(f"GET failed after {attempts} attempts: {url}") from last_error


def _validate_iso_date(raw: Any) -> Optional[str]:
    if not raw:
        return None
    cand = str(raw).strip()[:10]
    try:
        return datetime.date.fromisoformat(cand).isoformat()
    except ValueError:
        return None


_EN_MONTHS = {
    "jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
    "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}


def _parse_en_dmy(text: str) -> Optional[str]:
    """Locale-independent parser for 'DD Mon YYYY' dates (e.g. '18 Dec 2026')."""
    parts = str(text or "").strip().split()
    if len(parts) != 3:
        return None
    try:
        day = int(parts[0])
        month = _EN_MONTHS.get(parts[1][:3].lower())
        year = int(parts[2])
        if month is None:
            return None
        return datetime.date(year, month, day).isoformat()
    except (ValueError, TypeError):
        return None


def fetch_investor_types(session: requests.Session) -> list[dict]:
    """
    Section 1: Investor Types (eod_investor_types).
    Scrapes HTML from https://www.tfex.co.th/en/market-data/historical-data/trading-by-investor-types
    """
    url = "https://www.tfex.co.th/en/market-data/historical-data/trading-by-investor-types"
    print(f"[Section 1] Fetching Investor Types from {url}...")
    resp = get_with_retry(session, url, timeout=15)
    resp.raise_for_status()

    soup = BeautifulSoup(resp.text, "html.parser")
    trade_date = None

    # Parse As of date
    for text in soup.stripped_strings:
        m = re.search(r"As\s+of\s+(\d{1,2}\s+[A-Za-z]{3}\s+\d{4})", text)
        if m:
            trade_date = _parse_en_dmy(m.group(1))
            if trade_date:
                break

    if not trade_date:
        raise ValueError("Could not parse 'As of' date from trading-by-investor-types page")

    target_categories = {
        "Equity Index Futures",
        "Equity Index Call Options",
        "Equity Index Put Options",
    }

    results = []
    table = soup.find("table")
    if not table:
        raise ValueError("No table found on trading-by-investor-types page")

    for tr in table.find_all("tr"):
        cols = [c.get_text(" ", strip=True) for c in tr.find_all(["th", "td"])]
        if len(cols) < 10:
            continue
        cat_name = cols[0]
        if cat_name in target_categories:
            results.append({
                "trade_date": trade_date,
                "category": cat_name,
                "inst_long": clean_int(cols[1]),
                "inst_short": clean_int(cols[2]),
                "inst_net": clean_int(cols[3]),
                "foreign_long": clean_int(cols[4]),
                "foreign_short": clean_int(cols[5]),
                "foreign_net": clean_int(cols[6]),
                "local_long": clean_int(cols[7]),
                "local_short": clean_int(cols[8]),
                "local_net": clean_int(cols[9]),
                "total_volume": clean_int(cols[10]) if len(cols) > 10 else 0,
            })

    print(f"[Section 1] Extracted {len(results)} investor type records for {trade_date}.")
    return results

def fetch_market_stats(session: requests.Session) -> list[dict]:
    """
    Section 2: Market Statistics (eod_market_stats).
    Fetches JSON API for TXI_F/SET50_FC, TXI_C/SET50_OEC, TXI_P/SET50_OEP (last 7 days).
    Note: API requires dates in DD/MM/YYYY format.
    """
    now = datetime.datetime.now(BKK_TZ)
    from_date_str = (now - datetime.timedelta(days=7)).strftime("%d/%m/%Y")
    to_date_str = now.strftime("%d/%m/%Y")

    categories = [
        ("TXI_F", "SET50_FC"),
        ("TXI_C", "SET50_OEC"),
        ("TXI_P", "SET50_OEP"),
    ]

    results = []
    errors = []
    headers = {
        "User-Agent": BASE_HEADERS["User-Agent"],
        "Referer": "https://www.tfex.co.th/en/market-data/historical-data/trading-statistics-by-series",
        "Accept": "application/json, text/plain, */*",
    }

    for market_id, inst_id in categories:
        api_url = (
            f"https://www.tfex.co.th/api/set/tfex/historical-statistics/daily"
            f"?website=tfex&fromDate={from_date_str}&toDate={to_date_str}"
            f"&marketListId={market_id}&instrumentId={inst_id}&trade=all"
        )
        print(f"[Section 2] Fetching Market Stats for {market_id}/{inst_id}...")
        resp = get_with_retry(session, api_url, headers=headers, timeout=15)
        if resp.status_code != 200:
            msg = f"{market_id}/{inst_id}: HTTP {resp.status_code}"
            print(f"[Section 2] Error: Failed to fetch {msg}")
            errors.append(msg)
            continue

        try:
            payload = resp.json()
        except ValueError as e:
            msg = f"{market_id}/{inst_id}: invalid JSON ({e})"
            print(f"[Section 2] Error: {msg}")
            errors.append(msg)
            continue
        if not isinstance(payload, dict):
            msg = f"{market_id}/{inst_id}: unexpected JSON type {type(payload).__name__}"
            print(f"[Section 2] Error: {msg}")
            errors.append(msg)
            continue

        data = payload.get("data") or []
        for item in data:
            if not isinstance(item, dict):
                continue
            trade_date = _validate_iso_date(item.get("date"))
            if not trade_date:
                continue
            results.append({
                "trade_date": trade_date,
                "market_id": market_id,
                "instrument_id": inst_id,
                "open": clean_float(item.get("open")),
                "high": clean_float(item.get("high")),
                "low": clean_float(item.get("low")),
                "settlement_price": clean_float(item.get("settlementPrice")),
                "chg": clean_float(item.get("change")),
                "pct_chg": clean_float(item.get("percentChange")),
                "volume": clean_int(item.get("volume")),
                "oi": clean_int(item.get("oi")),
            })

    if errors:
        raise RuntimeError(f"[Section 2] Market stats fetch errors: {'; '.join(errors)}")

    print(f"[Section 2] Extracted {len(results)} market stats records across 3 categories.")
    return results

def fetch_futures_series(session: requests.Session, active_series: list[str]) -> list[dict]:
    """
    Section 3: Active Futures Series (eod_futures_series).
    Fetches JSON API for 2 active series (last 5 trading days).
    """
    results = []
    errors = []
    headers = {
        "User-Agent": BASE_HEADERS["User-Agent"],
        "Referer": "https://www.tfex.co.th/en/market-data/historical-data/trading-statistics-by-series",
        "Accept": "application/json, text/plain, */*",
    }

    for series in active_series:
        api_url = f"https://www.tfex.co.th/api/set/tfex/series/{series}/historical-trading?website=tfex&lang=en"
        print(f"[Section 3] Fetching Futures Series {series}...")
        resp = get_with_retry(session, api_url, headers=headers, timeout=15)
        if resp.status_code != 200:
            msg = f"{series}: HTTP {resp.status_code}"
            print(f"[Section 3] Error: Failed to fetch series {msg}")
            errors.append(msg)
            continue

        try:
            payload = resp.json()
        except ValueError as e:
            msg = f"{series}: invalid JSON ({e})"
            print(f"[Section 3] Error: {msg}")
            errors.append(msg)
            continue
        if not isinstance(payload, dict):
            msg = f"{series}: unexpected JSON type {type(payload).__name__}"
            print(f"[Section 3] Error: {msg}")
            errors.append(msg)
            continue

        data = payload.get("data") or []
        # Take the most recent 5 records
        for item in data[:5]:
            if not isinstance(item, dict):
                continue
            trade_date = _validate_iso_date(item.get("date"))
            if not trade_date:
                continue
            results.append({
                "trade_date": trade_date,
                "series": series,
                "open": clean_float(item.get("open")),
                "high": clean_float(item.get("high")),
                "low": clean_float(item.get("low")),
                "close": clean_float(item.get("close")),
                "settlement_price": clean_float(item.get("settlementPrice")),
                "chg": clean_float(item.get("change")),
                "pct_chg": clean_float(item.get("percentChange")),
                "volume": clean_int(item.get("totalVolume")),
                "oi": clean_int(item.get("oi")),
            })

    if errors:
        raise RuntimeError(f"[Section 3] Futures series fetch errors: {'; '.join(errors)}")

    print(f"[Section 3] Extracted {len(results)} futures series records for {active_series}.")
    return results

def fetch_options_series(
    session: requests.Session,
    active_series: list[str],
) -> tuple[list[dict], int, int, int]:
    """
    Section 4: Active Options Series (eod_options_series).
    Scrapes contract symbols for active series, then concurrently fetches 5 days history
    with ThreadPoolExecutor(8 workers).

    Returns (records, fetch_error_count, no_data_count, discovered_count).
    An HTTP/network failure and a contract that genuinely has no rows are
    different problems and are counted separately: the old code collapsed both
    into one "failed" number and logged neither.
    """
    market_page_url = "https://www.tfex.co.th/en/products/equity/set50-index-options/market-data"
    print(f"[Section 4] Discovering option symbols from {market_page_url}...")
    resp = get_with_retry(session, market_page_url, timeout=15)
    resp.raise_for_status()

    # Regex pattern matching active series options, e.g. (?:S50Z26|S50H27)[CP]\d+
    series_regex_pattern = "|".join(re.escape(s) for s in active_series)
    contract_pattern = re.compile(rf"(?:{series_regex_pattern})[CP]\d+")
    symbols = sorted(list(set(contract_pattern.findall(resp.text))))
    discovered_count = len(symbols)
    print(f"[Section 4] Discovered {discovered_count} option contracts for {active_series}.")

    headers = {
        "User-Agent": BASE_HEADERS["User-Agent"],
        "Referer": "https://www.tfex.co.th/en/market-data/historical-data/trading-statistics-by-series",
        "Accept": "application/json, text/plain, */*",
    }

    parse_regex = re.compile(r"^(S50[HMUZ]\d{2})([CP])(\d+)$")
    results = []

    # Snapshot the warm session's Incapsula cookies once (single-threaded) so
    # every worker thread starts authenticated instead of getting 403.
    warm_cookies = requests.cookies.merge_cookies(requests.cookies.RequestsCookieJar(), session.cookies)
    print(f"[Section 4] Carrying {len(warm_cookies)} session cookie(s) into worker threads.")

    def fetch_single_option(sym: str) -> list[dict]:
        match = parse_regex.match(sym)
        if not match:
            return []
        ser, opt_type, strike_str = match.groups()
        strike_val = float(strike_str)

        opt_url = f"https://www.tfex.co.th/api/set/tfex/series/{sym}/historical-trading?website=tfex&lang=en"
        r = get_with_retry(_worker_session(warm_cookies), opt_url, headers=headers, timeout=12)
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code}")
        payload = r.json()
        if not isinstance(payload, dict):
            raise RuntimeError(f"Unexpected JSON type {type(payload).__name__}")
        data = payload.get("data") or []
        if not isinstance(data, list):
            return []
        opt_records = []
        for item in data[:5]:
            if not isinstance(item, dict):
                continue
            trade_date = _validate_iso_date(item.get("date"))
            if not trade_date:
                continue
            opt_records.append({
                "trade_date": trade_date,
                "symbol": sym,
                "series": ser,
                "option_type": opt_type,
                "strike": strike_val,
                "open": clean_float(item.get("open")),
                "high": clean_float(item.get("high")),
                "low": clean_float(item.get("low")),
                "close": clean_float(item.get("close")),
                "settlement_price": clean_float(item.get("settlementPrice")),
                "chg": clean_float(item.get("change")),
                "pct_chg": clean_float(item.get("percentChange")),
                "volume": clean_int(item.get("totalVolume")),
                "oi": clean_int(item.get("oi")),
            })
        return opt_records

    print(f"[Section 4] Fetching historical trading for {len(symbols)} options with 8 workers...")
    fetch_error_count = 0
    no_data_count = 0
    with ThreadPoolExecutor(max_workers=8) as executor:
        future_to_sym = {executor.submit(fetch_single_option, sym): sym for sym in symbols}
        for future in as_completed(future_to_sym):
            sym = future_to_sym[future]
            try:
                recs = future.result()
            except Exception as exc:
                fetch_error_count += 1
                print(f"[Section 4] FAILED {sym}: {type(exc).__name__}: {exc}")
                continue
            if recs:
                results.extend(recs)
            else:
                no_data_count += 1

    print(
        f"[Section 4] Extracted {len(results)} option series records across {len(symbols)} contracts "
        f"(fetch errors: {fetch_error_count}, no data: {no_data_count})."
    )
    return results, fetch_error_count, no_data_count, discovered_count

def fetch_thor_rates() -> list[dict]:
    """
    Section 5: Bank of Thailand THOR Interest Rates (eod_thor_rates).
    Fetches HTML from https://app.bot.or.th/THOR/en/Home/GetTHORHistoricalLink
    Extracts ASP.NET viewstate and requests 30-45 days window.
    """
    url = "https://app.bot.or.th/THOR/en/Home/GetTHORHistoricalLink"
    print(f"[Section 5] Fetching THOR rates from {url}...")
    headers = {"User-Agent": BASE_HEADERS["User-Agent"]}
    session = requests.Session()
    try:
        r = get_with_retry(session, url, headers=headers, timeout=15)
        r.raise_for_status()

        soup = BeautifulSoup(r.text, "html.parser")
        form = soup.find("form")

        post_soup = soup
        if form and form.get("action"):
            post_url = urllib.parse.urljoin(r.url, form.get("action"))
            parsed_post = urllib.parse.urlparse(post_url)
            if parsed_post.scheme != "https" or (parsed_post.hostname or "").lower() != "app.bot.or.th":
                print(f"[Section 5] Warning: Refusing unexpected form action host ({parsed_post.scheme}://{parsed_post.hostname}); falling back to GET table.")
            else:
                now = datetime.datetime.now(BKK_TZ)
                prev = now - datetime.timedelta(days=45)

                vs = soup.find("input", {"id": "__VIEWSTATE"})
                vsg = soup.find("input", {"id": "__VIEWSTATEGENERATOR"})
                ev = soup.find("input", {"id": "__EVENTVALIDATION"})

                if vs and vsg and ev:
                    payload = {
                        "__VIEWSTATE": vs.get("value", ""),
                        "__VIEWSTATEGENERATOR": vsg.get("value", ""),
                        "__EVENTVALIDATION": ev.get("value", ""),
                        "drpPeriod": "DAY",
                        "drpFromMonth": f"xxxx{prev.month:02d}xx",
                        "drpFromYear": f"{prev.year}xxxx",
                        "drpToMonth": f"xxxx{now.month:02d}xx",
                        "drpToYear": f"{now.year}xxxx",
                        "btnSubmit": "Submit",
                    }
                    r2 = None
                    for attempt in range(3):
                        try:
                            r2 = session.post(post_url, data=payload, headers=headers, timeout=15)
                        except requests.RequestException as e:
                            if attempt == 2:
                                print(f"[Section 5] Warning: Form POST failed after 3 attempts, falling back to GET table: {e}")
                            else:
                                time.sleep(_retry_delay(None, 1.5, attempt))
                            continue
                        if r2.status_code == 200:
                            post_soup = BeautifulSoup(r2.text, "html.parser")
                            break
                        if (r2.status_code in RETRY_STATUS or r2.status_code >= 500) and attempt < 2:
                            time.sleep(_retry_delay(r2, 1.5, attempt))
                            continue
                        print(f"[Section 5] Warning: Form POST returned HTTP {r2.status_code}, falling back to GET table.")
                        break
    finally:
        session.close()

    table = post_soup.find("table")
    if not table:
        raise ValueError("Could not find data table on BOT THOR page")

    rows = table.find_all("tr")
    if len(rows) < 6:
        raise ValueError("BOT THOR table does not have sufficient rows")

    header_cells = [c.get_text(" ", strip=True) for c in rows[0].find_all(["th", "td"])]
    r1 = [c.get_text(" ", strip=True) for c in rows[1].find_all(["th", "td"])]
    r3 = [c.get_text(" ", strip=True) for c in rows[3].find_all(["th", "td"])]
    r4 = [c.get_text(" ", strip=True) for c in rows[4].find_all(["th", "td"])]
    r5 = [c.get_text(" ", strip=True) for c in rows[5].find_all(["th", "td"])]

    thor_records = []
    # Dates start from column index 2
    for idx in range(2, len(header_cells)):
        date_str = header_cells[idx]
        trade_date = _parse_en_dmy(date_str)
        if not trade_date:
            print(f"[Section 5] Warning: Unparseable THOR date header {date_str!r}")
            continue

        thor_records.append({
            "trade_date": trade_date,
            "thor_rate": clean_float(r1[idx]) if idx < len(r1) else None,
            "thor_1m_avg": clean_float(r3[idx]) if idx < len(r3) else None,
            "thor_3m_avg": clean_float(r4[idx]) if idx < len(r4) else None,
            "thor_6m_avg": clean_float(r5[idx]) if idx < len(r5) else None,
        })

    if not thor_records:
        raise ValueError("BOT THOR table yielded 0 valid records")

    # Sort descending by trade_date and limit to last 30 business days
    thor_records.sort(key=lambda x: x["trade_date"], reverse=True)
    thor_records = thor_records[:30]

    print(f"[Section 5] Extracted {len(thor_records)} THOR interest rate records.")
    return thor_records


# ==============================================================================
# AUXILIARY DAILY COLLECTORS (NON-BLOCKING, QUOTA-BOUNDED, FROM 2026-12-18)
# ==============================================================================

AUX_DAILY_START_DATE = datetime.date(2026, 12, 18)
BOT_FX_DAILY_URL = "https://www.bot.or.th/content/dam/bot/fipcs/documents/FTP/EXG_RATE_EN.CSV"
SET_INVESTOR_TYPES_DAILY_URL = "https://www.set.or.th/api/set/market/SET/investor-type"


def _parse_any_iso_date(val: Any) -> Optional[str]:
    if not val:
        return None
    s = str(val).strip()
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return _validate_iso_date(s[:10])
    head = s.split("T", 1)[0].strip()
    for fmt in ("%d/%m/%Y", "%d-%m-%Y", "%Y/%m/%d"):
        token = head.split(" ", 1)[0]
        try:
            return datetime.datetime.strptime(token, fmt).strftime("%Y-%m-%d")
        except ValueError:
            pass
    en_dmy = _parse_en_dmy(" ".join(head.split()[:3]))
    if en_dmy:
        return en_dmy
    return None


def fetch_bot_fx_daily(
    target_date: datetime.date,
    session: Optional[requests.Session] = None,
) -> Optional[dict]:
    """Single-shot non-blocking fetcher for BOT USD/THB daily rate on target_date."""
    target_iso = target_date.isoformat()
    owns_session = session is None
    sess = session or requests.Session()
    headers = {"User-Agent": BASE_HEADERS["User-Agent"]}
    try:
        resp = sess.get(BOT_FX_DAILY_URL, headers=headers, timeout=10)
        if resp.status_code != 200:
            print(f"[FX] Warning: BOT FX returned HTTP {resp.status_code} (non-blocking, skipped).")
            return None
        lines = resp.content.decode("utf-8-sig", errors="replace").splitlines()
    except Exception as e:
        print(f"[FX] Warning: BOT FX fetch failed (non-blocking, skipped): {e}")
        return None
    finally:
        if owns_session:
            sess.close()

    now_iso = datetime.datetime.now(BKK_TZ).strftime("%Y-%m-%d %H:%M:%S")
    for parts in csv.reader(lines):
        cleaned = [p.strip() for p in parts]
        if len(cleaned) < 5:
            continue
        col0_date = _parse_any_iso_date(cleaned[0])
        col1_date = _parse_any_iso_date(cleaned[1])
        is_usd_col0 = cleaned[0].upper() in ("USD", "US DOLLAR")
        is_usd_col1 = cleaned[1].upper() in ("USD", "US DOLLAR")
        is_usd_col2 = cleaned[2].upper() in ("USD", "US DOLLAR")

        if is_usd_col0 and col1_date == target_iso:
            bill_buy, transfer_buy, sell = clean_float(cleaned[2]), clean_float(cleaned[3]), clean_float(cleaned[4])
        elif col0_date == target_iso and is_usd_col1:
            bill_buy, transfer_buy, sell = clean_float(cleaned[2]), clean_float(cleaned[3]), clean_float(cleaned[4])
        elif col0_date == target_iso and is_usd_col2 and len(cleaned) >= 6:
            bill_buy, transfer_buy, sell = clean_float(cleaned[3]), clean_float(cleaned[4]), clean_float(cleaned[5])
        else:
            continue

        if bill_buy is not None or transfer_buy is not None or sell is not None:
            return {
                "trade_date": target_iso,
                "currency": "USD",
                "bill_buy": bill_buy,
                "transfer_buy": transfer_buy,
                "sell": sell,
                "source": "BOT_DAILY_CSV",
                "updated_at": now_iso,
            }

    print(f"[FX] Info: No BOT USD/THB row found for {target_iso} yet (non-blocking, skipped).")
    return None


def fetch_set_investor_types_daily(
    target_date: datetime.date,
    session: Optional[requests.Session] = None,
) -> list[dict]:
    """Single-shot non-blocking fetcher for SET market investor types on target_date."""
    target_iso = target_date.isoformat()
    owns_session = session is None
    sess = session or requests.Session()
    headers = {
        "User-Agent": BASE_HEADERS["User-Agent"],
        "Accept": "application/json, text/plain, */*",
        "Referer": "https://www.set.or.th/en/market/statistics/investor-type",
    }
    try:
        resp = sess.get(SET_INVESTOR_TYPES_DAILY_URL, headers=headers, timeout=10)
        if resp.status_code != 200:
            print(f"[SET-INV] Warning: SET investor types returned HTTP {resp.status_code} (non-blocking, skipped).")
            return []
        payload = resp.json()
    except Exception as e:
        print(f"[SET-INV] Warning: SET investor types fetch failed (non-blocking, skipped): {e}")
        return []
    finally:
        if owns_session:
            sess.close()

    raw_date = None
    items = []
    if isinstance(payload, dict):
        raw_date = payload.get("date") or payload.get("tradeDate") or payload.get("asOfDate")
        items = payload.get("investorTypes") or payload.get("data") or payload.get("items") or []
    elif isinstance(payload, list):
        items = payload
    if not isinstance(items, list):
        items = []

    payload_iso = _parse_any_iso_date(raw_date)
    if payload_iso and payload_iso != target_iso:
        print(f"[SET-INV] Info: SET investor types date {payload_iso} != {target_iso} (non-blocking, skipped).")
        return []

    now_iso = datetime.datetime.now(BKK_TZ).strftime("%Y-%m-%d %H:%M:%S")
    rows: list[dict] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        item_iso = _parse_any_iso_date(item.get("date") or item.get("tradeDate")) or payload_iso
        if item_iso != target_iso:
            continue
        inv_type = str(item.get("investorType") or item.get("name") or item.get("category") or "").strip()
        if not inv_type:
            continue
        rows.append({
            "trade_date": target_iso,
            "investor_type": inv_type,
            "buy_val": clean_float(item.get("buyValue") if "buyValue" in item else item.get("buy_val")),
            "sell_val": clean_float(item.get("sellValue") if "sellValue" in item else item.get("sell_val")),
            "net_val": clean_float(item.get("netValue") if "netValue" in item else item.get("net_val")),
            "source": "SET_API",
            "updated_at": now_iso,
        })
    if not rows:
        print(f"[SET-INV] Info: No SET investor types rows for {target_iso} (non-blocking, skipped).")
    return rows


def build_auxiliary_upsert_statements(
    fx_row: Optional[dict],
    set_inv_rows: list[dict],
) -> list[dict]:
    """Build idempotent ON CONFLICT upsert statements for auxiliary daily tables."""
    statements: list[dict] = []
    if fx_row:
        statements.append({
            "sql": """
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
            """,
            "args": [
                fx_row["trade_date"],
                fx_row.get("currency", "USD"),
                fx_row.get("bill_buy"),
                fx_row.get("transfer_buy"),
                fx_row.get("sell"),
                fx_row.get("source", "BOT_DAILY"),
                fx_row["updated_at"],
            ],
        })

    sql_set_inv = """
    INSERT INTO set_investor_types_daily (
        trade_date, investor_type, buy_val, sell_val, net_val, source, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trade_date, investor_type) DO UPDATE SET
        buy_val = excluded.buy_val,
        sell_val = excluded.sell_val,
        net_val = excluded.net_val,
        source = excluded.source,
        updated_at = excluded.updated_at
    WHERE buy_val IS NOT excluded.buy_val
       OR sell_val IS NOT excluded.sell_val
       OR net_val IS NOT excluded.net_val
       OR source IS NOT excluded.source;
    """
    for r in set_inv_rows:
        statements.append({
            "sql": sql_set_inv,
            "args": [
                r["trade_date"],
                r["investor_type"],
                r.get("buy_val"),
                r.get("sell_val"),
                r.get("net_val"),
                r.get("source", "SET_API"),
                r["updated_at"],
            ],
        })
    return statements


def run_auxiliary_daily_collection(
    target_date: datetime.date,
    pipeline_url: Optional[str] = None,
    auth_token: Optional[str] = None,
    db_path: Optional[str] = None,
    session: Optional[requests.Session] = None,
) -> dict:
    """Collect target_date FX and SET investor types non-blockingly from 2026-12-18 onward."""
    if target_date < AUX_DAILY_START_DATE:
        return {"fx_rows": 0, "set_inv_rows": 0, "skipped": "before_start_date"}

    fx_row = fetch_bot_fx_daily(target_date, session=session)
    set_inv_rows = fetch_set_investor_types_daily(target_date, session=session)
    stmts = build_auxiliary_upsert_statements(fx_row, set_inv_rows)
    if not stmts:
        return {"fx_rows": 0, "set_inv_rows": 0, "skipped": "no_data"}

    target_key = pipeline_url or db_path or "local"
    ensure_auxiliary_ddl(
        target_key=target_key,
        pipeline_url=pipeline_url,
        auth_token=auth_token,
        db_path=db_path,
    )
    if pipeline_url and auth_token:
        execute_turso_pipeline(pipeline_url, auth_token, stmts)
    elif db_path:
        execute_sqlite_local(db_path, stmts)

    return {
        "fx_rows": 1 if fx_row else 0,
        "set_inv_rows": len(set_inv_rows),
        "skipped": None,
    }


# ==============================================================================
# DATABASE MANAGEMENT & TURSO HTTP PIPELINE / SQLITE
# ==============================================================================

DDL_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS eod_investor_types (
        trade_date TEXT NOT NULL,
        category TEXT NOT NULL,
        inst_long INTEGER,
        inst_short INTEGER,
        inst_net INTEGER,
        foreign_long INTEGER,
        foreign_short INTEGER,
        foreign_net INTEGER,
        local_long INTEGER,
        local_short INTEGER,
        local_net INTEGER,
        total_volume INTEGER,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (trade_date, category)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS eod_market_stats (
        trade_date TEXT NOT NULL,
        market_id TEXT NOT NULL,
        instrument_id TEXT NOT NULL,
        open REAL,
        high REAL,
        low REAL,
        settlement_price REAL,
        chg REAL,
        pct_chg REAL,
        volume INTEGER,
        oi INTEGER,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (trade_date, market_id, instrument_id)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS eod_futures_series (
        trade_date TEXT NOT NULL,
        series TEXT NOT NULL,
        open REAL,
        high REAL,
        low REAL,
        close REAL,
        settlement_price REAL,
        chg REAL,
        pct_chg REAL,
        volume INTEGER,
        oi INTEGER,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (trade_date, series)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS eod_options_series (
        trade_date TEXT NOT NULL,
        symbol TEXT NOT NULL,
        series TEXT NOT NULL,
        option_type TEXT NOT NULL,
        strike REAL NOT NULL,
        open REAL,
        high REAL,
        low REAL,
        close REAL,
        settlement_price REAL,
        chg REAL,
        pct_chg REAL,
        volume INTEGER,
        oi INTEGER,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (trade_date, symbol)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS eod_thor_rates (
        trade_date TEXT NOT NULL,
        thor_rate REAL,
        thor_1m_avg REAL,
        thor_3m_avg REAL,
        thor_6m_avg REAL,
        created_at TEXT DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY (trade_date)
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS eod_telegram_log (
        trade_date TEXT NOT NULL PRIMARY KEY,
        notified_at_bkk TEXT NOT NULL,
        message_snippet TEXT
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS eod_options_greeks (
        trade_date TEXT NOT NULL,
        symbol TEXT NOT NULL,
        series TEXT NOT NULL,
        option_type TEXT NOT NULL,
        strike REAL NOT NULL,
        underlying_futures TEXT NOT NULL,
        dte INTEGER NOT NULL,
        thor_rate REAL,
        iv REAL,
        delta REAL,
        gamma REAL,
        theta REAL,
        vega REAL,
        vanna REAL,
        charm REAL,
        open_interest INTEGER,
        updated_at_bkk TEXT,
        PRIMARY KEY (trade_date, symbol)
    );
    """,
    "CREATE INDEX IF NOT EXISTS idx_eod_futures_series_ser_date ON eod_futures_series(series, trade_date);",
    "CREATE INDEX IF NOT EXISTS idx_eod_investor_types_cat_date ON eod_investor_types(category, trade_date);",
    "CREATE INDEX IF NOT EXISTS idx_eod_options_series_date_ser ON eod_options_series(trade_date, series);",
    "CREATE INDEX IF NOT EXISTS idx_eod_options_series_ser_date ON eod_options_series(series, trade_date);",
    "CREATE INDEX IF NOT EXISTS idx_eod_options_series_sym_date ON eod_options_series(symbol, trade_date);",
    "CREATE INDEX IF NOT EXISTS idx_eod_options_greeks_date_ser ON eod_options_greeks(trade_date, series);",
    "CREATE INDEX IF NOT EXISTS idx_eod_options_greeks_ser_date ON eod_options_greeks(series, trade_date);",
    "CREATE INDEX IF NOT EXISTS idx_eod_options_greeks_sym_date ON eod_options_greeks(symbol, trade_date);",
    "CREATE INDEX IF NOT EXISTS idx_eod_market_stats_inst_date ON eod_market_stats(instrument_id, trade_date);",
]

AUXILIARY_DDL_STATEMENTS = [
    """
    CREATE TABLE IF NOT EXISTS eod_fx_daily (
        trade_date TEXT NOT NULL PRIMARY KEY,
        currency TEXT NOT NULL DEFAULT 'USD',
        bill_buy REAL,
        transfer_buy REAL,
        sell REAL,
        source TEXT,
        updated_at TEXT NOT NULL
    );
    """,
    """
    CREATE TABLE IF NOT EXISTS set_investor_types_daily (
        trade_date TEXT NOT NULL,
        investor_type TEXT NOT NULL,
        buy_val REAL,
        sell_val REAL,
        net_val REAL,
        source TEXT,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (trade_date, investor_type)
    );
    """,
]

_AUX_DDL_ENSURED_TARGETS: set[str] = set()


def ensure_auxiliary_ddl(
    target_key: str,
    pipeline_url: Optional[str] = None,
    auth_token: Optional[str] = None,
    db_path: Optional[str] = None,
) -> bool:
    """Ensure eod_fx_daily and set_investor_types_daily exist at most once per process/target."""
    if target_key in _AUX_DDL_ENSURED_TARGETS:
        return False
    stmts = [{"sql": ddl, "args": []} for ddl in AUXILIARY_DDL_STATEMENTS]
    if pipeline_url and auth_token:
        execute_turso_pipeline(pipeline_url, auth_token, stmts)
    elif db_path:
        execute_sqlite_local(db_path, stmts)
    else:
        raise ValueError("Either pipeline_url+auth_token or db_path must be provided.")
    _AUX_DDL_ENSURED_TARGETS.add(target_key)
    return True



def execute_turso_pipeline(pipeline_url: str, auth_token: str, statements: list[dict], batch_size: int = 100):
    """
    Batch writer: splits statements into chunks and sends each through
    tfex_common.turso.execute_pipeline().

    The chunking and the operator-facing progress output stay here; the transport
    (retry on network/429/5xx, statement-error detection, token redaction) comes
    from the shared package.
    """
    total = len(statements)
    print(f"[Turso Pipeline] Sending {total} statements to Turso in batches of {batch_size}...")

    for i in range(0, total, batch_size):
        chunk = statements[i:i + batch_size]
        requests_payload = [
            {
                "type": "execute",
                "stmt": {
                    "sql": stmt["sql"].strip(),
                    "args": [to_turso_arg(a) for a in stmt.get("args", [])],
                },
            }
            for stmt in chunk
        ]
        requests_payload.append({"type": "close"})
        execute_pipeline(
            pipeline_url,
            auth_token,
            payload={"requests": requests_payload},
            timeout=30,
            retry_on_read_timeout=False,
        )

    print(f"[Turso Pipeline] Successfully executed all {total} statements.")

def execute_sqlite_local(db_path: str, statements: list[dict]):
    """Execute statements against local SQLite database (for testing and fallback)."""
    print(f"[Local SQLite] Executing {len(statements)} statements on {db_path}...")
    conn = sqlite3.connect(db_path)
    try:
        cursor = conn.cursor()
        for stmt in statements:
            cursor.execute(stmt["sql"].strip(), stmt.get("args", []))
        conn.commit()
    finally:
        conn.close()
    print(f"[Local SQLite] Successfully committed {len(statements)} statements to {db_path}.")

def build_upsert_statements(
    inv_types: list[dict],
    mkt_stats: list[dict],
    fut_series: list[dict],
    opt_series: list[dict],
    thor_rates: list[dict]
) -> list[dict]:
    """Generate idempotent ON CONFLICT upsert statements for all collected records."""
    statements = []

    # 1. DDL Statements
    for ddl in DDL_STATEMENTS:
        statements.append({"sql": ddl, "args": []})

    # 2. Section 1: Investor Types
    sql_inv = """
    INSERT INTO eod_investor_types (
        trade_date, category, inst_long, inst_short, inst_net,
        foreign_long, foreign_short, foreign_net,
        local_long, local_short, local_net, total_volume
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trade_date, category) DO UPDATE SET
        inst_long = excluded.inst_long,
        inst_short = excluded.inst_short,
        inst_net = excluded.inst_net,
        foreign_long = excluded.foreign_long,
        foreign_short = excluded.foreign_short,
        foreign_net = excluded.foreign_net,
        local_long = excluded.local_long,
        local_short = excluded.local_short,
        local_net = excluded.local_net,
        total_volume = excluded.total_volume
    WHERE inst_long IS NOT excluded.inst_long
       OR inst_short IS NOT excluded.inst_short
       OR inst_net IS NOT excluded.inst_net
       OR foreign_long IS NOT excluded.foreign_long
       OR foreign_short IS NOT excluded.foreign_short
       OR foreign_net IS NOT excluded.foreign_net
       OR local_long IS NOT excluded.local_long
       OR local_short IS NOT excluded.local_short
       OR local_net IS NOT excluded.local_net
       OR total_volume IS NOT excluded.total_volume;
    """
    for r in inv_types:
        statements.append({
            "sql": sql_inv,
            "args": [
                r["trade_date"], r["category"],
                r["inst_long"], r["inst_short"], r["inst_net"],
                r["foreign_long"], r["foreign_short"], r["foreign_net"],
                r["local_long"], r["local_short"], r["local_net"],
                r["total_volume"]
            ]
        })

    # 3. Section 2: Market Stats
    sql_mkt = """
    INSERT INTO eod_market_stats (
        trade_date, market_id, instrument_id, open, high, low,
        settlement_price, chg, pct_chg, volume, oi
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trade_date, market_id, instrument_id) DO UPDATE SET
        open = excluded.open,
        high = excluded.high,
        low = excluded.low,
        settlement_price = excluded.settlement_price,
        chg = excluded.chg,
        pct_chg = excluded.pct_chg,
        volume = excluded.volume,
        oi = excluded.oi
    WHERE open IS NOT excluded.open
       OR high IS NOT excluded.high
       OR low IS NOT excluded.low
       OR settlement_price IS NOT excluded.settlement_price
       OR chg IS NOT excluded.chg
       OR pct_chg IS NOT excluded.pct_chg
       OR volume IS NOT excluded.volume
       OR oi IS NOT excluded.oi;
    """
    for r in mkt_stats:
        statements.append({
            "sql": sql_mkt,
            "args": [
                r["trade_date"], r["market_id"], r["instrument_id"],
                r["open"], r["high"], r["low"],
                r["settlement_price"], r["chg"], r["pct_chg"],
                r["volume"], r["oi"]
            ]
        })

    # 4. Section 3: Futures Series
    sql_fut = """
    INSERT INTO eod_futures_series (
        trade_date, series, open, high, low, close,
        settlement_price, chg, pct_chg, volume, oi
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trade_date, series) DO UPDATE SET
        open = excluded.open,
        high = excluded.high,
        low = excluded.low,
        close = excluded.close,
        settlement_price = excluded.settlement_price,
        chg = excluded.chg,
        pct_chg = excluded.pct_chg,
        volume = excluded.volume,
        oi = excluded.oi
    WHERE open IS NOT excluded.open
       OR high IS NOT excluded.high
       OR low IS NOT excluded.low
       OR close IS NOT excluded.close
       OR settlement_price IS NOT excluded.settlement_price
       OR chg IS NOT excluded.chg
       OR pct_chg IS NOT excluded.pct_chg
       OR volume IS NOT excluded.volume
       OR oi IS NOT excluded.oi;
    """
    for r in fut_series:
        statements.append({
            "sql": sql_fut,
            "args": [
                r["trade_date"], r["series"],
                r["open"], r["high"], r["low"], r["close"],
                r["settlement_price"], r["chg"], r["pct_chg"],
                r["volume"], r["oi"]
            ]
        })

    # 5. Section 4: Options Series
    sql_opt = """
    INSERT INTO eod_options_series (
        trade_date, symbol, series, option_type, strike, open, high, low, close,
        settlement_price, chg, pct_chg, volume, oi
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(trade_date, symbol) DO UPDATE SET
        series = excluded.series,
        option_type = excluded.option_type,
        strike = excluded.strike,
        open = excluded.open,
        high = excluded.high,
        low = excluded.low,
        close = excluded.close,
        settlement_price = excluded.settlement_price,
        chg = excluded.chg,
        pct_chg = excluded.pct_chg,
        volume = excluded.volume,
        oi = excluded.oi
    WHERE series IS NOT excluded.series
       OR option_type IS NOT excluded.option_type
       OR strike IS NOT excluded.strike
       OR open IS NOT excluded.open
       OR high IS NOT excluded.high
       OR low IS NOT excluded.low
       OR close IS NOT excluded.close
       OR settlement_price IS NOT excluded.settlement_price
       OR chg IS NOT excluded.chg
       OR pct_chg IS NOT excluded.pct_chg
       OR volume IS NOT excluded.volume
       OR oi IS NOT excluded.oi;
    """
    for r in opt_series:
        statements.append({
            "sql": sql_opt,
            "args": [
                r["trade_date"], r["symbol"], r["series"], r["option_type"], r["strike"],
                r["open"], r["high"], r["low"], r["close"],
                r["settlement_price"], r["chg"], r["pct_chg"],
                r["volume"], r["oi"]
            ]
        })

    # 6. Section 5: THOR Rates
    sql_thor = """
    INSERT INTO eod_thor_rates (
        trade_date, thor_rate, thor_1m_avg, thor_3m_avg, thor_6m_avg
    ) VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(trade_date) DO UPDATE SET
        thor_rate = excluded.thor_rate,
        thor_1m_avg = excluded.thor_1m_avg,
        thor_3m_avg = excluded.thor_3m_avg,
        thor_6m_avg = excluded.thor_6m_avg
    WHERE thor_rate IS NOT excluded.thor_rate
       OR thor_1m_avg IS NOT excluded.thor_1m_avg
       OR thor_3m_avg IS NOT excluded.thor_3m_avg
       OR thor_6m_avg IS NOT excluded.thor_6m_avg;
    """
    for r in thor_rates:
        statements.append({
            "sql": sql_thor,
            "args": [
                r["trade_date"], r["thor_rate"],
                r["thor_1m_avg"], r["thor_3m_avg"], r["thor_6m_avg"]
            ]
        })

    return statements

# ==============================================================================
# TIERED INTRADAY RETENTION & STORAGE MAINTENANCE GUARD
# ==============================================================================

MAX_FREE_QUOTA_MB = 5120.0       # 5.0 GB free quota
RETENTION_OPTIONS_DAYS = 14      # Tier 1: options_snapshots (14 days)
RETENTION_FUTURES_SPOT_DAYS = 90 # Tier 2: futures_snapshots & spot_snapshots (90 days)
# Tier 3: eod_* tables and daily_realized_vol are STRICTLY PERMANENT (never deleted)
INTRADAY_TABLES = [
    "spot_snapshots",
    "futures_snapshots",
    "options_snapshots"
]

def _pipeline_affected_rows(result: dict) -> Optional[int]:
    """Rows a libSQL HTTP-pipeline execute result actually modified.

    Returns None when the statement failed or the endpoint did not report a
    count — callers must treat None as "unknown/failed", never as zero.
    """
    if not isinstance(result, dict) or result.get("type") != "ok":
        return None
    payload = (result.get("response") or {}).get("result") or {}
    affected = payload.get("affected_row_count")
    if affected is None:
        return None
    try:
        return int(affected)
    except (TypeError, ValueError):
        return None


def _format_deleted(value: Optional[int]) -> str:
    """Human/Telegram-safe rendering: an unknown count is a failure, not 0."""
    return "⚠️ ล้มเหลว" if value is None else f"{value:,} แถวถูกลบ"


_THAI_MONTHS = ("ม.ค.", "ก.พ.", "มี.ค.", "เม.ย.", "พ.ค.", "มิ.ย.",
                "ก.ค.", "ส.ค.", "ก.ย.", "ต.ค.", "พ.ย.", "ธ.ค.")


def _short_thai_date(iso_date) -> str:
    """`2026-11-20` -> `20 พ.ย.` — falls back to the raw text when unparseable."""
    text = str(iso_date or "").strip()
    try:
        dt = datetime.datetime.strptime(text[:10], "%Y-%m-%d")
    except ValueError:
        return text
    return f"{dt.day} {_THAI_MONTHS[dt.month - 1]}"


def _clock_bkk(now_bkk_str: str) -> str:
    """`2026-11-23 06:21:14 ICT` -> `06:21 ICT` (subtitle only needs the clock)."""
    for part in str(now_bkk_str or "").split():
        if len(part) >= 5 and part[2] == ":":
            return f"{part[:5]} ICT"
    return str(now_bkk_str or "").strip()


MORNING_WINDOW_START = datetime.time(5, 30)
MORNING_WINDOW_END = datetime.time(7, 30)


def should_run_retention_guard(
    now_bkk: datetime.datetime,
    force: bool = False,
    notify: bool = False,
) -> bool:
    """
    Retention cutoffs are midnight dates (YYYY-MM-DD 00:00:00), so running
    cleanup once per day on the 06:15 ICT window (05:30-07:30 ICT, inclusive) —
    or when explicitly forced via --force / --notify — avoids redundant 3x/day scans.
    """
    if force or notify:
        return True
    curr_dt = now_bkk.astimezone(BKK_TZ) if now_bkk.tzinfo is not None else now_bkk
    curr_time = curr_dt.time()
    return MORNING_WINDOW_START <= curr_time <= MORNING_WINDOW_END


def run_tiered_retention_guard(
    pipeline_url: str = None,
    auth_token: str = None,
    db_file: str = None,
    ref_date: Optional[datetime.date] = None
) -> Dict[str, Any]:
    """
    Tiered Retention Policy Guard for Turso & SQLite:
    1. options_snapshots (Tier 1): Retain 14 days; delete rows where captured_at_bkk < date('now', '-14 days').
    2. futures_snapshots & spot_snapshots (Tier 2): Retain 90 days; delete rows where captured_at_bkk < date('now', '-90 days').
    3. All eod_* tables & daily_realized_vol (Tier 3): STRICTLY PERMANENT; never deleted.

    Deleted counts come from the DELETE itself (affected_row_count / rowcount).
    A count that cannot be confirmed is reported as None — the previous version
    pre-counted the rows, so a failed DELETE still printed "N rows deleted".
    """
    now_bkk = datetime.datetime.now(BKK_TZ)
    base_date = ref_date or now_bkk.date()

    cutoff_options_date = base_date - datetime.timedelta(days=RETENTION_OPTIONS_DAYS)
    cutoff_futures_spot_date = base_date - datetime.timedelta(days=RETENTION_FUTURES_SPOT_DAYS)

    cutoff_options_str = cutoff_options_date.strftime("%Y-%m-%d 00:00:00")
    cutoff_futures_spot_str = cutoff_futures_spot_date.strftime("%Y-%m-%d 00:00:00")

    deleted_counts: Dict[str, Any] = {
        "options_snapshots": None,
        "futures_snapshots": None,
        "spot_snapshots": None,
        "cutoff_options": cutoff_options_str,
        "cutoff_futures_spot": cutoff_futures_spot_str,
        "size_mb": None,
    }

    is_turso = bool(pipeline_url and auth_token)

    print("=" * 70)
    print("TIERED RETENTION & STORAGE MAINTENANCE AUDIT")
    print("=" * 70)
    print(f"[RETENTION] Base Evaluation Date: {base_date}")
    print(f"[RETENTION] Tier 1 (options_snapshots): 14 days (Cutoff: < {cutoff_options_str})")
    print(f"[RETENTION] Tier 2 (futures/spot):      90 days (Cutoff: < {cutoff_futures_spot_str})")
    print("[RETENTION] Tier 3 (eod_* & daily_rv):   PERMANENT (Strictly untouched)")

    retention_batch_size = 10000
    retention_max_batches = 500

    if is_turso:
        pipeline_url = normalize_turso_url(pipeline_url)
        try:
            for key, table, cutoff in (
                ("options_snapshots", "options_snapshots", cutoff_options_str),
                ("futures_snapshots", "futures_snapshots", cutoff_futures_spot_str),
                ("spot_snapshots", "spot_snapshots", cutoff_futures_spot_str),
            ):
                table_deleted = 0
                del_sql = (
                    f"DELETE FROM {table} WHERE rowid IN ("
                    f"SELECT rowid FROM {table} WHERE captured_at_bkk < ? LIMIT ?);"
                )
                del_args = [to_turso_arg(cutoff), to_turso_arg(retention_batch_size)]
                for _ in range(retention_max_batches):
                    del_reqs = [
                        {"type": "execute", "stmt": {"sql": del_sql, "args": del_args}},
                        {"type": "close"},
                    ]
                    try:
                        results = execute_pipeline(
                            pipeline_url,
                            auth_token,
                            requests_list=del_reqs,
                            timeout=30,
                            retry_on_read_timeout=False,
                        )
                    except RuntimeError as exc:
                        if "no such table" in str(exc).lower():
                            print(f"[RETENTION] Info: {key} table not found; skipped.")
                            table_deleted = 0
                            break
                        raise
                    if not results:
                        raise RuntimeError(f"[RETENTION] Missing result for {key} DELETE")
                    affected = _pipeline_affected_rows(results[0])
                    if affected is None:
                        print(f"[RETENTION] ERROR: {key} DELETE did not report an affected row count")
                        table_deleted = None
                        break
                    table_deleted += affected
                    if affected < retention_batch_size:
                        break
                deleted_counts[key] = table_deleted

            pragma_reqs = [
                {"type": "execute", "stmt": {"sql": "PRAGMA page_count;"}},
                {"type": "execute", "stmt": {"sql": "PRAGMA page_size;"}},
                {"type": "close"},
            ]
            pragma_results = execute_pipeline(pipeline_url, auth_token, requests_list=pragma_reqs, timeout=20)
            if len(pragma_results) >= 2:
                _, pc_rows = parse_result(pragma_results[0])
                _, ps_rows = parse_result(pragma_results[1])
                if pc_rows and ps_rows and pc_rows[0][0] is not None and ps_rows[0][0] is not None:
                    pc = int(pc_rows[0][0])
                    ps = int(ps_rows[0][0])
                    size_mb = (pc * ps) / (1024 * 1024)
                    deleted_counts["size_mb"] = size_mb
                    print(f"[RETENTION] Post-cleanup DB Size: {size_mb:.2f} MB")
        except Exception as e:
            print(f"[RETENTION] Error executing Turso tiered retention delete: {type(e).__name__}: {e}")
            raise
    else:
        target_db = db_file or "eod_tfex.db"
        if os.path.exists(target_db):
            try:
                with contextlib.closing(sqlite3.connect(target_db)) as conn:
                    cur = conn.cursor()
                    cur.execute("SELECT name FROM sqlite_master WHERE type='table';")
                    existing_tables = set(row[0] for row in cur.fetchall())

                    for key, table, cutoff in (
                        ("options_snapshots", "options_snapshots", cutoff_options_str),
                        ("futures_snapshots", "futures_snapshots", cutoff_futures_spot_str),
                        ("spot_snapshots", "spot_snapshots", cutoff_futures_spot_str),
                    ):
                        if table not in existing_tables:
                            deleted_counts[key] = 0
                            continue
                        table_deleted = 0
                        del_sql = (
                            f"DELETE FROM {table} WHERE rowid IN ("
                            f"SELECT rowid FROM {table} WHERE captured_at_bkk < ? LIMIT ?);"
                        )
                        for _ in range(retention_max_batches):
                            cur.execute(del_sql, (cutoff, retention_batch_size))
                            affected = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else 0
                            table_deleted += affected
                            if affected < retention_batch_size:
                                break
                        deleted_counts[key] = table_deleted

                    conn.commit()
                    try:
                        cur.execute("VACUUM;")
                    except Exception as e:
                        print(f"[RETENTION] Warning: SQLite VACUUM failed: {type(e).__name__}: {e}")
                    cur.execute("PRAGMA page_count;")
                    pc = cur.fetchone()[0]
                    cur.execute("PRAGMA page_size;")
                    ps = cur.fetchone()[0]
                size_mb = (pc * ps) / (1024 * 1024)
                deleted_counts["size_mb"] = size_mb
                print(f"[RETENTION] Post-cleanup DB Size: {size_mb:.2f} MB")
            except Exception as e:
                print(f"[RETENTION] Error executing local SQLite tiered retention delete: {type(e).__name__}: {e}")
        else:
            print(f"[RETENTION] Local database {target_db} not found; nothing to purge.")

    print("[RETENTION] Summary of purged records:")
    print(f"  • options_snapshots (14d limit): {_format_deleted(deleted_counts['options_snapshots'])}")
    print(f"  • futures_snapshots (90d limit): {_format_deleted(deleted_counts['futures_snapshots'])}")
    print(f"  • spot_snapshots    (90d limit): {_format_deleted(deleted_counts['spot_snapshots'])}")
    print("  • eod_* & daily_realized_vol:    0 rows deleted (Strict Permanent Protection)")
    return deleted_counts


# Backward compatibility alias
run_fifo_retention_guard = run_tiered_retention_guard

# ==============================================================================
# STALE REFUSAL NOTIFIER
# ==============================================================================
#
# The date guard exits 3 when TFEX has not published the expected trade_date. That
# exit code is the only signal, and it lives in the Actions log - an unattended cron
# failure therefore stayed invisible until somebody opened the run. TFEX publishes in
# stages (investor types for T land hours before the settlement/series stats), so
# this is a normal state late in the evening, and a silent red run is the wrong
# signal for it. Notify once, best-effort, without ever masking the exit code.

def format_stale_alert(target_date: str, collected_dates: list) -> str:
    """Telegram body for a refused stale run in plain, readable Thai (HTML-safe)."""
    safe_target = html.escape(str(target_date), quote=True)
    safe_target_short = html.escape(_short_thai_date(target_date), quote=True)
    safe_latest = html.escape(str(collected_dates[-1]), quote=True) if collected_dates else ""
    latest_line = (
        f"• <b>ข้อมูลล่าสุดในระบบ:</b> <code>{safe_latest}</code>"
        if collected_dates
        else "• <b>ข้อมูลล่าสุดจาก TFEX:</b> <i>ยังไม่พบข้อมูล Futures/Options</i>"
    )
    lines = [
        f"⏸️ <b>[EOD] รอประกาศจาก TFEX · {safe_target_short}</b>",
        f"สถานะ: <b>🟡 ยังไม่พบข้อมูลวันที่ {safe_target}</b>",
        "",
        latest_line,
        "• <b>การบันทึก:</b> ไม่ได้เขียนข้อมูลทับ — ตัวเลขเดิมยังอยู่ครบ",
        "• <b>รอบถัดไป:</b> ระบบจะลองดึงใหม่อัตโนมัติ (06:15 น.) หากยังไม่มาให้เช็กหน้าเว็บ TFEX",
    ]
    return "\n".join(lines)


def notify_stale_refusal(target_date: str, collected_dates: list) -> bool:
    """Send the stale refusal to Telegram. Never raises: exit 3 must stay exit 3."""
    bot_token = (os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip()
    chat_id = (os.environ.get("TELEGRAM_CHAT_ID") or "").strip()
    if not bot_token or not chat_id:
        print("[GUARD] No Telegram credentials configured; stale refusal not notified.")
        return False
    try:
        sent = send_alert(bot_token, chat_id, format_stale_alert(target_date, collected_dates))
    except Exception as exc:  # noqa: BLE001 - telemetry must never mask the exit code
        print(f"[GUARD] Stale refusal notification failed: {type(exc).__name__}")
        return False
    print(f"[GUARD] Stale refusal notification {'sent' if sent else 'not sent'}.")
    return sent


# ==============================================================================
# TELEGRAM EOD COMPLETION NOTIFIER
# ==============================================================================

def format_eod_success_message(
    latest_date: str,
    now_bkk_str: str,
    is_turso: bool,
    fut_cnt: int,
    opt_cnt: int,
    inv_cnt: int,
    mkt_cnt: int,
    thor_date,
    thor_rate,
    thor_1m,
    thor_3m,
    thor_6m,
    size_mb: float,
    retention_stats=None,
    fetch_error_count: int = 0,
    no_data_count: int = 0,
    greeks_total: Optional[int] = None,
    greeks_iv_cnt: Optional[int] = None,
) -> str:
    """
    Success notification for one EOD run in plain, readable Thai.

    Keeps honesty guards:
      * never claim Turso when the run fell back to local SQLite (`is_turso`);
      * never print a missing THOR rate as N/A — mark it "ยังไม่พร้อม";
      * only show green status when all core tables + THOR are populated with no fetch errors;
      * flag option fetch errors/no-data, unknown retention counts, and high DB quota usage clearly.
    """
    pct = (size_mb / MAX_FREE_QUOTA_MB) * 100
    clock_txt = html.escape(_clock_bkk(now_bkk_str).replace(" ICT", " น."), quote=True)
    safe_latest_short = html.escape(_short_thai_date(latest_date), quote=True)
    thor_disp_date = thor_date or latest_date

    lines = [
        f"📦 <b>[EOD] สรุปข้อมูลสิ้นวัน · {safe_latest_short} ({clock_txt})</b>"
    ]

    opt_fail_bits = []
    if fetch_error_count > 0:
        opt_fail_bits.append(f"Options error {fetch_error_count}")
    if no_data_count > 0:
        opt_fail_bits.append(f"Options ไม่มีข้อมูล {no_data_count}")

    issue_bits = []
    if fut_cnt <= 0:
        issue_bits.append("ไม่มี Futures")
    if opt_cnt <= 0:
        issue_bits.append("ไม่มี Options")
    if inv_cnt <= 0:
        issue_bits.append("ไม่มีนักลงทุน")
    if mkt_cnt <= 0:
        issue_bits.append("ไม่มีข้อมูลตลาด")
    if thor_rate is None:
        issue_bits.append("ไม่มีข้อมูล THOR")
    issue_bits.extend(opt_fail_bits)

    if is_turso:
        if issue_bits:
            status_line = f"🟡 บันทึกลง Turso Cloud แล้ว (ข้อมูลไม่ครบ: {' · '.join(issue_bits)})"
        else:
            status_line = "🟢 เก็บข้อมูลครบและบันทึกลง Turso Cloud แล้ว"
    else:
        extra = f" · {' · '.join(issue_bits)}" if issue_bits else ""
        status_line = f"🟡 บันทึกลง SQLite ในเครื่อง (ไม่ได้ขึ้น Turso Cloud{extra})"

    lines.append(f"สถานะ: <b>{status_line}</b>")
    lines.append("")

    opt_flag = " ⚠️" if opt_fail_bits else ""
    greeks_part = ""
    if greeks_total is not None:
        iv_cnt = greeks_iv_cnt if greeks_iv_cnt is not None else 0
        greeks_flag = " ⚠️" if (opt_cnt > 0 and (greeks_total == 0 or iv_cnt == 0)) else ""
        greeks_part = f" · Greeks <b>{greeks_total}</b> (IV <b>{iv_cnt}</b>){greeks_flag}"

    lines.append(
        f"• <b>ข้อมูลที่เก็บได้:</b> Futures <b>{fut_cnt}</b> · Options <b>{opt_cnt}</b>{opt_flag}{greeks_part} · "
        f"นักลงทุน {inv_cnt} · ตลาด {mkt_cnt} แถว"
    )

    thor_parts = []
    missing_thor = []
    for label, value in (("ON", thor_rate), ("1M", thor_1m), ("3M", thor_3m), ("6M", thor_6m)):
        if value is not None:
            thor_parts.append(f"{label} <code>{value:.4f}%</code>")
        else:
            missing_thor.append(label)

    if thor_parts:
        thor_line = f"• <b>ดอกเบี้ย THOR ({_short_thai_date(thor_disp_date)}):</b> " + " · ".join(thor_parts)
        if missing_thor:
            thor_line += f" <i>(ยังไม่พร้อม: {', '.join(missing_thor)})</i>"
    else:
        thor_line = f"• <b>ดอกเบี้ย THOR ({_short_thai_date(thor_disp_date)}):</b> <i>ยังไม่พร้อม</i>"
    lines.append(thor_line)

    quota_note = f"⚠️ ใกล้เพดาน ({pct:.1f}%)" if pct >= 80.0 else f"ใช้ไป {pct:.2f}% (ปกติ)"
    if retention_stats:
        ret_values = [
            retention_stats.get("options_snapshots"),
            retention_stats.get("futures_snapshots"),
            retention_stats.get("spot_snapshots"),
        ]
        has_unknown = any(v is None for v in ret_values)
        removed = sum(
            v for v in ret_values if isinstance(v, int) and not isinstance(v, bool)
        )
        if has_unknown:
            if removed > 0:
                ret_note = f" · ลบ snapshot เก่า {removed:,} แถว (⚠️ Retention บางตารางไม่ทราบผล)"
            else:
                ret_note = " · ⚠️ Retention ไม่ทราบผล (ไม่พบจำนวนแถวที่ลบ)"
        else:
            ret_note = f" · ลบ snapshot เก่า {removed:,} แถว" if removed else ""
    else:
        ret_note = " · ไม่ได้รัน Retention รอบนี้"

    lines.append(
        f"• <b>ฐานข้อมูล:</b> <code>{size_mb:.1f} / {MAX_FREE_QUOTA_MB:.0f} MB</code> — {quota_note}{ret_note}"
    )

    if not is_turso:
        lines.append(
            "• <b>หมายเหตุ:</b> ยังไม่ได้ตั้งค่า <code>TURSO_DATABASE_URL</code> / "
            "<code>TURSO_AUTH_TOKEN</code> ข้อมูลจึงยังไม่ขึ้น cloud"
        )

    return "\n".join(lines)


def send_eod_telegram_alert(
    bot_token: str,
    chat_id: str,
    pipeline_url: str = None,
    auth_token: str = None,
    db_file: str = None,
    force_notify: bool = False,
    fetch_error_count: int = 0,
    no_data_count: int = 0,
    retention_stats: Optional[Dict[str, Any]] = None,
    size_mb: Optional[float] = None,
) -> bool:
    """
    Sends EOD data collection summary alert to Telegram on Mon-Fri morning (05:30 - 07:30 ICT).
    Checks eod_telegram_log to avoid duplicate alerts for the same trade_date.
    """
    now_bkk = datetime.datetime.now(BKK_TZ)
    now_bkk_str = now_bkk.strftime("%Y-%m-%d %H:%M:%S ICT")
    is_turso = bool(pipeline_url and auth_token)

    print("=" * 70)
    print("TELEGRAM EOD COMPLETION NOTIFIER")
    print("=" * 70)

    # 1. Check Day-of-Week (Mon-Fri only)
    if not force_notify:
        if now_bkk.weekday() not in (0, 1, 2, 3, 4):
            weekday_name = now_bkk.strftime("%A")
            print(f"[TELEGRAM] Skipped: Today is {weekday_name} (weekend). Alerts sent Mon-Fri only.")
            return False

        # 2. Check Time Window (05:30 - 07:30 ICT)
        curr_time = now_bkk.time()
        if not (MORNING_WINDOW_START <= curr_time <= MORNING_WINDOW_END):
            print(f"[TELEGRAM] Skipped: Current time {curr_time.strftime('%H:%M')} is outside the 05:30-07:30 notification window.")
            return False
    else:
        print("[TELEGRAM] --notify flag detected. Bypassing day-of-week and time-window checks.")

    # 3. Retrieve Latest EOD Status & Check Duplicate Log
    latest_date = None
    already_notified = False
    prev_notified_at = None
    fut_cnt = 0
    opt_cnt = 0
    inv_cnt = 0
    mkt_cnt = 0
    greeks_total = 0
    greeks_iv_cnt = 0
    thor_rate = None
    thor_1m = None
    thor_3m = None
    thor_6m = None
    thor_date = None

    resolved_size_mb = size_mb
    if resolved_size_mb is None and isinstance(retention_stats, dict):
        resolved_size_mb = retention_stats.get("size_mb")
    db_size_mb = float(resolved_size_mb) if resolved_size_mb is not None else 0.0

    if is_turso:
        pipeline_url = normalize_turso_url(pipeline_url)
        reqs1 = [
            {"type": "execute", "stmt": {"sql": "SELECT MAX(trade_date) FROM eod_futures_series;"}},
            {"type": "execute", "stmt": {"sql": "SELECT trade_date, thor_rate, thor_1m_avg, thor_3m_avg, thor_6m_avg FROM eod_thor_rates ORDER BY trade_date DESC LIMIT 1;"}},
        ]
        if resolved_size_mb is None:
            reqs1.extend([
                {"type": "execute", "stmt": {"sql": "PRAGMA page_count;"}},
                {"type": "execute", "stmt": {"sql": "PRAGMA page_size;"}},
            ])
        reqs1.append({"type": "close"})

        try:
            res1 = execute_pipeline(pipeline_url, auth_token, requests_list=reqs1, timeout=20)
            _, rows0 = parse_result(res1[0])
            if rows0 and rows0[0][0] is not None:
                latest_date = rows0[0][0]

            _, rows1 = parse_result(res1[1])
            if rows1:
                r_val = rows1[0]
                thor_date = r_val[0]
                thor_rate = clean_float(r_val[1]) if len(r_val) > 1 else None
                thor_1m = clean_float(r_val[2]) if len(r_val) > 2 else None
                thor_3m = clean_float(r_val[3]) if len(r_val) > 3 else None
                thor_6m = clean_float(r_val[4]) if len(r_val) > 4 else None

            if resolved_size_mb is None:
                _, pc_rows = parse_result(res1[2])
                _, ps_rows = parse_result(res1[3])
                pc = int(pc_rows[0][0]) if pc_rows and pc_rows[0][0] is not None else 0
                ps = int(ps_rows[0][0]) if ps_rows and ps_rows[0][0] is not None else 0
                db_size_mb = (pc * ps) / (1024 * 1024)
        except Exception as e:
            print(f"[TELEGRAM] Error retrieving Turso status: {e}")
            return False

        if not latest_date:
            print("[TELEGRAM] No data found in eod_futures_series. Skipping notification.")
            return False

        reqs2 = [
            {"type": "execute", "stmt": {"sql": "SELECT notified_at_bkk FROM eod_telegram_log WHERE trade_date = ?;", "args": [to_turso_arg(latest_date)]}},
            {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) FROM eod_futures_series WHERE trade_date = ?;", "args": [to_turso_arg(latest_date)]}},
            {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) FROM eod_options_series WHERE trade_date = ?;", "args": [to_turso_arg(latest_date)]}},
            {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) FROM eod_investor_types WHERE trade_date = ?;", "args": [to_turso_arg(latest_date)]}},
            {"type": "execute", "stmt": {"sql": "SELECT COUNT(*) FROM eod_market_stats WHERE trade_date = ?;", "args": [to_turso_arg(latest_date)]}},
            {"type": "execute", "stmt": {"sql": "SELECT COUNT(*), COUNT(iv) FROM eod_options_greeks WHERE trade_date = ?;", "args": [to_turso_arg(latest_date)]}},
            {"type": "close"}
        ]
        try:
            try:
                res2 = execute_pipeline(pipeline_url, auth_token, requests_list=reqs2, timeout=20)
                has_greeks_res = True
            except Exception as grk_exc:
                err_l = str(grk_exc).lower()
                if "no such table" in err_l and "eod_options_greeks" in err_l:
                    reqs2_no_greeks = reqs2[:5] + [{"type": "close"}]
                    res2 = execute_pipeline(pipeline_url, auth_token, requests_list=reqs2_no_greeks, timeout=20)
                    has_greeks_res = False
                else:
                    raise
            _, log_rows = parse_result(res2[0])
            if log_rows:
                already_notified = True
                prev_notified_at = log_rows[0][0]
            _, fut_rows = parse_result(res2[1])
            _, opt_rows = parse_result(res2[2])
            _, inv_rows = parse_result(res2[3])
            _, mkt_rows = parse_result(res2[4])
            fut_cnt = int(fut_rows[0][0])
            opt_cnt = int(opt_rows[0][0])
            inv_cnt = int(inv_rows[0][0])
            mkt_cnt = int(mkt_rows[0][0])
            if has_greeks_res:
                _, grk_rows = parse_result(res2[5])
                if grk_rows:
                    greeks_total = int(grk_rows[0][0]) if grk_rows[0][0] is not None else 0
                    greeks_iv_cnt = int(grk_rows[0][1]) if len(grk_rows[0]) > 1 and grk_rows[0][1] is not None else 0
        except Exception as e:
            print(f"[TELEGRAM] Error querying row counts: {e}")
            return False
    else:
        target_db = db_file or "eod_tfex.db"
        if not os.path.exists(target_db):
            print(f"[TELEGRAM] Local database {target_db} not found.")
            return False
        try:
            with contextlib.closing(sqlite3.connect(target_db)) as conn:
                cur = conn.cursor()
                cur.execute("SELECT MAX(trade_date) FROM eod_futures_series;")
                row = cur.fetchone()
                latest_date = row[0] if row else None
                if not latest_date:
                    return False

                cur.execute("SELECT notified_at_bkk FROM eod_telegram_log WHERE trade_date = ?;", (latest_date,))
                log_row = cur.fetchone()
                if log_row:
                    already_notified = True
                    prev_notified_at = log_row[0]

                cur.execute("SELECT COUNT(*) FROM eod_futures_series WHERE trade_date = ?;", (latest_date,))
                fut_cnt = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM eod_options_series WHERE trade_date = ?;", (latest_date,))
                opt_cnt = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM eod_investor_types WHERE trade_date = ?;", (latest_date,))
                inv_cnt = cur.fetchone()[0]
                cur.execute("SELECT COUNT(*) FROM eod_market_stats WHERE trade_date = ?;", (latest_date,))
                mkt_cnt = cur.fetchone()[0]
                try:
                    cur.execute("SELECT COUNT(*), COUNT(iv) FROM eod_options_greeks WHERE trade_date = ?;", (latest_date,))
                    g_row = cur.fetchone()
                    if g_row:
                        greeks_total = int(g_row[0]) if g_row[0] is not None else 0
                        greeks_iv_cnt = int(g_row[1]) if g_row[1] is not None else 0
                except sqlite3.OperationalError:
                    greeks_total = 0
                    greeks_iv_cnt = 0

                cur.execute("SELECT trade_date, thor_rate, thor_1m_avg, thor_3m_avg, thor_6m_avg FROM eod_thor_rates ORDER BY trade_date DESC LIMIT 1;")
                t_row = cur.fetchone()
                if t_row:
                    thor_date = t_row[0]
                    thor_rate = clean_float(t_row[1]) if len(t_row) > 1 else None
                    thor_1m = clean_float(t_row[2]) if len(t_row) > 2 else None
                    thor_3m = clean_float(t_row[3]) if len(t_row) > 3 else None
                    thor_6m = clean_float(t_row[4]) if len(t_row) > 4 else None

                if resolved_size_mb is None:
                    cur.execute("PRAGMA page_count;")
                    pc = cur.fetchone()[0]
                    cur.execute("PRAGMA page_size;")
                    ps = cur.fetchone()[0]
                    db_size_mb = (pc * ps) / (1024 * 1024)
        except Exception as e:
            print(f"[TELEGRAM] Error querying local SQLite: {e}")
            return False

    # Check (c) Duplicate notification guard
    if already_notified and not force_notify:
        print(f"[TELEGRAM] Skipped: Trade date {latest_date} was already notified on {prev_notified_at}.")
        return False

    # 4. Format Telegram HTML Message
    message = format_eod_success_message(
        latest_date=latest_date,
        now_bkk_str=now_bkk_str,
        is_turso=is_turso,
        fut_cnt=fut_cnt,
        opt_cnt=opt_cnt,
        inv_cnt=inv_cnt,
        mkt_cnt=mkt_cnt,
        thor_date=thor_date,
        thor_rate=thor_rate,
        thor_1m=thor_1m,
        thor_3m=thor_3m,
        thor_6m=thor_6m,
        size_mb=db_size_mb,
        retention_stats=retention_stats,
        fetch_error_count=fetch_error_count,
        no_data_count=no_data_count,
        greeks_total=greeks_total,
        greeks_iv_cnt=greeks_iv_cnt,
    )

    # 5. Dispatch Message via Telegram Bot API
    if not send_alert(bot_token, chat_id, message):
        # send_alert never logs the URL (it embeds the bot token) and returns False
        # instead of raising, so the run can still record its notification state.
        print("[TELEGRAM] Warning: alert was not delivered; see the line above.")
        return False
    print(f"[TELEGRAM] Notification dispatched successfully for trade date {latest_date}.")

    # 6. Record Notification in eod_telegram_log
    snippet = f"EOD {latest_date} completed (F:{fut_cnt}, O:{opt_cnt}, I:{inv_cnt})"
    sql_log = """
    INSERT INTO eod_telegram_log (trade_date, notified_at_bkk, message_snippet)
    VALUES (?, ?, ?)
    ON CONFLICT(trade_date) DO UPDATE SET
        notified_at_bkk = excluded.notified_at_bkk,
        message_snippet = excluded.message_snippet
    WHERE notified_at_bkk IS NOT excluded.notified_at_bkk
       OR message_snippet IS NOT excluded.message_snippet;
    """

    if is_turso:
        log_stmt = [{
            "type": "execute",
            "stmt": {
                "sql": sql_log,
                "args": [
                    to_turso_arg(latest_date),
                    to_turso_arg(now_bkk_str),
                    to_turso_arg(snippet),
                ]
            }
        }, {"type": "close"}]
        try:
            execute_pipeline(
                pipeline_url,
                auth_token,
                requests_list=log_stmt,
                timeout=15,
                retry_on_read_timeout=False,
            )
            print(f"[TELEGRAM] Recorded trade_date {latest_date} in eod_telegram_log.")
        except Exception as e:
            print(f"[TELEGRAM] Warning: Failed to record notification log in Turso: {e}")
    else:
        try:
            with contextlib.closing(sqlite3.connect(target_db)) as conn:
                cur = conn.cursor()
                cur.execute(sql_log, (latest_date, now_bkk_str, snippet))
                conn.commit()
            print(f"[TELEGRAM] Recorded trade_date {latest_date} in eod_telegram_log.")
        except Exception as e:
            print(f"[TELEGRAM] Warning: Failed to record notification log in local SQLite: {e}")

    return True

# ==============================================================================
# MAIN ORCHESTRATOR
# ==============================================================================

def main():
    parser = argparse.ArgumentParser(description="TFEX & BOT Stateless EOD Data Collector")
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force execution regardless of weekend or official SET holidays"
    )
    parser.add_argument(
        "--notify",
        action="store_true",
        help="Force send Telegram completion alert regardless of time window or prior notification"
    )
    parser.add_argument(
        "--allow-stale",
        action="store_true",
        help="Continue when TFEX has not published the expected trade_date yet (skips the date invariant guard)"
    )
    parser.add_argument(
        "--local-db",
        type=str,
        default=None,
        help="Optional local SQLite database file path (e.g. eod_tfex.db)"
    )
    args = parser.parse_args()

    # Load environment variables
    load_dotenv()
    turso_url = (os.environ.get("TURSO_DATABASE_URL") or "").strip() or None
    turso_token = (os.environ.get("TURSO_AUTH_TOKEN") or "").strip() or None
    if bool(turso_url) != bool(turso_token):
        print("[ERROR] Both TURSO_DATABASE_URL and TURSO_AUTH_TOKEN must be set together (refusing local fallback).")
        sys.exit(1)

    now_bkk = datetime.datetime.now(BKK_TZ)
    print("=" * 70)
    print("TFEX & BOT STATELESS EOD DATA COLLECTOR")
    print(f"Execution Time : {now_bkk.strftime('%Y-%m-%d %H:%M:%S %Z')}")
    print("=" * 70)

    # 1. Holiday & Weekend Guard
    target_date, is_non_trading, reason = resolve_target_trade_date(now_bkk)
    if is_non_trading:
        print(f"[GUARD] {reason}.")
        if not (args.force or args.notify):
            print("[GUARD] Skipping execution. (Use --force or --notify to run anyway).")
            sys.exit(0)
        else:
            print("[GUARD] Override flag detected (--force / --notify). Proceeding with execution.")
    else:
        print(f"[GUARD] Check passed: {reason}. Expected trade_date={target_date.isoformat()}.")

    # 2. Determine Active Quarterly Series
    active_series = get_active_quarterly_series(target_date)
    print(f"[SERIES] Active Quarterly Series (H, M, U, Z): {active_series}")

    # 3. Data Collection Pipeline
    start_time = time.time()
    tfex_session = init_tfex_session()
    try:
        inv_types = fetch_investor_types(tfex_session)
        mkt_stats = fetch_market_stats(tfex_session)
        fut_series = fetch_futures_series(tfex_session, active_series)
        opt_series, fetch_error_count, no_data_count, discovered_options = fetch_options_series(
            tfex_session, active_series
        )
        thor_rates = fetch_thor_rates()
    finally:
        tfex_session.close()

    elapsed_collect = time.time() - start_time
    print(f"[COLLECT] Data extraction completed in {elapsed_collect:.2f} seconds.")

    # 3.6 Options Collection Guard (checked before Date Invariant so total options outage exits 4)
    # A passing date invariant is not proof that Section 4 worked: futures rows can
    # arrive while all 78 option contracts fail, and every downstream table
    # (eod_options_greeks, then arb-opp / quant-analytics) silently ends up empty.
    options_failure = options_collection_failure(
        opt_series, discovered_options, fetch_error_count, no_data_count
    )
    if not is_non_trading and options_failure:
        print(f"[GUARD] OPTIONS EMPTY: {options_failure}")
        if args.allow_stale:
            print("[GUARD] --allow-stale passed: continuing without option/greeks data.")
        else:
            print("[GUARD] Refusing to report success with no option data. Re-run with --allow-stale to override.")
            sys.exit(4)

    # 3.5 Date Invariant Guard
    # Rows carry the trade_date the exchange published, never the clock's date.
    # Without this check a run against a not-yet-updated TFEX page re-upserted
    # yesterday's rows and then announced "EOD complete" on Telegram for that
    # stale date. Exit 3 so the external cron trigger can see the failure.
    if not is_non_trading:
        fut_dates = sorted({r["trade_date"] for r in fut_series if r.get("trade_date")})
        opt_dates = sorted({r["trade_date"] for r in opt_series if r.get("trade_date")})
        collected_dates = sorted(set(fut_dates) | set(opt_dates))
        target_iso = target_date.isoformat()
        if target_iso not in fut_dates or target_iso not in opt_dates:
            print(
                f"[GUARD] STALE: expected trade_date {target_iso} in both futures and options, "
                f"but TFEX returned futures={fut_dates or 'none'}, options={opt_dates or 'none'}."
            )
            if args.allow_stale:
                print("[GUARD] --allow-stale passed: continuing anyway (no success notification guarantee).")
            else:
                print("[GUARD] Refusing to write/report stale data. Re-run with --allow-stale to override.")
                notify_stale_refusal(target_iso, collected_dates)
                sys.exit(3)

    # 4. Generate Idempotent Upsert Statements
    statements = build_upsert_statements(
        inv_types=inv_types,
        mkt_stats=mkt_stats,
        fut_series=fut_series,
        opt_series=opt_series,
        thor_rates=thor_rates
    )
    print(f"[DATABASE] Prepared {len(statements)} total statements (including schema DDL).")

    # 5. Persist to Turso Cloud SQLite or Local Fallback
    if turso_url and turso_token:
        pipeline_url = normalize_turso_url(turso_url)
        print("[DATABASE] Target: Turso Cloud SQLite (URL redacted)")
        execute_turso_pipeline(pipeline_url, turso_token, statements)
    else:
        db_file = args.local_db or "eod_tfex.db"
        print(f"[DATABASE] No Turso credentials found. Using local SQLite database: {db_file}")
        execute_sqlite_local(db_file, statements)

    # 5.1 EOD Black-76 Full Greeks Calculation Pipeline
    if args.allow_stale and not opt_series:
        print("[GREEKS] Skipping Greeks pipeline (--allow-stale with 0 options rows).")
    else:
        from greeks_engine import run_eod_greeks_pipeline
        if turso_url and turso_token:
            greeks_ok = run_eod_greeks_pipeline(
                pipeline_url=pipeline_url,
                auth_token=turso_token,
                opt_series=opt_series,
                fut_series=fut_series,
                thor_rates=thor_rates,
                skip_ddl=True,
            )
        else:
            greeks_ok = run_eod_greeks_pipeline(
                db_file=db_file,
                opt_series=opt_series,
                fut_series=fut_series,
                thor_rates=thor_rates,
                skip_ddl=True,
            )
        if not greeks_ok:
            raise RuntimeError("[GREEKS] EOD Greeks pipeline returned False.")

    # 5.2 Non-Blocking Auxiliary Daily Collectors (eod_fx_daily & set_investor_types_daily)
    try:
        if turso_url and turso_token:
            aux_res = run_auxiliary_daily_collection(
                target_date, pipeline_url=pipeline_url, auth_token=turso_token
            )
        else:
            aux_res = run_auxiliary_daily_collection(target_date, db_path=db_file)
        print(
            f"[AUX] Daily FX={aux_res['fx_rows']} row(s), "
            f"SET Investor Types={aux_res['set_inv_rows']} row(s)"
            + (f" ({aux_res['skipped']})" if aux_res.get("skipped") else "")
        )
    except Exception as aux_err:
        print(f"[AUX] Warning: non-blocking auxiliary collection skipped due to error: {aux_err}")

    # Summary Audit
    print("=" * 70)
    print("EOD DATA COLLECTION SUMMARY AUDIT")
    print("=" * 70)
    print(f"1. Investor Types   : {len(inv_types):>5} rows (trade_date: {inv_types[0]['trade_date'] if inv_types else 'N/A'})")
    print(f"2. Market Stats     : {len(mkt_stats):>5} rows")
    print(f"3. Futures Series   : {len(fut_series):>5} rows (series: {', '.join(active_series)})")
    print(f"4. Options Series   : {len(opt_series):>5} rows")
    print(f"5. BOT THOR Rates   : {len(thor_rates):>5} rows (trade_date: {thor_rates[0]['trade_date'] if thor_rates else 'N/A'})")
    print(f"Total Execution Time: {time.time() - start_time:.2f} seconds.")

    # 6. Automated Tiered Intraday Retention & Storage Guard (1x/day on 06:15 ICT window or --force/--notify)
    retention_stats = None
    if should_run_retention_guard(now_bkk, force=args.force, notify=args.notify):
        if turso_url and turso_token:
            pipeline_url = normalize_turso_url(turso_url)
            retention_stats = run_tiered_retention_guard(pipeline_url=pipeline_url, auth_token=turso_token)
        else:
            db_file = args.local_db or "eod_tfex.db"
            retention_stats = run_tiered_retention_guard(db_file=db_file)
    else:
        print(
            f"[RETENTION] Skipped: Current time {now_bkk.strftime('%H:%M')} ICT is outside "
            "the 05:30-07:30 ICT daily window (use --force or --notify to run)."
        )

    # 7. Automated Telegram EOD Completion Alert
    bot_token = (os.environ.get("TELEGRAM_BOT_TOKEN") or "").strip() or None
    chat_id = (os.environ.get("TELEGRAM_CHAT_ID") or "").strip() or None
    retention_size_mb = retention_stats.get("size_mb") if isinstance(retention_stats, dict) else None
    if bot_token and chat_id:
        if turso_url and turso_token:
            pipeline_url = normalize_turso_url(turso_url)
            send_eod_telegram_alert(
                bot_token=bot_token,
                chat_id=chat_id,
                pipeline_url=pipeline_url,
                auth_token=turso_token,
                force_notify=args.notify,
                fetch_error_count=fetch_error_count,
                no_data_count=no_data_count,
                retention_stats=retention_stats,
                size_mb=retention_size_mb,
            )
        else:
            db_file = args.local_db or "eod_tfex.db"
            send_eod_telegram_alert(
                bot_token=bot_token,
                chat_id=chat_id,
                db_file=db_file,
                force_notify=args.notify,
                fetch_error_count=fetch_error_count,
                no_data_count=no_data_count,
                retention_stats=retention_stats,
                size_mb=retention_size_mb,
            )
    else:
        print("[TELEGRAM] TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID not configured. Skipping alert.")

    print("=" * 70)
    print("SUCCESS: Stateless EOD Data Collection completed idempotently.")

if __name__ == "__main__":
    main()
