"""
Black-76 Full Greeks Engine (greeks_engine.py)
==============================================
Calculates Black-76 First-Order and Second-Order Greeks for TFEX SET50 Options:
- First-Order: Implied Volatility (IV), Delta, Gamma, Theta (per day), Vega (per 1% IV)
- Second-Order: Vanna (dDelta / dSigma), Charm (dDelta / dt per day)

Strict Fail-Loud / No Silent Defaults:
- If market price is missing, <= intrinsic, or IV cannot be computed:
  Greeks are recorded as NULL.
- Tracks and reports invalid / illiquid quotes explicitly.
- Persists into Turso Cloud SQLite / Local SQLite table `eod_options_greeks`.
"""

import os
import math
import contextlib
import argparse
import datetime
from typing import Dict, List, Tuple, Any, Optional

from tfex_common.calendar import get_series_expiry_date
from tfex_common.constants import BKK_TZ
from tfex_common.thor import select_dynamic_thor_rate, to_decimal_rate
from tfex_common.turso import (
    execute_pipeline,
    execute_sql,
    normalize_url as normalize_turso_url,
    parse_result,
    to_arg as to_turso_arg,
)

# SET_HOLIDAYS lives in tfex_common.calendar (shared with every TFEX repo) — see that
# why a single shared copy matters (this file used to carry an incomplete list,
# which gave S50Z27 a different expiry than the collector computed).

# ==============================================================================
# 1. MATHEMATICAL FORMULAS (PURE PYTHON STANDARD LIBRARY)
# ==============================================================================

def norm_cdf(x: float) -> float:
    """Standard normal cumulative distribution function N(x)."""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))

def norm_pdf(x: float) -> float:
    """Standard normal probability density function phi(x)."""
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)

def black76_price(F: float, K: float, T: float, r: float, sigma: float, option_type: str) -> float:
    """
    Black-76 European futures option pricing formula.
    F: Underlying futures price
    K: Strike price
    T: Time to expiration in years
    r: Annualized risk-free interest rate
    sigma: Annualized volatility
    option_type: 'C' (Call) or 'P' (Put)
    """
    if option_type not in ("C", "P"):
        raise ValueError(f"Invalid option_type: {option_type!r} (expected 'C' or 'P')")
    if not all(math.isfinite(v) for v in (F, K, T, r, sigma)):
        raise ValueError("Non-finite input passed to black76_price")
    if F <= 0.0 or K <= 0.0:
        raise ValueError("F and K must be positive")
    if sigma <= 0.0 or T <= 0.0:
        disc = math.exp(-r * max(0.0, T))
        return max(0.0, disc * ((F - K) if option_type == 'C' else (K - F)))

    d1 = (math.log(F / K) + 0.5 * sigma * sigma * T) / (sigma * math.sqrt(T))
    d2 = d1 - sigma * math.sqrt(T)
    disc = math.exp(-r * T)

    if option_type == 'C':
        return disc * (F * norm_cdf(d1) - K * norm_cdf(d2))
    else:
        return disc * (K * norm_cdf(-d2) - F * norm_cdf(-d1))

def calculate_implied_vol(price: float, F: float, K: float, T: float, r: float, option_type: str) -> Optional[float]:
    """
    Solves for Black-76 Implied Volatility via Brent's method / Bisection.
    Strict Validation: Returns None if price is <= intrinsic, <= 0, or unresolvable.
    """
    if option_type not in ("C", "P"):
        return None
    if price is None or not all(
        v is not None and not isinstance(v, bool) and math.isfinite(v)
        for v in (price, F, K, T, r)
    ):
        return None
    if price <= 0.0 or T <= 0.0 or F <= 0.0 or K <= 0.0:
        return None

    disc = math.exp(-r * T)
    intrinsic = max(0.0, disc * ((F - K) if option_type == 'C' else (K - F)))
    if price <= intrinsic + 1e-4:
        return None

    # Cap Implied Volatility search at 1.50 (150%) to prevent deep OTM/ITM numerical blowup
    MAX_IV = 1.50
    p_high = black76_price(F, K, T, r, MAX_IV, option_type)
    if price >= p_high:
        return None

    low = 0.0001
    high = MAX_IV
    for _ in range(80):
        mid = 0.5 * (low + high)
        p_mid = black76_price(F, K, T, r, mid, option_type)
        diff = p_mid - price
        if (abs(diff) < 1e-7 and (high - low) < 1e-6) or (high - low) < 1e-8:
            return mid if math.isfinite(mid) and mid <= MAX_IV else None
        if diff < 0.0:
            low = mid
        else:
            high = mid
    res = 0.5 * (low + high)
    return res if (math.isfinite(res) and res <= MAX_IV) else None

def calculate_black76_full_greeks(
    F: float,
    K: float,
    T: float,
    r: float,
    sigma: float,
    option_type: str
) -> Dict[str, float]:
    """
    Computes First & Second Order Black-76 Greeks:
    - Delta: dV / dF
    - Gamma: d^2V / dF^2
    - Theta (per day): dV / dt (/ 365)
    - Vega (per 1% IV): (dV / dSigma) * 0.01
    - Vanna: dDelta / dSigma
    - Charm (per day): dDelta / dt (/ 365)
    """
    if option_type not in ("C", "P"):
        raise ValueError(f"Invalid option_type: {option_type!r} (expected 'C' or 'P')")
    if not all(
        v is not None and not isinstance(v, bool) and math.isfinite(v)
        for v in (F, K, T, r, sigma)
    ):
        raise ValueError("Non-finite parameters for Greeks calculation")
    if sigma <= 0.0 or T <= 0.0 or F <= 0.0 or K <= 0.0:
        raise ValueError("Invalid parameters for Greeks calculation")

    sqrt_T = math.sqrt(T)
    d1 = (math.log(F / K) + 0.5 * sigma * sigma * T) / (sigma * sqrt_T)
    d2 = d1 - sigma * sqrt_T
    disc = math.exp(-r * T)
    pdf_d1 = norm_pdf(d1)

    # First-Order Greeks
    gamma = (disc * pdf_d1) / (F * sigma * sqrt_T)
    vega_1pct = (F * disc * pdf_d1 * sqrt_T) * 0.01

    if option_type == 'C':
        delta = disc * norm_cdf(d1)
        # theta = -dPrice/dT. dPrice/dT = +[F*disc*n(d1)*sigma/(2*sqrt(T))] - r*Price,
        # so the discount term carries a PLUS sign (matches pre_market_radar.py and FD).
        theta_raw = - (F * disc * pdf_d1 * sigma) / (2.0 * sqrt_T) + r * disc * (F * norm_cdf(d1) - K * norm_cdf(d2))
        theta_1d = theta_raw / 365.0
        charm_raw = r * disc * norm_cdf(d1) + disc * pdf_d1 * (d2 / (2.0 * T))
        charm_1d = charm_raw / 365.0
    else:
        delta = -disc * norm_cdf(-d1)
        theta_raw = - (F * disc * pdf_d1 * sigma) / (2.0 * sqrt_T) + r * disc * (K * norm_cdf(-d2) - F * norm_cdf(-d1))
        theta_1d = theta_raw / 365.0
        charm_raw = -r * disc * norm_cdf(-d1) + disc * pdf_d1 * (d2 / (2.0 * T))
        charm_1d = charm_raw / 365.0

    # Dampen / cap Charm when DTE <= 2 to prevent near-expiry 1/T asymptotic
    # explosion. The clamp is deliberate: rows with dte<=2 carry charm clipped to
    # +/-5 rather than the unbounded analytic value.
    if T <= (2.0 / 365.0) or math.isnan(charm_1d) or math.isinf(charm_1d):
        charm_1d = max(-5.0, min(5.0, charm_1d)) if not (math.isnan(charm_1d) or math.isinf(charm_1d)) else 0.0

    # Second-Order Greek: Vanna (Identical for Call and Put)
    vanna = -disc * pdf_d1 * (d2 / sigma)

    return {
        "delta": float(delta),
        "gamma": float(gamma),
        "theta": float(theta_1d),
        "vega": float(vega_1pct),
        "vanna": float(vanna),
        "charm": float(charm_1d)
    }

# ==============================================================================
# 2. CALENDAR & EXPIRY UTILITIES
# ==============================================================================
# SET_HOLIDAYS, get_penultimate_business_day() and get_series_expiry_date() come
# from tfex_common.calendar (one copy shared by all four TFEX repos).

# ==============================================================================
# 3. SCHEMA DDL FOR TURSO / SQLITE
# ==============================================================================

CREATE_GREEKS_TABLE_SQL = """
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
"""

# ==============================================================================
# 4. GREEKS PROCESSING ENGINE
# ==============================================================================

def compute_greeks_records_for_date(
    trade_date: str,
    options_rows: List[Dict[str, Any]],
    futures_dict: Dict[str, float],
    thor_rate: Any,
    now_bkk_str: str
) -> Tuple[List[Dict[str, Any]], int, int]:
    """
    Processes options records for a single trade_date.
    Returns: (greeks_records, valid_iv_count, invalid_iv_count)
    """
    trade_date_obj = datetime.datetime.strptime(trade_date, "%Y-%m-%d").date()
    greeks_records = []
    valid_count = 0
    invalid_count = 0

    for opt in options_rows:
        symbol = str(opt["symbol"])
        series = str(opt["series"])
        opt_type = str(opt["option_type"]).upper()
        strike_raw = opt.get("strike")
        strike = (
            float(strike_raw)
            if strike_raw is not None and not isinstance(strike_raw, bool) and math.isfinite(float(strike_raw))
            else None
        )
        oi = opt.get("oi")

        # Resolve underlying futures symbol, e.g. S50Z26
        underlying = series if series.startswith("S50") else f"S50{series}"
        f_price = futures_dict.get(underlying)

        # Compute actual expiry & DTE before any early return so missing-futures rows keep real DTE.
        expiry_date = get_series_expiry_date(series, trade_date_obj)
        raw_dte = (expiry_date - trade_date_obj).days
        dte = max(0, raw_dte)

        if (
            strike is None
            or opt_type not in ("C", "P")
            or raw_dte < 0
            or f_price is None
            or isinstance(f_price, bool)
            or not math.isfinite(f_price)
            or f_price <= 0
        ):
            # Missing/invalid inputs, expired contract, or missing futures -> fail loud with NULL Greeks.
            # Resolve thor_rate to a float or None so a dict is never coerced to
            # TEXT when inserted into the REAL column eod_options_greeks.thor_rate.
            thor_val: Optional[float] = None
            if isinstance(thor_rate, dict):
                try:
                    resolved_thor, _ = select_dynamic_thor_rate(thor_rate, dte)
                    thor_val = round(resolved_thor, 6)
                except ValueError:
                    thor_val = None
            elif isinstance(thor_rate, (int, float)) and not isinstance(thor_rate, bool):
                resolved_thor = to_decimal_rate(thor_rate, "scalar")
                if resolved_thor is not None:
                    thor_val = round(resolved_thor, 6)
            greeks_records.append({
                "trade_date": trade_date, "symbol": symbol, "series": series,
                "option_type": opt_type, "strike": strike, "underlying_futures": underlying,
                "dte": dte, "thor_rate": thor_val, "iv": None, "delta": None,
                "gamma": None, "theta": None, "vega": None, "vanna": None,
                "charm": None, "open_interest": oi, "updated_at_bkk": now_bkk_str
            })
            invalid_count += 1
            continue

        # Floor T at half a day so an expiry-day row (dte=0) does not divide by
        # zero. Consequence: greeks for dte=0 describe a 12-hour option, not an
        # expiring one — treat those rows as indicative only.
        T_years = max(dte, 0.5) / 365.0

        # Dynamic contract-specific THOR rate
        if isinstance(thor_rate, dict):
            contract_thor, _ = select_dynamic_thor_rate(thor_rate, dte)
        elif isinstance(thor_rate, (int, float)) and not isinstance(thor_rate, bool):
            contract_thor = to_decimal_rate(thor_rate, "scalar")
            if contract_thor is None:
                raise ValueError(f"Invalid THOR rate provided: {thor_rate}")
        else:
            raise ValueError(f"Invalid THOR rate provided: {thor_rate}")

        # Option pricing reference: settlement_price ONLY (Strict Fail-Loud / No Close fallback)
        opt_price = opt.get("settlement_price")

        iv = None
        if opt_price is not None and not isinstance(opt_price, bool) and math.isfinite(opt_price) and opt_price > 0:
            iv = calculate_implied_vol(opt_price, f_price, strike, T_years, contract_thor, opt_type)

        if iv is not None and iv > 0.0001:
            try:
                g = calculate_black76_full_greeks(f_price, strike, T_years, contract_thor, iv, opt_type)
                greeks_records.append({
                    "trade_date": trade_date,
                    "symbol": symbol,
                    "series": series,
                    "option_type": opt_type,
                    "strike": strike,
                    "underlying_futures": underlying,
                    "dte": dte,
                    "thor_rate": round(contract_thor, 6),
                    "iv": round(iv, 6),
                    "delta": round(g["delta"], 6),
                    "gamma": round(g["gamma"], 6),
                    "theta": round(g["theta"], 6),
                    "vega": round(g["vega"], 6),
                    "vanna": round(g["vanna"], 6),
                    "charm": round(g["charm"], 6),
                    "open_interest": oi,
                    "updated_at_bkk": now_bkk_str
                })
                valid_count += 1
            except Exception as exc:
                print(f"[GREEKS] {symbol}: greeks calculation failed ({type(exc).__name__}: {exc})")
                greeks_records.append({
                    "trade_date": trade_date, "symbol": symbol, "series": series,
                    "option_type": opt_type, "strike": strike, "underlying_futures": underlying,
                    "dte": dte, "thor_rate": round(contract_thor, 6), "iv": None, "delta": None,
                    "gamma": None, "theta": None, "vega": None, "vanna": None,
                    "charm": None, "open_interest": oi, "updated_at_bkk": now_bkk_str
                })
                invalid_count += 1
        else:
            # Strict Fail-Loud: record NULL for uncomputable/illiquid quotes
            greeks_records.append({
                "trade_date": trade_date,
                "symbol": symbol,
                "series": series,
                "option_type": opt_type,
                "strike": strike,
                "underlying_futures": underlying,
                "dte": dte,
                "thor_rate": round(contract_thor, 6),
                "iv": None,
                "delta": None,
                "gamma": None,
                "theta": None,
                "vega": None,
                "vanna": None,
                "charm": None,
                "open_interest": oi,
                "updated_at_bkk": now_bkk_str
            })
            invalid_count += 1

    return greeks_records, valid_count, invalid_count

# ==============================================================================
# 5. PIPELINE EXECUTION FOR TURSO & LOCAL SQLITE
# ==============================================================================


def run_eod_greeks_pipeline(
    pipeline_url: Optional[str] = None,
    auth_token: Optional[str] = None,
    db_file: Optional[str] = None,
    target_date: Optional[str] = None,
    opt_series: Optional[List[Dict[str, Any]]] = None,
    fut_series: Optional[List[Dict[str, Any]]] = None,
    thor_rates: Optional[List[Dict[str, Any]]] = None,
    skip_ddl: bool = False,
) -> bool:
    """
    Main entry point for calculating and persisting EOD Options Greeks.
    Runs against Turso HTTP Pipeline or local SQLite.
    When opt_series, fut_series, and thor_rates are provided, uses them directly
    in memory instead of querying Turso/SQLite.
    """
    import sqlite3
    now_bkk = datetime.datetime.now(BKK_TZ)
    now_bkk_str = now_bkk.strftime("%Y-%m-%d %H:%M:%S")

    is_turso = bool(pipeline_url and auth_token)
    use_in_memory = (
        opt_series is not None
        and fut_series is not None
        and thor_rates is not None
    )
    if is_turso:
        pipeline_url = normalize_turso_url(pipeline_url)
    print("=" * 70)
    print("EOD BLACK-76 FULL GREEKS CALCULATION ENGINE")
    print(f"Timestamp: {now_bkk_str} | Mode: {'Turso Cloud' if is_turso else 'Local SQLite'}")
    print("=" * 70)

    # 1. Ensure schema (unless caller already ran DDL) and fetch available trade dates
    dates_to_process: List[str] = []
    target_db = db_file or "eod_tfex.db"

    if is_turso:
        if not skip_ddl:
            execute_sql(pipeline_url, auth_token, CREATE_GREEKS_TABLE_SQL, timeout=15)

        if target_date:
            dates_to_process = [target_date]
        elif use_in_memory:
            dates_to_process = sorted(
                {str(r["trade_date"]) for r in opt_series if r.get("trade_date")},
                reverse=True,
            )[:5]
        else:
            sql_dt = "SELECT DISTINCT trade_date FROM eod_options_series ORDER BY trade_date DESC LIMIT 5;"
            _, dt_rows = execute_sql(pipeline_url, auth_token, sql_dt, timeout=15)
            dates_to_process = [row[0] for row in dt_rows if row and row[0]]
    else:
        if not use_in_memory and not os.path.exists(target_db):
            print(f"[GREEKS] Database file not found: {target_db}")
            return False
        if not skip_ddl or not use_in_memory:
            with contextlib.closing(sqlite3.connect(target_db)) as conn:
                cur = conn.cursor()
                if not skip_ddl:
                    cur.execute(CREATE_GREEKS_TABLE_SQL)
                    conn.commit()

                if target_date:
                    dates_to_process = [target_date]
                elif use_in_memory:
                    dates_to_process = sorted(
                        {str(r["trade_date"]) for r in opt_series if r.get("trade_date")},
                        reverse=True,
                    )[:5]
                else:
                    cur.execute("SELECT DISTINCT trade_date FROM eod_options_series ORDER BY trade_date DESC LIMIT 5;")
                    dates_to_process = [r[0] for r in cur.fetchall() if r[0]]
        else:
            if target_date:
                dates_to_process = [target_date]
            else:
                dates_to_process = sorted(
                    {str(r["trade_date"]) for r in opt_series if r.get("trade_date")},
                    reverse=True,
                )[:5]

    if not dates_to_process:
        print("[GREEKS] No trade dates found in eod_options_series.")
        return False

    # 2. Load data once (either from in-memory handoff or batched DB queries)
    options_by_date: Dict[str, List[Dict[str, Any]]] = {d: [] for d in dates_to_process}
    futures_by_date: Dict[str, Dict[str, float]] = {d: {} for d in dates_to_process}
    thor_by_date: Dict[str, Dict[str, Optional[float]]] = {}

    if use_in_memory:
        date_set = set(dates_to_process)
        for r in opt_series:
            d = r.get("trade_date")
            if d in date_set:
                if r.get("strike") is None:
                    continue
                options_by_date[d].append({
                    "symbol": r["symbol"],
                    "series": r["series"],
                    "option_type": r["option_type"],
                    "strike": float(r["strike"]),
                    "settlement_price": float(r["settlement_price"]) if r.get("settlement_price") is not None else None,
                    "close": float(r["close"]) if r.get("close") is not None else None,
                    "oi": int(r["oi"]) if r.get("oi") is not None else None,
                })
        for r in fut_series:
            d = r.get("trade_date")
            if d in date_set:
                f_ser = r.get("series")
                settle = float(r["settlement_price"]) if r.get("settlement_price") is not None else None
                close_p = float(r["close"]) if r.get("close") is not None else None
                ref_p = settle if settle and settle > 0 else close_p
                if f_ser and ref_p:
                    futures_by_date[d][f_ser] = ref_p
                    if not f_ser.startswith("S50"):
                        futures_by_date[d][f"S50{f_ser}"] = ref_p

        valid_thor_rows = sorted(
            [
                r for r in thor_rates
                if r.get("trade_date") and r.get("thor_rate") is not None and float(r["thor_rate"]) > 0
            ],
            key=lambda r: str(r["trade_date"]),
            reverse=True,
        )
        for t_date in dates_to_process:
            matched_thor = next((r for r in valid_thor_rows if str(r["trade_date"]) <= t_date), None)
            if matched_thor:
                thor_by_date[t_date] = {
                    "overnight": float(matched_thor["thor_rate"]) if matched_thor.get("thor_rate") is not None else None,
                    "1m": float(matched_thor["thor_1m_avg"]) if matched_thor.get("thor_1m_avg") is not None else None,
                    "3m": float(matched_thor["thor_3m_avg"]) if matched_thor.get("thor_3m_avg") is not None else None,
                    "6m": float(matched_thor["thor_6m_avg"]) if matched_thor.get("thor_6m_avg") is not None else None,
                }
            else:
                thor_by_date[t_date] = {"overnight": None, "1m": None, "3m": None, "6m": None}
    elif is_turso:
        if len(dates_to_process) == 1:
            t_only = dates_to_process[0]
            sql_opt = "SELECT symbol, series, option_type, strike, settlement_price, close, oi FROM eod_options_series WHERE trade_date = ?;"
            sql_fut = "SELECT series, settlement_price, close FROM eod_futures_series WHERE trade_date = ?;"
            sql_thor = "SELECT thor_rate, thor_1m_avg, thor_3m_avg, thor_6m_avg FROM eod_thor_rates WHERE trade_date <= ? AND thor_rate IS NOT NULL AND thor_rate > 0 ORDER BY trade_date DESC LIMIT 1;"
            reqs = [
                {"type": "execute", "stmt": {"sql": sql_opt, "args": [to_turso_arg(t_only)]}},
                {"type": "execute", "stmt": {"sql": sql_fut, "args": [to_turso_arg(t_only)]}},
                {"type": "execute", "stmt": {"sql": sql_thor, "args": [to_turso_arg(t_only)]}},
                {"type": "close"}
            ]
            res = execute_pipeline(pipeline_url, auth_token, requests_list=reqs, timeout=20)
            _, opt_raw = parse_result(res[0])
            for row in opt_raw:
                if row[3] is None:
                    continue
                options_by_date[t_only].append({
                    "symbol": row[0],
                    "series": row[1],
                    "option_type": row[2],
                    "strike": float(row[3]),
                    "settlement_price": float(row[4]) if row[4] is not None else None,
                    "close": float(row[5]) if row[5] is not None else None,
                    "oi": int(row[6]) if row[6] is not None else None,
                })
            _, fut_raw = parse_result(res[1])
            for row in fut_raw:
                f_ser = row[0]
                settle = float(row[1]) if row[1] is not None else None
                close_p = float(row[2]) if row[2] is not None else None
                ref_p = settle if settle and settle > 0 else close_p
                if f_ser and ref_p:
                    futures_by_date[t_only][f_ser] = ref_p
                    if not f_ser.startswith("S50"):
                        futures_by_date[t_only][f"S50{f_ser}"] = ref_p
            thor_dict = {"overnight": None, "1m": None, "3m": None, "6m": None}
            _, thor_raw = parse_result(res[2])
            if thor_raw and thor_raw[0]:
                r_thor = thor_raw[0]
                thor_dict["overnight"] = float(r_thor[0]) if len(r_thor) > 0 and r_thor[0] is not None else None
                thor_dict["1m"] = float(r_thor[1]) if len(r_thor) > 1 and r_thor[1] is not None else None
                thor_dict["3m"] = float(r_thor[2]) if len(r_thor) > 2 and r_thor[2] is not None else None
                thor_dict["6m"] = float(r_thor[3]) if len(r_thor) > 3 and r_thor[3] is not None else None
            thor_by_date[t_only] = thor_dict
        else:
            placeholders = ", ".join("?" for _ in dates_to_process)
            date_args = [to_turso_arg(d) for d in dates_to_process]
            min_date = min(dates_to_process)
            max_date = max(dates_to_process)
            sql_opt = f"SELECT trade_date, symbol, series, option_type, strike, settlement_price, close, oi FROM eod_options_series WHERE trade_date IN ({placeholders});"
            sql_fut = f"SELECT trade_date, series, settlement_price, close FROM eod_futures_series WHERE trade_date IN ({placeholders});"
            sql_thor = (
                "SELECT trade_date, thor_rate, thor_1m_avg, thor_3m_avg, thor_6m_avg "
                "FROM eod_thor_rates "
                "WHERE trade_date >= COALESCE((SELECT MAX(trade_date) FROM eod_thor_rates WHERE trade_date <= ? AND thor_rate IS NOT NULL AND thor_rate > 0), '') "
                "AND trade_date <= ? AND thor_rate IS NOT NULL AND thor_rate > 0 "
                "ORDER BY trade_date DESC;"
            )
            reqs = [
                {"type": "execute", "stmt": {"sql": sql_opt, "args": date_args}},
                {"type": "execute", "stmt": {"sql": sql_fut, "args": date_args}},
                {"type": "execute", "stmt": {"sql": sql_thor, "args": [to_turso_arg(min_date), to_turso_arg(max_date)]}},
                {"type": "close"}
            ]
            res = execute_pipeline(pipeline_url, auth_token, requests_list=reqs, timeout=20)
            _, opt_raw = parse_result(res[0])
            for row in opt_raw:
                d = row[0]
                if d in options_by_date and row[4] is not None:
                    options_by_date[d].append({
                        "symbol": row[1],
                        "series": row[2],
                        "option_type": row[3],
                        "strike": float(row[4]),
                        "settlement_price": float(row[5]) if row[5] is not None else None,
                        "close": float(row[6]) if row[6] is not None else None,
                        "oi": int(row[7]) if row[7] is not None else None,
                    })
            _, fut_raw = parse_result(res[1])
            for row in fut_raw:
                d = row[0]
                if d in futures_by_date:
                    f_ser = row[1]
                    settle = float(row[2]) if row[2] is not None else None
                    close_p = float(row[3]) if row[3] is not None else None
                    ref_p = settle if settle and settle > 0 else close_p
                    if f_ser and ref_p:
                        futures_by_date[d][f_ser] = ref_p
                        if not f_ser.startswith("S50"):
                            futures_by_date[d][f"S50{f_ser}"] = ref_p
            _, thor_raw = parse_result(res[2])
            for t_date in dates_to_process:
                matched = next((r for r in thor_raw if r and r[0] and str(r[0]) <= t_date), None)
                if matched:
                    thor_by_date[t_date] = {
                        "overnight": float(matched[1]) if len(matched) > 1 and matched[1] is not None else None,
                        "1m": float(matched[2]) if len(matched) > 2 and matched[2] is not None else None,
                        "3m": float(matched[3]) if len(matched) > 3 and matched[3] is not None else None,
                        "6m": float(matched[4]) if len(matched) > 4 and matched[4] is not None else None,
                    }
                else:
                    thor_by_date[t_date] = {"overnight": None, "1m": None, "3m": None, "6m": None}
    else:
        with contextlib.closing(sqlite3.connect(target_db)) as conn:
            cur = conn.cursor()
            placeholders = ", ".join("?" for _ in dates_to_process)
            cur.execute(
                f"SELECT trade_date, symbol, series, option_type, strike, settlement_price, close, oi FROM eod_options_series WHERE trade_date IN ({placeholders});",
                tuple(dates_to_process),
            )
            for row in cur.fetchall():
                d = row[0]
                if d in options_by_date:
                    options_by_date[d].append({
                        "symbol": row[1], "series": row[2], "option_type": row[3],
                        "strike": float(row[4]), "settlement_price": row[5], "close": row[6], "oi": row[7]
                    })
            cur.execute(
                f"SELECT trade_date, series, settlement_price, close FROM eod_futures_series WHERE trade_date IN ({placeholders});",
                tuple(dates_to_process),
            )
            for row in cur.fetchall():
                d = row[0]
                if d in futures_by_date:
                    f_ser = row[1]
                    ref_p = row[2] if row[2] and row[2] > 0 else row[3]
                    if f_ser and ref_p:
                        futures_by_date[d][f_ser] = ref_p
                        if not f_ser.startswith("S50"):
                            futures_by_date[d][f"S50{f_ser}"] = ref_p
            min_date = min(dates_to_process)
            max_date = max(dates_to_process)
            cur.execute(
                "SELECT trade_date, thor_rate, thor_1m_avg, thor_3m_avg, thor_6m_avg "
                "FROM eod_thor_rates "
                "WHERE trade_date >= COALESCE((SELECT MAX(trade_date) FROM eod_thor_rates WHERE trade_date <= ? AND thor_rate IS NOT NULL AND thor_rate > 0), '') "
                "AND trade_date <= ? AND thor_rate IS NOT NULL AND thor_rate > 0 "
                "ORDER BY trade_date DESC;",
                (min_date, max_date),
            )
            thor_rows = cur.fetchall()
            for t_date in dates_to_process:
                matched = next((r for r in thor_rows if r and r[0] and str(r[0]) <= t_date), None)
                if matched:
                    thor_by_date[t_date] = {
                        "overnight": float(matched[1]) if len(matched) > 1 and matched[1] is not None else None,
                        "1m": float(matched[2]) if len(matched) > 2 and matched[2] is not None else None,
                        "3m": float(matched[3]) if len(matched) > 3 and matched[3] is not None else None,
                        "6m": float(matched[4]) if len(matched) > 4 and matched[4] is not None else None,
                    }
                else:
                    thor_by_date[t_date] = {"overnight": None, "1m": None, "3m": None, "6m": None}

    total_valid = 0
    total_invalid = 0

    for t_date in dates_to_process:
        print(f"\n[GREEKS] Processing Trade Date: {t_date}...")

        options_rows = options_by_date.get(t_date, [])
        futures_dict = futures_by_date.get(t_date, {})
        thor_dict = thor_by_date.get(t_date, {"overnight": None, "1m": None, "3m": None, "6m": None})

        if not any(v is not None and v > 0 for v in thor_dict.values()):
            raise ValueError(f"No valid THOR rate found in eod_thor_rates for {t_date}")

        if not options_rows:
            print(f"[GREEKS] No options rows found for {t_date}.")
            continue

        print(f"[GREEKS] Computing Greeks for {len(options_rows)} options | Futures Ref: {futures_dict} | Dynamic THOR Rates: {thor_dict}")
        greeks_recs, v_cnt, inv_cnt = compute_greeks_records_for_date(
            trade_date=t_date,
            options_rows=options_rows,
            futures_dict=futures_dict,
            thor_rate=thor_dict,
            now_bkk_str=now_bkk_str
        )
        total_valid += v_cnt
        total_invalid += inv_cnt

        print(f"[GREEKS] {t_date} Results: {v_cnt} Valid IV & Greeks, {inv_cnt} Invalid/Illiquid (Recorded as NULL).")

        # 3. Persist to Turso or SQLite
        sql_upsert = """
        INSERT INTO eod_options_greeks (
            trade_date, symbol, series, option_type, strike, underlying_futures,
            dte, thor_rate, iv, delta, gamma, theta, vega, vanna, charm,
            open_interest, updated_at_bkk
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(trade_date, symbol) DO UPDATE SET
            series = excluded.series,
            option_type = excluded.option_type,
            strike = excluded.strike,
            underlying_futures = excluded.underlying_futures,
            dte = excluded.dte,
            thor_rate = excluded.thor_rate,
            iv = excluded.iv,
            delta = excluded.delta,
            gamma = excluded.gamma,
            theta = excluded.theta,
            vega = excluded.vega,
            vanna = excluded.vanna,
            charm = excluded.charm,
            open_interest = excluded.open_interest,
            updated_at_bkk = excluded.updated_at_bkk
        WHERE series IS NOT excluded.series
           OR option_type IS NOT excluded.option_type
           OR strike IS NOT excluded.strike
           OR underlying_futures IS NOT excluded.underlying_futures
           OR dte IS NOT excluded.dte
           OR thor_rate IS NOT excluded.thor_rate
           OR iv IS NOT excluded.iv
           OR delta IS NOT excluded.delta
           OR gamma IS NOT excluded.gamma
           OR theta IS NOT excluded.theta
           OR vega IS NOT excluded.vega
           OR vanna IS NOT excluded.vanna
           OR charm IS NOT excluded.charm
           OR open_interest IS NOT excluded.open_interest;
        """

        if is_turso:
            # Batch pipeline into chunks of 100
            chunk_size = 100
            for i in range(0, len(greeks_recs), chunk_size):
                chunk = greeks_recs[i:i + chunk_size]
                chunk_reqs = []
                for r in chunk:
                    args = [
                        to_turso_arg(r["trade_date"]), to_turso_arg(r["symbol"]),
                        to_turso_arg(r["series"]), to_turso_arg(r["option_type"]),
                        to_turso_arg(r["strike"]), to_turso_arg(r["underlying_futures"]),
                        to_turso_arg(r["dte"]), to_turso_arg(r["thor_rate"]),
                        to_turso_arg(r["iv"]), to_turso_arg(r["delta"]),
                        to_turso_arg(r["gamma"]), to_turso_arg(r["theta"]),
                        to_turso_arg(r["vega"]), to_turso_arg(r["vanna"]),
                        to_turso_arg(r["charm"]), to_turso_arg(r["open_interest"]),
                        to_turso_arg(r["updated_at_bkk"])
                    ]
                    chunk_reqs.append({"type": "execute", "stmt": {"sql": sql_upsert, "args": args}})
                chunk_reqs.append({"type": "close"})
                execute_pipeline(
                    pipeline_url,
                    auth_token,
                    requests_list=chunk_reqs,
                    timeout=25,
                    retry_on_read_timeout=False,
                )
            print(f"[GREEKS] Successfully persisted {len(greeks_recs)} records to Turso `eod_options_greeks`.")
        else:
            with contextlib.closing(sqlite3.connect(target_db)) as conn:
                cur = conn.cursor()
                for r in greeks_recs:
                    cur.execute(sql_upsert, (
                        r["trade_date"], r["symbol"], r["series"], r["option_type"],
                        r["strike"], r["underlying_futures"], r["dte"], r["thor_rate"],
                        r["iv"], r["delta"], r["gamma"], r["theta"], r["vega"],
                        r["vanna"], r["charm"], r["open_interest"], r["updated_at_bkk"]
                    ))
                conn.commit()
            print(f"[GREEKS] Successfully committed {len(greeks_recs)} records to local SQLite `eod_options_greeks`.")

    print("=" * 70)
    print(f"GREEKS SUMMARY AUDIT: {total_valid} Valid Greeks Calculated, {total_invalid} Illiquid/Invalid.")
    print("=" * 70)
    return True

# ==============================================================================
# STANDALONE ENTRY POINT
# ==============================================================================

if __name__ == "__main__":
    import sys
    from eod_collector import load_dotenv

    parser = argparse.ArgumentParser(description="TFEX EOD Options Black-76 Full Greeks Engine")
    parser.add_argument("--date", type=str, default=None, help="Target trade date (YYYY-MM-DD)")
    parser.add_argument("--local-db", type=str, default=None, help="Path to local SQLite db")
    args = parser.parse_args()

    load_dotenv()
    turso_url = (os.environ.get("TURSO_DATABASE_URL") or "").strip() or None
    turso_token = (os.environ.get("TURSO_AUTH_TOKEN") or "").strip() or None
    if bool(turso_url) != bool(turso_token):
        print("[GREEKS] ERROR: Both TURSO_DATABASE_URL and TURSO_AUTH_TOKEN must be set together.")
        sys.exit(1)
    pipe_url = normalize_turso_url(turso_url) if turso_url else None

    ok = run_eod_greeks_pipeline(
        pipeline_url=pipe_url,
        auth_token=turso_token,
        db_file=args.local_db,
        target_date=args.date
    )
    sys.exit(0 if ok else 1)
