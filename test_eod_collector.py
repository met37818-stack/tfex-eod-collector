"""
Unit tests for strict fail-loud data honesty and tiered retention in tfex-eod-collector
"""
import contextlib
import datetime
import io
import os
import sqlite3
import tempfile
import threading
import unittest
from unittest import mock

import requests

from greeks_engine import (
    select_dynamic_thor_rate,
    compute_greeks_records_for_date,
    calculate_implied_vol,
    calculate_black76_full_greeks,
    black76_price,
)
from tfex_common.calendar import (
    SET_HOLIDAYS,
    get_penultimate_business_day,
    get_series_expiry_date,
    is_trading_day,
)
from eod_collector import (
    get_active_quarterly_series,
    resolve_target_trade_date,
    run_tiered_retention_guard,
)


class TestEODGreeksEngine(unittest.TestCase):

    def test_thor_rate_fail_loud_empty(self):
        empty_thor = {"overnight": None, "1m": None, "3m": None, "6m": None}
        with self.assertRaises(ValueError):
            select_dynamic_thor_rate(empty_thor, dte=30)

    def test_thor_percent_is_always_converted(self):
        # BOT publishes THOR in percent. The old magnitude heuristic (>0.5 means
        # percent, otherwise decimal) read a real 0.45% rate as r=0.45 (45% p.a.).
        self.assertAlmostEqual(select_dynamic_thor_rate({"overnight": 1.25}, 10)[0], 0.0125)
        self.assertAlmostEqual(select_dynamic_thor_rate({"overnight": 0.45}, 10)[0], 0.0045)
        self.assertAlmostEqual(select_dynamic_thor_rate({"overnight": 0.50}, 10)[0], 0.0050)
        self.assertAlmostEqual(select_dynamic_thor_rate({"overnight": 0.05}, 10)[0], 0.0005)
        with self.assertRaises(ValueError):
            select_dynamic_thor_rate({"overnight": 45.0}, 10)

    def test_iv_recovers_true_sigma_with_low_rate(self):
        # Regression for the x100 rate bug: a 60-day OTM option priced at a true
        # 25% vol and a 0.45% rate must solve back to 25%, not ~26.3%.
        F, K, T, sigma = 920.0, 950.0, 60 / 365.0, 0.25
        price = black76_price(F, K, T, 0.0045, sigma, "C")
        iv = calculate_implied_vol(price, F, K, T, 0.0045, "C")
        self.assertAlmostEqual(iv, sigma, delta=1e-3)

    def test_greeks_strict_settlement_price_only(self):
        # When settlement_price is None or 0, even if close has a price,
        # it should NOT fallback to close. iv must be None and Greeks must be None.
        options_rows = [
            {
                "symbol": "S50Z26C900",
                "series": "Z26",
                "option_type": "C",
                "strike": 900.0,
                "settlement_price": None,  # Missing settlement price
                "close": 25.0,            # Close exists but MUST NOT be used as fallback!
                "oi": 100
            }
        ]
        futures_dict = {"Z26": 920.0, "S50Z26": 920.0}
        # THOR values are percent (BOT publishes 1.25 == 1.25% p.a.). This fixture
        # used decimal values before the unit bug was fixed.
        thor_dict = {"overnight": 2.0, "1m": 2.1, "3m": 2.2, "6m": 2.3}

        recs, val_cnt, inv_cnt = compute_greeks_records_for_date(
            trade_date="2026-11-19",
            options_rows=options_rows,
            futures_dict=futures_dict,
            thor_rate=thor_dict,
            now_bkk_str="2026-11-19 18:00:00 ICT"
        )

        self.assertEqual(len(recs), 1)
        # iv and delta must be None because settlement_price was None
        self.assertIsNone(recs[0]["iv"])
        self.assertIsNone(recs[0]["delta"])
        self.assertEqual(inv_cnt, 1)
        self.assertEqual(val_cnt, 0)

    def test_greeks_strict_thor_rate_raises(self):
        options_rows = [
            {
                "symbol": "S50Z26C900",
                "series": "Z26",
                "option_type": "C",
                "strike": 900.0,
                "settlement_price": 25.0,
                "close": 25.0,
                "oi": 100
            }
        ]
        futures_dict = {"Z26": 920.0, "S50Z26": 920.0}
        # Invalid thor rate (None or <= 0)
        with self.assertRaises(ValueError):
            compute_greeks_records_for_date(
                trade_date="2026-11-19",
                options_rows=options_rows,
                futures_dict=futures_dict,
                thor_rate=None,
                now_bkk_str="2026-11-19 18:00:00 ICT"
            )

    def test_iv_capped_at_150_pct(self):
        # Deep OTM or unrealistic price should not return IV > 1.50
        F = 920.0
        K = 1100.0  # Far OTM Call
        T = 30.0 / 365.0
        r = 0.02
        # A high price for far OTM call requires absurd IV > 150%
        unrealistic_price = 100.0
        iv = calculate_implied_vol(unrealistic_price, F, K, T, r, "C")
        self.assertIsNone(iv, "IV exceeding 1.50 (150%) must return None")

    def test_charm_dampened_at_low_dte(self):
        # When DTE <= 2, charm should be capped within [-5.0, 5.0]
        F = 920.0
        K = 920.0
        T = 1.0 / 365.0  # DTE = 1
        r = 0.02
        sigma = 0.15
        greeks = calculate_black76_full_greeks(F, K, T, r, sigma, "C")
        self.assertLessEqual(abs(greeks["charm"]), 5.0)

    def test_active_quarterly_series_penultimate_business_day(self):
        # In Dec 2026, penultimate business day is 2026-12-29
        # Check active quarterly discovery
        p_day = get_penultimate_business_day(2026, 12)
        self.assertEqual(p_day.strftime("%Y-%m-%d"), "2026-12-29")
        active = get_active_quarterly_series(datetime.datetime(2026, 11, 20, 10, 0, 0))
        self.assertEqual(active[0], "S50Z26")

    def test_expiry_matches_set_calendar(self):
        # Single shared calendar. The greeks engine used to carry its own 19-entry
        # copy with no 2027 holidays at all, so it dated S50Z27 to 2027-12-30 and
        # gave every one of its options a DTE one day too long.
        self.assertEqual(get_penultimate_business_day(2026, 12), datetime.date(2026, 12, 29))
        self.assertEqual(get_penultimate_business_day(2027, 12), datetime.date(2027, 12, 29))
        self.assertEqual(get_series_expiry_date("S50Z26", datetime.date(2026, 11, 20)), datetime.date(2026, 12, 29))
        self.assertEqual(get_series_expiry_date("S50Z27", datetime.date(2026, 11, 20)), datetime.date(2027, 12, 29))
        self.assertEqual(get_series_expiry_date("H27", datetime.date(2026, 11, 20)), datetime.date(2027, 3, 30))

    def test_holiday_list_is_complete(self):
        # Official weekday closures: 21 in 2026 (incl. special holiday 2026-12-16), 18 in 2027.
        self.assertEqual(len([d for d in SET_HOLIDAYS if d.startswith("2026-")]), 21)
        self.assertEqual(len([d for d in SET_HOLIDAYS if d.startswith("2027-")]), 18)
        self.assertIn("2026-12-16", SET_HOLIDAYS)
        self.assertFalse(is_trading_day(datetime.date(2026, 12, 16)))

    def test_imf_wbg_closure_is_not_a_trading_day(self):
        # 2026-10-16 was a full closure: TFEX published no daily statistics that
        # day while 10-14/15/19/20 were normal sessions. It was missing from this
        # calendar, so the collector treated a closed day as a session.
        self.assertIn("2026-10-16", SET_HOLIDAYS)
        self.assertFalse(is_trading_day(datetime.date(2026, 10, 16)))
        self.assertTrue(is_trading_day(datetime.date(2026, 10, 15)))
        self.assertTrue(is_trading_day(datetime.date(2026, 10, 19)))


class TestWorkerSessions(unittest.TestCase):
    """requests.Session must not be shared across the 8 scrape worker threads."""

    def test_worker_session_is_per_thread(self):
        from eod_collector import _worker_session

        main_session = _worker_session()
        self.assertIs(main_session, _worker_session(), "same thread must reuse its session")

        seen = {}

        def grab():
            seen["worker"] = _worker_session()

        thread = threading.Thread(target=grab)
        thread.start()
        thread.join()

        self.assertIsNot(main_session, seen["worker"], "worker thread must get its own session")

    def test_worker_session_inherits_warm_cookies(self):
        # TFEX (Imperva/Incapsula) answers 403 to a series request without the
        # session cookies handed out on the landing page, so a bare per-thread
        # session silently loses every option contract.
        import eod_collector as ec

        warm = requests.cookies.RequestsCookieJar()
        warm.set("incap_ses_357_3037351", "abc123", domain=".tfex.co.th", path="/")

        seen = {}

        def grab():
            seen["session"] = ec._worker_session(warm)

        thread = threading.Thread(target=grab)
        thread.start()
        thread.join()

        self.assertIn("incap_ses_357_3037351", seen["session"].cookies)
        self.assertEqual(seen["session"].cookies.get("incap_ses_357_3037351"), "abc123")


class TestTargetTradeDate(unittest.TestCase):
    """The trade_date a run must collect, before any network call."""

    def test_evening_run_targets_same_day(self):
        target, non_trading, _ = resolve_target_trade_date(datetime.datetime(2026, 11, 20, 21, 0))
        self.assertEqual(target, datetime.date(2026, 11, 20))
        self.assertFalse(non_trading)

    def test_early_morning_run_targets_previous_session(self):
        for hour, minute in ((1, 0), (6, 15)):
            target, non_trading, reason = resolve_target_trade_date(
                datetime.datetime(2026, 11, 23, hour, minute)
            )
            self.assertEqual(target, datetime.date(2026, 11, 20), reason)  # Friday
            self.assertFalse(non_trading)

    def test_weekend_target_is_non_trading(self):
        target, non_trading, reason = resolve_target_trade_date(datetime.datetime(2026, 11, 21, 9, 0))
        self.assertEqual(target, datetime.date(2026, 11, 21))
        self.assertTrue(non_trading)
        self.assertIn("weekend", reason)

    def test_holiday_target_is_non_trading(self):
        target, non_trading, reason = resolve_target_trade_date(datetime.datetime(2026, 12, 31, 10, 0))
        self.assertEqual(target, datetime.date(2026, 12, 31))
        self.assertTrue(non_trading)
        self.assertIn("holiday", reason)


class TestRetryHelper(unittest.TestCase):
    class _FakeResp:
        def __init__(self, status_code, headers=None, payload=None):
            self.status_code = status_code
            self.headers = headers or {}
            self.text = ""
            self._payload = payload if payload is not None else {}

        def json(self):
            return self._payload

        def raise_for_status(self):
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

    def test_retries_429_then_succeeds(self):
        import eod_collector as ec

        responses = [self._FakeResp(429, {"Retry-After": "0"}), self._FakeResp(200, payload={"ok": True})]

        class FakeSession:
            def get(self, url, **kwargs):
                return responses.pop(0)

        with mock.patch.object(ec.time, "sleep", lambda *_: None):
            resp = ec.get_with_retry(FakeSession(), "https://example.invalid/x", attempts=3)
        self.assertEqual(resp.status_code, 200)

    def test_raises_after_attempts_exhausted(self):
        import eod_collector as ec

        class FakeSession:
            def get(self, url, **kwargs):
                raise requests.RequestException("boom")

        with mock.patch.object(ec.time, "sleep", lambda *_: None):
            with self.assertRaises(RuntimeError):
                ec.get_with_retry(FakeSession(), "https://example.invalid/x", attempts=2)


class TestOptionScrapeAccounting(unittest.TestCase):
    """A throttled fetch and a contract with no rows are different failures."""

    def test_errors_and_empty_contracts_are_counted_separately(self):
        import eod_collector as ec

        def payload_resp(payload):
            class R:
                status_code = 200
                headers = {}
                text = ""

                def json(self_inner):
                    return payload

            return R()

        class Worker:
            def get(self, url, **kwargs):
                if "S50Z26C900" in url:
                    raise requests.RequestException("throttled")
                if "S50Z26C920" in url:
                    return payload_resp({"data": []})
                return payload_resp({"data": [{
                    "date": "2026-11-20T00:00:00",
                    "settlementPrice": 12.5,
                    "totalVolume": 3,
                    "oi": 4,
                }]})

        class MainSession:
            cookies = requests.cookies.RequestsCookieJar()

            def get(self, url, **kwargs):
                class R:
                    status_code = 200
                    headers = {}
                    text = "<div>S50Z26C900 S50Z26C920 S50Z26C940</div>"

                    def raise_for_status(self_inner):
                        return None

                return R()

        with mock.patch.object(ec, "_worker_session", return_value=Worker()), \
                mock.patch.object(ec, "get_with_retry", side_effect=lambda s, u, **k: s.get(u, **k)):
            records, errors, no_data, discovered = ec.fetch_options_series(MainSession(), ["S50Z26"])

        self.assertEqual(errors, 1, "network error must be counted as a fetch error")
        self.assertEqual(no_data, 1, "HTTP 200 with no rows must be counted as no-data")
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["symbol"], "S50Z26C940")
        self.assertEqual(discovered, 3, "discovery count must be reported so an empty result can be flagged")


class TestTelegramTokenHygiene(unittest.TestCase):
    """The bot token is embedded in the request URL; it must never reach a log."""

    def test_token_never_reaches_stdout_on_transport_error(self):
        import eod_collector as ec

        token = "123456789:AAFakeTestTokenValueMustNotLeak"
        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        try:
            conn = sqlite3.connect(tmp.name)
            cur = conn.cursor()
            cur.execute("CREATE TABLE eod_futures_series (trade_date TEXT, series TEXT)")
            cur.execute("CREATE TABLE eod_options_series (trade_date TEXT, symbol TEXT)")
            cur.execute("CREATE TABLE eod_investor_types (trade_date TEXT, category TEXT)")
            cur.execute("CREATE TABLE eod_market_stats (trade_date TEXT, market_id TEXT)")
            cur.execute("CREATE TABLE eod_thor_rates (trade_date TEXT, thor_rate REAL, thor_1m_avg REAL, thor_3m_avg REAL, thor_6m_avg REAL)")
            cur.execute("CREATE TABLE eod_telegram_log (trade_date TEXT PRIMARY KEY, notified_at_bkk TEXT, message_snippet TEXT)")
            cur.execute("INSERT INTO eod_futures_series VALUES ('2026-11-20', 'S50Z26')")
            cur.execute("INSERT INTO eod_thor_rates VALUES ('2026-11-20', 1.25, 1.20, 1.30, 1.40)")
            conn.commit()
            conn.close()

            transport_error = requests.ConnectionError(
                f"HTTPSConnectionPool(host='api.telegram.org'): Max retries exceeded with url: /bot{token}/sendMessage"
            )
            buffer = io.StringIO()
            with mock.patch.object(ec.requests, "post", side_effect=transport_error),                     contextlib.redirect_stdout(buffer):
                sent = ec.send_eod_telegram_alert(
                    bot_token=token,
                    chat_id="1",
                    db_file=tmp.name,
                    force_notify=True,
                )

            output = buffer.getvalue()
            self.assertFalse(sent)
            self.assertNotIn(token, output, "bot token leaked into stdout")
            self.assertIn("ConnectionError", output)
        finally:
            if os.path.exists(tmp.name):
                os.unlink(tmp.name)


class TestTursoArgEncoding(unittest.TestCase):
    """NaN/Inf are not valid JSON; they must degrade to NULL, not break a batch."""

    def test_nan_and_inf_become_null(self):
        import eod_collector as ec

        self.assertEqual(ec.to_turso_arg(float("nan")), {"type": "null"})
        self.assertEqual(ec.to_turso_arg(float("inf")), {"type": "null"})
        self.assertEqual(ec.to_turso_arg(1.5), {"type": "float", "value": 1.5})
        self.assertEqual(ec.to_turso_arg(True), {"type": "integer", "value": "1"})


class TestRetentionReporting(unittest.TestCase):
    """A DELETE whose row count cannot be confirmed must not be reported as 0."""

    def test_pipeline_affected_rows(self):
        import eod_collector as ec

        self.assertEqual(
            ec._pipeline_affected_rows({"type": "ok", "response": {"result": {"affected_row_count": 7}}}),
            7,
        )
        self.assertIsNone(ec._pipeline_affected_rows({"type": "error", "error": {"message": "no such table"}}))
        self.assertIsNone(ec._pipeline_affected_rows({"type": "ok", "response": {"result": {}}}))

    def test_format_deleted_marks_failure_not_zero(self):
        import eod_collector as ec

        self.assertIn("ล้มเหลว", ec._format_deleted(None))
        self.assertEqual(ec._format_deleted(0), "0 แถวถูกลบ")
        self.assertEqual(ec._format_deleted(12), "12 แถวถูกลบ")

    def test_missing_tables_report_zero_not_failure(self):
        import eod_collector as ec

        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        try:
            conn = sqlite3.connect(tmp.name)
            conn.execute("CREATE TABLE spot_snapshots (captured_at_bkk TEXT, last REAL);")
            conn.execute("INSERT INTO spot_snapshots VALUES ('2020-01-01 00:00:00', 900.0);")
            conn.commit()
            conn.close()

            result = ec.run_tiered_retention_guard(db_file=tmp.name, ref_date=datetime.date(2026, 11, 19))
            self.assertEqual(result["options_snapshots"], 0, "absent table is 0, not a failure")
            self.assertEqual(result["spot_snapshots"], 1, "count comes from the DELETE rowcount")
        finally:
            if os.path.exists(tmp.name):
                os.unlink(tmp.name)


class TestOptionsCollectionGuard(unittest.TestCase):
    """A run that produced option rows is fine; one that produced none is not."""

    def test_ok_when_rows_present(self):
        import eod_collector as ec

        self.assertIsNone(ec.options_collection_failure([{"symbol": "S50Z26C1000"}], 78, 0, 0))

    def test_all_contracts_failed(self):
        import eod_collector as ec

        reason = ec.options_collection_failure([], 78, 78, 0)
        self.assertIsNotNone(reason)
        self.assertIn("78", reason)
        self.assertIn("fetch errors: 78", reason)

    def test_discovery_returned_nothing(self):
        import eod_collector as ec

        reason = ec.options_collection_failure([], 0, 0, 0)
        self.assertIsNotNone(reason)
        self.assertIn("discovered 0", reason)


class TestTieredRetentionPolicy(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self.db_path = self.tmp.name
        self.tmp.close()

        self.conn = sqlite3.connect(self.db_path)
        cur = self.conn.cursor()

        # Create Intraday Tables
        cur.execute("""
        CREATE TABLE options_snapshots (
            captured_at_bkk TEXT,
            symbol TEXT,
            strike REAL
        );
        """)
        cur.execute("""
        CREATE TABLE futures_snapshots (
            captured_at_bkk TEXT,
            symbol TEXT
        );
        """)
        cur.execute("""
        CREATE TABLE spot_snapshots (
            captured_at_bkk TEXT,
            last REAL
        );
        """)

        # Create Permanent EOD & Analytics Tables
        cur.execute("""
        CREATE TABLE eod_options_series (
            trade_date TEXT,
            symbol TEXT
        );
        """)
        cur.execute("""
        CREATE TABLE daily_realized_vol (
            trade_date TEXT,
            rv REAL
        );
        """)
        self.conn.commit()

    def tearDown(self):
        self.conn.close()
        if os.path.exists(self.db_path):
            os.remove(self.db_path)

    def test_tiered_retention_lifespans_and_permanence(self):
        base_date = datetime.date(2026, 11, 19)
        cur = self.conn.cursor()

        # Tier 1: options_snapshots (14-day limit)
        # Old (20 days ago) -> 2026-10-30 -> SHOULD BE PURGED
        cur.execute("INSERT INTO options_snapshots VALUES ('2026-10-30 10:00:00', 'S50Z26C900', 900.0);")
        # Recent (10 days ago) -> 2026-11-09 -> SHOULD BE KEPT
        cur.execute("INSERT INTO options_snapshots VALUES ('2026-11-09 10:00:00', 'S50Z26C920', 920.0);")

        # Tier 2: futures_snapshots & spot_snapshots (90-day limit)
        # Old (100 days ago) -> 2026-08-11 -> SHOULD BE PURGED
        cur.execute("INSERT INTO futures_snapshots VALUES ('2026-08-11 10:00:00', 'S50U26');")
        # Recent (80 days ago) -> 2026-08-31 -> SHOULD BE KEPT
        cur.execute("INSERT INTO futures_snapshots VALUES ('2026-08-31 10:00:00', 'S50Z26');")

        # Old spot (95 days ago) -> 2026-08-16 -> SHOULD BE PURGED
        cur.execute("INSERT INTO spot_snapshots VALUES ('2026-08-16 10:00:00', 915.0);")
        # Recent spot (30 days ago) -> 2026-10-20 -> SHOULD BE KEPT
        cur.execute("INSERT INTO spot_snapshots VALUES ('2026-10-20 10:00:00', 925.0);")

        # Tier 3: eod_* tables & daily_realized_vol (PERMANENT - 300 days ago -> NEVER DELETED)
        cur.execute("INSERT INTO eod_options_series VALUES ('2026-01-23', 'S50H26C900');")
        cur.execute("INSERT INTO daily_realized_vol VALUES ('2026-01-23', 0.142);")

        self.conn.commit()

        # Run Tiered Retention Guard
        res = run_tiered_retention_guard(db_file=self.db_path, ref_date=base_date)

        # Verify returned deleted counts
        self.assertEqual(res["options_snapshots"], 1)
        self.assertEqual(res["futures_snapshots"], 1)
        self.assertEqual(res["spot_snapshots"], 1)

        # Verify surviving records in DB
        cur.execute("SELECT captured_at_bkk, symbol FROM options_snapshots;")
        opt_survivors = cur.fetchall()
        self.assertEqual(len(opt_survivors), 1)
        self.assertEqual(opt_survivors[0][0], "2026-11-09 10:00:00")

        cur.execute("SELECT captured_at_bkk, symbol FROM futures_snapshots;")
        fut_survivors = cur.fetchall()
        self.assertEqual(len(fut_survivors), 1)
        self.assertEqual(fut_survivors[0][0], "2026-08-31 10:00:00")

        cur.execute("SELECT captured_at_bkk, last FROM spot_snapshots;")
        spot_survivors = cur.fetchall()
        self.assertEqual(len(spot_survivors), 1)
        self.assertEqual(spot_survivors[0][0], "2026-10-20 10:00:00")

        # Verify Tier 3 permanence
        cur.execute("SELECT COUNT(*) FROM eod_options_series;")
        self.assertEqual(cur.fetchone()[0], 1)

        cur.execute("SELECT COUNT(*) FROM daily_realized_vol;")
        self.assertEqual(cur.fetchone()[0], 1)


class TestMainGreeksFailurePropagation(unittest.TestCase):
    """main() must not swallow Greeks pipeline failures or report EOD success."""

    def _run_main_with_greeks_mock(self, greeks_mock, env=None):
        import sys
        import eod_collector as ec
        import greeks_engine as ge

        env_vars = env if env is not None else {
            "TELEGRAM_BOT_TOKEN": "123:abc",
            "TELEGRAM_CHAT_ID": "777",
        }
        tg_mock = mock.MagicMock()

        with mock.patch.dict(os.environ, env_vars, clear=True), \
                mock.patch.object(sys, "argv", ["eod_collector.py", "--local-db", "test_unused.db"]), \
                mock.patch.object(ec, "load_dotenv"), \
                mock.patch.object(ec, "resolve_target_trade_date", return_value=(datetime.date(2026, 11, 20), False, "trading day")), \
                mock.patch.object(ec, "get_active_quarterly_series", return_value=["S50Z26"]), \
                mock.patch.object(ec, "init_tfex_session", return_value=mock.MagicMock()), \
                mock.patch.object(ec, "fetch_investor_types", return_value=[]), \
                mock.patch.object(ec, "fetch_market_stats", return_value=[]), \
                mock.patch.object(ec, "fetch_futures_series", return_value=[{"trade_date": "2026-11-20", "series": "S50Z26"}]), \
                mock.patch.object(ec, "fetch_options_series", return_value=([{"trade_date": "2026-11-20", "symbol": "S50Z26C900"}], 0, 0, 1)), \
                mock.patch.object(ec, "fetch_thor_rates", return_value=[{"trade_date": "2026-11-20"}]), \
                mock.patch.object(ec, "build_upsert_statements", return_value=[]), \
                mock.patch.object(ec, "execute_sqlite_local"), \
                mock.patch.object(ge, "run_eod_greeks_pipeline", greeks_mock), \
                mock.patch.object(ec, "run_tiered_retention_guard", return_value={"options_snapshots": 0, "futures_snapshots": 0, "spot_snapshots": 0}), \
                mock.patch.object(ec, "send_eod_telegram_alert", tg_mock), \
                contextlib.redirect_stdout(io.StringIO()):
            ec.main()
        return tg_mock

    def test_greeks_exception_propagates_and_skips_telegram(self):
        greeks_mock = mock.MagicMock(side_effect=ValueError("No valid THOR rate"))
        tg_mock = mock.MagicMock()
        import sys
        import eod_collector as ec
        import greeks_engine as ge

        with mock.patch.dict(os.environ, {"TELEGRAM_BOT_TOKEN": "123:abc", "TELEGRAM_CHAT_ID": "777"}, clear=True), \
                mock.patch.object(sys, "argv", ["eod_collector.py", "--local-db", "test_unused.db"]), \
                mock.patch.object(ec, "load_dotenv"), \
                mock.patch.object(ec, "resolve_target_trade_date", return_value=(datetime.date(2026, 11, 20), False, "trading day")), \
                mock.patch.object(ec, "get_active_quarterly_series", return_value=["S50Z26"]), \
                mock.patch.object(ec, "init_tfex_session", return_value=mock.MagicMock()), \
                mock.patch.object(ec, "fetch_investor_types", return_value=[]), \
                mock.patch.object(ec, "fetch_market_stats", return_value=[]), \
                mock.patch.object(ec, "fetch_futures_series", return_value=[{"trade_date": "2026-11-20", "series": "S50Z26"}]), \
                mock.patch.object(ec, "fetch_options_series", return_value=([{"trade_date": "2026-11-20", "symbol": "S50Z26C900"}], 0, 0, 1)), \
                mock.patch.object(ec, "fetch_thor_rates", return_value=[{"trade_date": "2026-11-20"}]), \
                mock.patch.object(ec, "build_upsert_statements", return_value=[]), \
                mock.patch.object(ec, "execute_sqlite_local"), \
                mock.patch.object(ge, "run_eod_greeks_pipeline", greeks_mock), \
                mock.patch.object(ec, "run_tiered_retention_guard", return_value={}), \
                mock.patch.object(ec, "send_eod_telegram_alert", tg_mock), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(ValueError):
                ec.main()
        tg_mock.assert_not_called()

    def test_greeks_false_return_raises_and_skips_telegram(self):
        greeks_mock = mock.MagicMock(return_value=False)
        with self.assertRaises(RuntimeError):
            self._run_main_with_greeks_mock(greeks_mock)

    def test_greeks_true_return_allows_telegram_alert(self):
        greeks_mock = mock.MagicMock(return_value=True)
        tg_mock = self._run_main_with_greeks_mock(greeks_mock)
        tg_mock.assert_called_once()


class TestActiveSeriesTargetDate(unittest.TestCase):
    """T+1 morning runs after expiry must still include the expiring front series."""

    def test_target_date_on_expiry_day_keeps_front_series(self):
        # 2026-12-29 is S50Z26 expiry (16:30 ICT). A T+1 morning run on 2026-12-30
        # 06:15 ICT targets 2026-12-29; passing target_date keeps S50Z26.
        target_date = datetime.date(2026, 12, 29)
        self.assertEqual(get_active_quarterly_series(target_date), ["S50Z26", "S50H27"])
        # Wall-clock 2026-12-30 06:15 ICT would have dropped S50Z26.
        wall_clock = datetime.datetime(2026, 12, 30, 6, 15, 0)
        self.assertEqual(get_active_quarterly_series(wall_clock), ["S50H27", "S50M27"])


class TestTelegramTursoHandling(unittest.TestCase):
    """send_eod_telegram_alert must handle Turso NULLs and abort on query failures."""

    def _ok_result(self, cols, rows):
        def _cell(val):
            if val is None:
                return {"type": "null"}
            if isinstance(val, int):
                return {"type": "integer", "value": str(val)}
            if isinstance(val, float):
                return {"type": "float", "value": val}
            return {"type": "text", "value": str(val)}

        return {
            "type": "ok",
            "response": {
                "result": {
                    "cols": [{"name": c} for c in cols],
                    "rows": [[_cell(v) for v in row] for row in rows],
                }
            },
        }

    def test_turso_null_thor_columns_do_not_raise_keyerror(self):
        import eod_collector as ec

        res1 = [
            self._ok_result(["max"], [["2026-11-20"]]),
            self._ok_result(["trade_date", "thor_rate", "thor_1m_avg", "thor_3m_avg", "thor_6m_avg"],
                            [["2026-11-20", 1.25, None, None, None]]),
            self._ok_result(["page_count"], [[100]]),
            self._ok_result(["page_size"], [[4096]]),
        ]
        res2 = [
            self._ok_result(["notified_at_bkk"], []),
            self._ok_result(["cnt"], [[2]]),
            self._ok_result(["cnt"], [[78]]),
            self._ok_result(["cnt"], [[3]]),
            self._ok_result(["cnt"], [[3]]),
            self._ok_result(["total", "iv_cnt"], [[78, 45]]),
        ]
        res3 = [self._ok_result([], [])]

        with mock.patch.object(ec, "execute_pipeline", side_effect=[res1, res2, res3]), \
                mock.patch.object(ec, "send_alert", return_value=True) as send_mock, \
                contextlib.redirect_stdout(io.StringIO()):
            sent = ec.send_eod_telegram_alert(
                bot_token="123:abc",
                chat_id="777",
                pipeline_url="libsql://db.turso.io",
                auth_token="tok",
                force_notify=True,
            )
        self.assertTrue(sent)
        send_mock.assert_called_once()
        msg = send_mock.call_args[0][2]
        self.assertIn("ยังไม่พร้อม: 1M, 3M, 6M", msg)
        self.assertIn("Greeks <b>78</b> (IV <b>45</b>)", msg)

    def test_turso_count_query_failure_aborts_without_sending(self):
        import eod_collector as ec

        res1 = [
            self._ok_result(["max"], [["2026-11-20"]]),
            self._ok_result(["trade_date", "thor_rate", "thor_1m_avg", "thor_3m_avg", "thor_6m_avg"],
                            [["2026-11-20", 1.25, 1.2, 1.2, 1.2]]),
            self._ok_result(["page_count"], [[100]]),
            self._ok_result(["page_size"], [[4096]]),
        ]
        with mock.patch.object(ec, "execute_pipeline", side_effect=[res1, RuntimeError("Turso HTTP 500")]), \
                mock.patch.object(ec, "send_alert") as send_mock, \
                contextlib.redirect_stdout(io.StringIO()):
            sent = ec.send_eod_telegram_alert(
                bot_token="123:abc",
                chat_id="777",
                pipeline_url="https://db.turso.io/v2/pipeline",
                auth_token="tok",
                force_notify=True,
            )
        self.assertFalse(sent)
        send_mock.assert_not_called()

    def test_sqlite_queries_greeks_total_and_non_null_iv(self):
        import eod_collector as ec

        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        try:
            conn = sqlite3.connect(tmp.name)
            cur = conn.cursor()
            cur.execute("CREATE TABLE eod_futures_series (trade_date TEXT, series TEXT)")
            cur.execute("CREATE TABLE eod_options_series (trade_date TEXT, symbol TEXT)")
            cur.execute("CREATE TABLE eod_investor_types (trade_date TEXT, category TEXT)")
            cur.execute("CREATE TABLE eod_market_stats (trade_date TEXT, market_id TEXT)")
            cur.execute("CREATE TABLE eod_options_greeks (trade_date TEXT, symbol TEXT, iv REAL)")
            cur.execute("CREATE TABLE eod_thor_rates (trade_date TEXT, thor_rate REAL, thor_1m_avg REAL, thor_3m_avg REAL, thor_6m_avg REAL)")
            cur.execute("CREATE TABLE eod_telegram_log (trade_date TEXT PRIMARY KEY, notified_at_bkk TEXT, message_snippet TEXT)")
            cur.execute("INSERT INTO eod_futures_series VALUES ('2026-11-20', 'S50Z26')")
            cur.execute("INSERT INTO eod_options_series VALUES ('2026-11-20', 'S50Z26C900'), ('2026-11-20', 'S50Z26P900'), ('2026-11-20', 'S50Z26C950')")
            cur.execute("INSERT INTO eod_options_greeks VALUES ('2026-11-20', 'S50Z26C900', 0.18), ('2026-11-20', 'S50Z26P900', 0.21), ('2026-11-20', 'S50Z26C950', NULL)")
            cur.execute("INSERT INTO eod_investor_types VALUES ('2026-11-20', 'LOCAL')")
            cur.execute("INSERT INTO eod_market_stats VALUES ('2026-11-20', 'S50')")
            cur.execute("INSERT INTO eod_thor_rates VALUES ('2026-11-20', 1.25, 1.20, 1.30, 1.40)")
            conn.commit()
            conn.close()

            with mock.patch.object(ec, "send_alert", return_value=True) as send_mock, \
                    contextlib.redirect_stdout(io.StringIO()):
                sent = ec.send_eod_telegram_alert(
                    bot_token="123:abc",
                    chat_id="777",
                    db_file=tmp.name,
                    force_notify=True,
                )
            self.assertTrue(sent)
            send_mock.assert_called_once()
            msg = send_mock.call_args[0][2]
            self.assertIn("Greeks <b>3</b> (IV <b>2</b>)", msg)
        finally:
            if os.path.exists(tmp.name):
                os.unlink(tmp.name)


class TestGreeksEngineTursoMigration(unittest.TestCase):
    """greeks_engine Turso path uses tfex_common.turso, preserves NULL oi, and fails loud."""

    def _ok_result(self, cols, rows):
        def _cell(val):
            if val is None:
                return {"type": "null"}
            if isinstance(val, int):
                return {"type": "integer", "value": str(val)}
            if isinstance(val, float):
                return {"type": "float", "value": val}
            return {"type": "text", "value": str(val)}

        return {
            "type": "ok",
            "response": {
                "result": {
                    "cols": [{"name": c} for c in cols],
                    "rows": [[_cell(v) for v in row] for row in rows],
                }
            },
        }

    def test_turso_null_oi_preserved_and_url_normalized(self):
        import greeks_engine as ge

        fetch_res = [
            self._ok_result(["symbol", "series", "option_type", "strike", "settlement_price", "close", "oi"],
                            [["S50Z26C900", "Z26", "C", 900.0, 25.0, 25.0, None]]),
            self._ok_result(["series", "settlement_price", "close"],
                            [["Z26", 920.0, 920.0]]),
            self._ok_result(["thor_rate", "thor_1m_avg", "thor_3m_avg", "thor_6m_avg"],
                            [[1.25, 1.25, 1.25, 1.25]]),
        ]
        write_res = [self._ok_result([], [])]

        with mock.patch.object(ge, "execute_sql", return_value=([], [])) as sql_mock, \
                mock.patch.object(ge, "execute_pipeline", side_effect=[fetch_res, write_res]) as pipe_mock, \
                contextlib.redirect_stdout(io.StringIO()):
            ok = ge.run_eod_greeks_pipeline(
                pipeline_url="libsql://db.turso.io",
                auth_token="tok",
                target_date="2026-11-20",
            )
        self.assertTrue(ok)
        self.assertEqual(sql_mock.call_args[0][0], "https://db.turso.io/v2/pipeline")
        # Second execute_pipeline call is the write batch; open_interest (index 15) must be NULL
        write_reqs = pipe_mock.call_args_list[1].kwargs["requests_list"]
        self.assertEqual(write_reqs[0]["stmt"]["args"][15], {"type": "null"})

    def test_turso_write_failure_propagates(self):
        import greeks_engine as ge

        fetch_res = [
            self._ok_result(["symbol", "series", "option_type", "strike", "settlement_price", "close", "oi"],
                            [["S50Z26C900", "Z26", "C", 900.0, 25.0, 25.0, 10]]),
            self._ok_result(["series", "settlement_price", "close"],
                            [["Z26", 920.0, 920.0]]),
            self._ok_result(["thor_rate", "thor_1m_avg", "thor_3m_avg", "thor_6m_avg"],
                            [[1.25, 1.25, 1.25, 1.25]]),
        ]
        with mock.patch.object(ge, "execute_sql", return_value=([], [])), \
                mock.patch.object(ge, "execute_pipeline", side_effect=[fetch_res, RuntimeError("Turso write failed")]), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                ge.run_eod_greeks_pipeline(
                    pipeline_url="https://db.turso.io/v2/pipeline",
                    auth_token="tok",
                    target_date="2026-11-20",
                )


class TestTursoBatchWriter(unittest.TestCase):
    """
    execute_turso_pipeline() keeps the chunking + progress output and hands the
    transport to tfex_common.turso.execute_pipeline(). These pin the payload shape
    (must match what the old hand-rolled client sent) and the chunk boundaries.
    """

    def _stmts(self, n):
        return [{"sql": f"INSERT INTO t VALUES ({i});", "args": [i, "x"]} for i in range(n)]

    def test_chunking_and_payload(self):
        from unittest.mock import patch as _patch
        import eod_collector as ec

        stmts = self._stmts(250)
        calls = []
        retry_flags = []
        with _patch.object(
            ec,
            "execute_pipeline",
            side_effect=lambda url, tok, payload=None, timeout=None, retry_on_read_timeout=True: (
                calls.append(payload),
                retry_flags.append(retry_on_read_timeout),
            ),
        ):
            ec.execute_turso_pipeline("https://db/v2/pipeline", "tok", stmts, batch_size=100)

        self.assertEqual(retry_flags, [False, False, False])

        self.assertEqual(len(calls), 3, "250 statements in batches of 100 -> 3 calls")
        sizes = [len(c["requests"]) for c in calls]
        self.assertEqual(sizes, [101, 101, 51], "100/100/50 statements + one close each")
        first = calls[0]["requests"][0]
        self.assertEqual(first["type"], "execute")
        self.assertEqual(first["stmt"]["sql"], "INSERT INTO t VALUES (0);")
        self.assertEqual(first["stmt"]["args"], [{"type": "integer", "value": "0"},
                                                 {"type": "text", "value": "x"}])
        self.assertEqual(calls[0]["requests"][-1], {"type": "close"})

    def test_transport_error_propagates(self):
        from unittest.mock import patch as _patch
        import eod_collector as ec

        with _patch.object(ec, "execute_pipeline", side_effect=RuntimeError("Turso pipeline failed (HTTP 500)")):
            with self.assertRaises(RuntimeError):
                ec.execute_turso_pipeline("https://db/v2/pipeline", "tok", self._stmts(3))


class TestStaleRefusalNotifier(unittest.TestCase):
    """exit 3 was silent outside the Actions log; it must now notify once, safely."""

    def setUp(self):
        import eod_collector as ec
        self.ec = ec

    def test_message_names_expected_and_newest_available_date(self):
        msg = self.ec.format_stale_alert("2026-11-20", ["2026-11-18", "2026-11-19"])
        self.assertIn("2026-11-20", msg)
        self.assertIn("2026-11-19", msg)
        self.assertNotIn("2026-11-18", msg, "only the newest available date belongs in the alert")

    def test_message_survives_empty_date_list(self):
        self.assertIn("ยังไม่พบข้อมูล", self.ec.format_stale_alert("2026-11-20", []))

    def test_no_credentials_means_no_send(self):
        with mock.patch.dict(os.environ, {}, clear=True):
            with mock.patch.object(self.ec, "send_alert") as send:
                self.assertFalse(self.ec.notify_stale_refusal("2026-11-20", ["2026-11-19"]))
        send.assert_not_called()

    def test_sends_to_configured_chat(self):
        env = {"TELEGRAM_BOT_TOKEN": "123:abc", "TELEGRAM_CHAT_ID": "777"}
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(self.ec, "send_alert", return_value=True) as send:
                self.assertTrue(self.ec.notify_stale_refusal("2026-11-20", ["2026-11-19"]))
        send.assert_called_once()
        args = send.call_args[0]
        self.assertEqual(args[0], "123:abc")
        self.assertEqual(args[1], "777")
        self.assertIn("2026-11-20", args[2])
        self.assertIn("2026-11-19", args[2])

    def test_a_failing_telegram_call_never_masks_exit_3(self):
        env = {"TELEGRAM_BOT_TOKEN": "123:abc", "TELEGRAM_CHAT_ID": "777"}
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(self.ec, "send_alert", side_effect=RuntimeError("boom")):
                self.assertFalse(self.ec.notify_stale_refusal("2026-11-20", ["2026-11-19"]))


class TestSuccessMessageHonesty(unittest.TestCase):
    """The message must not claim Turso when it wrote locally, nor "Healthy" always."""

    def _msg(self, **kw):
        import eod_collector as ec
        base = dict(latest_date="2026-11-20", now_bkk_str="2026-11-23 06:16:16 ICT",
                    is_turso=True, fut_cnt=2, opt_cnt=78, inv_cnt=3, mkt_cnt=3,
                    thor_date="2026-11-20", thor_rate=0.99413, thor_1m=0.99441,
                    thor_3m=0.99565, thor_6m=0.99600, size_mb=4.45,
                    retention_stats={"options_snapshots": 0, "futures_snapshots": 0,
                                     "spot_snapshots": 0},
                    greeks_total=78, greeks_iv_cnt=45)
        base.update(kw)
        return ec.format_eod_success_message(**base)

    def test_turso_run_says_turso(self):
        msg = self._msg()
        self.assertIn("Turso Cloud", msg)
        self.assertNotIn("SQLite", msg)

    def test_local_fallback_does_not_claim_turso(self):
        msg = self._msg(is_turso=False)
        self.assertNotIn("บันทึกลง Turso Cloud แล้ว", msg)
        self.assertIn("SQLite", msg)
        self.assertIn("TURSO_DATABASE_URL", msg)

    def test_missing_thor_goes_to_pending_not_n_a(self):
        msg = self._msg(thor_1m=None, thor_3m=None, thor_6m=None)
        self.assertIn("ยังไม่พร้อม: 1M, 3M, 6M", msg)
        self.assertNotIn("N/A", msg)

    def test_missing_retention_is_declared(self):
        msg = self._msg(retention_stats=None)
        self.assertIn("ไม่ได้รัน Retention รอบนี้", msg)

    def test_retention_none_surfaces_warning_not_zero(self):
        msg_all_none = self._msg(retention_stats={
            "options_snapshots": None, "futures_snapshots": None, "spot_snapshots": None
        })
        self.assertIn("⚠️", msg_all_none)
        self.assertIn("Retention ไม่ทราบผล", msg_all_none)

        msg_partial_none = self._msg(retention_stats={
            "options_snapshots": None, "futures_snapshots": 5, "spot_snapshots": 0
        })
        self.assertIn("⚠️", msg_partial_none)
        self.assertIn("5 แถว", msg_partial_none)
        self.assertIn("ไม่ทราบผล", msg_partial_none)

    def test_greeks_coverage_displayed_and_warns_when_empty(self):
        ok_msg = self._msg(greeks_total=78, greeks_iv_cnt=45)
        self.assertIn("Greeks <b>78</b> (IV <b>45</b>)", ok_msg)
        self.assertNotIn("⚠️", ok_msg)

        zero_iv = self._msg(opt_cnt=78, greeks_total=78, greeks_iv_cnt=0)
        self.assertIn("Greeks <b>78</b> (IV <b>0</b>) ⚠️", zero_iv)

        zero_greeks = self._msg(opt_cnt=78, greeks_total=0, greeks_iv_cnt=0)
        self.assertIn("Greeks <b>0</b> (IV <b>0</b>) ⚠️", zero_greeks)

    def test_green_status_requires_all_core_tables_and_thor(self):
        complete = self._msg()
        self.assertIn("🟢 เก็บข้อมูลครบและบันทึกลง Turso Cloud แล้ว", complete)

        cases = [
            (dict(fut_cnt=0), "ไม่มี Futures"),
            (dict(opt_cnt=0), "ไม่มี Options"),
            (dict(inv_cnt=0), "ไม่มีนักลงทุน"),
            (dict(mkt_cnt=0), "ไม่มีข้อมูลตลาด"),
            (dict(thor_rate=None, thor_1m=None, thor_3m=None, thor_6m=None), "ไม่มีข้อมูล THOR"),
            (dict(fetch_error_count=2), "Options error 2"),
            (dict(no_data_count=3), "Options ไม่มีข้อมูล 3"),
        ]
        for overrides, expected_reason in cases:
            msg = self._msg(**overrides)
            self.assertNotIn("🟢", msg, f"Expected non-green for {overrides}")
            self.assertIn("🟡", msg, f"Expected yellow warning for {overrides}")
            self.assertIn(expected_reason, msg)

    def test_storage_is_not_called_healthy_at_every_level(self):
        low = self._msg(size_mb=4.45)
        high = self._msg(size_mb=4800.0)
        self.assertNotIn("Healthy", low)
        self.assertIn("ปกติ", low)
        self.assertIn("ใกล้เพดาน", high)

    def test_plain_thai_sections_present(self):
        msg = self._msg()
        self.assertIn("[EOD]", msg)
        self.assertIn("สถานะ:", msg)
        self.assertIn("ข้อมูลที่เก็บได้:", msg)
        self.assertIn("ดอกเบี้ย THOR", msg)
        self.assertIn("ฐานข้อมูล:", msg)

    def test_message_stays_compact(self):
        """Regression guard: keep the plain-Thai message compact."""
        self.assertLessEqual(len(self._msg()), 550)
        self.assertLessEqual(len(self._msg(is_turso=False)), 650)

    def test_no_warning_block_when_nothing_failed(self):
        clean = self._msg(thor_6m=0.996)
        self.assertNotIn("⚠️", clean)
        self.assertNotIn("ยังไม่พร้อม", clean)

    def test_helpers_render_thai_date_and_clock(self):
        import eod_collector as ec
        self.assertEqual(ec._short_thai_date("2026-11-20"), "20 พ.ย.")
        self.assertEqual(ec._short_thai_date("not-a-date"), "not-a-date")
        self.assertEqual(ec._clock_bkk("2026-11-23 06:21:14 ICT"), "06:21 ICT")


class TestMediumPriorityFixes(unittest.TestCase):
    """Regression tests for Medium #5-#9."""

    def test_market_stats_and_futures_raise_on_http_or_json_error(self):
        import eod_collector as ec

        class BadStatusResp:
            status_code = 403
            headers = {}

            def json(self):
                return {}

        class BadJsonResp:
            status_code = 200
            headers = {}

            def json(self):
                raise ValueError("Expecting value")

        class NullDataResp:
            status_code = 200
            headers = {}

            def json(self):
                return {"data": None}

        with mock.patch.object(ec, "get_with_retry", return_value=BadStatusResp()):
            with self.assertRaises(RuntimeError):
                ec.fetch_market_stats(mock.MagicMock())
            with self.assertRaises(RuntimeError):
                ec.fetch_futures_series(mock.MagicMock(), ["S50Z26"])

        with mock.patch.object(ec, "get_with_retry", return_value=BadJsonResp()):
            with self.assertRaises(RuntimeError):
                ec.fetch_market_stats(mock.MagicMock())
            with self.assertRaises(RuntimeError):
                ec.fetch_futures_series(mock.MagicMock(), ["S50Z26"])

        with mock.patch.object(ec, "get_with_retry", return_value=NullDataResp()):
            self.assertEqual(ec.fetch_market_stats(mock.MagicMock()), [])
            self.assertEqual(ec.fetch_futures_series(mock.MagicMock(), ["S50Z26"]), [])

    def test_fetch_thor_rates_uses_bkk_tz_retries_post_and_raises_on_empty(self):
        import eod_collector as ec

        html_with_form = """
        <html><body>
        <form action="/THOR/en/Home/GetTHORHistoricalLink">
          <input id="__VIEWSTATE" value="vs" />
          <input id="__VIEWSTATEGENERATOR" value="vsg" />
          <input id="__EVENTVALIDATION" value="ev" />
        </form>
        <table>
          <tr><th>A</th><th>B</th><th>20 Nov 2026</th></tr>
          <tr><td>ON</td><td>%</td><td>1.25</td></tr>
          <tr><td>x</td><td>x</td><td>x</td></tr>
          <tr><td>1M</td><td>%</td><td>1.26</td></tr>
          <tr><td>3M</td><td>%</td><td>1.27</td></tr>
          <tr><td>6M</td><td>%</td><td>1.28</td></tr>
        </table>
        </body></html>
        """
        html_no_dates = """
        <html><body><table>
          <tr><th>A</th><th>B</th><th>bad-date</th></tr>
          <tr><td>ON</td><td>%</td><td>1.25</td></tr>
          <tr><td>x</td><td>x</td><td>x</td></tr>
          <tr><td>1M</td><td>%</td><td>1.26</td></tr>
          <tr><td>3M</td><td>%</td><td>1.27</td></tr>
          <tr><td>6M</td><td>%</td><td>1.28</td></tr>
        </table></body></html>
        """

        class Resp:
            def __init__(self, status_code, text):
                self.status_code = status_code
                self.text = text
                self.url = "https://app.bot.or.th/THOR/en/Home/GetTHORHistoricalLink"
                self.headers = {}

            def raise_for_status(self):
                if self.status_code >= 400:
                    raise RuntimeError(f"HTTP {self.status_code}")

        fake_session = mock.MagicMock()
        fake_session.post.side_effect = [Resp(500, ""), Resp(200, html_with_form)]

        with mock.patch.object(ec.requests, "Session", return_value=fake_session), \
                mock.patch.object(ec, "get_with_retry", return_value=Resp(200, html_with_form)), \
                mock.patch.object(ec.time, "sleep", lambda *_: None), \
                contextlib.redirect_stdout(io.StringIO()):
            recs = ec.fetch_thor_rates()
        self.assertEqual(len(recs), 1)
        self.assertEqual(recs[0]["trade_date"], "2026-11-20")
        self.assertEqual(fake_session.post.call_count, 2)

        with mock.patch.object(ec.requests, "Session", return_value=mock.MagicMock()), \
                mock.patch.object(ec, "get_with_retry", return_value=Resp(200, html_no_dates)), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(ValueError):
                ec.fetch_thor_rates()

    def test_date_invariant_requires_target_in_options_and_excessive_errors_fail(self):
        import sys
        import eod_collector as ec

        # Options guard fails when >50% of discovered contracts error even if 1 row succeeded
        reason = ec.options_collection_failure([{"symbol": "S50Z26C900"}], 78, 77, 0)
        self.assertIsNotNone(reason)
        self.assertIn("77/78", reason)

        # main() exits 3 when futures are at T but options are stuck at T-1
        with mock.patch.dict(os.environ, {}, clear=True), \
                mock.patch.object(sys, "argv", ["eod_collector.py"]), \
                mock.patch.object(ec, "load_dotenv"), \
                mock.patch.object(ec, "resolve_target_trade_date", return_value=(datetime.date(2026, 11, 20), False, "trading day")), \
                mock.patch.object(ec, "get_active_quarterly_series", return_value=["S50Z26"]), \
                mock.patch.object(ec, "init_tfex_session", return_value=mock.MagicMock()), \
                mock.patch.object(ec, "fetch_investor_types", return_value=[]), \
                mock.patch.object(ec, "fetch_market_stats", return_value=[]), \
                mock.patch.object(ec, "fetch_futures_series", return_value=[{"trade_date": "2026-11-20", "series": "S50Z26"}]), \
                mock.patch.object(ec, "fetch_options_series", return_value=([{"trade_date": "2026-11-19", "symbol": "S50Z26C900"}], 0, 0, 1)), \
                mock.patch.object(ec, "fetch_thor_rates", return_value=[]), \
                mock.patch.object(ec, "notify_stale_refusal") as stale_mock, \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(SystemExit) as ctx:
                ec.main()
        self.assertEqual(ctx.exception.code, 3)
        stale_mock.assert_called_once()

    def test_scalar_thor_rate_routed_through_to_decimal_rate(self):
        options_rows = [{
            "symbol": "S50Z26C900",
            "series": "Z26",
            "option_type": "C",
            "strike": 900.0,
            "settlement_price": 25.0,
            "close": 25.0,
            "oi": 100,
        }]
        futures_dict = {"Z26": 920.0, "S50Z26": 920.0}

        recs, val_cnt, _ = compute_greeks_records_for_date(
            trade_date="2026-11-19",
            options_rows=options_rows,
            futures_dict=futures_dict,
            thor_rate=1.25,
            now_bkk_str="2026-11-19 18:00:00 ICT",
        )
        self.assertEqual(val_cnt, 1)
        self.assertAlmostEqual(recs[0]["thor_rate"], 0.0125)

        with self.assertRaises(ValueError):
            compute_greeks_records_for_date(
                trade_date="2026-11-19",
                options_rows=options_rows,
                futures_dict=futures_dict,
                thor_rate=45.0,
                now_bkk_str="2026-11-19 18:00:00 ICT",
            )

    def test_retention_and_backfill_turso_surface_errors(self):
        import eod_collector as ec
        import backfill_from_excel as bf

        with mock.patch.object(ec, "execute_pipeline", side_effect=RuntimeError("Turso retention failed")), \
                contextlib.redirect_stdout(io.StringIO()):
            with self.assertRaises(RuntimeError):
                ec.run_tiered_retention_guard(
                    pipeline_url="libsql://db.turso.io",
                    auth_token="tok",
                    ref_date=datetime.date(2026, 11, 19),
                )

        ok_rows = [
            {"type": "ok", "response": {"result": {"cols": [{"name": "c"}], "rows": [[{"type": "integer", "value": str(i)}]]}}}
            for i in range(1, 6)
        ]
        with mock.patch.object(bf, "execute_pipeline", return_value=ok_rows):
            counts = bf.get_turso_table_counts("libsql://db.turso.io", "tok")
        self.assertEqual(counts["eod_investor_types"], 1)
        self.assertEqual(counts["eod_thor_rates"], 5)

        with mock.patch.object(bf, "execute_pipeline", side_effect=RuntimeError("Turso HTTP 500")):
            with self.assertRaises(RuntimeError):
                bf.get_turso_table_counts("libsql://db.turso.io", "tok")


class TestLowPriorityFixes(unittest.TestCase):
    def test_greeks_engine_constants_and_sqlite_closing(self):
        import sqlite3
        import tempfile
        import greeks_engine as ge
        from tfex_common.constants import BKK_TZ as COMMON_BKK_TZ

        self.assertIs(ge.BKK_TZ, COMMON_BKK_TZ)
        self.assertFalse(hasattr(ge, "THOR_MAX_PCT"))

        # Verify sqlite3 connections are closed even when THOR lookup raises ValueError
        with tempfile.NamedTemporaryFile(suffix=".db") as tmp:
            conn = sqlite3.connect(tmp.name)
            conn.execute("CREATE TABLE eod_options_series (trade_date TEXT, symbol TEXT, series TEXT, option_type TEXT, strike REAL, settlement_price REAL, close REAL, oi INTEGER)")
            conn.execute("CREATE TABLE eod_futures_series (trade_date TEXT, series TEXT, settlement_price REAL, close REAL)")
            conn.execute("CREATE TABLE eod_thor_rates (trade_date TEXT, thor_rate REAL, thor_1m_avg REAL, thor_3m_avg REAL, thor_6m_avg REAL)")
            conn.execute("INSERT INTO eod_options_series VALUES ('2026-11-19', 'S50Z26C900', 'Z26', 'C', 900.0, 25.0, 25.0, 10)")
            conn.commit()
            conn.close()

            conns = []
            orig_connect = sqlite3.connect

            def tracking_connect(*args, **kwargs):
                c = orig_connect(*args, **kwargs)
                conns.append(c)
                return c

            with mock.patch("sqlite3.connect", side_effect=tracking_connect), \
                    contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaises(ValueError):
                    ge.run_eod_greeks_pipeline(db_file=tmp.name, target_date="2026-11-19")

            self.assertGreaterEqual(len(conns), 2)
            for c in conns:
                with self.assertRaises(sqlite3.ProgrammingError):
                    c.execute("SELECT 1")

    def test_nan_inf_and_excel_validation(self):
        import tempfile
        import openpyxl
        import greeks_engine as ge
        import backfill_from_excel as bf

        options_rows = [{
            "symbol": "S50Z26C900",
            "series": "Z26",
            "option_type": "C",
            "strike": 900.0,
            "settlement_price": 25.0,
            "oi": 100,
        }]
        for bad_f in (float("nan"), float("inf"), float("-inf")):
            recs, val_cnt, inv_cnt = ge.compute_greeks_records_for_date(
                trade_date="2026-11-19",
                options_rows=options_rows,
                futures_dict={"Z26": bad_f, "S50Z26": bad_f},
                thor_rate=1.25,
                now_bkk_str="2026-11-19 18:00:00 ICT",
            )
            self.assertEqual(val_cnt, 0)
            self.assertEqual(inv_cnt, 1)
            self.assertIsNone(recs[0]["iv"])

        # parse_date rejects invalid calendar dates
        self.assertIsNone(bf.parse_date("2026-99-99"))
        self.assertIsNone(bf.parse_date("2026-02-30"))
        self.assertEqual(bf.parse_date("2026-02-28"), "2026-02-28")

        # parse_float rejects nan/inf
        self.assertIsNone(bf.parse_float("nan"))
        self.assertIsNone(bf.parse_float("inf"))
        self.assertIsNone(bf.parse_float("-inf"))
        self.assertIsNone(bf.parse_float(float("nan")))
        self.assertIsNone(bf.parse_float(float("inf")))
        self.assertAlmostEqual(bf.parse_float("1,234.5"), 1234.5)

        # Short rows in Excel sheets are skipped without IndexError
        wb = openpyxl.Workbook()
        ws_thor = wb.active
        ws_thor.title = "THOR"
        ws_thor.append(["Date", "THOR"])
        ws_thor.append(["2026-11-19", 1.25])  # too short (<5)
        ws_inv = wb.create_sheet("Investor_Futures")
        ws_inv.append(["Date", "IL", "IS"])
        ws_inv.append(["2026-11-19", 1, 2])  # too short (<10)

        with tempfile.NamedTemporaryFile(suffix=".xlsx") as tmp:
            wb.save(tmp.name)
            wb.close()
            stmts, counts = bf.parse_excel_to_statements(tmp.name)
        self.assertEqual(counts["eod_thor_rates"], 0)
        self.assertEqual(counts["eod_investor_types"], 0)
        self.assertEqual(len(stmts), 0)

    def test_init_session_retries_and_vacuum_logs_error(self):
        import sqlite3
        import tempfile
        import eod_collector as ec

        resp_503 = mock.MagicMock(status_code=503, headers={})
        resp_200 = mock.MagicMock(status_code=200, headers={})
        with mock.patch("requests.Session.get", side_effect=[resp_503, resp_200]) as mock_get, \
                mock.patch("time.sleep"), \
                contextlib.redirect_stdout(io.StringIO()) as buf:
            sess = ec.init_tfex_session()
        self.assertIsNotNone(sess)
        self.assertEqual(mock_get.call_count, 2)
        self.assertIn("Initialized successfully", buf.getvalue())

        with tempfile.NamedTemporaryFile(suffix=".db") as tmp:
            conn = sqlite3.connect(tmp.name)
            conn.close()

            fake_cur = mock.MagicMock()
            fake_cur.fetchall.return_value = []
            fake_cur.fetchone.return_value = (1,)

            def exec_side_effect(sql, *args, **kwargs):
                if sql.strip().upper().startswith("VACUUM"):
                    raise sqlite3.OperationalError("disk full")
                return None

            fake_cur.execute.side_effect = exec_side_effect
            fake_conn = mock.MagicMock()
            fake_conn.cursor.return_value = fake_cur

            with mock.patch("sqlite3.connect", return_value=fake_conn), \
                    contextlib.redirect_stdout(io.StringIO()) as buf:
                ec.run_tiered_retention_guard(db_file=tmp.name, ref_date=datetime.date(2026, 11, 19))
            self.assertIn("SQLite VACUUM failed: OperationalError: disk full", buf.getvalue())


class TestTursoReadOptimizations(unittest.TestCase):
    """Tests for in-memory Greeks handoff, batched standalone reads, and 1x/day retention + size_mb handoff."""

    def _ok_result(self, cols, rows):
        def _cell(val):
            if val is None:
                return {"type": "null"}
            if isinstance(val, int) and not isinstance(val, bool):
                return {"type": "integer", "value": str(val)}
            if isinstance(val, float):
                return {"type": "float", "value": val}
            return {"type": "text", "value": str(val)}

        return {
            "type": "ok",
            "response": {
                "result": {
                    "cols": [{"name": c} for c in cols],
                    "rows": [[_cell(v) for v in row] for row in rows],
                }
            },
        }

    def test_in_memory_greeks_handoff_skips_all_selects_and_ddl_in_turso_mode(self):
        import greeks_engine as ge

        opt_series = [
            {
                "trade_date": "2026-11-20",
                "symbol": "S50Z26C900",
                "series": "S50Z26",
                "option_type": "C",
                "strike": 900.0,
                "open": 24.0,
                "high": 26.0,
                "low": 24.0,
                "close": 25.0,
                "settlement_price": 25.0,
                "chg": 1.0,
                "pct_chg": 4.0,
                "volume": 10,
                "oi": 100,
            },
            {
                "trade_date": "2026-11-19",
                "symbol": "S50Z26C900",
                "series": "S50Z26",
                "option_type": "C",
                "strike": 900.0,
                "open": 23.0,
                "high": 24.0,
                "low": 23.0,
                "close": 24.0,
                "settlement_price": 24.0,
                "chg": 0.5,
                "pct_chg": 2.0,
                "volume": 5,
                "oi": 90,
            },
        ]
        # Include settlement_price=None on 2026-11-19 to verify close fallback
        fut_series = [
            {"trade_date": "2026-11-20", "series": "S50Z26", "settlement_price": 920.0, "close": 918.0},
            {"trade_date": "2026-11-19", "series": "S50Z26", "settlement_price": None, "close": 915.0},
        ]
        # THOR only published on 2026-11-18 -> both dates must match <= t_date
        thor_rates = [
            {"trade_date": "2026-11-18", "thor_rate": 1.25, "thor_1m_avg": 1.24, "thor_3m_avg": 1.23, "thor_6m_avg": 1.22},
        ]

        with mock.patch.object(ge, "execute_sql") as sql_mock, \
                mock.patch.object(ge, "execute_pipeline", return_value=[self._ok_result([], [])]) as pipe_mock, \
                contextlib.redirect_stdout(io.StringIO()):
            ok = ge.run_eod_greeks_pipeline(
                pipeline_url="libsql://db.turso.io",
                auth_token="tok",
                opt_series=opt_series,
                fut_series=fut_series,
                thor_rates=thor_rates,
                skip_ddl=True,
            )

        self.assertTrue(ok)
        # Zero DDL or date-discovery SELECTs
        sql_mock.assert_not_called()
        # Only 2 write pipeline calls (one per date), zero read pipeline calls
        self.assertEqual(pipe_mock.call_count, 2)
        for call in pipe_mock.call_args_list:
            reqs = call.kwargs["requests_list"]
            sqls = [r["stmt"]["sql"] for r in reqs if r["type"] == "execute"]
            self.assertTrue(all("INSERT INTO eod_options_greeks" in s and "ON CONFLICT(trade_date, symbol) DO UPDATE SET" in s for s in sqls))

    def test_in_memory_and_standalone_sqlite_produce_identical_greeks(self):
        import eod_collector as ec
        import greeks_engine as ge

        opt_series = [
            {
                "trade_date": "2026-11-20", "symbol": "S50Z26C900", "series": "S50Z26",
                "option_type": "C", "strike": 900.0, "open": None, "high": None, "low": None,
                "close": 25.0, "settlement_price": 25.0, "chg": None, "pct_chg": None,
                "volume": 10, "oi": 100,
            },
            {
                "trade_date": "2026-11-19", "symbol": "S50Z26P900", "series": "S50Z26",
                "option_type": "P", "strike": 900.0, "open": None, "high": None, "low": None,
                "close": 12.0, "settlement_price": 12.0, "chg": None, "pct_chg": None,
                "volume": 5, "oi": 50,
            },
        ]
        fut_series = [
            {"trade_date": "2026-11-20", "series": "S50Z26", "open": None, "high": None, "low": None, "close": 918.0, "settlement_price": 920.0, "chg": None, "pct_chg": None, "volume": 1, "oi": 1},
            {"trade_date": "2026-11-19", "series": "S50Z26", "open": None, "high": None, "low": None, "close": 915.0, "settlement_price": None, "chg": None, "pct_chg": None, "volume": 1, "oi": 1},
        ]
        thor_rates = [
            {"trade_date": "2026-11-18", "thor_rate": 1.25, "thor_1m_avg": 1.24, "thor_3m_avg": 1.23, "thor_6m_avg": 1.22},
        ]

        stmts = ec.build_upsert_statements([], [], fut_series, opt_series, thor_rates)
        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp_a, \
                tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp_b:
            db_a, db_b = tmp_a.name, tmp_b.name

        try:
            ec.execute_sqlite_local(db_a, stmts)
            ec.execute_sqlite_local(db_b, stmts)

            with contextlib.redirect_stdout(io.StringIO()):
                self.assertTrue(ge.run_eod_greeks_pipeline(db_file=db_a))
                self.assertTrue(
                    ge.run_eod_greeks_pipeline(
                        db_file=db_b,
                        opt_series=opt_series,
                        fut_series=fut_series,
                        thor_rates=thor_rates,
                        skip_ddl=True,
                    )
                )

            cols = "trade_date, symbol, series, option_type, strike, underlying_futures, dte, thor_rate, iv, delta, gamma, theta, vega, vanna, charm, open_interest"
            with contextlib.closing(sqlite3.connect(db_a)) as ca, contextlib.closing(sqlite3.connect(db_b)) as cb:
                rows_a = ca.execute(f"SELECT {cols} FROM eod_options_greeks ORDER BY trade_date, symbol").fetchall()
                rows_b = cb.execute(f"SELECT {cols} FROM eod_options_greeks ORDER BY trade_date, symbol").fetchall()
            self.assertEqual(len(rows_a), 2)
            self.assertEqual(rows_a, rows_b)
        finally:
            for p in (db_a, db_b):
                if os.path.exists(p):
                    os.unlink(p)

    def test_batched_standalone_turso_reads_use_single_pipeline_for_multiple_dates(self):
        import greeks_engine as ge

        dt_rows = [["2026-11-20"], ["2026-11-19"]]
        batched_fetch_res = [
            self._ok_result(
                ["trade_date", "symbol", "series", "option_type", "strike", "settlement_price", "close", "oi"],
                [
                    ["2026-11-20", "S50Z26C900", "Z26", "C", 900.0, 25.0, 25.0, 10],
                    ["2026-11-19", "S50Z26C900", "Z26", "C", 900.0, 24.0, 24.0, 9],
                ],
            ),
            self._ok_result(
                ["trade_date", "series", "settlement_price", "close"],
                [
                    ["2026-11-20", "Z26", 920.0, 920.0],
                    ["2026-11-19", "Z26", None, 915.0],
                ],
            ),
            self._ok_result(
                ["trade_date", "thor_rate", "thor_1m_avg", "thor_3m_avg", "thor_6m_avg"],
                [
                    ["2026-11-20", 1.30, 1.28, 1.27, 1.26],
                    ["2026-11-18", 1.25, 1.24, 1.23, 1.22],
                ],
            ),
        ]
        write_res = [self._ok_result([], [])]

        with mock.patch.object(ge, "execute_sql", side_effect=[([], []), ([], dt_rows)]) as sql_mock, \
                mock.patch.object(ge, "execute_pipeline", side_effect=[batched_fetch_res, write_res, write_res]) as pipe_mock, \
                contextlib.redirect_stdout(io.StringIO()):
            ok = ge.run_eod_greeks_pipeline(
                pipeline_url="https://db.turso.io/v2/pipeline",
                auth_token="tok",
            )

        self.assertTrue(ok)
        self.assertEqual(sql_mock.call_count, 2)
        # 1 batched read pipeline call + 2 write pipeline calls = 3 total (previously 5+ reads)
        self.assertEqual(pipe_mock.call_count, 3)
        read_reqs = pipe_mock.call_args_list[0].kwargs["requests_list"]
        self.assertIn("WHERE trade_date IN (?, ?)", read_reqs[0]["stmt"]["sql"])
        self.assertIn("WHERE trade_date IN (?, ?)", read_reqs[1]["stmt"]["sql"])
        thor_stmt = read_reqs[2]["stmt"]
        self.assertNotIn("LIMIT 30", thor_stmt["sql"])
        self.assertIn("COALESCE((SELECT MAX(trade_date) FROM eod_thor_rates WHERE trade_date <= ?", thor_stmt["sql"])
        self.assertEqual(
            [a["value"] for a in thor_stmt["args"]],
            ["2026-11-19", "2026-11-20"],
        )

    def test_standalone_multi_date_sqlite_wide_gap_thor_lookup(self):
        import greeks_engine as ge

        tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        tmp.close()
        try:
            conn = sqlite3.connect(tmp.name)
            cur = conn.cursor()
            cur.execute(
                "CREATE TABLE eod_options_series ("
                "trade_date TEXT, symbol TEXT, series TEXT, option_type TEXT, "
                "strike REAL, settlement_price REAL, close REAL, oi INTEGER)"
            )
            cur.execute(
                "CREATE TABLE eod_futures_series ("
                "trade_date TEXT, series TEXT, settlement_price REAL, close REAL)"
            )
            cur.execute(
                "CREATE TABLE eod_thor_rates ("
                "trade_date TEXT, thor_rate REAL, thor_1m_avg REAL, thor_3m_avg REAL, thor_6m_avg REAL)"
            )
            cur.execute(
                "CREATE TABLE eod_options_greeks ("
                "trade_date TEXT, symbol TEXT, series TEXT, option_type TEXT, strike REAL, "
                "underlying_futures REAL, dte INTEGER, thor_rate REAL, iv REAL, "
                "delta REAL, gamma REAL, theta REAL, vega REAL, vanna REAL, charm REAL, "
                "open_interest INTEGER, updated_at_bkk TEXT, "
                "PRIMARY KEY (trade_date, symbol))"
            )

            # Target dates span >30 THOR rows: min='2026-09-10' (needs '2026-09-01'), max='2026-11-15'
            cur.execute("INSERT INTO eod_thor_rates VALUES ('2026-09-01', 1.15, 1.15, 1.15, 1.15)")
            start_dt = datetime.date(2026, 9, 15)
            for i in range(40):
                d_str = (start_dt + datetime.timedelta(days=i)).strftime("%Y-%m-%d")
                cur.execute("INSERT INTO eod_thor_rates VALUES (?, 1.40, 1.40, 1.40, 1.40)", (d_str,))
            cur.execute("INSERT INTO eod_thor_rates VALUES ('2026-11-15', 1.50, 1.50, 1.50, 1.50)")

            cur.execute("INSERT INTO eod_futures_series VALUES ('2026-09-10', 'Z26', 900.0, 900.0)")
            cur.execute("INSERT INTO eod_futures_series VALUES ('2026-11-15', 'Z26', 920.0, 920.0)")
            cur.execute("INSERT INTO eod_options_series VALUES ('2026-09-10', 'S50Z26C900', 'Z26', 'C', 900.0, 30.0, 30.0, 10)")
            cur.execute("INSERT INTO eod_options_series VALUES ('2026-11-15', 'S50Z26C900', 'Z26', 'C', 900.0, 32.0, 32.0, 12)")
            conn.commit()
            conn.close()

            with contextlib.redirect_stdout(io.StringIO()):
                ok = ge.run_eod_greeks_pipeline(db_file=tmp.name)
            self.assertTrue(ok)

            conn = sqlite3.connect(tmp.name)
            rows = conn.execute(
                "SELECT trade_date, thor_rate FROM eod_options_greeks ORDER BY trade_date ASC"
            ).fetchall()
            conn.close()
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0][0], "2026-09-10")
            self.assertAlmostEqual(rows[0][1], 0.0115)
            self.assertEqual(rows[1][0], "2026-11-15")
            self.assertAlmostEqual(rows[1][1], 0.0150)
        finally:
            if os.path.exists(tmp.name):
                os.unlink(tmp.name)

    def test_should_run_retention_guard_window_and_flags(self):
        import eod_collector as ec

        bkk_tz = ec.BKK_TZ
        t_2100 = bkk_tz.localize(datetime.datetime(2026, 11, 20, 21, 0))
        t_0100 = bkk_tz.localize(datetime.datetime(2026, 11, 21, 1, 0))
        t_0615 = bkk_tz.localize(datetime.datetime(2026, 11, 21, 6, 15))

        self.assertFalse(ec.should_run_retention_guard(t_2100))
        self.assertFalse(ec.should_run_retention_guard(t_0100))
        self.assertTrue(ec.should_run_retention_guard(t_0615))
        self.assertTrue(ec.should_run_retention_guard(t_2100, force=True))
        self.assertTrue(ec.should_run_retention_guard(t_0100, notify=True))

        # Exact boundary checks matching Telegram 05:30-07:30 ICT inclusive window
        self.assertFalse(ec.should_run_retention_guard(bkk_tz.localize(datetime.datetime(2026, 11, 21, 5, 29, 59))))
        self.assertTrue(ec.should_run_retention_guard(bkk_tz.localize(datetime.datetime(2026, 11, 21, 5, 30, 0))))
        self.assertTrue(ec.should_run_retention_guard(bkk_tz.localize(datetime.datetime(2026, 11, 21, 7, 30, 0))))
        self.assertFalse(ec.should_run_retention_guard(bkk_tz.localize(datetime.datetime(2026, 11, 21, 7, 30, 1))))

        # UTC-aware datetimes are normalized to BKK_TZ (UTC+7)
        utc_tz = datetime.timezone.utc
        self.assertTrue(ec.should_run_retention_guard(datetime.datetime(2026, 11, 20, 23, 15, 0, tzinfo=utc_tz)))
        self.assertFalse(ec.should_run_retention_guard(datetime.datetime(2026, 11, 21, 0, 30, 1, tzinfo=utc_tz)))

    def test_main_skips_retention_outside_morning_window_and_passes_size_mb_inside(self):
        import sys
        import eod_collector as ec
        import greeks_engine as ge

        def run_main_at(dt_bkk):
            ret_mock = mock.MagicMock(return_value={
                "options_snapshots": 2, "futures_snapshots": 0, "spot_snapshots": 0, "size_mb": 42.5,
            })
            tg_mock = mock.MagicMock()
            greeks_mock = mock.MagicMock(return_value=True)
            fake_dt_cls = mock.MagicMock(wraps=datetime.datetime)
            fake_dt_cls.now.return_value = dt_bkk

            with mock.patch.dict(os.environ, {"TELEGRAM_BOT_TOKEN": "123:abc", "TELEGRAM_CHAT_ID": "777"}, clear=True), \
                    mock.patch.object(sys, "argv", ["eod_collector.py", "--local-db", "test_unused.db"]), \
                    mock.patch.object(ec, "load_dotenv"), \
                    mock.patch.object(ec.datetime, "datetime", fake_dt_cls), \
                    mock.patch.object(ec, "resolve_target_trade_date", return_value=(datetime.date(2026, 11, 20), False, "trading day")), \
                    mock.patch.object(ec, "get_active_quarterly_series", return_value=["S50Z26"]), \
                    mock.patch.object(ec, "init_tfex_session", return_value=mock.MagicMock()), \
                    mock.patch.object(ec, "fetch_investor_types", return_value=[]), \
                    mock.patch.object(ec, "fetch_market_stats", return_value=[]), \
                    mock.patch.object(ec, "fetch_futures_series", return_value=[{"trade_date": "2026-11-20", "series": "S50Z26"}]), \
                    mock.patch.object(ec, "fetch_options_series", return_value=([{"trade_date": "2026-11-20", "symbol": "S50Z26C900"}], 0, 0, 1)), \
                    mock.patch.object(ec, "fetch_thor_rates", return_value=[{"trade_date": "2026-11-20"}]), \
                    mock.patch.object(ec, "build_upsert_statements", return_value=[]), \
                    mock.patch.object(ec, "execute_sqlite_local"), \
                    mock.patch.object(ge, "run_eod_greeks_pipeline", greeks_mock), \
                    mock.patch.object(ec, "run_tiered_retention_guard", ret_mock), \
                    mock.patch.object(ec, "send_eod_telegram_alert", tg_mock), \
                    contextlib.redirect_stdout(io.StringIO()):
                ec.main()
            return ret_mock, tg_mock, greeks_mock

        # 21:00 ICT -> retention skipped, Greeks still gets in-memory handoff + skip_ddl=True
        ret_21, tg_21, greeks_21 = run_main_at(ec.BKK_TZ.localize(datetime.datetime(2026, 11, 20, 21, 0)))
        ret_21.assert_not_called()
        self.assertIsNone(tg_21.call_args.kwargs["retention_stats"])
        self.assertIsNone(tg_21.call_args.kwargs["size_mb"])
        self.assertTrue(greeks_21.call_args.kwargs["skip_ddl"])
        self.assertIsNotNone(greeks_21.call_args.kwargs["opt_series"])

        # 06:15 ICT -> retention runs once and size_mb is passed to Telegram alert
        ret_06, tg_06, _ = run_main_at(ec.BKK_TZ.localize(datetime.datetime(2026, 11, 21, 6, 15)))
        ret_06.assert_called_once()
        self.assertEqual(tg_06.call_args.kwargs["size_mb"], 42.5)

    def test_telegram_alert_skips_pragma_when_size_mb_provided(self):
        import eod_collector as ec

        res1 = [
            self._ok_result(["max"], [["2026-11-20"]]),
            self._ok_result(["trade_date", "thor_rate", "thor_1m_avg", "thor_3m_avg", "thor_6m_avg"],
                            [["2026-11-20", 1.25, 1.20, 1.30, 1.40]]),
        ]
        res2 = [
            self._ok_result(["notified_at_bkk"], []),
            self._ok_result(["cnt"], [[2]]),
            self._ok_result(["cnt"], [[78]]),
            self._ok_result(["cnt"], [[3]]),
            self._ok_result(["cnt"], [[3]]),
            self._ok_result(["total", "iv_cnt"], [[78, 45]]),
        ]
        res3 = [self._ok_result([], [])]

        with mock.patch.object(ec, "execute_pipeline", side_effect=[res1, res2, res3]) as pipe_mock, \
                mock.patch.object(ec, "send_alert", return_value=True) as send_mock, \
                contextlib.redirect_stdout(io.StringIO()):
            sent = ec.send_eod_telegram_alert(
                bot_token="123:abc",
                chat_id="777",
                pipeline_url="https://db.turso.io/v2/pipeline",
                auth_token="tok",
                force_notify=True,
                size_mb=123.4,
            )

        self.assertTrue(sent)
        reqs1 = pipe_mock.call_args_list[0].kwargs["requests_list"]
        sqls1 = [r["stmt"]["sql"] for r in reqs1 if r["type"] == "execute"]
        self.assertEqual(len(sqls1), 2)
        self.assertFalse(any("PRAGMA" in s for s in sqls1))
        self.assertIn("123.4 / 5120 MB", send_mock.call_args[0][2])

    def test_ddl_composite_indexes_cover_lookback_queries(self):
        import eod_collector as ec

        conn = sqlite3.connect(":memory:")
        for stmt in ec.DDL_STATEMENTS:
            conn.execute(stmt)

        plan_fut = " ".join(
            str(r) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT trade_date, settlement_price "
                "FROM eod_futures_series WHERE series = ? AND trade_date <= ? "
                "ORDER BY trade_date DESC LIMIT 60;",
                ("S50Z26", "2026-11-20"),
            ).fetchall()
        )
        self.assertIn("idx_eod_futures_series_ser_date", plan_fut)
        self.assertNotIn("TEMP B-TREE", plan_fut)

        plan_inv = " ".join(
            str(r) for r in conn.execute(
                "EXPLAIN QUERY PLAN SELECT trade_date, foreign_net "
                "FROM eod_investor_types WHERE category = 'Equity Index Futures' AND trade_date <= ? "
                "ORDER BY trade_date DESC LIMIT 60;",
                ("2026-11-20",),
            ).fetchall()
        )
        self.assertIn("idx_eod_investor_types_cat_date", plan_inv)
        self.assertNotIn("TEMP B-TREE", plan_inv)
        conn.close()


class TestHighPriorityP1Fixes(unittest.TestCase):
    def test_theta_matches_finite_difference_all_moneyness(self):
        from greeks_engine import black76_price

        h = 1e-6
        cases = [
            (920.0, 920.0, 0.10, 0.02, 0.15, "C"),
            (920.0, 920.0, 1.00, 0.02, 0.15, "P"),
            (920.0, 850.0, 1.00, 0.02, 0.18, "C"),
            (920.0, 1050.0, 1.00, 0.02, 0.22, "P"),
            # Deep ITM + low vol + high rate where +r*disc*(...) sign makes a clear difference
            (920.0, 700.0, 1.00, 0.05, 0.05, "C"),
        ]
        for F, K, T, r, sig, otype in cases:
            theta = calculate_black76_full_greeks(F, K, T, r, sig, otype)["theta"]
            fd = -(
                black76_price(F, K, T + h, r, sig, otype)
                - black76_price(F, K, T - h, r, sig, otype)
            ) / (2.0 * h) / 365.0
            self.assertAlmostEqual(
                theta,
                fd,
                delta=abs(fd) * 0.005 + 1e-6,
                msg=f"theta mismatch at F={F}, K={K}, T={T}, otype={otype}",
            )

    def test_missing_futures_price_resolves_numeric_thor_rate(self):
        from tfex_common.turso import to_arg as to_turso_arg

        options_rows = [{
            "symbol": "S50Z26C900",
            "series": "Z26",
            "option_type": "C",
            "strike": 900.0,
            "settlement_price": 25.0,
            "oi": 100,
        }]

        # Case 1: thor_rate is a dict and futures_dict lacks underlying -> float, never dict/str
        thor_dict = {"overnight": 2.0, "1m": 2.1, "3m": 2.2, "6m": 2.3}
        recs, val_cnt, inv_cnt = compute_greeks_records_for_date(
            trade_date="2026-11-19",
            options_rows=options_rows,
            futures_dict={},
            thor_rate=thor_dict,
            now_bkk_str="2026-11-19 18:00:00 ICT",
        )
        self.assertEqual(val_cnt, 0)
        self.assertEqual(inv_cnt, 1)
        self.assertEqual(recs[0]["dte"], 40)
        self.assertIsInstance(recs[0]["thor_rate"], float)
        self.assertAlmostEqual(recs[0]["thor_rate"], 0.022)
        self.assertEqual(to_turso_arg(recs[0]["thor_rate"])["type"], "float")

        # Case 2: thor_rate is scalar percent -> converted to decimal float
        recs_scalar, _, _ = compute_greeks_records_for_date(
            trade_date="2026-11-19",
            options_rows=options_rows,
            futures_dict={},
            thor_rate=1.25,
            now_bkk_str="2026-11-19 18:00:00 ICT",
        )
        self.assertIsInstance(recs_scalar[0]["thor_rate"], float)
        self.assertAlmostEqual(recs_scalar[0]["thor_rate"], 0.0125)

        # Case 3: thor_rate is None or empty dict -> None (SQL NULL)
        for bad_thor in (None, {}):
            recs_none, _, _ = compute_greeks_records_for_date(
                trade_date="2026-11-19",
                options_rows=options_rows,
                futures_dict={},
                thor_rate=bad_thor,
                now_bkk_str="2026-11-19 18:00:00 ICT",
            )
            self.assertIsNone(recs_none[0]["thor_rate"])
            self.assertEqual(to_turso_arg(recs_none[0]["thor_rate"])["type"], "null")


class TestR1R2RetentionSafetyAndIndexes(unittest.TestCase):
    def test_chunked_turso_retention_deletes_limit_10000_and_no_retry_on_read_timeout(self):
        import eod_collector as ec

        seen_calls = []
        # options: 10000 then 250; futures: 500; spot: 0; then PRAGMA page_count/page_size
        responses = [
            [{"type": "ok", "response": {"result": {"affected_row_count": 10000}}}],
            [{"type": "ok", "response": {"result": {"affected_row_count": 250}}}],
            [{"type": "ok", "response": {"result": {"affected_row_count": 500}}}],
            [{"type": "ok", "response": {"result": {"affected_row_count": 0}}}],
            [
                {"type": "ok", "response": {"result": {"cols": [{"name": "page_count"}], "rows": [[{"type": "integer", "value": "1024"}]]}}},
                {"type": "ok", "response": {"result": {"cols": [{"name": "page_size"}], "rows": [[{"type": "integer", "value": "4096"}]]}}},
            ],
        ]

        def fake_pipeline(url, tok, requests_list=None, timeout=None, retry_on_read_timeout=True, **kwargs):
            seen_calls.append((requests_list, retry_on_read_timeout))
            return responses.pop(0)

        with mock.patch.object(ec, "execute_pipeline", side_effect=fake_pipeline), \
                contextlib.redirect_stdout(io.StringIO()):
            res = ec.run_tiered_retention_guard(
                pipeline_url="libsql://db.turso.io",
                auth_token="tok",
                ref_date=datetime.date(2026, 11, 19),
            )

        self.assertEqual(res["options_snapshots"], 10250)
        self.assertEqual(res["futures_snapshots"], 500)
        self.assertEqual(res["spot_snapshots"], 0)
        self.assertEqual(res["cutoff_options"], "2026-11-05 00:00:00")
        self.assertEqual(res["cutoff_futures_spot"], "2026-08-21 00:00:00")
        self.assertAlmostEqual(res["size_mb"], 4.0)

        # First 4 calls are mutating DELETEs -> must have retry_on_read_timeout=False and LIMIT 10000
        self.assertEqual(len(seen_calls), 5)
        for reqs, retry_flag in seen_calls[:4]:
            self.assertFalse(retry_flag)
            stmt = reqs[0]["stmt"]
            self.assertIn("LIMIT ?", stmt["sql"])
            self.assertEqual(stmt["args"][1], {"type": "integer", "value": "10000"})

    def test_greeks_and_telegram_writes_disable_retry_on_read_timeout(self):
        import eod_collector as ec
        import greeks_engine as ge

        opt_res = {
            "type": "ok",
            "response": {
                "result": {
                    "cols": [{"name": c} for c in ["symbol", "series", "option_type", "strike", "settlement_price", "close", "oi"]],
                    "rows": [[
                        {"type": "text", "value": "S50Z26C900"},
                        {"type": "text", "value": "Z26"},
                        {"type": "text", "value": "C"},
                        {"type": "float", "value": 900.0},
                        {"type": "float", "value": 25.0},
                        {"type": "float", "value": 25.0},
                        {"type": "integer", "value": "100"},
                    ]],
                }
            },
        }
        fut_res = {
            "type": "ok",
            "response": {
                "result": {
                    "cols": [{"name": c} for c in ["series", "settlement_price", "close"]],
                    "rows": [[
                        {"type": "text", "value": "S50Z26"},
                        {"type": "float", "value": 920.0},
                        {"type": "float", "value": 920.0},
                    ]],
                }
            },
        }
        thor_res = {
            "type": "ok",
            "response": {
                "result": {
                    "cols": [{"name": c} for c in ["thor_rate", "thor_1m_avg", "thor_3m_avg", "thor_6m_avg"]],
                    "rows": [[{"type": "float", "value": 2.0}, {"type": "float", "value": 2.0}, {"type": "float", "value": 2.0}, {"type": "float", "value": 2.0}]],
                }
            },
        }
        write_res = [{"type": "ok", "response": {"result": {"affected_row_count": 1}}}]

        with mock.patch.object(ge, "execute_pipeline", side_effect=[[opt_res, fut_res, thor_res], write_res]) as ge_mock, \
                contextlib.redirect_stdout(io.StringIO()):
            ok = ge.run_eod_greeks_pipeline(
                target_date="2026-11-19",
                pipeline_url="https://db.turso.io/v2/pipeline",
                auth_token="tok",
                skip_ddl=True,
            )
        self.assertTrue(ok)
        self.assertFalse(ge_mock.call_args_list[1].kwargs["retry_on_read_timeout"])

        # Telegram log write
        res1 = [
            {"type": "ok", "response": {"result": {"cols": [{"name": "m"}], "rows": [[{"type": "text", "value": "2026-11-19"}]]}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": c} for c in ["trade_date", "thor_rate", "thor_1m_avg", "thor_3m_avg", "thor_6m_avg"]], "rows": [[{"type": "text", "value": "2026-11-19"}, {"type": "float", "value": 2.0}, {"type": "float", "value": 2.0}, {"type": "float", "value": 2.0}, {"type": "float", "value": 2.0}]]}}},
        ]
        res2 = [
            {"type": "ok", "response": {"result": {"cols": [{"name": "notified_at_bkk"}], "rows": []}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": "cnt"}], "rows": [[{"type": "integer", "value": "2"}]]}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": "cnt"}], "rows": [[{"type": "integer", "value": "78"}]]}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": "cnt"}], "rows": [[{"type": "integer", "value": "3"}]]}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": "cnt"}], "rows": [[{"type": "integer", "value": "3"}]]}}},
            {"type": "ok", "response": {"result": {"cols": [{"name": "total"}, {"name": "iv_cnt"}], "rows": [[{"type": "integer", "value": "78"}, {"type": "integer", "value": "45"}]]}}},
        ]
        with mock.patch.object(ec, "execute_pipeline", side_effect=[res1, res2, write_res]) as tg_mock, \
                mock.patch.object(ec, "send_alert", return_value=True), \
                contextlib.redirect_stdout(io.StringIO()):
            sent = ec.send_eod_telegram_alert(
                bot_token="123:abc",
                chat_id="777",
                pipeline_url="https://db.turso.io/v2/pipeline",
                auth_token="tok",
                force_notify=True,
                size_mb=50.0,
            )
        self.assertTrue(sent)
        self.assertFalse(tg_mock.call_args_list[2].kwargs["retry_on_read_timeout"])

    def test_new_eod_indexes_cover_series_symbol_and_instrument_queries(self):
        import eod_collector as ec

        conn = sqlite3.connect(":memory:")
        for stmt in ec.DDL_STATEMENTS:
            conn.execute(stmt)

        checks = [
            (
                "idx_eod_options_series_date_ser",
                "EXPLAIN QUERY PLAN SELECT symbol, strike FROM eod_options_series WHERE trade_date = ? ORDER BY series;",
                ("2026-11-20",),
            ),
            (
                "idx_eod_options_series_ser_date",
                "EXPLAIN QUERY PLAN SELECT trade_date, symbol FROM eod_options_series WHERE series = ? ORDER BY trade_date DESC;",
                ("S50Z26",),
            ),
            (
                "idx_eod_options_series_sym_date",
                "EXPLAIN QUERY PLAN SELECT trade_date, settlement_price FROM eod_options_series WHERE symbol = ? ORDER BY trade_date DESC;",
                ("S50Z26C900",),
            ),
            (
                "idx_eod_options_greeks_date_ser",
                "EXPLAIN QUERY PLAN SELECT symbol, iv FROM eod_options_greeks WHERE trade_date = ? ORDER BY series;",
                ("2026-11-20",),
            ),
            (
                "idx_eod_options_greeks_ser_date",
                "EXPLAIN QUERY PLAN SELECT trade_date, iv FROM eod_options_greeks WHERE series = ? ORDER BY trade_date DESC;",
                ("S50Z26",),
            ),
            (
                "idx_eod_options_greeks_sym_date",
                "EXPLAIN QUERY PLAN SELECT trade_date, iv FROM eod_options_greeks WHERE symbol = ? ORDER BY trade_date DESC;",
                ("S50Z26C900",),
            ),
            (
                "idx_eod_market_stats_inst_date",
                "EXPLAIN QUERY PLAN SELECT trade_date, oi FROM eod_market_stats WHERE instrument_id = ? ORDER BY trade_date DESC;",
                ("SET50_OPT",),
            ),
        ]
        for idx_name, sql, params in checks:
            plan = " ".join(str(r) for r in conn.execute(sql, params).fetchall())
            self.assertIn(idx_name, plan)
            self.assertNotIn("TEMP B-TREE", plan)
        conn.close()

    def test_guarded_on_conflict_upserts_skip_unchanged_rows_and_preserve_created_at(self):
        import eod_collector as ec

        inv = [{
            "trade_date": "2026-11-20", "category": "SET50_FUT",
            "inst_long": 100, "inst_short": 80, "inst_net": 20,
            "foreign_long": 200, "foreign_short": 250, "foreign_net": -50,
            "local_long": 300, "local_short": 270, "local_net": 30,
            "total_volume": 600,
        }]
        mkt = [{
            "trade_date": "2026-11-20", "market_id": "TFEX", "instrument_id": "SET50_OPT",
            "open": None, "high": 910.0, "low": 890.0,
            "settlement_price": 900.0, "chg": 5.0, "pct_chg": 0.56,
            "volume": 1200, "oi": 5000,
        }]
        fut = [{
            "trade_date": "2026-11-20", "series": "S50Z26",
            "open": 895.0, "high": 905.0, "low": 892.0, "close": 901.0,
            "settlement_price": 900.5, "chg": 4.5, "pct_chg": 0.50,
            "volume": 10000, "oi": 250000,
        }]
        opt = [{
            "trade_date": "2026-11-20", "symbol": "S50Z26C900", "series": "S50Z26",
            "option_type": "C", "strike": 900.0,
            "open": None, "high": 26.0, "low": 24.0, "close": 25.0,
            "settlement_price": 25.0, "chg": 1.0, "pct_chg": 4.17,
            "volume": 50, "oi": 1000,
        }]
        thor = [{
            "trade_date": "2026-11-20", "thor_rate": 2.25,
            "thor_1m_avg": 2.24, "thor_3m_avg": 2.23, "thor_6m_avg": None,
        }]

        conn = sqlite3.connect(":memory:")
        stmts = ec.build_upsert_statements(inv, mkt, fut, opt, thor)
        for s in stmts:
            conn.execute(s["sql"], s["args"])
        conn.commit()

        # Stamp deterministic created_at on all 5 tables
        sentinel = "2026-01-01 00:00:00"
        tables = [
            "eod_investor_types",
            "eod_market_stats",
            "eod_futures_series",
            "eod_options_series",
            "eod_thor_rates",
        ]
        for tbl in tables:
            conn.execute(f"UPDATE {tbl} SET created_at = ?;", (sentinel,))
        conn.commit()

        # Re-running identical upserts must be a zero-write no-op
        changes_before = conn.total_changes
        for s in ec.build_upsert_statements(inv, mkt, fut, opt, thor):
            if s["args"]:
                conn.execute(s["sql"], s["args"])
        conn.commit()
        self.assertEqual(conn.total_changes - changes_before, 0)
        for tbl in tables:
            ts = conn.execute(f"SELECT created_at FROM {tbl};").fetchone()[0]
            self.assertEqual(ts, sentinel)

        # Changing one column per table (including NULL -> non-NULL) updates rows while preserving created_at
        inv[0]["total_volume"] = 650
        mkt[0]["open"] = 898.0
        fut[0]["oi"] = 250100
        opt[0]["open"] = 24.5
        thor[0]["thor_6m_avg"] = 2.22

        changes_before = conn.total_changes
        for s in ec.build_upsert_statements(inv, mkt, fut, opt, thor):
            if s["args"]:
                conn.execute(s["sql"], s["args"])
        conn.commit()
        self.assertEqual(conn.total_changes - changes_before, 5)
        for tbl in tables:
            ts = conn.execute(f"SELECT created_at FROM {tbl};").fetchone()[0]
            self.assertEqual(ts, sentinel)
        self.assertEqual(conn.execute("SELECT total_volume FROM eod_investor_types;").fetchone()[0], 650)
        self.assertAlmostEqual(conn.execute("SELECT open FROM eod_market_stats;").fetchone()[0], 898.0)
        self.assertEqual(conn.execute("SELECT oi FROM eod_futures_series;").fetchone()[0], 250100)
        self.assertAlmostEqual(conn.execute("SELECT open FROM eod_options_series;").fetchone()[0], 24.5)
        self.assertAlmostEqual(conn.execute("SELECT thor_6m_avg FROM eod_thor_rates;").fetchone()[0], 2.22)
        conn.close()

    def test_greeks_guarded_upsert_skips_unchanged_rows(self):
        import greeks_engine as ge

        opt_series = [{
            "trade_date": "2026-11-20", "symbol": "S50Z26C900", "series": "S50Z26",
            "option_type": "C", "strike": 900.0, "open": None, "high": None, "low": None,
            "close": 25.0, "settlement_price": 25.0, "chg": None, "pct_chg": None,
            "volume": 10, "oi": 100,
        }]
        fut_series = [{
            "trade_date": "2026-11-20", "series": "S50Z26",
            "open": None, "high": None, "low": None, "close": 900.0,
            "settlement_price": 900.0, "chg": None, "pct_chg": None, "volume": 100, "oi": 500,
        }]
        thor_rates = [{"trade_date": "2026-11-20", "thor_rate": 2.25}]

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "greeks.db")
            t1 = datetime.datetime(2026, 11, 20, 18, 0, 0)
            t2 = datetime.datetime(2026, 11, 20, 19, 0, 0)
            t3 = datetime.datetime(2026, 11, 20, 20, 0, 0)

            with mock.patch.object(ge, "datetime") as mock_dt, contextlib.redirect_stdout(io.StringIO()):
                mock_dt.datetime.now.return_value = t1
                mock_dt.datetime.strptime = datetime.datetime.strptime
                self.assertTrue(ge.run_eod_greeks_pipeline(
                    db_file=db_path, opt_series=opt_series, fut_series=fut_series, thor_rates=thor_rates
                ))

            with sqlite3.connect(db_path) as conn:
                ts1, oi1 = conn.execute(
                    "SELECT updated_at_bkk, open_interest FROM eod_options_greeks WHERE symbol='S50Z26C900';"
                ).fetchone()
            self.assertEqual(ts1, "2026-11-20 18:00:00")
            self.assertEqual(oi1, 100)

            # Second run with identical values must NOT update updated_at_bkk
            with mock.patch.object(ge, "datetime") as mock_dt, contextlib.redirect_stdout(io.StringIO()):
                mock_dt.datetime.now.return_value = t2
                mock_dt.datetime.strptime = datetime.datetime.strptime
                self.assertTrue(ge.run_eod_greeks_pipeline(
                    db_file=db_path, opt_series=opt_series, fut_series=fut_series, thor_rates=thor_rates
                ))

            with sqlite3.connect(db_path) as conn:
                ts2, oi2 = conn.execute(
                    "SELECT updated_at_bkk, open_interest FROM eod_options_greeks WHERE symbol='S50Z26C900';"
                ).fetchone()
            self.assertEqual(ts2, "2026-11-20 18:00:00")
            self.assertEqual(oi2, 100)

            # Third run with changed OI updates both open_interest and updated_at_bkk
            opt_series[0]["oi"] = 125
            with mock.patch.object(ge, "datetime") as mock_dt, contextlib.redirect_stdout(io.StringIO()):
                mock_dt.datetime.now.return_value = t3
                mock_dt.datetime.strptime = datetime.datetime.strptime
                self.assertTrue(ge.run_eod_greeks_pipeline(
                    db_file=db_path, opt_series=opt_series, fut_series=fut_series, thor_rates=thor_rates
                ))

            with sqlite3.connect(db_path) as conn:
                ts3, oi3 = conn.execute(
                    "SELECT updated_at_bkk, open_interest FROM eod_options_greeks WHERE symbol='S50Z26C900';"
                ).fetchone()
            self.assertEqual(ts3, "2026-11-20 20:00:00")
            self.assertEqual(oi3, 125)


class TestSecurityAndAuditHardening(unittest.TestCase):
    def test_clean_int_and_float_reject_non_finite_and_bool(self):
        import eod_collector as ec

        for bad in ("inf", "-inf", "nan", float("inf"), float("nan"), True, False):
            self.assertEqual(ec.clean_int(bad), 0)
            self.assertIsNone(ec.clean_float(bad))

    def test_calculate_implied_vol_rejects_nan_and_invalid_type(self):
        import greeks_engine as ge

        self.assertIsNone(ge.calculate_implied_vol(float("nan"), 900.0, 900.0, 0.1, 0.02, "C"))
        self.assertIsNone(ge.calculate_implied_vol(15.0, 900.0, 900.0, 0.1, 0.02, "X"))

    def test_expired_option_records_null_greeks_and_increments_invalid(self):
        import greeks_engine as ge

        rows = [{
            "symbol": "S50Z26C900",
            "series": "Z26",
            "option_type": "C",
            "strike": 900.0,
            "settlement_price": 15.0,
            "oi": 50,
        }]
        # S50Z26 expires 2026-12-29; 2026-12-30 has raw_dte == -1
        recs, valid_cnt, invalid_cnt = ge.compute_greeks_records_for_date(
            trade_date="2026-12-30",
            options_rows=rows,
            futures_dict={"S50Z26": 900.0},
            thor_rate=2.0,
            now_bkk_str="2026-12-30 18:00:00",
        )
        self.assertEqual(valid_cnt, 0)
        self.assertEqual(invalid_cnt, 1)
        self.assertEqual(recs[0]["dte"], 0)
        self.assertIsNone(recs[0]["iv"])

    def test_fetch_bot_fx_daily_uses_csv_reader_and_keeps_column_alignment(self):
        import eod_collector as ec

        csv_body = (
            '"Date","Currency","Bill Buy","Transfer Buy","Sell"\n'
            '"18 Dec 2026","USD","-",33.10,33.50\n'
        ).encode("utf-8-sig")
        fake_resp = mock.MagicMock(status_code=200, content=csv_body)
        fake_sess = mock.MagicMock()
        fake_sess.get.return_value = fake_resp
        row = ec.fetch_bot_fx_daily(datetime.date(2026, 12, 18), session=fake_sess)
        self.assertIsNotNone(row)
        self.assertIsNone(row["bill_buy"])
        self.assertAlmostEqual(row["transfer_buy"], 33.10)
        self.assertAlmostEqual(row["sell"], 33.50)

    def test_fetch_options_series_handles_null_data_payload(self):
        import eod_collector as ec

        html_page = "<html><body>S50Z26C900</body></html>"
        fake_page = mock.MagicMock(status_code=200, text=html_page)
        fake_page.raise_for_status.return_value = None
        fake_opt = mock.MagicMock(status_code=200)
        fake_opt.json.return_value = {"data": None}
        fake_sess = mock.MagicMock()
        fake_sess.cookies = ec.requests.cookies.RequestsCookieJar()

        with mock.patch.object(ec, "get_with_retry", side_effect=[fake_page, fake_opt]), \
                mock.patch.object(ec, "_worker_session", return_value=fake_sess), \
                contextlib.redirect_stdout(io.StringIO()):
            recs, errs, no_data, disc = ec.fetch_options_series(fake_sess, ["S50Z26"])
        self.assertEqual((recs, errs, no_data, disc), ([], 0, 1, 1))

    def test_fetch_thor_rates_refuses_off_host_form_action(self):
        import eod_collector as ec

        evil_html = """
        <html><body>
        <form action="https://evil.example/steal">
          <input id="__VIEWSTATE" value="vs" />
          <input id="__VIEWSTATEGENERATOR" value="vsg" />
          <input id="__EVENTVALIDATION" value="ev" />
        </form>
        <table>
          <tr><th>A</th><th>B</th><th>20 Nov 2026</th></tr>
          <tr><td>ON</td><td>%</td><td>1.25</td></tr>
          <tr><td>x</td><td>x</td><td>x</td></tr>
          <tr><td>1M</td><td>%</td><td>1.26</td></tr>
          <tr><td>3M</td><td>%</td><td>1.27</td></tr>
          <tr><td>6M</td><td>%</td><td>1.28</td></tr>
        </table>
        </body></html>
        """
        resp = mock.MagicMock(status_code=200, text=evil_html, url="https://app.bot.or.th/THOR/en/Home/GetTHORHistoricalLink")
        resp.raise_for_status.return_value = None
        fake_sess = mock.MagicMock()
        with mock.patch.object(ec.requests, "Session", return_value=fake_sess), \
                mock.patch.object(ec, "get_with_retry", return_value=resp), \
                contextlib.redirect_stdout(io.StringIO()):
            recs = ec.fetch_thor_rates()
        fake_sess.post.assert_not_called()
        fake_sess.close.assert_called_once()
        self.assertEqual(len(recs), 1)

    def test_main_options_empty_exits_4_before_date_guard_and_allow_stale_skips_greeks(self):
        import sys
        import eod_collector as ec
        import greeks_engine as ge

        def run_main(argv, opt_rows):
            greeks_mock = mock.MagicMock(return_value=True)
            with mock.patch.dict(os.environ, {}, clear=True), \
                    mock.patch.object(sys, "argv", argv), \
                    mock.patch.object(ec, "load_dotenv"), \
                    mock.patch.object(ec, "resolve_target_trade_date", return_value=(datetime.date(2026, 11, 20), False, "trading day")), \
                    mock.patch.object(ec, "get_active_quarterly_series", return_value=["S50Z26"]), \
                    mock.patch.object(ec, "init_tfex_session", return_value=mock.MagicMock()), \
                    mock.patch.object(ec, "fetch_investor_types", return_value=[]), \
                    mock.patch.object(ec, "fetch_market_stats", return_value=[]), \
                    mock.patch.object(ec, "fetch_futures_series", return_value=[{"trade_date": "2026-11-19", "series": "S50Z26"}]), \
                    mock.patch.object(ec, "fetch_options_series", return_value=(opt_rows, 0, 0, 0)), \
                    mock.patch.object(ec, "fetch_thor_rates", return_value=[{"trade_date": "2026-11-20"}]), \
                    mock.patch.object(ec, "build_upsert_statements", return_value=[]), \
                    mock.patch.object(ec, "execute_sqlite_local"), \
                    mock.patch.object(ec, "run_auxiliary_daily_collection", return_value={"fx_rows": 0, "set_inv_rows": 0, "skipped": None}), \
                    mock.patch.object(ec, "should_run_retention_guard", return_value=False), \
                    mock.patch.object(ge, "run_eod_greeks_pipeline", greeks_mock), \
                    contextlib.redirect_stdout(io.StringIO()):
                try:
                    ec.main()
                    return 0, greeks_mock
                except SystemExit as exc:
                    return exc.code, greeks_mock

        code, greeks_mock = run_main(["eod_collector.py", "--local-db", "unused.db"], [])
        self.assertEqual(code, 4)
        greeks_mock.assert_not_called()

        code2, greeks_mock2 = run_main(["eod_collector.py", "--local-db", "unused.db", "--allow-stale"], [])
        self.assertEqual(code2, 0)
        greeks_mock2.assert_not_called()

    def test_turso_retention_skips_missing_intraday_table(self):
        import eod_collector as ec

        responses = [
            RuntimeError("SQLite error: no such table: options_snapshots"),
            [{"type": "ok", "response": {"result": {"affected_row_count": 3}}}],
            [{"type": "ok", "response": {"result": {"affected_row_count": 0}}}],
            [
                {"type": "ok", "response": {"result": {"cols": [{"name": "page_count"}], "rows": [[{"type": "integer", "value": "10"}]]}}},
                {"type": "ok", "response": {"result": {"cols": [{"name": "page_size"}], "rows": [[{"type": "integer", "value": "4096"}]]}}},
            ],
        ]

        with mock.patch.object(ec, "execute_pipeline", side_effect=responses), \
                contextlib.redirect_stdout(io.StringIO()):
            res = ec.run_tiered_retention_guard(
                pipeline_url="libsql://db.turso.io",
                auth_token="tok",
                ref_date=datetime.date(2026, 11, 19),
            )
        self.assertEqual(res["options_snapshots"], 0)
        self.assertEqual(res["futures_snapshots"], 3)
        self.assertEqual(res["spot_snapshots"], 0)


if __name__ == "__main__":
    unittest.main()
