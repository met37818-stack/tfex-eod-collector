#!/usr/bin/env python3
"""Unit tests for USD/THB CSV backfill, per-process DDL guard, and non-blocking daily collectors."""

import datetime
import os
import sqlite3
import tempfile
import unittest
from unittest import mock

import backfill_fx_usd_csv as bfx
import eod_collector as ec


class TestThaiDateAndCsvParser(unittest.TestCase):
    def test_parse_thai_date_be(self):
        self.assertEqual(bfx.parse_thai_date_be("17 ธ.ค. 2569"), "2026-12-17")
        self.assertEqual(bfx.parse_thai_date_be("05 ม.ค. 2569"), "2026-01-05")
        self.assertIsNone(bfx.parse_thai_date_be("งวด"))
        self.assertIsNone(bfx.parse_thai_date_be("31 ก.พ. 2569"))

    def test_parse_fx_csv_detects_duplicates_and_skips_headers(self):
        csv_text = (
            "\ufeffอัตราแลกเปลี่ยนเงินตราต่างประเทศ (ดอลลาร์ (USD))\n"
            "ตั้งแต่ 05 ม.ค. 2569 ถึง 18 ธ.ค. 2569\n"
            "งวด|ซื้อตั๋วเงิน|ซื้อเงินโอน|อัตราขาย\n"
            "17 ธ.ค. 2569|33.7856|33.8643|34.1814\n"
            "17 ธ.ค. 2569|33.7000|33.8000|34.1000\n"
            "15 ธ.ค. 2569|33.7759|33.8544|34.1897\n"
            "\n"
        )
        with tempfile.NamedTemporaryFile("w", encoding="utf-8", suffix=".csv", delete=False) as f:
            f.write(csv_text)
            path = f.name
        try:
            parsed = bfx.parse_fx_csv(path)
            self.assertEqual(len(parsed["rows"]), 2)
            self.assertEqual(parsed["min_date"], "2026-01-05" if False else "2026-12-15")
            self.assertEqual(parsed["max_date"], "2026-12-17")
            self.assertEqual(parsed["duplicate_dates"], ["2026-12-17"])
            self.assertEqual(parsed["skipped_non_data"], 4)
            self.assertAlmostEqual(parsed["rows"][1]["sell"], 34.1814)
        finally:
            os.remove(path)


class TestDryRunAndIdempotentUpsert(unittest.TestCase):
    def test_dry_run_does_not_write_and_apply_is_idempotent(self):
        csv_text = (
            "\ufeffงวด|ซื้อตั๋วเงิน|ซื้อเงินโอน|อัตราขาย\n"
            "17 ธ.ค. 2569|33.7856|33.8643|34.1814\n"
            "15 ธ.ค. 2569|33.7759|33.8544|34.1897\n"
        )
        with tempfile.TemporaryDirectory() as tmpdir:
            csv_path = os.path.join(tmpdir, "fx.csv")
            db_path = os.path.join(tmpdir, "fx.db")
            with open(csv_path, "w", encoding="utf-8") as f:
                f.write(csv_text)

            # 1. Dry-run must not create DB or write rows
            ec._AUX_DDL_ENSURED_TARGETS.clear()
            rc = bfx.main(["--csv", csv_path, "--local-db", db_path])
            self.assertEqual(rc, 0)
            self.assertFalse(os.path.exists(db_path))

            # 2. Apply writes 2 rows
            ec._AUX_DDL_ENSURED_TARGETS.clear()
            rc = bfx.main(["--csv", csv_path, "--local-db", db_path, "--apply", "--batch-size", "50"])
            self.assertEqual(rc, 0)
            self.assertTrue(os.path.exists(db_path))

            conn = sqlite3.connect(db_path)
            cnt = conn.execute("SELECT COUNT(*) FROM eod_fx_daily").fetchone()[0]
            conn.close()
            self.assertEqual(cnt, 2)

            # 3. Re-running diff finds 0 rows_to_write (idempotent)
            parsed = bfx.parse_fx_csv(csv_path)
            existing, rows_read = bfx.fetch_existing_fx_bounded(
                parsed["min_date"], parsed["max_date"], db_path=db_path
            )
            diff = bfx.compute_fx_diff(parsed["rows"], existing)
            self.assertEqual(rows_read, 2)
            self.assertEqual(len(diff["unchanged_rows"]), 2)
            self.assertEqual(len(diff["rows_to_write"]), 0)

    def test_turso_pipeline_list_and_dict_responses(self):
        list_select_resp = [
            {
                "type": "ok",
                "response": {
                    "type": "execute",
                    "result": {
                        "cols": [
                            {"name": "trade_date"},
                            {"name": "currency"},
                            {"name": "bill_buy"},
                            {"name": "transfer_buy"},
                            {"name": "sell"},
                        ],
                        "rows": [[
                            {"type": "text", "value": "2026-12-17"},
                            {"type": "text", "value": "USD"},
                            {"type": "float", "value": 33.7856},
                            {"type": "float", "value": 33.8643},
                            {"type": "float", "value": 34.1814},
                        ]],
                    },
                },
            },
            {"type": "ok", "response": {"type": "close"}},
        ]
        with mock.patch.object(bfx, "execute_pipeline", return_value=list_select_resp):
            existing, rows_read = bfx.fetch_existing_fx_bounded(
                "2026-12-01", "2026-12-17", pipeline_url="https://db/v2/pipeline", auth_token="tok"
            )
        self.assertEqual(rows_read, 1)
        self.assertAlmostEqual(existing["2026-12-17"]["sell"], 34.1814)

        with mock.patch.object(bfx, "execute_pipeline", return_value={"results": list_select_resp}):
            existing_dict, rows_read_dict = bfx.fetch_existing_fx_bounded(
                "2026-12-01", "2026-12-17", pipeline_url="https://db/v2/pipeline", auth_token="tok"
            )
        self.assertEqual(rows_read_dict, 1)
        self.assertAlmostEqual(existing_dict["2026-12-17"]["bill_buy"], 33.7856)

        list_upsert_resp = [
            {"type": "ok", "response": {"type": "execute", "result": {"affected_row_count": 1}}},
            {"type": "ok", "response": {"type": "close"}},
        ]
        row = {
            "trade_date": "2026-12-17",
            "currency": "USD",
            "bill_buy": 33.7856,
            "transfer_buy": 33.8643,
            "sell": 34.1814,
            "source": "BOT_CSV_BACKFILL",
            "updated_at": "2026-12-18 10:00:00",
        }
        with (
            mock.patch.object(bfx, "ensure_auxiliary_ddl"),
            mock.patch.object(bfx, "execute_pipeline", return_value=list_upsert_resp),
        ):
            written = bfx.apply_fx_upsert(
                [row], batch_size=50, pipeline_url="https://db/v2/pipeline", auth_token="tok"
            )
        self.assertEqual(written, 1)


class TestPerProcessDdlGuardAndNonBlockingCollectors(unittest.TestCase):
    def test_per_process_ddl_guard_runs_once_per_target(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "ddl.db")
            ec._AUX_DDL_ENSURED_TARGETS.clear()
            self.assertTrue(ec.ensure_auxiliary_ddl(db_path, db_path=db_path))
            self.assertFalse(ec.ensure_auxiliary_ddl(db_path, db_path=db_path))

    def test_non_blocking_fetchers_skip_on_error_without_retry(self):
        sess = mock.MagicMock()
        sess.get.side_effect = RuntimeError("network down")
        self.assertIsNone(ec.fetch_bot_fx_daily(datetime.date(2026, 12, 18), session=sess))
        self.assertEqual(sess.get.call_count, 1)

        sess2 = mock.MagicMock()
        resp = mock.MagicMock()
        resp.status_code = 503
        sess2.get.return_value = resp
        self.assertEqual(ec.fetch_set_investor_types_daily(datetime.date(2026, 12, 18), session=sess2), [])
        self.assertEqual(sess2.get.call_count, 1)

    def test_auxiliary_daily_collection_respects_start_date_and_writes_target_date(self):
        before = ec.run_auxiliary_daily_collection(datetime.date(2026, 12, 17))
        self.assertEqual(before["skipped"], "before_start_date")

        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = os.path.join(tmpdir, "aux.db")
            ec._AUX_DDL_ENSURED_TARGETS.clear()
            fx_mock = {
                "trade_date": "2026-12-18",
                "currency": "USD",
                "bill_buy": 33.80,
                "transfer_buy": 33.88,
                "sell": 34.20,
                "source": "BOT_DAILY_CSV",
                "updated_at": "2026-12-18 18:00:00",
            }
            set_mock = [
                {
                    "trade_date": "2026-12-18",
                    "investor_type": "Foreign Investors",
                    "buy_val": 1000.0,
                    "sell_val": 800.0,
                    "net_val": 200.0,
                    "source": "SET_API",
                    "updated_at": "2026-12-18 18:00:00",
                }
            ]
            with (
                mock.patch.object(ec, "fetch_bot_fx_daily", return_value=fx_mock),
                mock.patch.object(ec, "fetch_set_investor_types_daily", return_value=set_mock),
            ):
                res = ec.run_auxiliary_daily_collection(datetime.date(2026, 12, 18), db_path=db_path)

            self.assertEqual(res["fx_rows"], 1)
            self.assertEqual(res["set_inv_rows"], 1)
            conn = sqlite3.connect(db_path)
            fx_cnt = conn.execute("SELECT COUNT(*) FROM eod_fx_daily WHERE trade_date='2026-12-18'").fetchone()[0]
            set_cnt = conn.execute("SELECT COUNT(*) FROM set_investor_types_daily WHERE trade_date='2026-12-18'").fetchone()[0]
            conn.close()
            self.assertEqual(fx_cnt, 1)
            self.assertEqual(set_cnt, 1)


if __name__ == "__main__":
    unittest.main()
