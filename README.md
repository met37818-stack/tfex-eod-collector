# tfex-eod-collector

ระบบดึงข้อมูลสิ้นวัน (**EOD**) ของตลาด TFEX SET50 Futures / Options, ดอกเบี้ยอ้างอิง BOT THOR, คำนวณ Black-76 Greeks, เก็บข้อมูลเสริม FX & SET Investor Types และดูแลการล้างข้อมูลเก่า (Tiered Intraday Retention) ลงฐานข้อมูล **Turso (libSQL)** พร้อมแจ้งเตือนสรุปทาง Telegram

---

## 1. โครงสร้างโปรเจกต์ (Project Structure)

```text
tfex-eod-collector/
├── .github/workflows/
│   ├── collect_eod.yml         # Workflow ดึงข้อมูล EOD (workflow_dispatch + external trigger)
│   └── tests.yml               # CI: Python 3.11, python -m pytest -q (95 tests)
├── .env.example                # ตัวอย่างตัวแปรแวดล้อม (ห้าม commit .env)
├── requirements.txt            # Runtime deps (pin tfex-common ที่ 281d4253...)
├── requirements-dev.txt        # + openpyxl==3.1.5, pytest==9.2.0
├── eod_collector.py            # ตัวเก็บข้อมูล EOD หลัก + retention guard + Telegram alert
├── greeks_engine.py            # Black-76 IV/Greeks engine (รันผ่าน pipeline หรือ standalone)
├── backfill_from_excel.py      # นำเข้าข้อมูล EOD ย้อนหลังจาก historical_eod.xlsx (Turso เท่านั้น)
├── backfill_fx_usd_csv.py      # นำเข้าข้อมูลอัตราแลกเปลี่ยน USD ย้อนหลังจาก CSV ธปท.
├── test_eod_collector.py       # Unit tests หลัก (88 tests)
└── test_fx_and_set_investor.py # Unit tests สำหรับ FX & SET Investor (7 tests)
```

> **Dependencies สำคัญ:** `requests==2.34.2`, `beautifulsoup4==4.15.0`, `soupsieve==4.1.3`, `pytz==2026.6` และ `tfex-common @ git+https://github.com/met37818-stack/tfex-common.git@281d4253e718325d55f560632c3380c39f502446`

---

## 2. ข้อมูลที่จัดเก็บ (Database Schema: 9 ตาราง + 9 Indexes)

### 2.1 ตารางหลัก 7 ตาราง (`DDL_STATEMENTS`)

| ตาราง | Primary Key | คอลัมน์สำคัญ |
|---|---|---|
| `eod_investor_types` | `(trade_date, category)` | `inst_long/short/net`, `foreign_long/short/net`, `local_long/short/net`, `total_volume`, `created_at` |
| `eod_market_stats` | `(trade_date, market_id, instrument_id)` | `open`, `high`, `low`, `settlement_price`, `chg`, `pct_chg`, `volume`, `oi`, `created_at` |
| `eod_futures_series` | `(trade_date, series)` | `open`, `high`, `low`, `close`, `settlement_price`, `chg`, `pct_chg`, `volume`, `oi`, `created_at` |
| `eod_options_series` | `(trade_date, symbol)` | `series`, `option_type`, `strike`, `open`, `high`, `low`, `close`, `settlement_price`, `chg`, `pct_chg`, `volume`, `oi`, `created_at` |
| `eod_thor_rates` | `(trade_date)` | `thor_rate`, `thor_1m_avg`, `thor_3m_avg`, `thor_6m_avg`, `created_at` |
| `eod_telegram_log` | `(trade_date)` | `notified_at_bkk`, `message_snippet` |
| `eod_options_greeks` | `(trade_date, symbol)` | ครบ 17 คอลัมน์: `trade_date`, `symbol`, `series`, `option_type`, `strike`, `underlying_futures`, `dte`, `thor_rate`, `iv`, `delta`, `gamma`, `theta`, `vega`, `vanna`, `charm`, `open_interest`, `updated_at_bkk` |

**Performance Indexes (9 indexes):**
`idx_eod_futures_series_ser_date`, `idx_eod_investor_types_cat_date`, `idx_eod_options_series_date_ser`, `idx_eod_options_series_ser_date`, `idx_eod_options_series_sym_date`, `idx_eod_options_greeks_date_ser`, `idx_eod_options_greeks_ser_date`, `idx_eod_options_greeks_sym_date`, `idx_eod_market_stats_inst_date`

### 2.2 ตารางเสริม 2 ตาราง (`AUXILIARY_DDL_STATEMENTS`, non-blocking)
เริ่มเก็บตั้งแต่วันที่ `2026-12-18` (single-shot timeout `10s` ไม่ retry; ถ้าดึงพลาดจะบันทึก log แต่ **ไม่ทำให้รอบหลักล้ม**):

| ตาราง | Primary Key | คอลัมน์ | แหล่งข้อมูล |
|---|---|---|---|
| `eod_fx_daily` | `(trade_date)` | `currency` (default `'USD'`), `bill_buy`, `transfer_buy`, `sell`, `source`, `updated_at` | BOT Daily FX CSV (`EXG_RATE_EN.CSV`, `source="BOT_DAILY_CSV"`) |
| `set_investor_types_daily` | `(trade_date, investor_type)` | `buy_val`, `sell_val`, `net_val`, `source`, `updated_at` | SET Investor Types JSON API (`source="SET_API"`) |

---

## 3. การตั้งค่า Environment Variables

คัดลอก `.env.example` เป็น `.env` (ห้าม commit `.env`):

| ตัวแปร | บังคับ | รายละเอียด |
|---|---|---|
| `TURSO_DATABASE_URL` | ใช่ (เมื่อใช้ Turso) | `libsql://<your-db>-<your-org>.turso.io` หรือ `https://...` |
| `TURSO_AUTH_TOKEN` | ใช่ (เมื่อใช้ Turso) | Read/Write JWT token จาก Turso |
| `TELEGRAM_BOT_TOKEN` | ไม่ | Bot token สำหรับแจ้งเตือนสรุปและ stale refusal |
| `TELEGRAM_CHAT_ID` | ไม่ | Chat ID ปลายทาง |

> **Fail-Closed Rule:** ถ้าตั้ง `TURSO_DATABASE_URL` หรือ `TURSO_AUTH_TOKEN` **เพียงตัวเดียว** โปรแกรม (`eod_collector.py`, `greeks_engine.py`) จะจบด้วย **exit code `1`** ทันที (ไม่ fallback ไป SQLite แบบเงียบๆ) หากไม่ตั้งทั้งคู่จึงจะใช้ SQLite ในเครื่อง (default `eod_tfex.db` หรือ `--local-db PATH`)

---

## 4. คู่มือการใช้งานทั้ง 4 สคริปต์พร้อมตัวอย่าง

### 4.1 `eod_collector.py` — ตัวเก็บข้อมูล EOD หลัก

| Flag | ความหมาย |
|---|---|
| `--force` | ข้าม holiday/weekend guard **และ** บังคับรัน Tiered Intraday Retention นอกช่วง `05:30–07:30 ICT` |
| `--notify` | ข้าม holiday/weekend guard, บังคับรัน Retention และบังคับส่ง Telegram completion alert **และจะ upsert `eod_telegram_log` เสมอหลังส่งสำเร็จ** (ทับ log ของวันนั้น) |
| `--allow-stale` | ข้าม guard exit `4` (`OPTIONS EMPTY`) และ exit `3` (`STALE`); ถ้า `opt_series` ว่างจะข้ามขั้นตอน Greeks |
| `--local-db PATH` | ระบุไฟล์ SQLite ในเครื่องเมื่อไม่ได้ตั้งค่า Turso (default `eod_tfex.db`) |

**กฎ `resolve_target_trade_date`:**
- ก่อน `09:00 ICT`: อ้างอิงวันทำการก่อนหน้า (วันจันทร์ก่อน `09:00` → วันศุกร์ `T-3`)
- ตั้งแต่ `09:00 ICT` เป็นต้นไป: อ้างอิงวันเดียวกัน
- ตรวจวันหยุดผ่าน `tfex_common.calendar.is_trading_day` (`SET_HOLIDAYS` 2026–2028 รวม 54 วัน)
- ส่งข้อมูล `opt_series`, `fut_series`, `thor_rates` แบบ **in-memory handoff** เข้า `run_eod_greeks_pipeline(..., skip_ddl=True)` เพื่อประหยัด `rows_read`

**ตาราง Exit Codes ของ `eod_collector.py`:**

| Exit Code | ความหมาย |
|---|---|
| `0` | ทำงานสำเร็จปกติ หรือข้ามวันหยุด/เสาร์-อาทิตย์ (เมื่อไม่ได้ใส่ `--force`/`--notify`) |
| `1` | ตั้งค่า Turso env ไม่ครบคู่ (ตัวใดตัวหนึ่งหาย) หรือเกิด error ที่ไม่ได้ดัก (scrape/DB/Greeks ล้มเหลว) |
| `3` | **STALE:** ไม่พบข้อมูลของ `target_date` ใน `fut_series` หรือ `opt_series` (ไม่เขียน DB และส่ง Telegram เตือน) เว้นแต่ใส่ `--allow-stale` |
| `4` | **OPTIONS EMPTY / EXCESSIVE ERRORS:** ไม่พบข้อมูล options เลย **หรือ** `fetch_error_count > discovered_count * 0.5` (>50% error) — ตรวจก่อน Date Invariant Guard และไม่เขียน DB เว้นแต่ใส่ `--allow-stale` |

**ตัวอย่างคำสั่ง:**
```bash
# รันเก็บข้อมูลลง Turso ตามปกติ
python eod_collector.py

# รันทดสอบในเครื่องลง SQLite โดยยังไม่แตะ Turso
unset TURSO_DATABASE_URL TURSO_AUTH_TOKEN
python eod_collector.py --local-db ./tmp_eod.db --force --allow-stale

# บังคับรัน + ส่งสรุป Telegram (ระวัง: จะ upsert eod_telegram_log ด้วย)
python eod_collector.py --force --notify
```

---

### 4.2 `greeks_engine.py` — Black-76 IV & Greeks (Standalone)

| Flag | ความหมาย |
|---|---|
| `--date YYYY-MM-DD` | คำนวณเฉพาะวันที่ระบุ (ถ้าไม่ใส่จะทำ 5 `trade_date` ล่าสุดใน `eod_options_series`) |
| `--local-db PATH` | ไฟล์ SQLite ในเครื่องเมื่อไม่ได้ตั้งค่า Turso (default `eod_tfex.db`) |

**กติกาคำนวณที่ล็อกไว้:**
- Pure Python stdlib Black-76, **Options ใช้ `settlement_price` เท่านั้น** (ไม่ fallback ไป `close`), Futures fallback ไป `close` ได้
- ดอกเบี้ยอ้างอิงเลือกตาม DTE ผ่าน `tfex_common.thor.select_dynamic_thor_rate`
- Bisection IV cap ที่ `1.50` (`150%`); แถวที่คำนวณไม่ได้/หมดอายุ/ไม่มีสภาพคล่องจะเขียน `NULL` (fail-loud)
- วันหมดอายุ (`dte = 0`) ใช้ floor 12 ชั่วโมง: `T_years = max(dte, 0.5) / 365.0`
- `theta` และ `charm` มีหน่วย **ต่อวันปฏิทิน (`/ 365.0`)**, `vega` มีหน่วย **ต่อ 1% IV (`* 0.01`)** และ clamp `charm` ในช่วง `[-5.0, +5.0]` เมื่อ `T <= 2/365`
- Upsert ทีละ `100` แถวแบบ change-filter (`WHERE ... IS NOT excluded.*`) และ `retry_on_read_timeout=False`

```bash
# คำนวณย้อนหลังเฉพาะวันที่กำหนด
python greeks_engine.py --date 2026-12-21

# คำนวณจาก SQLite ในเครื่อง
python greeks_engine.py --date 2026-12-21 --local-db ./tmp_eod.db
```

---

### 4.3 `backfill_from_excel.py` — นำเข้าข้อมูลย้อนหลังจาก Excel

- ต้องติดตั้ง `openpyxl` จาก `requirements-dev.txt`
- ไม่มี CLI flags; จะค้นหาไฟล์ `historical_eod.xlsx` (หรือ `historical_eod.xlsx.xlsx`) ใน directory ปัจจุบันหรือโฟลเดอร์สคริปต์อัตโนมัติ
- **บังคับใช้ Turso เท่านั้น** (`TURSO_DATABASE_URL` + `TURSO_AUTH_TOKEN`, ไม่มี local SQLite fallback; exit `1` หากขาด)
- ชีตที่รองรับ: `Investor_Futures/Call/Put`, `Market_Stats_Futures/Call/Put`, `S50[HMUZ]\d{2}`, `S50[HMUZ]\d{2}[CP]\d+`, `THOR`
- ใช้ `INSERT OR IGNORE` เป็น batch ละ `150` แถว (`retry_on_read_timeout=False`) พร้อมรายงานจำนวนแถวก่อน–หลังใน 5 ตารางหลัก

```bash
pip install -r requirements-dev.txt
python backfill_from_excel.py
```

---

### 4.4 `backfill_fx_usd_csv.py` — นำเข้าอัตราแลกเปลี่ยน USD ย้อนหลังจาก CSV ธปท.

รับไฟล์ CSV คั่นด้วย `|` (pipe-delimited) ที่ใช้วันที่ พ.ศ. ในคอลัมน์ `งวด` (เช่น `17 ธ.ค. 2569`) แล้วเขียนลง `eod_fx_daily` (`source="BOT_CSV_BACKFILL"`)

| Flag | ค่าเริ่มต้น | ความหมาย |
|---|---|---|
| `--csv PATH` | *(บังคับ)* | path ไฟล์ CSV จาก ธปท. |
| `--dry-run` | `True` (default) | แสดง diff โดยไม่เขียน DB (ชนะ `--apply` หากใส่คู่กัน) |
| `--apply` | `False` | เขียนข้อมูลจริงลง DB แบบ `ON CONFLICT(trade_date) DO UPDATE` |
| `--batch-size INT` | `50` | ขนาด batch (`1..100`, นอกช่วงคืน exit `2`) |
| `--allow-duplicates` | `False` | อนุญาต `--apply` แม้มี `trade_date` ซ้ำใน CSV (ไม่งั้นคืน exit `2`) |
| `--local-db PATH` | `eod_tfex.db` | ใช้เมื่อไม่ได้ตั้งค่า Turso |

```bash
# 1. ทดสอบดู diff ก่อน (default dry-run)
python backfill_fx_usd_csv.py --csv ./usd_fx_history.csv

# 2. เขียนจริงลง Turso หรือ SQLite
python backfill_fx_usd_csv.py --csv ./usd_fx_history.csv --apply --batch-size 50
```

---

## 5. Tiered Intraday Retention & Storage Guard

ทำงานอัตโนมัติใน `eod_collector.py` ช่วงเวลา **`05:30–07:30 ICT`** (หรือเมื่อระบุ `--force` / `--notify`):
- **Tier 1:** ลบ `options_snapshots` ที่เก่ากว่า **14 วัน**
- **Tier 2:** ลบ `futures_snapshots` และ `spot_snapshots` ที่เก่ากว่า **90 วัน**
- **Tier 3:** **เก็บถาวร** ตาราง `eod_*` และ `daily_realized_vol` ทั้งหมด
- ลบแบบ chunked `rowid` ทีละ `10,000` แถว (สูงสุด `500` batches) และรายงานขนาด DB เทียบโควตาฟรี `5120 MB` (เตือนเมื่อ `>= 80%`)

---

## 6. GitHub Actions, ความปลอดภัย และ Testing

- **`.github/workflows/collect_eod.yml`:**
  - Trigger: **`workflow_dispatch` เท่านั้น** (รับ `force_run`, `allow_stale`; ลบ native `schedule:` เพื่อคุมจังหวะจากภายนอก)
  - ช่วง **`14:00–18:59 UTC` (`21:00–01:59 ICT`)**: เปิด `--allow-stale` อัตโนมัติสำหรับรอบ warm-up
  - `permissions: contents: read`, `concurrency: collect-tfex-eod` (`cancel-in-progress: false`), `timeout-minutes: 5`
  - Actions pinned ด้วย 40-char SHA, `persist-credentials: false`, และเมื่อ job ล้มเหลว/ถูกยกเลิกจะส่ง Telegram fallback โดยส่ง token ผ่าน `curl -K -`ทาง stdin (ไม่โผล่ใน `argv`)
- **ความปลอดภัยเพิ่มเติม:** `retry_on_read_timeout=False` บน writes, redact Turso URL/token ใน log, ตรวจ host `https://app.bot.or.th` ก่อน POST ฟอร์ม THOR, HTML escape ในข้อความ Telegram
- **การทดสอบ (CI `tests.yml` — Python 3.11):**

```bash
pip install -r requirements-dev.txt
python -m pytest -q   # 95 tests (test_eod_collector.py: 88, test_fx_and_set_investor.py: 7)
```
