# Data-quality findings: MarketSim Milestone 1

Graded deliverable: each problem we found in the raw files, how we detected it, and what we decided.
Each roadmap task adds the findings it confirms in the notebooks, so this file grows task by task.

Starting point: the initial full-data profile in [`../data_problems.md`](../data_problems.md) and
[`../reports/`](../reports/). A finding moves here once its task has re-checked it in
`notebooks/01_each_table.ipynb` or `notebooks/02_connect_tables.ipynb`.

Counts come from a full scan of `data/raw/`. Findings can overlap, so their counts must not be added up;
the rejects table gives one reason per row.

## Format

Every finding has an ID (a letter for its file, then a number) and four parts:

- **Evidence:** what was found, with counts.
- **Detected by:** the check that found it, and the notebook section it lives in.
- **Decision:** what the pipeline does about it, ending in a reject reason (`ENUM`) or a non-fatal flag (`flag:NAME`).
- **Rows affected:** the count after the decision.

## exchange_calendar.csv (T2)

Checked and found correct: one row per weekday from 2025-01-02 to 2025-07-01 (129 rows, unique dates,
no gaps, no weekends), one time zone (`America/New_York`), and session times filled on exactly the
124 trading days. The empty session times on the 5 closed days and the 123 empty notes are expected.
Detected by: `notebooks/01_each_table.ipynb`, section 1, "Profile". The file has no defects; the three
findings below are facts the later checks depend on.

### CAL-1. Five exchange holidays
- **Evidence:** `is_trading_day = false` on 2025-01-20, 2025-02-17, 2025-04-18, 2025-05-26 and 2025-06-19. Only 2025-01-20 has the generic note "Exchange holiday"; the others name the holiday.
- **Detected by:** value counts of `is_trading_day`, and listing every row with a note.
- **Decision:** the calendar is the authority (§3.3). Any bar on these dates is `OUTSIDE_SESSION` (T12), and they expect 0 bars (`session_minutes = 0`).
- **Rows affected:** 5 calendar rows; the bars on these dates are counted in T12.

### CAL-2. One early close
- **Evidence:** 2025-04-17 trades 09:30 to 13:00, 210 minutes, against 09:30 to 16:00 (390 minutes) on the other 123 trading days. Its note is "early close".
- **Detected by:** grouping trading days by (`session_open`, `session_close`).
- **Decision:** that day's own close applies: a bar starting at 13:00 or later is `OUTSIDE_SESSION` (T12), and it expects 210 bars per security (T17).
- **Rows affected:** 1 calendar row.

### CAL-3. The calendar runs one day past the batch window
- **Evidence:** the last date is 2025-07-01, while the batch bars cover 2025-01-02 to 2025-06-30.
- **Detected by:** the date range of the calendar against the window in `sim_runs.json`.
- **Decision:** kept. §3.3 lists it as the stream day used in Milestone 2; no batch bar is expected on it.
- **Rows affected:** 1 calendar row.

## symbols.csv (T3)

Checked and found correct: every id matches `SEC` plus 3 digits, no value has spaces around it, tickers
and company names are unique once letter case is ignored, and all share counts are positive whole
millions. Detected by: `notebooks/01_each_table.ipynb`, section 2, "Profile".

### SYM-1. Security SEC009 appears twice
- **Evidence:** 31 rows but 30 distinct `security_id`s. The two `SEC009` rows differ only in letter case: `ISTK` / `Iston Therapeutics` and `istk` / `ISTON THERAPEUTICS`. Every other field is identical.
- **Detected by:** key uniqueness on `security_id`, then comparing the two rows field by field.
- **Decision:** upper-case the ticker, then keep the copy that needed no fixing (`ISTK`, `Iston Therapeutics`) and drop the other, after checking that the copies agree on everything except letter case. Without this, a join on `security_id` would double every ISTK bar.
- **Rows affected:** 1 row dropped (row 31 of the file, 30 of the data).

### SYM-2. A sector outside the documented list
- **Evidence:** MARB (`SEC013`) has sector `Information Technology`. §3.1 allows only Technology, Financials, Healthcare, Energy, Industrials and Consumer, so the file shows 7 sectors instead of 6.
- **Detected by:** comparing `sector` with the six allowed values.
- **Decision:** map `Information Technology` to `Technology`. Any other unknown sector stops the cleaning.
- **Rows affected:** 1 row.

### SYM-3. Three companies list or delist inside the window
- **Evidence:** CELK (`SEC029`) lists on 2025-03-03 and DOVV (`SEC030`) on 2025-05-12. YARL (`SEC025`) has `delisting_date` 2025-04-30, the first day it is no longer listed, so its last listed day is 2025-04-29.
- **Detected by:** listing and delisting dates against the window 2025-01-02 to 2025-06-30.
- **Decision:** kept as they are. They decide which companies are expected to have bars on each day (T17); a bar outside a company's listed period is `UNKNOWN_SYMBOL` (T11).
- **Rows affected:** 3 rows.

## symbol_history.csv (T4)

Checked and found correct: 3 changes, no empty fields, no repeated (`security_id`, `change_type`,
`effective_date`), only the three allowed change types, every company present in `symbols.csv`, every
effective date a trading day inside the window, and every value valid for its type. Detected by:
`notebooks/01_each_table.ipynb`, section 3, "Profile".

### HIS-1. Ticker ORBT is renamed ORBX on 2025-03-17
- **Evidence:** `SEC017`, change `ticker`, `ORBT` to `ORBX`, effective 2025-03-17. `symbols.csv` holds only `ORBX`, the end-of-window ticker.
- **Detected by:** comparing each change with the value `symbols.csv` holds for that company.
- **Decision:** bars dated before 2025-03-17 carry `ORBT`, which `symbols.csv` does not contain. A plain join on the ticker would wrongly reject them as `UNKNOWN_SYMBOL`, so T11 matches each bar to the ticker valid on its own date.
- **Rows affected:** 1 history row; the ORBT bars are counted in T7 and T11.

### HIS-2. symbols.csv and the history disagree on VALX's sector
- **Evidence:** `SEC022` (VALX) moves from `Energy` to `Technology` on 2025-05-01, so its end-of-window sector is Technology. `symbols.csv`, which §3.1 says holds end-of-window values, still says `Energy`. For the other two changes, `symbols.csv` does hold the new value.
- **Detected by:** the same comparison with `symbols.csv`.
- **Decision:** the history wins: VALX is Energy until 2025-04-30 and Technology from 2025-05-01 (D-T4-3, applied in T11).
- **Rows affected:** 1 history row, 1 company.

### HIS-3. JORV's share count doubles on 2025-04-01
- **Evidence:** `SEC010` (JORV), change `shares_outstanding`, 207,000,000 to 414,000,000, effective 2025-04-01: exactly twice as many shares.
- **Detected by:** reading the change, then comparing old and new values.
- **Decision:** doubling the shares is what a 2-for-1 stock split does. No change here; T6 confirms the split in `events.json`, and T14 uses it to make prices comparable across the date.
- **Rows affected:** 1 history row.

## sim_runs.json (T5)

Checked and found correct: the file is a list of objects with the same seven keys, every run has the
window 2025-01-02 to 2025-06-30 and a universe of 30 stocks plus a cap-weighted `INDEX` starting at 1000,
the climate states are always calm, normal, stressed, and every row of every transition matrix sums
to 1. Detected by: `notebooks/01_each_table.ipynb`, section 4, "Profile".

### RUN-1. RUN-2025B appears twice
- **Evidence:** 4 objects but 3 runs. Objects 1 and 3 share the key (`RUN-2025B`, `1.4.1`) and every setting; only `created_at` differs: 2025-07-02T08:00:00+02:00 and 2025-07-03T11:20:00+02:00.
- **Detected by:** key uniqueness on (`run_id`, `config_version`), then comparing the copies field by field with lists turned into text.
- **Decision:** keep the latest export (object 3) and drop the other. Copies may differ only in `created_at`; any other difference stops the cleaning. Without this, a join on `run_id` would double every RUN-2025B bar.
- **Rows affected:** 1 object dropped.

### RUN-2. RUN-2025C's sigma_annual is 18
- **Evidence:** `parameters.volatility.sigma_annual` is 0.18 in RUN-2025A and RUN-2025B and 18 in RUN-2025C. As a fraction, 18 would mean a yearly volatility of 1,800%, about $113 a day on a $100 stock.
- **Detected by:** comparing each parameter across runs, and a range check (a yearly volatility above 1 is not plausible).
- **Decision:** read values above 1 as percents: `sigma_annual` = 0.18, with the delivered 18 kept in `sigma_annual_raw` and the flag `SIGMA_PERCENT_UNITS`. Milestone 2 can confirm it against RUN-2025C's measured volatility.
- **Rows affected:** 1 run.

### RUN-3. created_at uses a +02:00 clock
- **Evidence:** every `created_at` ends in `+02:00`: neither the exchange's New York time nor UTC.
- **Detected by:** listing the `created_at` values.
- **Decision:** read each value with its own offset and store it in UTC as `created_at_utc`. Nothing is lost, because the offset is part of the text.
- **Rows affected:** 4 objects (3 runs after RUN-1).

### Not defects: the runs are configured differently on purpose
RUN-2025B has `news_memory.alpha` 0.33, `gamma` 0 and both intraday boosts at 0; RUN-2025C has a different
transition matrix. §6 says the runs were configured differently on purpose, so these values are kept as
delivered.

## events.json (T6)

Checked and found correct: 62 events (60 earnings, 1 split, 1 halt) with unique ids, each with exactly
the `details` field of its type; every time is on a trading day, and every written offset equals New
York's offset on that date (−05:00 until 2025-03-09, −04:00 after, because of daylight saving time).
Every ticker belongs to a known company and is the ticker valid on its date: SEC017's event on
2025-03-12 says ORBT and its event on 2025-04-30 says ORBX. Detected by: `notebooks/01_each_table.ipynb`,
section 5, "Profile".

### EVT-1. JORV splits 2-for-1 on 2025-04-01
- **Evidence:** `EV0032`, type `split`, JORV, 2025-04-01T09:30:00-04:00, ratio `2:1`. It matches HIS-3: JORV's shares double from 207,000,000 to 414,000,000 on the same day.
- **Detected by:** listing the events that are not earnings, then comparing with `symbol_history.csv`.
- **Decision:** the ratio is stored as `split_ratio = 2.0`. Prices before 2025-04-01 are on a different scale from prices after it; T14 builds `adj_factor` and `adj_close` from this event.
- **Rows affected:** 1 event; JORV's bars before the split in every run (counted in T14).

### EVT-2. GALR is halted for 45 minutes on 2025-02-12
- **Evidence:** `EV0012`, type `halt`, GALR, 2025-02-12T11:00:00-05:00, `duration_minutes` 45: no trading from 11:00 to 11:44.
- **Detected by:** the same listing of non-earnings events.
- **Decision:** not a defect. The 45 halted minutes are removed from GALR's expected bars that day (T17), so their absence does not count as missing data.
- **Rows affected:** 1 event; 45 expected minutes per run.

### EVT-3. Three earnings events for companies not listed that day
- **Evidence:** `EV0016` CELK on 2025-02-14 (listed from 2025-03-03), `EV0021` DOVV on 2025-03-06 (listed from 2025-05-12), and `EV0055` YARL on 2025-05-30 (delisted from 2025-04-30).
- **Detected by:** matching each event's ticker to its company, current or former ticker, and comparing the event date with the company's listing period from `symbols.csv`.
- **Decision:** a company cannot announce earnings while it is not on the exchange, so each gets the candidate reason `UNKNOWN_SYMBOL`, the same rule as for bars (§4). T13 moves them to the rejects table, pointing to `events.json` and their position in the list. They do not affect the bars.
- **Rows affected:** 3 events.

## bars_1m.parquet (T7, T8)

## vendor_daily.csv (T9)

## Across tables (T10 to T17)
