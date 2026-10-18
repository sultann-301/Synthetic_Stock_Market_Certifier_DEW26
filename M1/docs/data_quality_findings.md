# Data-quality findings: MarketSim Milestone 1

Each problem we found in the seven raw files, how we detected it, what we decided, and how many rows it
affected, grouped by file, then the findings that only appear when the tables are joined. Every count comes
from a full scan of `data/raw/` in `notebooks/01_each_table.ipynb`, and the same numbers come out of
`python -m marketsim.pipeline`. The starting point was the initial profile in
[`../data_problems.md`](../data_problems.md) and [`../reports/`](../reports/); the table at the end shows where
each of its problems went.

## Format

Every finding has an ID (letters for its file or step, then a number) and four parts:

- **Evidence:** what was found, with counts.
- **Detected by:** the check that found it, and the notebook section it lives in.
- **Decision:** what the pipeline does about it: a reject reason from §4 (`ENUM`), a non-fatal flag
  (`flag:NAME`), or why the data is kept as it is.
- **Rows affected:** the final count, after deduplication and the §4 order give each rejected row one reason.

Findings can overlap (a bar can be both a later copy and outside the session), so their counts must not be
added up; the rejects table gives each row one reason, totalled under "Final reject counts".

## Index

| ID | Problem | Decision | Rows affected (final) |
|---|---|---|---|
| CAL-1 | Five exchange holidays | The calendar is the authority: bars on them are `OUTSIDE_SESSION`; they expect 0 bars | 5 days; 11,346 bars on 20 January (SES-1), none on the others |
| CAL-2 | One early close, 17 April at 13:00 | That day's own close applies | 1 day; 5,415 bars after 13:00 (SES-2) |
| CAL-3 | The calendar runs one day past the batch window | Kept: the Milestone 2 stream day | 1 day |
| SYM-1 | SEC009 listed twice, differing only in letter case | Keep the copy that needed no fixing | 1 row dropped |
| SYM-2 | Sector `Information Technology`, outside the six allowed | Mapped to Technology | 1 row |
| SYM-3 | Three companies list or delist inside the window | Kept; they decide the expected days and symbol validity | 3 companies; no bar outside its listed period, 3 events (EVT-3) |
| HIS-1 | ORBT renamed ORBX on 17 March | Each bar matched to the ticker valid on its date | 59,061 ORBT bars resolve to SEC017 (58,435 accepted) |
| HIS-2 | `symbols.csv` and the history disagree on VALX's sector | The history wins | 1 company |
| HIS-3 | JORV's share count doubles on 1 April | The split's footprint, used in T14 | 1 company |
| RUN-1 | RUN-2025B exported twice | Keep the latest export | 1 object dropped |
| RUN-2 | RUN-2025C's `sigma_annual` is 18 | Assumed percentage units (0.18); raw kept; `flag:SIGMA_PERCENT_UNITS` | 1 run |
| RUN-3 | `created_at` written in +02:00 | Read with its offset, stored in UTC | 4 objects |
| EVT-1 | JORV splits 2-for-1 on 1 April | `split_ratio` 2.0, which drives the price adjustment | 1 event; 71,975 bars adjusted (ADJ-1) |
| EVT-2 | GALR halted 45 minutes on 12 February | The halted minutes are not expected | 1 event; 3 company-days expect 345 bars |
| EVT-3 | Earnings events for companies not listed that day | `UNKNOWN_SYMBOL` | 3 events rejected |
| BAR-1 | Unknown run `RUN-TEST` | `UNKNOWN_RUN` | 260 bars rejected |
| BAR-2 | Unknown ticker `ZZZT` | `UNKNOWN_SYMBOL` | 392: 390 `UNKNOWN_SYMBOL`, 2 `DUPLICATE_BAR` |
| BAR-3 | `ts` written in different ways; 425 texts are not valid times | Each format parsed explicitly; `MALFORMED_TIMESTAMP` | 425 bars rejected |
| BAR-4 | Empty `close` | `MISSING_REQUIRED_FIELD`, never filled | 854: 850 `MISSING_REQUIRED_FIELD`, 4 under a higher reason |
| BAR-5 | `high` below `low` | `INVALID_OHLC`, never swapped | 1,282: 1,272 `INVALID_OHLC`, 10 under a higher reason |
| BAR-6 | Negative volume | `INVALID_NUMERIC_RANGE` | 853: 846 `INVALID_NUMERIC_RANGE`, 7 under a higher reason |
| BAR-7 | Repeated (run, ticker, `ts`) text | A first look; decided on the parsed minute (DUP-1) | 15,120 on the raw text; 14,913 after parsing |
| BAR-8 | Not every company-day has 390 minutes | Outside-session bars rejected; missing minutes not filled | 4,350 expected bars not accepted (completeness 0.998975) |
| BAR-9 | Placeholder text `31/03/2025 10:15` | `MALFORMED_TIMESTAMP` | 159 bars rejected |
| VEN-1 | 95 company-days missing at the vendor | Not filled; reported as `missing_at_vendor` | 95 days |
| VEN-2 | FENM's vendor volume on another scale | Hundreds of shares (REC-5); compared in that unit | 364 vendor rows |
| VEN-3 | JORV's vendor prices do not jump on the split | Already split-adjusted (REC-4); compared adjusted | 181 vendor rows |
| REF-1 | Runs and companies resolved as of each date | Unknowns flagged, then rejected; the history wins | 260 `UNKNOWN_RUN` and 390 `UNKNOWN_SYMBOL` bars, 3 events |
| TIME-1 | One time convention; late arrivals | Late bars kept; `flag:LATE` | 34,896 late; 21,199 of them accepted |
| SES-1 | Run A trades through the 20 January holiday | `OUTSIDE_SESSION` | 11,346: 11,306 `OUTSIDE_SESSION`, 40 `DUPLICATE_BAR` |
| SES-2 | Run B trades after the 17 April early close | `OUTSIDE_SESSION` | 5,415: 5,398 `OUTSIDE_SESSION`, 17 `DUPLICATE_BAR` |
| SES-3 | ARVT trades before the open | `OUTSIDE_SESSION` | 60 bars rejected |
| DUP-1 | Later copies of a minute already received | Keep the earliest; the rest `DUPLICATE_BAR` | 14,913 bars rejected |
| ADJ-1 | JORV's prices halve on the split day | `adj_factor` and `adj_close`; raw prices unchanged | 71,975 bars at factor 0.5 |
| QF-1 | Non-fatal issues left on accepted bars | `flag:LATE`, `flag:RESENT`, `flag:RESENT_CHANGED` | 21,199, 14,840 and 2,125 bars |
| REC-1 | The vendor's day includes minutes we rejected or never received | Kept as mismatches | 3,493 days |
| REC-2 | The vendor runs past run B's 17 April early close | Kept as mismatches | 30 days |
| REC-3 | The vendor's close is 1 to 5 cents off | Vendor errors; kept as mismatches | 32 days |
| REC-4 | The vendor split-adjusts JORV | Compared split-adjusted | 181 days |
| REC-5 | The vendor writes FENM's volume in hundreds | Compared in the vendor's unit | 364 days |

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
- **Rows affected:** 5 calendar rows. Only 20 January has bars: 11,346 in run A (SES-1); the other four holidays have none.

### CAL-2. One early close
- **Evidence:** 2025-04-17 trades 09:30 to 13:00, 210 minutes, against 09:30 to 16:00 (390 minutes) on the other 123 trading days. Its note is "early close".
- **Detected by:** grouping trading days by (`session_open`, `session_close`).
- **Decision:** that day's own close applies: a bar starting at 13:00 or later is `OUTSIDE_SESSION` (T12), and it expects 210 bars per security (T17).
- **Rows affected:** 1 calendar row; 5,415 run B bars from 13:00 on (SES-2), and 210 expected bars per company that day.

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
- **Rows affected:** 3 companies. No bar falls outside its company's listed period; 3 events do (EVT-3). The expected company-days follow the listing dates (10,926 in all).

## symbol_history.csv (T4)

Checked and found correct: 3 changes, no empty fields, no repeated (`security_id`, `change_type`,
`effective_date`), only the three allowed change types, every company present in `symbols.csv`, every
effective date a trading day inside the window, and every value valid for its type. Detected by:
`notebooks/01_each_table.ipynb`, section 3, "Profile".

### HIS-1. Ticker ORBT is renamed ORBX on 2025-03-17
- **Evidence:** `SEC017`, change `ticker`, `ORBT` to `ORBX`, effective 2025-03-17. `symbols.csv` holds only `ORBX`, the end-of-window ticker.
- **Detected by:** comparing each change with the value `symbols.csv` holds for that company.
- **Decision:** bars dated before 2025-03-17 carry `ORBT`, which `symbols.csv` does not contain. A plain join on the ticker would wrongly reject them as `UNKNOWN_SYMBOL`, so T11 matches each bar to the ticker valid on its own date.
- **Rows affected:** 1 history row; all 59,061 ORBT bars resolve to SEC017, and 58,435 of them are accepted (the rest are rejected for other reasons).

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
- **Evidence:** `parameters.volatility.sigma_annual` is 0.18 in RUN-2025A and RUN-2025B and 18 in RUN-2025C. As a fraction, 18 would mean a yearly volatility of 1,800%; this is extreme but not mathematically impossible.
- **Detected by:** comparing each parameter across runs; the difference suggests a possible unit inconsistency, but does not prove one.
- **Decision:** assume RUN-2025C's 18 is expressed in percentage units and normalize it to `sigma_annual` = 0.18. The delivered 18 stays in `sigma_annual_raw`, with the flag `SIGMA_PERCENT_UNITS`. This interpretation remains unconfirmed; measured volatility in Milestone 2 can provide further evidence.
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
- **Rows affected:** 1 event; 71,975 JORV bars before the split get `adj_factor` 0.5 (ADJ-1).

### EVT-2. GALR is halted for 45 minutes on 2025-02-12
- **Evidence:** `EV0012`, type `halt`, GALR, 2025-02-12T11:00:00-05:00, `duration_minutes` 45: no trading from 11:00 to 11:44.
- **Detected by:** the same listing of non-earnings events.
- **Decision:** not a defect. The 45 halted minutes are removed from GALR's expected bars that day (T17), so their absence does not count as missing data.
- **Rows affected:** 1 event; 45 fewer expected minutes on GALR's day in each run, so 3 company-days expect 345 bars. No GALR bar falls inside the halt.

### EVT-3. Three earnings events for companies not listed that day
- **Evidence:** `EV0016` CELK on 2025-02-14 (listed from 2025-03-03), `EV0021` DOVV on 2025-03-06 (listed from 2025-05-12), and `EV0055` YARL on 2025-05-30 (delisted from 2025-04-30).
- **Detected by:** matching each event's ticker to its company, current or former ticker, and comparing the event date with the company's listing period from `symbols.csv`.
- **Decision:** a company cannot announce earnings while it is not on the exchange, so each is rejected as `UNKNOWN_SYMBOL`, the same rule as for bars (§4), in the rejects table with `events.json` and its position in the list. They do not affect the bars.
- **Rows affected:** 3 events rejected (source rows 15, 20 and 54).

## bars_1m.parquet (T7, T8)

Checked and found correct: the Parquet schema matches §3.5 exactly (zstd compression, 5 row groups),
and the 4,276,175 rows read equal the file's metadata. Every price is positive and a whole number of
cents, no volume is 0, and receipt times run from 2025-01-02 14:31 to 2025-06-30 20:28:50 UTC.
Detected by: `notebooks/01_each_table.ipynb`, section 6, "Profile". The findings below were written
before any value was changed; their counts can overlap.

### BAR-1. Unknown run RUN-TEST: 260 rows
- **Evidence:** 260 rows with `run_id = RUN-TEST`: BELX on 2025-01-07 and 2025-01-08, 130 minutes each day. `RUN-TEST` is not in `sim_runs.json`.
- **Detected by:** comparing the distinct `run_id` values with the cleaned runs.
- **Decision:** `UNKNOWN_RUN` (flagged in T11, rejected in T13).
- **Rows affected:** 260 bars rejected as `UNKNOWN_RUN`.

### BAR-2. Unknown ticker ZZZT: 392 rows
- **Evidence:** 392 rows of `ZZZT`, all in RUN-2025A. It is no company's current or former ticker and not the index. Not problems: ORBT (59,061 rows) is SEC017's ticker before 2025-03-17, and INDEX (144,422 rows) is the market index defined in `sim_runs.json`.
- **Detected by:** comparing the distinct tickers with every ticker in `symbols.csv`, the former tickers in `symbol_history.csv`, and the index ticker.
- **Decision:** `UNKNOWN_SYMBOL` (flagged in T11, rejected in T13).
- **Rows affected:** 392 bars rejected: 390 as `UNKNOWN_SYMBOL` and 2, later copies of a ZZZT minute, as `DUPLICATE_BAR`, which ranks higher.

### BAR-3. ts is written in different ways
- **Evidence:** runs A and C write New York local time without a zone (`2025-01-02 09:30:00`); run B writes UTC with a `Z` (`2025-01-02T14:30:00Z`, the same minute). Three kinds of text are not valid times: `not-a-time` (115 rows), the impossible date `2025-02-30 10:00:00` (151 rows, without a `Z` even in run B), and `31/03/2025 10:15` (159 rows: one single text repeated in all three runs, the only day-first text).
- **Detected by:** replacing every digit with 9 and counting the patterns per run; parsing the date part of every ISO-shaped text.
- **Decision:** T8 parses each format explicitly and checks it against `received_at`; T10 converts everything to one convention. Texts that are not valid times become `MALFORMED_TIMESTAMP`.
- **Rows affected:** 2,851,052 texts read as New York time and 1,424,849 as UTC; 425 bars rejected as `MALFORMED_TIMESTAMP` (115 unreadable, 151 impossible dates, 159 placeholders, BAR-9).

### BAR-4. close is missing: 854 rows
- **Evidence:** `close` is null in 854 rows, the only nulls in the file.
- **Detected by:** null counts per column.
- **Decision:** `MISSING_REQUIRED_FIELD`; the close is never filled in (null policy).
- **Rows affected:** 854 bars rejected: 850 as `MISSING_REQUIRED_FIELD`, 3 as `DUPLICATE_BAR` and 1 as `OUTSIDE_SESSION`.

### BAR-5. high is below low: 1,282 rows
- **Evidence:** 1,282 rows break the rule `low ≤ open, close ≤ high`, and in every one of them `high < low`. Example: ARVT, RUN-2025A, 2025-01-06 12:13, high 119.38, low 119.73.
- **Detected by:** the price-envelope test on every row with a close.
- **Decision:** `INVALID_OHLC`; the prices are never swapped, because nothing proves the swap is right.
- **Rows affected:** 1,282 bars rejected: 1,272 as `INVALID_OHLC`, 5 as `DUPLICATE_BAR` and 5 as `OUTSIDE_SESSION`.

### BAR-6. Negative volume: 853 rows
- **Evidence:** 853 rows have a volume below 0; the lowest is −47,568. No volume is 0.
- **Detected by:** a range check on `volume`.
- **Decision:** `INVALID_NUMERIC_RANGE`; the sign is never flipped.
- **Rows affected:** 853 bars rejected: 846 as `INVALID_NUMERIC_RANGE`, 5 as `OUTSIDE_SESSION` and 2 as `DUPLICATE_BAR`.

### BAR-7. Repeated (run, ticker, ts)
- **Evidence:** 30,153 rows share their (`run_id`, `ticker`, `ts`) text with another row: 15,120 extra copies. No two rows are identical in every column, because `received_at` always differs; 12,783 extra copies are identical in every value except `received_at`, and the rest also differ in a price.
- **Detected by:** `duplicated` on the raw key, then on the key plus every value.
- **Decision:** this raw count is a first look: garbage texts such as `not-a-time` group together here. Duplicates are decided on the parsed minute, keeping the earliest `received_at` (T13).
- **Rows affected:** 15,120 extra copies on the raw text; on the parsed minute, 14,913 later copies are rejected as `DUPLICATE_BAR` (DUP-1).

### BAR-8. Not every company-day has 390 minutes
- **Evidence (distinct minutes per run, ticker and day, counted from the text):** 9,659 of 10,958 company-days have 390. RUN-2025A has a full trading day on 2025-01-20, a holiday (11,346 rows). On 2025-04-17, runs A and C stop at the 13:00 early close (about 210 minutes), but run B trades 390. GALR has 345 minutes on 2025-02-12, the halt (EVT-2). 12 ARVT company-days have 5 extra minutes, 09:25 to 09:29, before the open. 3 company-days miss a block of about 25 minutes, and 1,219 miss 1 to 3 minutes.
- **Detected by:** counting distinct `ts` texts per (run, ticker, date), and comparing the dates with the calendar.
- **Decision:** bars on closed days or outside the session become `OUTSIDE_SESSION` (T12); missing minutes are not filled, and count against completeness (T17); the halt's minutes are not expected.
- **Rows affected:** 16,821 bars outside the session (SES-1 to SES-3). Of the 4,244,805 expected bars, 4,350 are not accepted, because they were rejected or never arrived: bar completeness 0.998975, with 7,387 of the 10,926 company-days complete (metric 1).

### BAR-9. The text 31/03/2025 10:15 overwrote real timestamps: 159 rows (T8)
- **Policy correction:** no maximum receipt delay is used. The exact placeholder text is flagged separately based on the sequence evidence below. Other valid timestamps remain valid even if received hours or days late. This exception is specific to this supplied pack, not a general rule against day-first dates.
- **Evidence:** the same text appears 159 times across the three runs (A 45, B 59, C 55), but those rows were received anywhere from 2025-01-02 to 2025-06-30, and 78 of them before 31 March 10:16 even existed. Every real bar arrives 0 to 2,319 s after its end. We call these 159 rows placeholder rows, because one fixed text stands in for their real time. Each placeholder row sits exactly where its ticker is missing one minute: for example, RUN-2025A ARVT has bars at 19:01, 19:02, 19:03 and 19:05 UTC on 2025-02-04, and the placeholder was received at 19:05:01, right after the missing 19:04 bar would have ended.
- **Detected by:** comparing each parsed time with its `received_at`, then listing the same ticker's bars in the minutes before the receipt.
- **Decision:** `MALFORMED_TIMESTAMP`. The true minute cannot be known for certain, so it is not guessed; the gap it leaves counts against completeness (T17). Checking times before deduplication matters: read literally, these rows would collide with the genuine 31 March 10:15 bars and, being received earlier, would replace them in T13.
- **Rows affected:** 159.

### Summary: timestamp and value flags after T8
- **Evidence:** `ts` is valid in 4,275,750 rows. 425 rows are flagged `MALFORMED_TIMESTAMP` (115 unreadable, 151 impossible dates, 159 contradicted by their receipt), 1,282 `INVALID_OHLC`, 853 `INVALID_NUMERIC_RANGE` and 854 `MISSING_REQUIRED_FIELD`. No row has two of these flags: 3,414 rows are flagged in total.
- **Detected by:** `notebooks/01_each_table.ipynb`, section 7.
- **Decision:** flags only; T13 turns them into one reject reason per row, in the order of §4.
- **Rows affected:** 3,414 bars flagged; their final reasons are in BAR-3 to BAR-6.

### Observation: RUN-2025C's prices spread much wider
RUN-2025C ranges from 4.80 to 1,483.84, against about 12 to 1,060 in runs A and B. This is not a data
error; Milestone 2's volatility metrics will measure it.

## vendor_daily.csv (T9)

Checked and found correct: 10,831 rows with no empty field and no repeated (`run_id`, `date`, `ticker`);
one row for every trading day in the window and none on closed days; every price positive and in whole
cents, every volume positive, every row within `low ≤ open, close ≤ high`. Every ticker belongs to a known
company or is the index, is the ticker valid on its date (ORBT until 2025-03-14, ORBX from 2025-03-17),
and belongs to a company listed that day. Detected by: `notebooks/01_each_table.ipynb`, section 8, "Profile".

### VEN-1. 95 company-days are missing at the vendor
- **Evidence:** 10,926 company-days are expected (every trading day in each run's window, every company listed that day, plus the index); the vendor delivers 10,831. The 95 missing are spread over 31 tickers (A 30, B 37, C 28), at most 3 for one company in one run. The vendor has no row that is not expected.
- **Detected by:** building the expected company-days from the cleaned calendar, symbols, history and runs, and comparing with an outer join.
- **Decision:** not filled. T16 reports them as "missing at the vendor"; the expected list is saved as `expected_company_days` for T16 and T17.
- **Rows affected:** 95 missing rows.

### VEN-2. FENM's volume is on a different scale
- **Evidence:** FENM's median daily volume is 9,236; the next-lowest company, BRIS, has 475,816, about 50 times more. FENM's prices look normal.
- **Detected by:** comparing median daily volume across tickers.
- **Decision:** kept as delivered. T16 confirmed the cause against our own bars: the vendor writes FENM's volume in hundreds of shares (REC-5), so the comparison uses that unit.
- **Rows affected:** FENM's 364 vendor rows (A 121, B 122, C 121).

### VEN-3. JORV's vendor prices do not jump on its split day
- **Evidence:** JORV split 2-for-1 on the morning of 2025-04-01 (EVT-1), and its raw bar prices halve that day (about 387 to about 193). The vendor shows about 193 both before and after: in RUN-2025A, close 193.36 on 31 March and open 192.84 on 1 April.
- **Detected by:** listing JORV's vendor rows around the split date.
- **Decision:** kept as delivered. T16 confirmed that the vendor's prices and volume before the split are already adjusted for it (REC-4), so the comparison uses our split-adjusted daily bars.
- **Rows affected:** 181 JORV vendor rows before 2025-04-01 (the three runs together).

## Across tables (T10 to T17)

### REF-1. Dated run and symbol resolution (T11)
- **Evidence:** the dimension has 34 rows: 33 company versions and one INDEX entry. ORBT and ORBX both resolve to SEC017 on their valid dates. VALX changes from Energy to Technology on 1 May; JORV's share count changes from 207M to 414M on 1 April.
- **Detected by:** notebook 01, section 10, using the shared `build_symbol_versions`, `resolve_symbols` and `resolve_bars` functions.
- **Decision:** flag unknown runs and unmatched ticker/date pairs without dropping any row. History wins over stale master values; dates before listing or from delisting onward do not match. Missing dates remain unassessable rather than being labelled unknown symbols.
- **Rows affected:** 260 bars rejected as `UNKNOWN_RUN` and 390 as `UNKNOWN_SYMBOL` (the other 2 ZZZT bars are `DUPLICATE_BAR`); the 425 bars with no usable date are `MALFORMED_TIMESTAMP`. 144,408 INDEX bars match; the other 14 INDEX rows are among the 425 unusable dates.
- **Other sources:** all 10,831 vendor rows resolve. Three events do not: EV0016, EV0021 and EV0055, matching the earlier lifecycle finding. All 62 events remain present.
- **Checks:** boundary tests cover rename, listing, delisting, sector and shares; INDEX and unknown runs are tested separately. Ambiguous matches fail. Source row count, order, values and earlier flags are preserved.

### TIME-1. One time convention and late arrivals (T10)
- **Evidence:** 34,896 raw bar rows arrived more than 60 seconds after their minute ended. Maximum lateness is 2,319 seconds. T8's 425 malformed timestamps have no reliable date or lateness. There are 60 pre-opening bars with negative minute numbers.
- **Detected by:** section 9 of `notebooks/01_each_table.ipynb`: convert validated UTC timestamps to the calendar's named zone; subtract the calendar opening to get the minute number; subtract bar end from receipt time to get lateness.
- **Decision:** keep late batch rows with `flag_late`; other rejection rules still apply later. Malformed times remain empty. Closed or unknown dates have no minute number; pre-open minutes stay negative for T12. These are raw counts, before T13 deduplication and rejection, not the final late-accepted metric.
- **Rows affected:** 34,896 late bars, of which 21,199 are accepted and carry `flag:LATE` (late rate 0.004999, metric 4); 425 with unknown lateness (all `MALFORMED_TIMESTAMP`); 60 pre-opening bars (SES-3).
- **Proof:** the complete notebook runs successfully. March 7 at 14:30 UTC and March 10 at 13:30 UTC both become 09:30 local and minute 0. Small tests cover 60/61-second lateness, malformed times, holidays, unknown dates and a UTC/local date change. All original columns, rows and flags remain unchanged; the three timed tables read back identically from Parquet.

### SES-1. Run A trades a full day on the 20 January holiday (T12)
- **Evidence:** 11,346 RUN-2025A bars are dated 2025-01-20, which the calendar marks as closed ("Exchange holiday"). Runs B and C have no bars that day, and the vendor has no rows for it.
- **Detected by:** looking up each bar's `trading_date` in the calendar (notebook 01, section 11).
- **Decision:** `OUTSIDE_SESSION`. The calendar is the authority on when bars may exist (§3.3), whatever the run says.
- **Rows affected:** 11,346 bars rejected: 11,306 as `OUTSIDE_SESSION` and 40, later copies, as `DUPLICATE_BAR`.

### SES-2. Run B keeps trading after the 17 April early close (T12)
- **Evidence:** the calendar closes the market at 13:00 on 2025-04-17. Runs A and C stop at 12:59, but RUN-2025B has 5,415 bars from 13:00 to 15:59.
- **Detected by:** comparing each bar's `minute_of_session` with that day's `session_minutes` (210 on 17 April).
- **Decision:** `OUTSIDE_SESSION`. A bar starting at the closing time is already after the close, because a bar is labelled by the start of its minute.
- **Rows affected:** 5,415 bars rejected: 5,398 as `OUTSIDE_SESSION` and 17 as `DUPLICATE_BAR`.

### SES-3. ARVT trades before the open (T12)
- **Evidence:** 60 ARVT bars start between 09:25 and 09:29, on 4 days in each run (20 bars per run); their `minute_of_session` is −5 to −1.
- **Detected by:** bars with a negative `minute_of_session` on a trading day.
- **Decision:** `OUTSIDE_SESSION`.
- **Rows affected:** 60 bars rejected as `OUTSIDE_SESSION`.

### Summary: the session check (T12)
- **Evidence:** 16,821 bars are outside the session (SES-1 to SES-3); 16,764 are rejected as `OUTSIDE_SESSION` and 57 as `DUPLICATE_BAR`. Checked and fine: no bar on a weekend or on a date missing from the calendar, none at or after 16:00 on a normal day, none outside 2025-01-02 to 2025-06-30, and no GALR bar inside its 45-minute halt (EVT-2). The 425 bars without a usable date cannot be checked; their flag stays empty, and they are rejected as `MALFORMED_TIMESTAMP`, which ranks higher.
- **For T13:** 114 outside bars share their run, ticker and minute with another row, and 11 also have a value problem (5 `INVALID_OHLC`, 5 `INVALID_NUMERIC_RANGE`, 1 `MISSING_REQUIRED_FIELD`). By the §4 order, a duplicate copy is `DUPLICATE_BAR`, and a value problem on an outside bar gives way to `OUTSIDE_SESSION`.
- **Proof:** `tests/test_session.py` tests 09:29, 09:30, 15:59, 16:00, the 13:00 early close, a holiday, a date missing from the calendar and a missing date. Every real bar keeps its row, values and earlier flags.

### DUP-1. 14,913 bars are later copies of a minute already received (T13)
- **Evidence:** on the parsed minute, 14,909 (run, ticker, minute) combinations arrive more than once: 14,905 twice and 4 three times, so 14,913 extra copies (T7's 15,120 was counted on the raw text, where junk such as `not-a-time` looked like repeats). No two copies are identical: the later copies arrived 5 to 2,319 seconds after the bar ended, so they are re-sends. `open` and `volume` never differ between copies; `close` differs in 2,130 minutes, `high` in 433 and `low` in 206.
- **Detected by:** `duplicated` on (`run_id`, `ticker`, `bar_start_utc`) among bars with a valid time, then comparing the copies' values (notebook 01, section 12).
- **Decision:** keep the copy with the earliest `received_at` (Appendix A) and reject the others as `DUPLICATE_BAR`, recording the kept copy's `source_row`. The data agrees with the rule: where copies disagree on `close`, the earliest copy's close equals the next minute's open in 100% of 2,121 cases, against 0.09% for the second copy. In 69 minutes the earliest copy has another problem too; it is kept as the rule says and rejected for that problem, so those minutes end with no accepted bar.
- **Rows affected:** 14,913 bars rejected as `DUPLICATE_BAR`; 14,840 first copies are accepted and carry `flag:RESENT` (QF-1); 69 minutes have no accepted bar.

### Summary: final reject counts (T13)
- **Evidence:** every one of the 4,276,175 bars is either accepted (4,240,455) or rejected with exactly one reason (35,720, 0.84%). With the 3 events from EVT-3, the rejects table has 35,723 rows.

| Reason | Bars | Bars with the flag that got a higher reason instead |
|---|---|---|
| `OUTSIDE_SESSION` | 16,764 | 57 (duplicates) |
| `DUPLICATE_BAR` | 14,913 | 0 |
| `INVALID_OHLC` | 1,272 | 10 |
| `MISSING_REQUIRED_FIELD` | 850 | 4 |
| `INVALID_NUMERIC_RANGE` | 846 | 7 |
| `MALFORMED_TIMESTAMP` | 425 | 0 |
| `UNKNOWN_SYMBOL` | 390 (plus 3 events) | 2 (ZZZT duplicates) |
| `UNKNOWN_RUN` | 260 | 0 |

- **Detected by:** taking, for each bar, the first problem in the §4 order (notebook 01, section 12).
- **Decision:** the rejects table keeps each record's source file, source row, reason, a detail in words and the original record as JSON. 21,199 of the accepted bars are late (0.50%); they stay accepted (D-T10-5).
- **Proof:** accepted plus rejected equals every bar; no (run, ticker, minute) repeats among accepted bars; 200 sampled payloads match their original rows; `tests/test_rejects.py` covers the earliest-copy rule, ties, malformed times and the §4 order.

### ADJ-1. JORV's prices halve on the split day, in every run (T14)
- **Evidence:** JORV (SEC010) splits 2-for-1 at the 1 April 2025 open (EVT-1). Its overnight log return that morning is −0.696 in RUN-2025A (close 386.73 on 31 March, open 192.84 on 1 April), −0.695 in RUN-2025B and −0.679 in RUN-2025C, all close to ln(1/2) = −0.693. The share count doubles the same day (HIS-3), and the INDEX barely moves (+0.002, +0.001, +0.002). 71,975 JORV bars lie before the split (24,258, 23,859 and 23,858 per run; 71,291 accepted).
- **Detected by:** daily first open and last close per run, company and day from the accepted bars, and log returns from the previous day's close (notebook 01, section 13).
- **Decision:** add `adj_factor` (0.5 for JORV before 1 April 2025, 1.0 for every other bar, built from the split events rather than typed in) and `adj_close = close × adj_factor`. Raw prices stay as delivered. Bars with an unknown company or date (817, all rejected) get an empty factor.
- **Rows affected:** 71,975 bars get factor 0.5. JORV's daily log return from 31 March to 1 April in RUN-2025A goes from −0.698 using `close` to −0.0045 using `adj_close`; no other company-day return changes.
- **Checked and fine:** no other split is hidden. Outside JORV's split day, the most negative one-day move is −0.23, far from a split's −0.41 (3-for-2) or −0.69 (2-for-1). The largest overnight jumps (+12% to +16%) are on 21 January in RUN-2025A, in many companies and the index at once: that run traded through the 20 January holiday (SES-1), and the prices moved during that rejected session.

### QF-1. Three non-fatal issues remain on accepted bars (T15)
- **Evidence:** of the 4,240,455 accepted bars, 21,199 arrived more than 60 seconds after their minute ended; 14,840 were sent again later (their later copies are rejected as `DUPLICATE_BAR`), and for 2,125 of these a later copy carried a different open, high, low, close or volume. No accepted bar has an empty value in any §5 field, and no (run, company, minute) repeats among them.
- **Detected by:** counting each remaining flag on the accepted bars, and pairing every rejected copy with the accepted first copy it repeats (notebook 01, section 14).
- **Decision:** kept, and named in `quality_flags` (`flag:LATE`, `flag:RESENT`, `flag:RESENT_CHANGED`), pipe-separated, so a user can see them without searching the rejects table. Not flagged, because a column or policy already covers them or they are not problems: 2,826,988 timestamps written without a zone (read as New York time), 32,105 flat minutes (high equals low), ORBX's bars under its old ticker ORBT, and JORV's bars before its split.
- **Rows affected:** 21,199 `LATE`, 14,840 `RESENT`, 2,125 `RESENT_CHANGED` (a bar can have several); 4,204,485 bars have no flag.

### Summary: reconciliation with the vendor, per run (T16)
- **Evidence:** our 10,926 daily bars (one per run, company and trading day, built from the accepted minutes) are exactly the expected company-days. The vendor has 10,831 of them: 95 are missing at the vendor (VEN-1) and none is missing in ours. Compared on the vendor's two conventions (REC-4, REC-5), 7,276 days match and 3,555 do not; as delivered, 6,920 match and 3,911 do not.

| Run | Matched | Mismatched | Missing at the vendor | Missing in ours | Matched / compared | As delivered: matched / compared |
|---|---|---|---|---|---|---|
| RUN-2025A | 2,448 | 1,164 | 30 | 0 | 0.6777 | 0.6442 |
| RUN-2025B | 2,415 | 1,190 | 37 | 0 | 0.6699 | 0.6369 |
| RUN-2025C | 2,413 | 1,201 | 28 | 0 | 0.6677 | 0.6356 |
| All runs | 7,276 | 3,555 | 95 | 0 | 0.6718 | 0.6389 |

- **Detected by:** an outer join of our daily bars with the T11-resolved vendor rows on (`run_id`, `security_id`, `trading_date`), with prices compared within half a cent and volume exactly (Appendix A); notebook 01, section 15.
- **Decision:** our daily bars are the truth (§3.6); nothing is changed to agree with the vendor. Each mismatched day has exactly one of the explanations REC-1 to REC-3 (3,493 + 30 + 32 = 3,555), and the two conventions REC-4 and REC-5 are matched before comparing.
- **Rows affected:** 10,926 rows in `output/reconciliation.csv`.
- **Proof:** the module's status and fields equal an independent comparison in the notebook, day by day; the daily bars equal a recomputation from `bars_adjusted`; a field-by-field check finds no mismatch without its explanation; `tests/test_reconcile.py` covers minute order, the half-cent boundary, the split convention, the volume unit and its rounding, missing days on each side and the CSV file. The pipeline and the notebook write byte-identical files.

### REC-1. The vendor's day includes minutes we rejected or never received (T16)
- **Evidence:** every one of the 3,506 compared days on which our daily bar is short of a minute differs from the vendor, and on each the vendor's volume is higher. Outside REC-2's day, on 2,286 of them every missing minute was delivered and rejected (an invalid value or a malformed time), and adding those minutes back (a negative volume as a positive number) gives exactly the vendor's volume, on all 2,286. On the other 1,214, at least one minute never arrived: 1,132 days miss 1 minute, 78 miss 2, 1 misses 3, and 3 miss a block of 25 or 26 (BAR-8). Prices follow the missing minute: the open differs on 10 days, all missing our first minute; the vendor's high is above ours on all 38 days where the high differs, and its low below ours on all 14 where the low differs.
- **Detected by:** comparing each day's accepted minutes with its expected minutes (session minutes, minus GALR's 45 halted minutes on 12 February), then adding back the same day's rejected minutes from `bars_adjusted`.
- **Decision:** kept as mismatches. A rejected minute has an invalid value or time, so it stays out of our daily bar (D-T16-2), and a minute that never arrived is not invented. Both count against bar completeness (T17).
- **Rows affected:** 3,493 mismatched days. 13 more days are short of a minute but are counted under REC-2 (6) and REC-3 (7).

### REC-2. RUN-2025B's vendor bars run past the 17 April early close (T16)
- **Evidence:** all 30 RUN-2025B days of 17 April (the 29 companies listed that day and the index) differ in high, close and volume. The vendor's bars are full days to 16:00, built with the afternoon we rejected as `OUTSIDE_SESSION` (SES-2). ARVT: our day (09:30 to 12:59, 210 minutes) closes at 102.97 with volume 1,307,188; adding the rejected afternoon gives close 105.03, high 105.29 and volume 2,467,863, exactly the vendor's bar.
- **Detected by:** grouping the complete days that differ by run and date, then rebuilding one day with its `OUTSIDE_SESSION` bars.
- **Decision:** kept as mismatches. The calendar is the authority on the session (§3.3, D-T12-1), so the vendor's afternoon does not enter our daily bar.
- **Rows affected:** 30 days.

### REC-3. The vendor's close is 1 to 5 cents off on 32 days (T16)
- **Evidence:** on 32 days the vendor's close differs from ours by −5 (8 days), −1 (10), +1 (5) or +5 cents (8), and once by +4.5 cents (JORV before its split, where the vendor rounds its own adjusted close). They are spread over the runs (10, 11 and 11) and 22 companies. Our last minute is present and accepted on all of them, and none of the 33 copies of those minutes (one minute was re-sent) has the vendor's close. 7 of the days are also short of a minute, which explains their volume (REC-1).
- **Detected by:** listing the closes that differ although the day's last minute is accepted, then comparing the vendor's close with every copy of that minute in `bars_adjusted`.
- **Decision:** vendor errors; kept as mismatches. Nothing in our data supports the vendor's value.
- **Rows affected:** 32 days.

### REC-4. The vendor adjusts JORV's prices and volume for its split (T16)
- **Evidence:** on all 181 compared JORV days before 1 April 2025, our close ÷ the vendor's is 2.0000 (median; 1.9996 to 2.0001) and our volume ÷ the vendor's is 0.5000 (0.4937 to 0.5000); from 1 April both ratios are 1. Split-adjusted, 84 opens, 98 highs, 94 lows and 99 closes sit exactly half a cent from the vendor's, and in floating point some of those gaps exceed 0.005: 456.29 × 0.5 − 228.14 = 0.005000000000023874.
- **Detected by:** ratios of our daily values to the vendor's for JORV before and after the split, then the gaps of the split-adjusted prices.
- **Decision:** compare the vendor with split-adjusted daily bars, prices × `adj_factor` and volume ÷ `adj_factor` (D-T16-6), and test the half cent inclusively with a 1e-9 margin (D-T16-5). Confirms VEN-3.
- **Rows affected:** 181 days; as delivered, all of them mismatch.

### REC-5. The vendor reports FENM's volume in hundreds of shares (T16)
- **Evidence:** the median of our FENM volume ÷ the vendor's is 99.997; for every other company and the index it is exactly 1. On all 240 FENM days where every minute was accepted, the vendor's volume equals ours ÷ 100 rounded half to even; rounding half up would match only 237.
- **Detected by:** the median volume ratio per company, then each rounding rule on FENM's complete days.
- **Decision:** compare FENM's volume in the vendor's unit, rounded half to even (D-T16-7). The unit comes from the data: the power of ten nearest each company's median ratio. Confirms VEN-2.
- **Rows affected:** 364 FENM days (A 121, B 122, C 121); as delivered, all of them mismatch on volume.

### Reconciliation: checked and fine (T16)
- No differing vendor day matches our bar of the trading day before or after it, so no date is shifted.
- GALR's halt day reconciles in all three runs once its 45 halted minutes are not expected. JORV's split day reconciles in runs A and B; in run C our day is one minute short (REC-1).
- Days with an earnings event differ as often as other days (32.4% against 32.8%).

## From the initial profile

Where each numbered problem of [`../data_problems.md`](../data_problems.md) went. Its counts came from the raw
text before any cleaning, so some differ from the final ones, as noted.

| Initial problem | Finding | Note |
|---|---|---|
| 1. Duplicate minute-bar keys (15,120 extra) | BAR-7, DUP-1 | 14,913 once the minute is parsed |
| 2. Missing closing prices (854) | BAR-4 | |
| 3. Invalid OHLC relationships (1,282) | BAR-5 | |
| 4. Negative trading volume (853) | BAR-6 | |
| 5. Run IDs without metadata (260) | BAR-1 | |
| 6. Unrecognised ticker values (392) | BAR-2 | ORBT and INDEX turned out to be valid (HIS-1) |
| 7. Mixed timestamp formats and zones | BAR-3, TIME-1 | |
| 8. Unparseable timestamps (266) | BAR-3 | 115 unreadable plus 151 impossible dates |
| 9. Receipts before the bar start (78) | BAR-9 | All 78 are placeholder rows; all 159 placeholders are rejected |
| 10. Bars on non-trading dates (11,346) | CAL-1, SES-1 | |
| 11. Bars outside the session (5,475) | SES-2, SES-3 | 5,415 after the early close plus 60 before the open |
| 12. Unexpected minute coverage (1,352 groups) | BAR-8 | |
| 13. Duplicate run ID (RUN-2025B) | RUN-1 | |
| 14. Volatility-unit inconsistency | RUN-2 | |
| 15. Duplicate security identifier (SEC009) | SYM-1 | |
| 16. Inconsistent ticker and name casing | SYM-1 | |
| 17. Daily keys in only one source (128) | VEN-1 | 128 counted from every raw row, including days built only from rejected bars (the 20 January holiday, RUN-TEST, ZZZT); on accepted bars, 95, all missing at the vendor |
| 18 to 22. Daily open, high, low, close and volume disagreements | REC-1 to REC-5 | Re-examined on accepted bars with the vendor's conventions; every mismatch explained |
