# Data dictionary: MarketSim Milestone 1

Every policy and decision the pipeline makes, stated and justified, and every column of the five curated
tables in `output/`. Each decision carries a tag:

- **Given:** written in the project brief or the Dataset Description; the section is cited.
- **Ours:** a choice the brief leaves to us; the reason is given.

Contents: [Policies](#policies) (the five the brief requires, then the others the pipeline depends on),
[Decisions by task](#decisions-by-task) (T0 to T19, each with its reason; the same IDs as the notebook's
Decide tables) and [Tables](#tables) (the columns of `canonical_bars`, `rejects`, `daily_derived`,
`reconciliation` and `metrics`).

## Policies

The brief requires five: null (1), time convention (2), symbol resolution (3), deduplication (4) and
reconciliation (5). Each states the rule, why, what it changes in this pack, and the options not taken.

### 1. Null policy

- **Rule, reading.** CSV files are read as text with `keep_default_na=False`, so pandas never turns a text such as
  `NA` or `null` into a missing value; a field is missing only when it is empty. JSON keys are checked against the
  expected set, and the Parquet schema against §3.5.
- **Rule, where empty is allowed.** Only where the Dataset Description allows it: `session_open` and `session_close`
  on closed days and the optional `note` (T2); `delisting_date`, where empty means still listed (T3); and each event
  detail column, filled exactly for its own event type (T6). Anywhere else an empty field is a problem: in
  `bars_1m.parquet` it is `MISSING_REQUIRED_FIELD` (only `close` is ever empty); in `vendor_daily.csv` any empty
  field stops the cleaning; in the reference files every date, number, flag, sector and history value is parsed or
  checked against its rule, so an empty one stops the cleaning. None occurs.
- **Rule, derived values.** Empty means "unknown" or "could not be checked", never "no" or 0. A bar with no usable
  timestamp has an empty date, minute, lateness, late flag, symbol match, session flag and `adj_factor`. When the one
  reject reason is chosen, an empty flag counts as no problem, because every such bar is already
  `MALFORMED_TIMESTAMP`, the reason that made the other checks impossible (D-T13-5).
- **Rule, never filled.** No value is imputed anywhere: an empty close is not filled, a missing minute is not created,
  and a day missing at the vendor is not filled.
- **Rule, outputs.** `canonical_bars` and `daily_derived` have no empty values. `quality_flags` and
  `mismatched_fields` use `''` for "checked, nothing found" and are never null. `rejects.run_id` is empty for events,
  which have no run. In `reconciliation`, the side that is missing has empty values. In `metrics`, a value would be
  empty only for a denominator of 0 (none occurs), and a company-day with no accepted bar counts 0 (D-T17-4).
  Parquet and PostgreSQL store nulls as nulls; CSV writes them as an empty field, which is unambiguous because no
  text column there is ever null.
- **Why.** A missing value that silently becomes 0, False or a guess changes the counts and hides the problem; the
  brief says nothing is ever silently dropped, and §5 keeps issues "retained rather than silently fixed".
- **What it changes.** The 854 bars with an empty close are rejected, not filled (850 as `MISSING_REQUIRED_FIELD`, 4
  under a higher reason). The 425 bars without a usable timestamp carry empty derived values and are rejected as
  `MALFORMED_TIMESTAMP`. 817 bars have no `adj_factor` (all rejected). The 95 days missing at the vendor are reported
  with empty vendor values.
- **Options not taken.** Filling an empty close with the next minute's open, which it almost always equals (T13):
  a value the source never sent. Treating an empty flag as False: it would hide that a check was impossible.
  pandas' default reading, which turns texts like `NA` into missing values on its own.

### 2. Time-convention policy (T8, T10)

- **Rule, the declared convention.** Every instant is stored in UTC (columns ending in `_utc`), with the exchange's
  local time beside it where sessions matter (columns ending in `_local`, America/New_York, the calendar's named zone,
  so daylight saving is applied). `trading_date` is the exchange-local date. A bar is labelled by the start of its
  minute and covers 60 seconds; the last bar of a normal day starts at 15:59.
- **Rule, each source's own convention.** Bars: a `ts` without a zone is New York local time and a `ts` ending in `Z`
  is UTC (D-T8-1); each pattern is parsed with its own explicit format; an unreadable text, a local time that does
  not exist, a stamp that is not a whole minute, the known placeholder `31/03/2025 10:15`, or a receipt before the
  bar's end is `MALFORMED_TIMESTAMP` (D-T8-3); there is no maximum delay. `received_at` is UTC in the Parquet schema.
  `sim_runs.created_at` and `events.time` carry an explicit offset and are converted to UTC (`created_at_utc`,
  `event_time_utc`); an event's `event_date` is the local date written in it. The calendar's session times and the
  vendor's `date` are local.
- **Rule, storage.** Parquet keeps the named zones. PostgreSQL stores `_utc` columns as instants and `_local` columns
  as New York wall-clock time without a zone.
- **Why.** Session hours and trading dates are local, so every session check needs local time; ordering and lateness
  need UTC, which has no gaps or repeats when the clocks change on 9 March 2025. The reading of zone-less texts comes
  from the evidence: under it, every bar arrives 0 to about 39 minutes after its end.
- **What it changes.** 2,851,052 bar timestamps are read as New York time and 1,424,849 as UTC. Across the clock
  change, RUN-2025B's `2025-03-07T14:30:00Z` and `2025-03-10T13:30:00Z` both read 09:30, minute 0. 425 timestamps
  are rejected as malformed (115 unreadable, 151 that do not exist, 159 placeholders). 34,896 bars arrived late;
  21,199 of them are accepted and flagged `LATE`.
- **Options not taken.** Reading zone-less texts as UTC: every such bar would arrive 4 to 5.5 hours late, and every
  `Z` bar before its own minute. A fixed −05:00 offset: every bar after 9 March would be an hour off. Storing only
  UTC, or only local time: the session check needs one, ordering and lateness the other.

### 3. Symbol-resolution policy (T4, T11)

- **Rule.** A ticker is matched, with the record's exchange-local date, to exactly one dated company version
  (`symbol_versions`): `valid_from` and `valid_to` are inclusive, an empty end means still valid, and a version ends
  the day before the next change or the delisting date. `symbol_history` supplies the old values before its first
  change and the new values from each effective date; when it disagrees with `symbols.csv`, the history wins
  (D-T4-3). Overlapping versions or a broken history chain stop the cleaning, and no row is dropped, reordered or
  multiplied. The original ticker is kept as `ticker_as_traded`.
- **Rule, the index.** `INDEX` is its own instrument: `security_id` `INDEX`, `is_index` True, no sector or shares,
  valid over the runs' window. Metrics that average over companies leave it out unless they name it (Appendix A).
- **Rule, no match.** `flag_unknown_symbol` is True when no version matches on a known date, including dates outside
  the listing period; with no usable date the flag stays empty (D-T11-6). `flag_unknown_run` checks the run ID
  against `sim_runs.json` on its own. Both become reject reasons in T13, by the §4 order. The same lookup serves
  bars, events and the vendor's rows.
- **Why.** `security_id` is the only stable key (§3.1); a ticker can change, and a company's sector and share count
  are only true for a period. §5 asks for "security_id via the record valid at the bar's time".
- **What it changes.** ORBX's 58,435 accepted bars under its old ticker ORBT join SEC017's series. VALX's bars carry
  Energy before 1 May 2025 and Technology from 1 May; JORV's share count doubles on 1 April. The 392 ZZZT bars match
  no company (390 rejected as `UNKNOWN_SYMBOL`, 2 as `DUPLICATE_BAR`), the 260 `RUN-TEST` bars are `UNKNOWN_RUN`,
  and 3 events for companies not listed that day are rejected. All 10,831 vendor rows resolve.
- **Options not taken.** Matching against `symbols.csv` alone: it holds ORBX, so all 59,061 ORBT bars would become
  `UNKNOWN_SYMBOL`. Taking VALX's sector from `symbols.csv`, which says Energy: wrong from 1 May. Resolving with the
  record at the end of the window instead of the record valid on each date.

### 4. Deduplication policy (T13)

- **Rule.** Duplicates are found on (`run_id`, `ticker`, minute), the minute being the validated `bar_start_utc`
  (Appendix A). The copy with the earliest `received_at` is kept, even when it has another problem, in which case it
  is rejected for that problem. Every later copy is `DUPLICATE_BAR`, with `duplicate_of_source_row` naming the kept
  copy. Only bars with a valid minute take part; equal arrival times would keep the earlier `source_row` (none occur).
- **Why.** Appendix A names the key and the copy to keep, so every team keeps the same bar. The data agrees: where
  copies disagree on `close`, the earliest copy's close equals the next minute's open in 100% of 2,121 cases,
  against 0.09% for the second copy.
- **What it changes.** 14,909 minutes arrived more than once; their 14,913 later copies are rejected. The 14,840
  first copies that were accepted carry `RESENT`, and the 2,125 whose later copy had different values also carry
  `RESENT_CHANGED`. In 69 minutes the first copy has another problem, so no bar of that minute is accepted.
- **Options not taken.** Keeping the latest copy, as a correction: the evidence above shows the later copies are the
  wrong ones. Keeping the cleanest copy: choosing between values is a repair, and the rule names the earliest arrival.
  Deduplicating on the raw `ts` text: 15,120 "repeats", because junk texts such as `not-a-time` group together.
  Removing only exact duplicates: no two copies are identical, since `received_at` always differs.

### 5. Reconciliation policy (T16)

- Truth: our daily bars, derived from the accepted minute bars of the same run, company and trading day, are the source of truth; the vendor's file is a second opinion (§3.6). Nothing is changed to agree with the vendor: a mismatch is reported and explained (REC-1 to REC-5), never resolved.
- Daily bar: per (`run_id`, `security_id`, `trading_date`), from the canonical bars only, in minute order: first open, highest high, lowest low, last close, total volume. Missing minutes are not filled; `bars` counts the minutes used. Raw prices stay as delivered, with the day's `adj_factor` and `adj_close` beside them.
- Population: one row per (`run_id`, `security_id`, `trading_date`) found in our daily bars or the vendor's file, over the runs' window, 2 January to 30 June 2025. The vendor's ticker is resolved to `security_id` as of the vendor's own date (T11), so a renamed ticker (ORBT, ORBX) lines up with our bars.
- Rule (Appendix A): a day on both sides matches when every price is within half a cent and the volume is exactly equal. The half cent is inclusive, with a float margin: `abs(ours - vendor) <= 0.005 + 1e-9`.
- Vendor conventions, matched before comparing: prices × `adj_factor` and volume ÷ `adj_factor` (the vendor adjusts for splits, REC-4); volume ÷ the vendor's unit for the company, rounded half to even (FENM is in hundreds, REC-5). The unit is the power of ten, at least 1, nearest the median ratio of our volume to the vendor's, when within 1% of it; otherwise 1.
- Statuses: `matched`, `mismatched` (with `mismatched_fields`, pipe-separated in the order open, high, low, close, volume), `missing_at_vendor`, `missing_in_ours`. The reconciliation rate is matched / compared, where compared = matched + mismatched; missing days are counted apart, per run. The same comparison on raw values is kept beside it as `status_as_delivered` (D-T9-5).
- Nulls: a day missing on one side has empty values for that side. `mismatched_fields` is never null: `''` means no field disagrees, or, for a missing day, that nothing could be compared; `status` says which.
- What it changes: 3,555 of the 10,831 days compared mismatch (rate 0.6718); as delivered, 3,911 (0.6389). Every mismatch is explained: minutes we rejected or never received (3,493 days), the vendor ignoring run B's 17 April early close (30), and vendor closes 1 to 5 cents off (32).
- Options not taken: building daily bars from every delivered minute, rejected ones included, would agree with the vendor's volume more often (REC-1), but would put invalid values and out-of-session minutes into the truth. Comparing raw values only would report 181 JORV days and FENM's volume as mismatches that are only conventions. Replacing our bars with the vendor's would make the vendor the truth, against §3.6.

### Rejection precedence (T13)

- **Rule.** Each rejected bar gets exactly one reason: the first that applies in the §4 order `DUPLICATE_BAR`,
  `UNKNOWN_SYMBOL`, `UNKNOWN_RUN`, `MALFORMED_TIMESTAMP`, `OUTSIDE_SESSION`, `INVALID_OHLC`,
  `INVALID_NUMERIC_RANGE`, `MISSING_REQUIRED_FIELD` (§4: "If two apply, use the first in this order"). An empty flag
  counts as no problem (null policy). `LATE_BEYOND_WATERMARK`, `UNPARSEABLE_RECORD` and `SCHEMA_VIOLATION` are not
  used for the batch bars: lateness belongs to the Milestone 2 stream, and every Parquet row was readable and
  matched the schema.
- **What it changes.** 35,720 bars and 3 events are rejected, each once: 16,764 `OUTSIDE_SESSION`, 14,913
  `DUPLICATE_BAR`, 1,272 `INVALID_OHLC`, 850 `MISSING_REQUIRED_FIELD`, 846 `INVALID_NUMERIC_RANGE`, 425
  `MALFORMED_TIMESTAMP`, 390 `UNKNOWN_SYMBOL` (plus the 3 events) and 260 `UNKNOWN_RUN`. Bars with two problems take
  the higher reason, for example 57 bars outside the session that are also later copies.

### Late bars (T10)

- **Rule.** A bar covers the minute starting at its label: `lateness_s = received_at - (bar_start_utc + 60 seconds)`.
  More than 60 seconds is late; exactly 60 is not. A late batch bar is kept, flagged `flag_late`, and becomes `LATE`
  in `quality_flags` if accepted; other reasons still apply. For a malformed timestamp, lateness is unknown, not 0.
- **What it changes.** 34,896 received bars are late; 21,199 are accepted (late rate 0.50%, metric 4).
- **Option not taken.** Rejecting late bars: a batch file has no watermark, so `LATE_BEYOND_WATERMARK` is a
  Milestone 2 reason.

### Price adjustment (T14)

- **Rule.** Backward split adjustment. `adj_factor` is the product of 1 / `split_ratio` over every split of the bar's
  company dated after the bar's `trading_date`; `adj_close = close × adj_factor`, not rounded. A split counts from
  its own trading date: JORV's is at the 1 April 2025 open, so its bars before 1 April get 0.5 and every other bar
  1.0, in every run (§3.7). The factor comes from the split events that matched a listed company; the INDEX keeps 1.0.
  Raw `open`, `high`, `low`, `close` and `volume` never change (§5); where another adjusted field is needed (T16),
  prices are multiplied by `adj_factor` and volume is divided by it. Daily returns are log returns of `adj_close`,
  close to close (Appendix A). A bar whose company or date is unknown has an empty factor; all such bars are rejected.
- **What it changes.** 71,975 JORV bars get 0.5. JORV's RUN-2025A daily log return from 31 March to 1 April is
  −0.698 using `close` and −0.0045 using `adj_close`; no other company-day return changes.
- **Options not taken.** Forward adjustment: today's prices would no longer be the traded ones. Adjusting the raw
  price columns in place: against §5. No adjustment: a fake 50% crash in every return across the split.

### Non-fatal quality flags (T15)

Which issue ends where. A bar with any §4 problem is rejected (one reason, in the §4 order) and is not in the canonical table.
An accepted bar keeps its remaining issues in `quality_flags`: the names below, pipe-separated in this order,
for example `LATE|RESENT`. `''` (empty text) means no issue; the column is never null.

| Issue | Where it ends | Accepted bars |
|---|---|---|
| Any §4 problem: duplicate, unknown symbol or run, malformed time, outside the session, invalid OHLC, out-of-range value, missing field | Rejected, rejects table | 0 |
| Received more than 60 s after the bar ended | flag `LATE` | 21,199 |
| The same minute arrived again later; those copies are `DUPLICATE_BAR` | flag `RESENT` | 14,840 |
| A later copy had a different open, high, low, close or volume (the first copy's values are kept) | flag `RESENT_CHANGED` (always with `RESENT`) | 2,125 |
| Timestamp written without a zone | Not a flag: the time-convention policy reads it as New York time | 2,826,988 |
| Old ticker (ORBT before the rename) | Not a flag: `ticker_as_traded` keeps it; `security_id` joins the series | 58,435 |
| Price before a split | Not a flag: `adj_factor` shows it | 71,291 |
| Flat minute (high equals low) | Not a flag: valid OHLC | 32,105 |
| Missing minutes; halted minutes | No row to flag: counted in bar completeness (T17) | |
| Daily bar differs from the vendor | Daily, not per bar: reported in the reconciliation (T16) | |

### Metric policies (T17)

- The population, time window and null policy of each of the four Milestone 1 metrics, with its value and the
  options not taken, are in [`metrics.md`](metrics.md); the decisions are D-T17-1 to D-T17-9 below.

## Decisions by task

### T0: repository and environment

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T0-1 | The course pack is committed in `data/raw/` and never edited. `SHA256SUMS` records each file's checksum. | Ours | A clean clone must have the data to run. The largest file is 56 MB, under GitHub's 100 MB limit. Raw stays raw; everything else is rebuilt from it. |
| D-T0-2 | Git never converts line endings in `data/raw/` (`.gitattributes`: `-text`), and Parquet is binary. | Ours | Git on Windows rewrites text files to CRLF on checkout, which would change the raw CSV and JSON bytes and break the checksums. |
| D-T0-3 | Packages pinned: pandas 2.3.3, SQLAlchemy 2.0.54, psycopg 3.3.5, ipykernel 7.3.0 as in Lab 3; numpy 2.2.6 and pyarrow 19.0.1 inside the first profile's bounds (pandas < 3, pyarrow < 20). | Ours | pandas 3 changes some defaults. Pinning makes every laptop and the Docker image give the same numbers. |

### T1: PostgreSQL and Adminer

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T1-1 | The stack is PostgreSQL 17.11 and Adminer 5.5.1, the images Lab 3 pins. | Given (M1 brief, task 3: "PostgreSQL and Adminer suffice") | The brief names both; the lab's image versions are known to work together. |
| D-T1-2 | Project name `marketsim_m1`; Postgres on port 5434 and Adminer on 8081. | Ours | The labs use the project name `csen1095` and ports 5433 and 8080. Different names and ports let both stacks run at once without sharing a volume. |
| D-T1-3 | Both ports listen on `127.0.0.1` only. | Ours | The password is a development default; nobody else on the network should reach the database. |
| D-T1-4 | Every setting has a default inside `docker-compose.yml`; `.env.example` documents them and `.env` stays out of git. | Ours | A clean clone starts with `docker compose up` and no extra files, and no personal passwords go into git. |
| D-T1-5 | The data lives in the named volume `pgdata`. | Ours | It survives `docker compose down` and restarts; `docker compose down -v` gives a fresh database. |
| D-T1-6 | Python on the laptop connects to `127.0.0.1:5434`, never `localhost:5434`. | Ours | Postgres listens on IPv4 `127.0.0.1` only. On Windows, `localhost` tries IPv6 first: measured 60 s to connect through `localhost` against 0.15 s through `127.0.0.1`. |

### T2: exchange_calendar.csv

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T2-1 | The calendar decides when bars may exist. | Given (§3.3) | A bar outside the declared session is `OUTSIDE_SESSION`, whatever its source says. |
| D-T2-2 | A field is missing only when it is empty, and only in `session_open`, `session_close` and `note`. | Ours | §3.3 marks only the session times as nullable, and the note is optional text. Reading with `keep_default_na=False` stops pandas from treating texts like `NA` as missing. |
| D-T2-3 | Session times are stored as time since midnight (a Timedelta), still in local exchange time, with `timezone` beside them. | Ours | Comparing a bar's minute with the session becomes a simple subtraction. All time-zone conversion happens once, in T10. |
| D-T2-4 | `session_minutes` = close minus open, in minutes, and 0 on closed days. | Ours | It is the expected number of bars per security per day in metric 1; a closed day expects 0 bars, and a 0 keeps sums simple where a null would not. |
| D-T2-5 | Each cleaned table is saved to `data/silver/` as Parquet, and git ignores that folder. | Ours | Later sections and the pipeline read the silver tables; they rebuild from `data/raw` by running notebook 01 or `python -m marketsim.pipeline`, so committing them would only duplicate data. |

### T3: symbols.csv

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T3-1 | `security_id` is the key of a company, and the only stable one. | Given (§2, §3.1) | It never changes, while a ticker can (T4). |
| D-T3-2 | Tickers are trimmed and upper-cased. | Ours | Bars, events and the vendor must join on one spelling of each ticker. |
| D-T3-3 | When a `security_id` repeats, keep the copy that needed no fixing (ticker already upper case, name not in all capitals), but only after checking that every other field agrees. If they disagree, the cleaning stops. | Ours | The copies differ only in letter case, so dropping one loses nothing. The check stops us from silently choosing between real differences. |
| D-T3-4 | `Information Technology` is mapped to `Technology`; any other sector outside the six stops the cleaning. | Given (§3.1 list) and Ours (the mapping) | The six sectors are fixed by the Dataset Description, so a seventh spelling is a data error, and this one plainly means Technology. |
| D-T3-5 | An empty `delisting_date` means the company is still listed. | Given (§3.1: nullable) | §3.1 allows the field to be empty, and an empty value can only mean "no delisting". |
| D-T3-6 | `delisting_date` is the first day a company is no longer listed, so its last listed day is the day before. | Given (§3.1) | YARL's last listed day is 2025-04-29. |

### T4: symbol_history.csv

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T4-1 | `effective_date` is the first trading day the new value applies; the old value holds until the day before. | Given (§3.2) | That is how §3.2 defines it, and all three dates are trading days. |
| D-T4-2 | `old_value` and `new_value` stay as text, and each is checked against the rules of its change type: a ticker in upper case, a sector among the six, a share count as a positive whole number. | Ours | One column holds tickers, sectors and numbers, so it cannot have one numeric type. T11 converts each value where it is used. |
| D-T4-3 | When `symbols.csv` and the history disagree, the history wins: VALX is Energy until 2025-04-30 and Technology from 2025-05-01. | Ours | The history is a dated record of the change, while the `symbols.csv` value breaks its own end-of-window rule; for the other two changes `symbols.csv` agrees with the history. |
| D-T4-4 | The dated symbol table (one row per version, with `valid_from` and `valid_to`) is built in T11, not here. | Ours | It combines `symbols.csv` and this file, and T11 is where tables are joined. |

### T5: sim_runs.json

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T5-1 | A run's natural key is (`run_id`, `config_version`). | Given (§3.4) | §3.4 calls the run configuration a Type-2 dimension keyed on these two columns. |
| D-T5-2 | Copies with the same key may differ only in `created_at`; the latest export is kept and the others are dropped. If any setting differed, the cleaning would stop. | Ours | Identical settings mean the same run exported twice, so keeping one loses nothing. A copy with different settings would be a real new version, which must not be dropped silently. |
| D-T5-3 | A `sigma_annual` above 1 is read as a percent and divided by 100. The delivered value stays in `sigma_annual_raw`, and the row gets the flag `SIGMA_PERCENT_UNITS`. | Ours | We assume RUN-2025C uses percentage units because 18% matches the other runs. This interpretation is unconfirmed; the raw value and flag preserve the assumption for review. |
| D-T5-4 | `created_at` is read with its own offset and stored in UTC as `created_at_utc`. | Ours | The offset is part of the value, so converting loses nothing; UTC needs no time-zone rules. |
| D-T5-5 | Lists become columns: `variance_multiplier_<state>`, `market_weight_<state>`, and the 3×3 transition matrix as nine `p_<from>_to_<to>` columns. `states` is checked to be calm, normal, stressed, then dropped. | Ours | A cell holding a list cannot be compared, filtered or loaded into Postgres. The states only name the positions in the other lists. |
| D-T5-6 | Differences in parameters between the runs are kept as they are. | Given (§6) | The runs were configured differently on purpose; certification decides what those settings did. |

### T6: events.json

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T6-1 | `time` is read with its own offset and stored in UTC as `event_time_utc`; the text stays in `time_raw`, and `event_date` is the exchange-local date written in it. | Ours | The offset is part of the value, so converting loses nothing, and every offset is New York's, so the written date is the trading date. |
| D-T6-2 | `details` becomes one column per type: `earnings_session`, `split_ratio` (new shares per old share, so `2:1` is 2.0) and `halt_minutes`. Each must be filled exactly for its own type, or the cleaning stops. | Ours | Each column then has one meaning and one type, and T14 can divide by `split_ratio` directly. |
| D-T6-3 | Events apply to all three runs. | Given (§3.7) | Events carry no run_id. |
| D-T6-4 | In Milestone 1, the split drives the price adjustment (T14), the halt lowers the expected bars (T17), and earnings are context only. | Ours | Only splits change how prices must be read, and only halts change how many bars should exist. |
| D-T6-5 | The ticker stays as written, as `ticker_as_traded`; the `security_id` is attached in T11 with the dated symbol table. | Ours | §3.7 names a company by the ticker valid at the event's time, the same as the bars, so both are resolved by the same rule in one place. |
| D-T6-6 | An event for a company not listed on its date gets the candidate reason `UNKNOWN_SYMBOL`. It stays in the silver table with that flag, and T13 moves it to the rejects table with `events.json` and its position in the list. | Ours | §4 defines `UNKNOWN_SYMBOL` as a ticker that matches no company valid on the date; the same rule as the bars keeps the two consistent. Nothing is dropped silently. |

### T7: bars_1m.parquet, read and profile

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T7-1 | The reader checks the Parquet schema against §3.5 and stops if it differs. | Given (§3.5, §0) | The schema is the contract for this file; reading a different one would turn every later check into guesswork. |
| D-T7-2 | `source_row` is the row's position in the file, counted from 0, set before any sort or filter. | Ours | The brief requires every reject to point to its source file and row, and positions change once rows are sorted or filtered. |
| D-T7-3 | `run_id` and `ticker` are read as the `category` type. | Ours | Same values, a fraction of the memory on 4.3 million rows. |
| D-T7-4 | The profile changes no value; `ts` stays as the raw text. | Given (§3.5: `ts` is stored as a raw string) and Ours | The profile must say what is wrong before anything is fixed. |
| D-T7-5 | The repeated-key count on the raw text is a first look; duplicates are decided on the parsed minute in T13. | Ours | Garbage texts such as `not-a-time` group together on the raw text, and a valid duplicate only exists once the minute is known. |

### T8: bars_1m.parquet, timestamps and value flags

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T8-1 | A `ts` without a zone is New York time (the exchange's zone from the calendar); a `ts` ending in `Z` is UTC. | Ours, from the evidence (§0 says not every source uses the exchange's zone) | Under these readings every bar arrives 0 to about 39 minutes after its end. Under the other reading, zone-less texts would all arrive 4 to 5.5 hours late, and `Z` texts would arrive before the bar happened. |
| D-T8-2 | Each format is parsed with its own explicit format string; a text matching no known pattern is `unreadable`. Day-first texts are parsed as New York time; the known placeholder has a separate check (D-T8-3). | Ours | No guessing: one format per pattern. The documented placeholder exception is separate from parsing. |
| D-T8-3 | Reject unreadable or impossible times, non-minute stamps, receipts before bar end, and the documented placeholder `31/03/2025 10:15`. No maximum receipt delay. | Ours | A long delay is not proof of a bad time. The pack-specific placeholder rule uses BAR-9 evidence and must be reviewed for another dataset. |
| D-T8-4 | Invalid values are flagged, never repaired: `INVALID_OHLC` when `low ≤ open, close ≤ high` fails; `INVALID_NUMERIC_RANGE` for a price at or below 0 (or infinite) or a negative volume; `MISSING_REQUIRED_FIELD` for an empty required field. | Given (Appendix A, §4) and Ours (no repair) | A repair invents a value the source never sent; swapping every `high < low` would fix all 1,282, but nothing proves the swap is right. |
| D-T8-5 | Flags now, one reason later: T13 applies the §4 order once. | Ours | One place decides the reason, so a row with two problems is never counted twice. |
| D-T8-6 | Every raw column is kept unchanged in the silver table; T13 writes the raw payload only for the rejected rows. | Ours | The rejects table needs the raw values, and building a payload for all 4.3 million rows would waste time and space. |

### T9: vendor_daily.csv

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T9-1 | The vendor file is a second opinion and never changes our bars. | Given (§3.6) | Daily bars derived from the minute bars are the source of truth; the vendor is what they are reconciled against. |
| D-T9-2 | Vendor rows are kept exactly as delivered: missing rows are not filled and no value is rescaled. A row breaking its own key or price rules would be marked in `vendor_issue`, not repaired; none does. | Ours | The vendor's conventions and gaps are findings about the vendor; changing them here would hide the differences T16 has to report. |
| D-T9-3 | The ticker stays as written, as `ticker_as_traded`; the `security_id` is attached in T11 with the dated symbol table. | Ours | The vendor names companies by the ticker it knew on that date (§3.6), like the bars and events, so all three are resolved by the same rule. |
| D-T9-4 | The expected company-days are every trading day in each run's window, times every company listed that day (under its ticker that day), plus the index; saved as `expected_company_days`. | Ours | It is the denominator of both the vendor check (T16) and the completeness metric (T17), so it is built once from the cleaned reference tables. |
| D-T9-5 | The vendor's conventions (FENM's volume unit, split-adjusted prices) are handled in T16, which reports the comparison both as delivered and with conventions matched. | Ours | Both results are informative, and documenting the convention keeps the reconciliation honest. |

### T10: one clock for every timestamp

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T10-1 | Keep New York local time beside UTC, using the calendar's named time zone. | Given (§0, §5) | Session hours are local; the named zone handles daylight saving. |
| D-T10-2 | A bar labels the start of its minute; its end is 60 seconds later. | Given (§0) | A 09:30 bar ends at 09:31; the last regular bar starts at 15:59. |
| D-T10-3 | `trading_date` is the local date. Minute 0 is the calendar opening; pre-open minutes remain negative, and dates with no session have no minute number. | Ours | Keep evidence for T12 instead of making invalid rows look in-session. |
| D-T10-4 | `lateness_s` is receipt time minus bar end. More than 60 seconds is late; exactly 60 is not. | Given (Appendix A) | All runs use the same threshold. |
| D-T10-5 | Late batch bars get `flag_late` and stay in the table. Malformed timestamps have unknown lateness and an empty late flag. | Ours | Lateness alone does not reject a batch row. T13 still applies other rejection reasons. |
| D-T10-6 | Reuse the UTC times already checked in T5, T6 and T8; retain all original fields and flags. | Ours | One parsing rule per source, with no silent repair or dropped rows. |

T10 is section 9 of `notebooks/01_each_table.ipynb`. Its columns:

| Column | Type | Meaning | Can be empty? |
|---|---|---|---|
| `bar_start_local` | Zoned timestamp | Start of the bar's minute in the exchange's time zone. | Yes, if T8 found the timestamp malformed. |
| `bar_start_utc` | UTC timestamp | The same instant, already validated in T8. | Yes, if malformed. |
| `trading_date` | Date stored as midnight timestamp | Local calendar date, before deciding whether trading is allowed. | Yes, if malformed. |
| `minute_of_session` | Nullable integer | Minutes since that date's calendar opening; opening is 0, pre-open values are negative. | Yes, if malformed or the date has no known trading session. |
| `lateness_s` | Float | Seconds from bar end to receipt. | Yes, if malformed or receipt missing. |
| `flag_late` | Nullable boolean | True when lateness exceeds 60 seconds. | Yes, when lateness is unknown. |
| `event_time_local` | Zoned timestamp | Local copy of `event_time_utc`. | No for the validated events. |
| `created_at_local` | Zoned timestamp | Local copy of the run export's `created_at_utc`. | No for the validated run records. |

### T11: which run, which company, on that date

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T11-1 | Match ticker and local date to the dated symbol version; keep the original ticker. | Given (§3.2, §5) | Old and new ticker names must reach the same stable company ID. |
| D-T11-2 | `valid_from` and `valid_to` include their dates; an empty end is open-ended. A company stops being valid on its delisting date. | Ours / listing rule §3.1 | No gap or overlap at a change; the new value starts on its effective date. |
| D-T11-3 | History supplies the dated ticker, sector and share count, overriding stale master values. Stop on broken history chains or overlapping ticker versions. | Ours, continuing D-T4-3 | Do not silently choose between two possible matches. |
| D-T11-4 | INDEX gets `security_id=INDEX`, `is_index=True`, no company sector or shares, and the supplied run-window coverage. | Ours | It is a known instrument, but not a company. |
| D-T11-5 | Flag absent runs and unmatched symbols; keep all rows for T13. | Given (§4), Ours (flags now) | Duplicate and final rejection priority are decided later. |
| D-T11-6 | With no usable date, leave the match and unknown-symbol flag empty. Still check the run ID. | Ours | A missing date cannot prove a ticker was invalid on that date; retain the malformed-time flag. None of the 425 rows without a usable date has a ticker that matches no company on any date, so this never hides an `UNKNOWN_SYMBOL` in this pack. |
| D-T11-7 | Apply the same symbol lookup to bars, events and vendor days. | Ours | All three sources should identify companies consistently. |

| Added column (T11) | Type | Meaning |
|---|---|---|
| `security_id` | Nullable string | Stable company ID, or INDEX; empty when unresolved. |
| `company_name` | Nullable string | Name from the matching company version. |
| `sector` | Nullable string | Sector on that date; empty for INDEX or unresolved records. |
| `shares_outstanding` | Nullable integer | Share count on that date; empty for INDEX or unresolved records. |
| `is_index` | Nullable boolean | True for a matched INDEX row, false for a matched company, empty when unresolved. |
| `flag_unknown_symbol` | Nullable boolean | No match on a known date; empty if the date cannot be checked. |
| `flag_unknown_run` | Boolean, bars only | The run ID is absent from the cleaned run metadata. |

The eight-column `symbol_versions` table contains `security_id`, `ticker`,
`company_name`, `sector`, `shares_outstanding`, `is_index`, `valid_from` and `valid_to`.
The ticker is text and the validity boundaries are dates; only the end may be empty.

### T12: inside the session

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T12-1 | A bar outside the calendar's session is `OUTSIDE_SESSION`, whatever its source says, including run A's holiday bars and run B's bars after the early close. | Given (§3.3) | The calendar is the authority on when bars may exist. |
| D-T12-2 | A bar is inside the session when the open ≤ its start < the close, using that day's own hours: 09:30 to 15:59 normally, 09:30 to 12:59 on 17 April. | Given (§0, §3.3) | A bar is labelled by the start of its minute and lasts one minute, so a bar starting at the closing time ends after the close. |
| D-T12-3 | `session_problem` records why a bar is outside (`closed day`, `date not in calendar`, `before the open`, `at or after the close`); `flag_outside_session` is True for those and False inside. | Ours | One reason column keeps the findings and rejects explainable; the flag keeps T13 simple. |
| D-T12-4 | A bar with no usable date gets an empty session flag. | Ours | Its day is unknown, so its session cannot be checked; it is rejected anyway as `MALFORMED_TIMESTAMP`, which ranks higher. |
| D-T12-5 | Flags only; no bar is dropped. T13 gives each rejected bar one reason in the §4 order. | Ours, continuing D-T8-5 | 114 outside bars are in duplicate groups and 11 also have a value problem; T13 decides their single reason. |

| Added column (T12) | Type | Meaning |
|---|---|---|
| `session_problem` | Nullable string | Why the bar is outside the session; empty when inside or when the date is unknown. |
| `flag_outside_session` | Nullable boolean | True outside the session, False inside, empty when the bar has no usable date. |

### T13: duplicates and one reason per reject

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T13-1 | Duplicates are found on (`run_id`, `ticker`, minute). The copy with the earliest `received_at` is kept; every other copy is `DUPLICATE_BAR` and records the `source_row` of the kept copy. | Given (Appendix A) | Every team keeps the same copy; the earliest copy also matches the next minute's open, the later copies do not. |
| D-T13-2 | The earliest copy is kept even when it has another problem; it is then rejected for that problem, and its later copies stay duplicates. | Given (Appendix A, applied as written) | The rule names the earliest arrival. Choosing a cleaner later copy would mean judging which values are right, a repair. 69 minutes are affected. |
| D-T13-3 | Only bars with a valid minute take part in deduplication; equal arrival times would keep the earlier `source_row` (none occur). | Ours | A malformed time has no minute to compare; the tie rule keeps the result the same on every run. |
| D-T13-4 | Each rejected bar gets exactly one reason, the first that applies in the §4 order; `reject_detail` says why in words. | Given (§4) | Every team gets the same reason for the same bar. |
| D-T13-5 | An empty flag counts as no problem. | Ours, continuing D-T11-6 and D-T12-4 | All 425 bars with empty flags are `MALFORMED_TIMESTAMP`, the reason that made the other checks impossible. |
| D-T13-6 | `LATE_BEYOND_WATERMARK`, `UNPARSEABLE_RECORD` and `SCHEMA_VIOLATION` are not used for the batch bars. | Ours | Lateness belongs to the M2 stream (D-T10-5); every Parquet row was readable and matched §3.5 (T7). |
| D-T13-7 | One rejects table holds every rejected record, bars and the 3 events from T6, each with its source file and row, one reason, a detail and its raw payload as JSON. The duplicate rows removed while cleaning `symbols.csv` and `sim_runs.json` stay documented in SYM-1 and RUN-1 instead. | Given (M1 brief, §5) and Ours (the columns) | Every rejected record must carry one reason and a pointer to its source; those two cleaning duplicates are not bars, and no §4 reason describes them. |

| Added column (T13) | Type | Meaning |
|---|---|---|
| `flag_duplicate` | Nullable boolean | True for every copy after the earliest of its (run, ticker, minute); empty when the bar has no valid minute. |
| `duplicate_of_source_row` | Nullable integer | For a duplicate, the `source_row` of the copy that was kept. |
| `reject_reason` | Nullable string | The one §4 reason the bar is rejected for; empty means accepted. |
| `reject_detail` | Nullable string | That reason in words, for example `high below low` or `copy of source_row 1194694, which arrived first`. |

### T14: prices comparable across time

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T14-1 | Adjust backwards: `adj_factor` is the product of 1 / `split_ratio` over every split of the bar's company dated after the bar's `trading_date`; `adj_close = close × adj_factor`. JORV's bars before 1 April 2025 get 0.5; every other bar gets 1.0. | Ours | The standard convention: the latest prices stay exactly as traded. |
| D-T14-2 | A split counts from its own trading date: every bar of 1 April 2025 is already after the split. | Ours (from the event time) | The split is at 09:30, before the first bar of the day; the 1 April bars already trade near 193. |
| D-T14-3 | Raw `open`, `high`, `low`, `close` and `volume` stay as delivered; only `adj_factor` and `adj_close` are added. | Given (§5) | §5 keeps prices "as delivered, after validation" and the comparable prices in separate columns. |
| D-T14-4 | The same factor applies in all three runs. | Given (§3.7: "Events apply to every run") | All three runs halve on the same day. |
| D-T14-5 | The factor is built from the split events that matched a listed company, not typed in by hand. | Ours | Another split in the pack would be picked up by the same code; the three unmatched events are earnings. |
| D-T14-6 | Every bar gets a factor, accepted or rejected; a bar with an unknown company or date gets an empty factor (817 bars, all rejected). | Ours, continuing the null policy | A factor needs a company and a date; guessing either would be a repair. |
| D-T14-7 | The INDEX keeps factor 1.0. | Ours | A market-value index does not jump on a split; its overnight move on 1 April is +0.002 or less in every run. |
| D-T14-8 | `adj_close` is not rounded. | Ours | 386.73 × 0.5 = 193.365; rounding to cents would change returns for no reason. |
| D-T14-9 | Other adjusted fields, when needed, use the same factor: prices × `adj_factor`, volume ÷ `adj_factor`. | Ours | §5 asks only for `adj_close`; T16 needs adjusted daily bars to compare with the vendor, whose JORV prices are already adjusted (VEN-3). |

| Added column (T14) | Type | Meaning |
|---|---|---|
| `adj_factor` | Float | Multiply a raw price by this to put it in today's share units: 0.5 for JORV before 1 April 2025, 1.0 otherwise; empty when the bar's company or date is unknown. |
| `adj_close` | Float | `close × adj_factor`, not rounded; empty when either is empty. |

### T15: the canonical bar table

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T15-1 | The canonical table has exactly the 20 fields of §5, in §5's order, and only accepted bars. | Given (§5, M1 brief) | Every team delivers the same shape. Rejected bars are in the rejects table, so nothing is dropped. |
| D-T15-2 | `bar_id` = `run_id\|security_id\|bar_start_utc`, with the minute in ISO 8601 UTC, for example `RUN-2025A\|SEC001\|2025-01-02T14:30:00Z`. | Given (§5: "run_id, security_id, and bar start, joined") and Ours (separator and format) | A pipe never appears inside any part. UTC makes the id independent of how the source wrote the time. `security_id`, not the ticker, so ORBT and ORBX bars form one series. |
| D-T15-3 | `quality_flags` lists the non-fatal issues `LATE`, `RESENT` and `RESENT_CHANGED`, pipe-separated in that order; no issue is `''`, never null. | Ours | These are the only issues left on accepted bars (QF-1). Empty text means "checked, nothing found"; null means unknown in the null policy. |
| D-T15-4 | Not flags: a timestamp without a zone, a flat minute, a ticker rename, a split. Missing minutes have no row (T17); vendor differences are daily (T16). | Ours | Each is covered by a column or policy, or is not a problem. Flagging two-thirds of the table would hide the bars that need a second look. |
| D-T15-5 | `ticker` becomes `ticker_as_traded` and `received_at` becomes `received_at_utc`, as §5 names them; `minute_of_session` is a whole number. | Given (§5 names) and Ours (types) | Every accepted bar has a minute, so no empty value is needed. |
| D-T15-6 | Rows sorted by run, company and minute; one zstd Parquet file per run in `output/canonical_bars/` with fixed names, and `output/rejects.parquet`. Both are committed. | Given (M1 brief: commit the curated tables) and Ours (layout) | Each file is about 30 MB, under GitHub's 100 MB limit. Sorted rows and fixed names make a rerun write byte-identical files, so git sees no change. Milestone 2 can read one run at a time. |
| D-T15-7 | In PostgreSQL, `canonical_bars` has primary key `bar_id` and `rejects` (`source_file`, `source_row`); columns ending in `_local` are stored as New York wall-clock time. | Ours | The database enforces uniqueness itself; Adminer shows 09:30 for the open, not the UTC instant. |

### T16: daily bars and the vendor check

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T16-1 | Our daily bars, derived from the accepted minute bars, are the truth. The vendor's file is reconciled against them and never changes them; a mismatch is reported, not resolved. | Given (§3.6; overview, "Semantics you must not guess") | "The vendor's daily file is a second opinion, not the source of truth." |
| D-T16-2 | A daily bar is built per run, `security_id` and `trading_date` from the canonical bars only: in minute order, the first open, the highest high, the lowest low, the last close, the total volume. Missing minutes are not filled; `bars` counts the minutes used. Prices stay as delivered, with the day's `adj_factor` and `adj_close` beside them. | Given (overview: "derived from the minute bars of the same run, symbol, and trading day") and Ours (accepted bars only, the columns) | A rejected minute has an invalid value or time, so it cannot feed a trusted daily bar. Keeping raw prices and the factor is the canonical table's rule (§5). |
| D-T16-3 | Days are matched on (`run_id`, `security_id`, `trading_date`), with the vendor's ticker resolved as of its own date (T11). | Given (§3.6: "ticker as the vendor knew it on that date") and Ours, continuing D-T11-7 | ORBT and ORBX are one company; matching on the ticker would split SEC017's days in two. |
| D-T16-4 | A day on both sides matches when every price is within half a cent and the volume is exactly equal. | Given (Appendix A, metric 3) | Every team compares on the same rule. |
| D-T16-5 | The half cent is inclusive, with a tiny float margin: `abs(ours - vendor) <= 0.005 + 1e-9`. | Ours | A split-adjusted price can sit exactly half a cent from the vendor's (84 opens), and in floating point some of those gaps come out just above 0.005; a strict or float-naive test would call them mismatches. |
| D-T16-6 | Compare on the vendor's split convention: our prices × `adj_factor`, our volume ÷ `adj_factor`. | Ours, from the evidence (REC-4) and D-T14-9 | On all 181 pre-split days the vendor's JORV prices are half ours and its volume double. Comparing raw values would turn the convention into 181 false mismatches. |
| D-T16-7 | Compare volume in the unit the vendor uses for each company: our volume ÷ the unit, rounded half to even. The unit is the power of ten, at least 1, nearest the median ratio of our volume to the vendor's, when within 1% of it; only FENM's is not 1 (100). | Ours, from the evidence (REC-5) | The vendor writes FENM's volume in hundreds; rounding half to even reproduces all 240 complete FENM days, half up misses 3. Taken from the data rather than typed in, so another company in another unit would be found the same way. |
| D-T16-8 | Each day gets one status: `matched`, `mismatched` (with `mismatched_fields`, pipe-separated in the order open, high, low, close, volume), `missing_at_vendor` or `missing_in_ours`. Days compared = matched + mismatched; missing days are counted apart. The same comparison on raw values is kept as `status_as_delivered`. | Given (Appendix A: "report matched, mismatched, and missing on either side") and Ours (the columns; reporting both, D-T9-5) | The rate divides by the days compared, as Appendix A defines it. The as-delivered result shows what the two conventions change. |
| D-T16-9 | Two curated outputs, committed: `output/daily_derived.parquet` (zstd) and `output/reconciliation.csv`, one row per company-day found on either side, sorted by run, company and date. Both are loaded into PostgreSQL with primary key (`run_id`, `security_id`, `trading_date`). | Ours | The CSV opens anywhere for checking a mismatch by hand; a rerun writes identical files. |

### T17: the four metrics

Each value with its population, window and null policy: [`metrics.md`](metrics.md).

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T17-1 | The four metrics follow Appendix A's formulas exactly, computed in pandas over the curated outputs (`canonical_bars`, `rejects`, `daily_derived`, `reconciliation`). | Given (Appendix A; M1 brief, task 4) | Marking compares the values with the staff's reference values. |
| D-T17-2 | Window: 2 January to 30 June 2025, the runs' batch window, for all four. Record-level metrics (2, 4) count every row of `bars_1m.parquet`, including the 425 whose timestamp is broken, because the file is the batch; 1 July (the stream day) is not part of Milestone 1. | Given (§1: batch data covers 2 January to 30 June) and Ours (malformed rows) | Every bar with a date lies inside the window (T12); a broken timestamp does not take a row out of the batch it was received in. |
| D-T17-3 | Completeness population: the 10,926 expected company-days of T9 (each run's trading days, every company listed that day, and the index). Expected bars = the day's session minutes (390; 210 on 17 April) minus announced halt minutes (GALR, 12 February: 345). Accepted bars = canonical bars of that run, company and day. Reported per run, company and day, and pooled per run and for all runs. | Given (Appendix A) and Ours (pooled totals) | Pooling makes every minute weigh the same, so a run's number is its share of expected bars that arrived and passed; the mean of the daily ratios differs only at the seventh decimal. |
| D-T17-4 | Completeness null policy: a company-day with no accepted bar counts 0, never empty; no day expects 0 bars. Closed days, minutes after the close and days a company is not listed expect nothing, so their bars (all rejected) are outside the population. | Ours, continuing the null policy | Missing bars are exactly what completeness measures, so they must count as 0, not drop out. |
| D-T17-5 | OHLC validity population: every received bar, accepted or rejected, duplicates included, rebuilt from the curated tables. Valid: low ≤ min(open, close), max(open, close) ≤ high, and all four prices above 0. A bar with a missing price is not checked and is left out of both counts (854). | Ours (Appendix A says "bars checked") | Over accepted bars the rate would be 1 by construction. A missing close is `MISSING_REQUIRED_FIELD`, a different problem, and cannot be checked; counting it as invalid would give 0.999500 instead of 0.999700. |
| D-T17-6 | Reconciliation: matched / days compared, on the vendor's conventions (T16). Days missing on either side are not compared, and are reported as counts; the as-delivered rate is reported beside it. | Given (Appendix A) and Ours, continuing D-T16-8 | "Days compared" can only be days on both sides. |
| D-T17-7 | Rejected rate: rejected bars / every received row of `bars_1m.parquet` (4,276,175), per run as delivered, so `RUN-TEST` gets its own row. The 3 rejected events are reported apart, not mixed into the bar rate. Late rate: accepted bars with `lateness_s` above 60 / accepted bars; exactly 60 s is not late. | Given (Appendix A: rejected / received, late-accepted / accepted; "more than 60 seconds") and Ours (RUN-TEST, events) | Every received row counts once. Events have no run and a different grain from bars. |
| D-T17-8 | Every rate is a pooled ratio: the summed numerator over the summed denominator. A rate with nothing to divide by is empty, never 0 or 1. The run rows cover the runs found in each metric's population; the "all" row covers all of it. | Ours | Every bar, or every day, weighs the same. An empty value says "nothing to measure"; 0 or 1 would be a claim. |
| D-T17-9 | `output/metrics.csv` is one tidy table: metric, scope (`run`, `all`, or `run, symbol, day`), run, company, day, numerator, denominator, value. The run and all rows come first; completeness per company-day follows. `docs/metrics.md` states each value with its population, window and null policy, and the options it did not take. | Ours | The numerator and denominator make each value checkable by hand; the per-day rows are the grain Appendix A defines for completeness. |

### T18: one reusable module

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T18-1 | Every reading, cleaning, output and metric step is a function in `marketsim/cleaning.py`. Notebook 01 imports them and keeps only the profiling, explanations and checks; `marketsim/pipeline.py` runs them in order. | Given (M1 brief: "as reusable functions rather than notebook cells") and Ours (one implementation) | The notebook and the pipeline cannot drift apart: both write byte-identical files to `output/`. |
| D-T18-2 | Each function takes and returns DataFrames and never changes its input. When the data breaks a rule a step relies on (an unknown event type, a repeated key, an ambiguous match), it stops with an `AssertionError` instead of guessing. | Ours | Steps can be rerun and tested in any order, and a new pack with a new problem fails loudly instead of producing wrong numbers. |
| D-T18-3 | One module file, opened by a map of which functions do which task, rather than one file per task. | Ours | Every step shares the same constants (`PRICE_COLUMNS`, `REJECT_REASONS`, `DAILY_KEY`) and one import path serves the notebook, the pipeline and the tests; the map makes the file easy to navigate. |
| D-T18-4 | Every rule has a small unit test on hand-made rows, boundaries included: 48 tests in 9 files, about one second, no database needed. | Ours | A test names the rule it protects, and a change that breaks one fails before any data is processed. |

### T19: one command from a clean clone

| ID | Decision | Tag | Why |
|---|---|---|---|
| D-T19-1 | `docker compose up --build` does everything: PostgreSQL starts, the pipeline waits until its healthcheck passes, runs once and stops with exit code 0; PostgreSQL and Adminer keep running. | Given (M1 brief: "make the milestone reproducible from a clean clone") and Ours (run once, then stop) | One documented command, no `.env`, no Python on the host. A lab-style tools profile would need an extra command. |
| D-T19-2 | Each run replaces the generated tables inside one transaction (PostgreSQL `COPY`, primary keys added after the load). | Ours | Running twice gives the same database, never doubled rows, and a failed run leaves the database as it was. |
| D-T19-3 | The raw files are mounted read-only and checked against `SHA256SUMS` before anything runs; the image holds only `requirements.txt` and `marketsim/` (`.dockerignore`). | Ours | The pack cannot be changed by a run, and the data is never baked into the image, so a build stays small and quick. |
| D-T19-4 | Tables are loaded in slices of 200,000 rows, all in the same transaction, and every Parquet file is checked one column at a time. | Ours | pandas turns every value it loads into a Python object; loading the 37-column bar table at once made the pipeline peak at 5.8 GB. Slicing brings the peak to 4.3 GB with identical tables, so Docker with 6 GB of memory is enough. |

## Tables

The implemented T2–T17 functions live in `marketsim/cleaning.py`, imported by
both notebook 01 and `marketsim/pipeline.py`. No second implementation is maintained.
The runner saves the current prepared tables and optionally loads them into the
PostgreSQL `marketsim` schema. It replaces those generated tables in one transaction;
it does not append to them or alter tables outside that schema.
Database timestamps represent UTC instants, except columns ending in `_local`, which PostgreSQL
stores as the exchange's wall-clock time without a zone (from T15). Calendar durations are stored as
nullable integer nanoseconds in PostgreSQL; Parquet retains their duration types and named time zones.
The prepared tables in `data/silver/` are intermediate. The curated tables below are the milestone
outputs: they are written to `output/` and committed, and loaded into PostgreSQL with primary keys.

### canonical_bars (T15)

One row per accepted bar: 4,240,455 rows, exactly the 20 fields of §5 in §5's order, sorted by run,
company and minute. Saved as one zstd-compressed Parquet file per run in `output/canonical_bars/`
(`RUN-2025A.parquet`, `RUN-2025B.parquet`, `RUN-2025C.parquet`, about 30 MB each);
`pd.read_parquet("output/canonical_bars")` reads all three. In PostgreSQL: `marketsim.canonical_bars`,
primary key `bar_id`. No column is ever empty.

| Column | Type | Meaning | From |
|---|---|---|---|
| `bar_id` | String | `run_id\|security_id\|bar_start_utc`, the minute in ISO 8601 UTC, for example `RUN-2025A\|SEC001\|2025-01-02T14:30:00Z`. Unique. | Built in T15 from `run_id`, `security_id` and `bar_start_utc` |
| `source_file` | String | Always `bars_1m.parquet`. | The file read in T7 |
| `source_row` | Integer | The bar's position in `bars_1m.parquet`, counted from 0. | Set by the reader before any sort or filter (T7) |
| `run_id` | String | One of the three runs in `sim_runs.json`. | Raw `run_id`, checked against `sim_runs.json` (T11) |
| `security_id` | String | The company valid for the ticker on the bar's date (T11), or `INDEX`. | Dated symbol lookup (T11) |
| `ticker_as_traded` | String | The ticker exactly as the bar carried it (ORBT before 17 March 2025, ORBX after). | Raw `ticker`, as delivered |
| `bar_start_local` | Zoned timestamp | Start of the bar's minute, America/New_York (wall-clock time in PostgreSQL). | Raw `ts`, parsed in T8, local time added in T10 |
| `bar_start_utc` | UTC timestamp | The same instant in UTC. | Raw `ts`, parsed and validated in T8 |
| `trading_date` | Date (midnight timestamp) | The local date of the bar. | Local date of `bar_start_local` (T10) |
| `minute_of_session` | Integer | Minutes since that day's open: 0 for 09:30, up to 389 (209 on the 17 April early close). | T10, against that day's calendar opening |
| `open`, `high`, `low`, `close` | Float | As delivered, after validation (§5); never adjusted. | Raw, validated in T8 |
| `volume` | Integer | As delivered, after validation. | Raw, validated in T8 |
| `adj_factor` | Float | 0.5 for JORV before 1 April 2025, 1.0 otherwise (T14). | Split events (T6, T14) |
| `adj_close` | Float | `close × adj_factor`, not rounded. Use it for returns. | T14 |
| `received_at_utc` | UTC timestamp | When the bar arrived, as delivered. | Raw `received_at` (already UTC) |
| `lateness_s` | Float | Seconds from the end of the bar's minute to `received_at_utc`. | T10 |
| `quality_flags` | String | Non-fatal issues, pipe-separated: `LATE`, `RESENT`, `RESENT_CHANGED`; `''` when none (see the policy above). | T15, from `flag_late` (T10) and the duplicate copies (T13) |

### rejects (T13, T15)

One row per rejected record; 35,723 rows (35,720 bars and 3 events). Nothing else is ever dropped.
Saved as `output/rejects.parquet` (zstd). In PostgreSQL: `marketsim.rejects`, primary key
(`source_file`, `source_row`). Together with `canonical_bars`, it holds every one of the 4,276,175 raw bars exactly once.

| Column | Type | Meaning |
|---|---|---|
| `source_file` | String | `bars_1m.parquet` or `events.json`. |
| `source_row` | Integer | The record's position in its file, counted from 0 (the `source_row` of the bar, or the event's position in the `events` list). |
| `reject_reason` | String | Exactly one reason from the closed list of §4. |
| `reject_detail` | String | The reason in words. |
| `run_id` | Nullable string | The run as delivered; empty for events, which apply to every run. |
| `ticker` | String | The ticker as delivered. |
| `raw_payload` | String (JSON) | The original record: the 9 raw bar fields, or the event object exactly as in `events.json`. |

### daily_derived (T16)

One daily bar per run, company and trading day, built from the accepted bars of `canonical_bars`: 10,926 rows,
exactly the expected company-days (3,642 per run). Saved as `output/daily_derived.parquet` (zstd). In PostgreSQL:
`marketsim.daily_derived`, primary key (`run_id`, `security_id`, `trading_date`). No column is ever empty.

| Column | Type | Meaning |
|---|---|---|
| `run_id` | String | One of the three runs. |
| `security_id` | String | The company, or `INDEX`. |
| `ticker_as_traded` | String | The ticker the day's bars carried (one per day). |
| `trading_date` | Date (midnight timestamp) | The local trading day. |
| `open` | Float | The open of the day's first accepted minute, as delivered. |
| `high`, `low` | Float | The highest high and lowest low of the day's accepted minutes, as delivered. |
| `close` | Float | The close of the day's last accepted minute, as delivered. |
| `volume` | Integer | The total volume of the day's accepted minutes, as delivered. |
| `adj_factor` | Float | The day's split factor (T14): 0.5 for JORV before 1 April 2025, 1.0 otherwise. |
| `adj_close` | Float | `close × adj_factor`, not rounded. Daily returns use it (Appendix A). |
| `bars` | Integer | Accepted minutes the bar is built from: 390 on a full day, 210 on the 17 April early close, 345 on GALR's halt day; fewer when minutes were rejected or never arrived. |

### reconciliation (T16)

One row per run, company and trading day found in `daily_derived` or the vendor's file: 10,926 rows. Saved as
`output/reconciliation.csv` (dates as YYYY-MM-DD, `\n` line endings, an empty field for a missing value). In PostgreSQL:
`marketsim.reconciliation`, primary key (`run_id`, `security_id`, `trading_date`). See the reconciliation policy above for the rule.

| Column | Type | Meaning |
|---|---|---|
| `run_id`, `security_id`, `trading_date` | String, string, date | The day; the vendor's ticker resolved as of its date (T11). |
| `ticker_as_traded` | String | Our ticker for the day, or the vendor's when we have no bar. |
| `status` | String | `matched`, `mismatched`, `missing_at_vendor` or `missing_in_ours`, on the vendor's conventions. |
| `mismatched_fields` | String | The fields outside tolerance, pipe-separated in the order open, high, low, close, volume, for example `high\|volume`; `''` when none or when nothing was compared. Never null. |
| `status_as_delivered`, `mismatched_fields_as_delivered` | String | The same comparison on the raw values, without matching the vendor's conventions. |
| `bars` | Nullable integer | Accepted minutes in our daily bar; empty when we have no bar. |
| `adj_factor` | Nullable float | Our day's split factor; prices are compared × it and volume ÷ it. Empty when we have no bar. |
| `volume_unit` | Integer | The vendor's volume unit for the company: 100 for FENM (SEC006), 1 otherwise. |
| `derived_open`, `derived_high`, `derived_low`, `derived_close`, `derived_volume` | Nullable float, nullable integer | Our daily bar as delivered (the `daily_derived` values); empty for `missing_in_ours`. |
| `vendor_open`, `vendor_high`, `vendor_low`, `vendor_close`, `vendor_volume` | Nullable float, nullable integer | The vendor's row as delivered; empty for `missing_at_vendor`. |

### metrics (T17)

The four Milestone 1 metrics, one tidy table of 10,952 rows: for each metric one row per run and one for all of them, then
bar completeness per run, company and day. Saved as `output/metrics.csv`; in PostgreSQL, `marketsim.metrics`, with no
primary key, because its summary rows have no date. Its columns, and the policy behind every value, are in
[`metrics.md`](metrics.md).
