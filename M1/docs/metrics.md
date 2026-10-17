# Milestone 1 metrics

The four Milestone 1 metrics, each with the policy that produced it: its population (which rows count), its time
window and its null policy (what a missing value does), as the overview (§4) asks. They are computed in pandas over
the curated outputs by `build_metrics` in [`marketsim/cleaning.py`](../marketsim/cleaning.py); notebook 01,
section 16, prints the same numbers, and both write [`output/metrics.csv`](../output/metrics.csv).

**Window, for all four:** 2 January to 30 June 2025, the batch window of the three runs (§1). Every bar with a date lies
inside it (T12). Rows whose timestamp is broken (425) still count where the population is the received bars, because they
were received in the batch file. 1 July, the stream day, belongs to Milestone 2.

**Aggregation, for all four:** a run's value, and the value for all runs, is a pooled ratio: the summed numerator over the
summed denominator, so every bar or day weighs the same. A rate with nothing to divide by is empty, never 0 or 1.

## Values

| Metric | RUN-2025A | RUN-2025B | RUN-2025C | RUN-TEST | All | All: numerator / denominator |
|---|---|---|---|---|---|---|
| 1 · Bar completeness | 0.999001 | 0.998962 | 0.998962 | | **0.998975** | 4,240,455 / 4,244,805 |
| 2 · OHLC validity rate | 0.999701 | 0.999700 | 0.999700 | 1.000000 | **0.999700** | 4,274,039 / 4,275,321 |
| 3 · Reconciliation rate | 0.677741 | 0.669903 | 0.667681 | | **0.671775** | 7,276 / 10,831 |
| 3 · as delivered (for comparison) | 0.644241 | 0.636893 | 0.635584 | | 0.638907 | 6,920 / 10,831 |
| 4 · Rejected-record rate | 0.012461 | 0.008087 | 0.004297 | 1.000000 | **0.008353** | 35,720 / 4,276,175 |
| 4 · Late-record rate | 0.005006 | 0.004994 | 0.004998 | | **0.004999** | 21,199 / 4,240,455 |

`RUN-TEST` is not a run (BAR-1): its 260 bars appear only where the population is every received bar.

## 1 · Bar completeness

- **Definition** (Given, Appendix A): accepted bars / expected bars, per run, symbol, and day; expected = session minutes on
  the calendar for every symbol listed that day, plus the index, minus announced halt minutes.
- **Value:** 0.998975 for all runs (4,240,455 / 4,244,805); per run 0.999001 (1,413,522), 0.998962 (1,413,467) and
  0.998962 (1,413,466), each out of 1,414,935 expected bars. Per run, company and day, `metrics.csv` has 10,926 values:
  7,387 company-days have every expected bar, the lowest is 0.9333 (a block of 26 minutes missing), none is above 1.
- **Population:** the 10,926 expected company-days of T9 (D-T9-4): every trading day in each run's window, every company
  listed that day (CELK from 3 March, DOVV from 12 May, YARL until 29 April) and the index. A day expects its session
  minutes (390, or 210 on the 17 April early close), minus announced halt minutes: GALR's 45 on 12 February (EVT-2), so
  345, in every run (§3.7). Accepted bars are the canonical bars of that run, company and day.
- **Null policy:** a company-day with no accepted bar counts 0, never empty (none occurs; the fewest is 208 of 210). No
  company-day expects 0 bars. Bars on a closed day, before the open or after the close (16,764, all `OUTSIDE_SESSION`)
  and bars of a ticker with no company that day are on no expected day, so they are outside the population.
- **Options not taken:** the mean of the 10,926 daily ratios is 0.9989747, against 0.9989752 pooled. Without the index,
  0.998958. Without subtracting the halt, GALR's three halt days would read 345 / 390 = 0.8846.

## 2 · OHLC validity rate

- **Definition** (Given, Appendix A): bars with low ≤ open, close ≤ high and positive prices / bars checked.
- **Value:** 0.999700 for all received bars (4,274,039 / 4,275,321); per run 0.999701, 0.999700 and 0.999700; `RUN-TEST`
  1.000000 (260 / 260).
- **Population:** every row of `bars_1m.parquet`, rebuilt from the two curated tables: the accepted bars of
  `canonical_bars` and the rejected bars' raw payloads in `rejects`. Duplicates, bars outside the session and bars of
  unknown runs or tickers all count, because the rule is about the values received. A bar is valid when
  low ≤ min(open, close), max(open, close) ≤ high, and all four prices are above 0.
- **Null policy:** a bar with a missing price cannot be checked and is left out of both counts: the 854 bars with an empty
  close (BAR-4). No other price is ever missing, and no price is 0 or below.
- **What fails:** the 1,282 bars whose high is below their low (BAR-5): 1,272 rejected as `INVALID_OHLC`, 5 as
  `DUPLICATE_BAR` and 5 as `OUTSIDE_SESSION`, which rank higher in §4.
- **Options not taken:** over the accepted bars only, the rate is 1 by construction, since every invalid bar was rejected.
  Counting a missing close as invalid gives 0.999500. Leaving out duplicates, or `RUN-TEST`, gives 0.999700 too.

## 3 · Minute-to-daily reconciliation rate

- **Definition** (Given, Appendix A): derived daily bars matching the vendor's (prices within half a cent, volume exact) /
  days compared; report matched, mismatched, and missing on either side.
- **Value:** 0.671775 for all runs (7,276 / 10,831); per run 0.677741 (2,448 / 3,612), 0.669903 (2,415 / 3,605) and
  0.667681 (2,413 / 3,614). Missing: 95 days at the vendor (30, 37, 28), none in ours.
- **Population:** the company-days on both sides, from `output/reconciliation.csv` (T16), compared on the vendor's
  conventions: split-adjusted prices and volume (REC-4), FENM's volume in hundreds (REC-5). See the reconciliation policy in
  the data dictionary.
- **Null policy:** a day missing on one side is not compared and is left out of both counts; it is reported as
  `missing_at_vendor` or `missing_in_ours`.
- **Why it is not higher:** every mismatch has an explanation (T16): the vendor counts minutes we rejected or never
  received (3,493 days, REC-1), runs past run B's 17 April early close (30, REC-2), and has closes 1 to 5 cents off (32,
  REC-3).
- **Options not taken:** as delivered, without matching the two conventions, 0.638907. Counting the 95 missing days as
  mismatches, 0.665934.

## 4 · Rejected-record rate and late-record rate

- **Definitions** (Given, Appendix A): rejected / received; late-accepted / accepted. A record is late when `received_at`
  is more than 60 seconds after the end of the bar.
- **Values:** rejected 0.008353 for all received bars (35,720 / 4,276,175); per run 0.012461 (17,836 / 1,431,358),
  0.008087 (11,524 / 1,424,991), 0.004297 (6,100 / 1,419,566), and 1.000000 for `RUN-TEST` (260 / 260). Late 0.004999
  for all runs (21,199 / 4,240,455); per run 0.005006 (7,076), 0.004994 (7,059) and 0.004998 (7,064).
- **Population, rejected:** every row of `bars_1m.parquet`, each counted once: accepted (`canonical_bars`) plus rejected
  (`rejects`, bars only), per run as delivered. Run A rejects most because it traded through the 20 January holiday
  (11,346 bars, SES-1); run B's bars after the 17 April early close add 5,415 (SES-2).
- **Population, late:** the accepted bars. Late means `lateness_s` above 60; exactly 60 is not late (no bar sits there).
- **Null policy:** every received row is either accepted or rejected, and lateness is known for every accepted bar (only the
  425 broken timestamps, all rejected, have none), so neither rate has a null.
- **Events:** 3 of the 62 events are rejected too (EVT-3). They are not mixed into the bar rate: events have no run and a
  different grain. Counting them would move the rejected rate from 0.0083533 to 0.0083538.
- **Options not taken:** leaving out `RUN-TEST`'s 260 bars, the rejected rate is 0.008293.

## Layout of `output/metrics.csv`

One tidy table, 10,952 rows. The 26 summary rows come first (for each metric, one row per run, then one for all of them);
the 10,926 completeness rows per run, company and day follow. Written with `\n` line endings and an empty field for a
missing value; a rerun writes the same bytes.

| Column | Type | Meaning |
|---|---|---|
| `metric` | String | `bar_completeness`, `ohlc_validity_rate`, `reconciliation_rate`, `reconciliation_rate_as_delivered`, `rejected_rate` or `late_rate`. |
| `scope` | String | `run`, `all` (every run of the population together) or `run, symbol, day` (completeness only). |
| `run_id` | String | The run; `''` for `all`. |
| `security_id` | String | The company or `INDEX` for `run, symbol, day`; `''` otherwise. |
| `trading_date` | Date | The day for `run, symbol, day`; empty otherwise. |
| `numerator`, `denominator` | Integer | The two counts; for example, accepted bars and expected bars. |
| `value` | Float | `numerator / denominator`, not rounded; empty when the denominator is 0 (never in this pack). |
