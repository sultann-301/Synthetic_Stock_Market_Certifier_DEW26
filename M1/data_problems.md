# Problems identified in the profiled data

Based on the initial full-data profile of the six requested MarketSim files. Counts come from [detailed profiles](reports/profiles.json), [quality checks](reports/quality_checks.csv), and [daily coverage](reports/bars_daily_coverage.csv). Findings may overlap, so their counts must not be added to obtain a total number of bad records. Some findings are inconsistencies requiring investigation rather than confirmed source errors.

1. **Duplicate minute-bar keys — 30,153 rows involved; 15,120 extra rows.**  
   In `bars_1m.parquet`, multiple rows share `(run_id, ticker, ts)`. The involved count includes the first row in each duplicate group; the extra count excludes it. No rows are exact duplicates across every column, so blindly keeping one could discard a revision or a different receipt. Keeping all can double-count volume.

2. **Missing closing prices — 854 bars.**  
   The `close` field is missing in `bars_1m.parquet`. These bars cannot provide a complete OHLC record and can affect return calculations and daily closing-price selection.

3. **Invalid OHLC relationships — 1,282 bars.**  
   A bar's high should be at least its open, close and low; its low should be at most its open, close and high. Some bars violate these relationships. For example, ARVT in RUN-2025A at `2025-01-06 12:13:00` has high `119.38` and low `119.73`, placing the high below the low.

4. **Negative trading volume — 853 bars.**  
   `bars_1m.parquet` contains negative values in `volume`, such as `-5,552`. Negative quantities are inconsistent with ordinary traded-volume bars and reduce daily volume totals when summed. Their intended meaning needs confirmation before correction.

5. **Run IDs without metadata — 260 bars.**  
   Bars refer to `RUN-TEST`, which is absent from `sim_runs.json`. These records cannot be linked to a supplied simulation configuration or run window.

6. **Unrecognized ticker values — 392 bars.**  
   Some tickers, including the sampled `ZZZT`, are absent from the symbol master, historical ticker names and configured index names. These bars cannot be assigned to a known instrument using the supplied reference data.

7. **Mixed timestamp formats and timezone conventions.**  
   The bar feed mixes naive local timestamps, UTC timestamps ending in `Z`, and day/month strings. For example, RUN-2025B uses UTC while A/C mostly use local timestamps. A single-format parser or treating every value as UTC would misparse or shift valid bars. The profile honors explicit offsets and interprets naive values in `America/New_York`; this local-time interpretation remains an assumption.

8. **Unparseable timestamps — 266 bars.**  
   Some `ts` values, such as `not-a-time`, cannot be interpreted using the supported formats. These records cannot be assigned reliably to a minute or day and were excluded from temporal comparisons and daily aggregation.

9. **Receipts before the interpreted bar start — 78 bars.**  
   After timezone conversion, `received_at` is earlier than `ts`. One sampled bar is dated `31/03/2025 10:15` but was received on February 4. This indicates a timing inconsistency under the parser's assumptions; possible causes include an incorrect date, timezone or receipt timestamp.

10. **Bars on dates absent from, or marked nontrading in, the calendar — 11,346 bars.**  
    These parsed bar dates conflict with `exchange_calendar.csv`. For example, bars exist on January 20, which the supplied calendar marks as nontrading. The comparison establishes a disagreement between files; it does not establish whether the bars or the calendar are wrong.

11. **Bars outside the supplied session — 5,475 bars.**  
    These timestamps fall before session open or at/after session close. A normal 09:30–16:00 session accepts minute-start stamps from 09:30 through 15:59; a sampled bar starts at 09:25. Early-close days use their supplied close time. This check assumes minute-start timestamps and regular-session coverage.

12. **Unexpected or unassessable minute coverage — 1,352 observed daily groups.**  
    A group is one `(run_id, date, ticker)`. Of the flagged groups, **1,217 have fewer** distinct raw timestamps than expected, **106 have more**, and **29 have no available expected session duration**. A normal full session expects 390 minutes. The last 29 are included by the current report's comparison with a missing expected value, so they are not confirmed numerical mismatches. This check does not detect entirely absent groups, and equal counts do not prove the correct minutes are present.

13. **Duplicate simulation run ID — two records for RUN-2025B.**  
    `sim_runs.json` contains four records but only three distinct run IDs. The two B records have different creation timestamps. Joining bars to metadata by `run_id` alone can duplicate results unless a revision-selection rule is defined.

14. **Potential volatility-unit inconsistency — one run.**  
    RUN-2025C has `parameters.volatility.sigma_annual = 18`, while the other runs use `0.18`: a 100-fold difference. This is a suspicious parameter value requiring confirmation of units and intent, not proof that C should be changed to `0.18`.

15. **Duplicate security identifier — two records for SEC009.**  
    `symbols.csv` contains 31 rows but only 30 distinct security IDs. Both SEC009 records describe the same identifier, so a join on `security_id` can multiply rows unless the duplicate is resolved.

16. **Inconsistent ticker and company-name casing.**  
    The SEC009 records use `ISTK` versus `istk`, and `Iston Therapeutics` versus `ISTON THERAPEUTICS`. The ticker check flags one non-uppercase row. Case-sensitive matching can treat these as different instruments even though their security ID is the same. This overlaps with the duplicate-security finding above.

17. **Daily keys present in only one source — 128 keys.**  
    After aggregating minute bars, 128 `(run_id, date, ticker)` keys have no counterpart in the comparison with `vendor_daily.csv`. These are coverage disagreements; they do not by themselves prove which source is missing valid data.

18. **Daily opening-price disagreements — 182 matched groups.**  
    The first non-null minute-bar open differs from the vendor's daily open by more than `0.011`. For example, JORV in RUN-2025A on January 2 has bar-derived open `455.96` versus vendor open `227.98`. This example suggests different price-adjustment conventions may be worth checking, but the profile does not establish the cause.

19. **Daily highest-price disagreements — 234 matched groups.**  
    The maximum minute-bar high differs from the vendor's daily high by more than `0.011`. Missing or invalid bars, session differences or adjustment conventions are possible explanations requiring investigation.

20. **Daily lowest-price disagreements — 233 matched groups.**  
    The minimum minute-bar low differs from the vendor's daily low by more than `0.011`. The discrepancy means the two sources do not currently agree on the day's lowest price under the profiling method.

21. **Daily closing-price disagreements — 201 matched groups.**  
    The last non-null minute-bar close differs from the vendor's daily close by more than `0.011`. Missing closing values or final-minute records can affect which value the aggregation selects.

22. **Daily volume disagreements — 8,694 matched groups.**  
    Summed minute-bar volume differs from vendor daily volume; this check requires exact agreement. For example, ARVT in RUN-2025A on January 2 totals `2,380,977` from bars versus `2,368,997` from the vendor. Duplicate bars, negative volumes, missing minutes or different volume conventions may contribute; their individual effects have not been isolated.

## How to interpret this list

Items 17–22 are the report's `cross_file` checks: they compare daily aggregates of `bars_1m.parquet` with `vendor_daily.csv`. Aggregation uses the raw records, including duplicate and otherwise flagged bars, and skips null price values. The comparison therefore does not establish which source is correct. Counts are daily groups or keys, not individual minute bars.

The current coverage calculation counts distinct **raw timestamp strings**, so equivalent timestamps written in different formats can be counted separately. Calendar and timestamp assumptions influence the temporal flags. Source fingerprints and sampled evidence are retained in `profiles.json`.

No standalone defect was established in `symbol_history.csv` by the performed checks: it has no missing values or duplicate candidate keys, and its security IDs exist in the master. Its dated ticker, sector and share-count changes still need to be applied in historical joins; that lifecycle-aware validation was outside the initial profile.

Blank session times on the five nontrading calendar dates, 123 blank calendar notes, and 30 blank delisting dates are not automatically errors. The calendar extending to July 1 beyond the June 30 run window is also not itself a defect. `vendor_daily.csv` passed the performed standalone missing-value, key and OHLCV checks, while the cross-file disagreements above remain unresolved.
