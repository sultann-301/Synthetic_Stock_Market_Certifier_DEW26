# Data-quality findings: MarketSim Milestone 2

The problems Milestone 2 finds that Milestone 1 did not cover: what the contracts catch at each door
(T3, T4), and the live stream, `stream_bars.json` (T12 to T15). The findings on the batch files are
in [M1's findings](../../M1/docs/data_quality_findings.md) and are not repeated here.

## Format

The same four parts as M1, so the two documents read alike. Every finding has an ID (letters for its
file or step, then a number) and:

- **Evidence:** what was found, with counts.
- **Detected by:** the check that found it, and the notebook section or test it lives in.
- **Decision:** what the pipeline does about it: a reject reason from DD §4 (`ENUM`), a non-fatal flag
  (`flag:NAME`), or why the data is kept as it is.
- **Rows affected:** the final count, after deduplication and the §4 order give each rejected row one
  reason.

## Index

| ID | Problem | Decision | Rows affected (final) |
|---|---|---|---|
| DOOR-1 | None: the seven batch files have exactly the structure their contracts describe | Nothing quarantined at the door; M1's rules decide every reject | 0 of 4,287,235 records |
| ZONE-1 | None: every curated table keeps every guarantee of its zone contract, and equals M1's output | Nothing quarantined between zones | 0 of 4,240,455 curated bars |
| STR-1 | 13 stream elements are cut-off JSON text | `UNPARSEABLE_RECORD` at the door | 13 final rejects in T13 |
| STR-2 | 13 stream bars have the text `"N/A"` as their close | `SCHEMA_VIOLATION` at the door | 13 final rejects in T13 |

The original door inspection is retained below as historical evidence. T13 confirmed both counts
while processing Kafka messages; the complete 142-reject breakdown and T15's separate demonstration
appear later in this document. Known implementation issues are listed in the
[review guide](deliverables.md#open-audit-findings--recorded-not-fixed-by-t25).

## The door (T3)

### DOOR-1. The batch files have the promised structure

- **Evidence:** all 4,287,235 records pass their models: 129 calendar days, 31 symbol rows, 3 history
  changes, 4 run objects, 62 events, 10,831 vendor rows and 4,276,175 bars. No key is missing or
  unknown, every CSV row has as many fields as its header, every number and date is written in its
  format, and every nested run object has the complete tree.
- **Detected by:** `readers.run_door` (notebook 01, section 2; `tests/test_readers.py`,
  `TestRealPack`). The report is in [`output/door_report.csv`](../output/door_report.csv).
- **Decision:** nothing to quarantine. The problems M1 found in these files (high below low, negative
  volumes, empty closes, broken timestamps, duplicates, unknown tickers and runs, bars outside the
  session) are business problems in records of the right shape; T2's models let them through on
  purpose (M2-T2-3), and M1's cleaning gives each its one reason.
- **Rows affected:** 0.

## Between zones (T4)

### ZONE-1. The curated tables keep every guarantee

- **Evidence:** the raw bars as M1's reader returns them have §3.5's columns and types and all 4,276,175
  rows once. After M1's cleaning, the 4,240,455 canonical bars pass every rule of the curated contract:
  types, positive and finite prices and adjusted prices, non-negative volume and lateness, valid OHLC,
  unique keys, known runs, a company version valid on each bar's date, every minute inside its day's
  session, M1's quality flags only, freshness (all three runs end on 30 June 2025, their window's last
  day, and the last bar arrived on 30 June at 20:28 UTC, before the earliest export on 2 July at
  06:00 UTC) and the accounting (4,276,175 received = 4,240,455 accepted + 35,720 rejected). The
  35,723 rejects, 10,926 daily bars, 10,926 reconciliation rows and the four reference tables pass
  theirs. Every curated table equals M1's committed output, value for value.
- **Detected by:** `python -m marketsim_m2.pipeline` (stage `curate`), reported in
  [`output/zone_checks.csv`](../output/zone_checks.csv) and [`output/curated_vs_m1.csv`](../output/curated_vs_m1.csv);
  notebook 01, section 6.
- **Decision:** nothing to quarantine. The contracts stay in the pipeline as the safety net that proves
  M1's cleaning still holds on every run; on deliberately broken input they catch what they should
  (`docs/evidence/failing_run.txt`).
- **Rows affected:** 0.

## The stream (first seen in T2, reasons from T3)

`stream_bars.json` has 1,814 elements: 1,800 bar objects, 13 strings and the `EOS` control record,
last. T2's test (`RecordTests.test_stream_shapes_and_known_broken_inputs` in
[test_contracts.py](../tests/test_contracts.py)) first counted the shapes below; T3's rule gives each
its reason.

### STR-1. Cut-off JSON text

- **Evidence:** 13 elements are strings holding JSON cut off in the middle, for example
  `{"run_id":"RUN-2025A","ticker":"JORV","ts":"2025-07-01 09:34:00","open":177.02,"high":1`
  (position 149).
- **Detected by:** `readers.check_json_text` fails to parse them (notebook 01, section 4;
  `TestJsonText.test_the_streams_broken_records_through_the_same_rule`).
- **Decision:** `UNPARSEABLE_RECORD`, with the text kept as the raw payload. Nothing in them can be
  trusted, not even the ticker that seems readable, so no other check runs.
- **Rows affected:** 13 at the door; final count in T13.

### STR-2. A close written as the text "N/A"

- **Evidence:** 13 bar objects have `"close": "N/A"` where a number belongs (the first at position 21,
  WESB at 09:30). Separately, 13 other bars have an empty (`null`) close: those have the right shape,
  pass the door, and reach M1's rule for an empty close, `MISSING_REQUIRED_FIELD`.
- **Detected by:** the stream bar model refuses `"N/A"` as a number (`close: Input should be a valid
  number`).
- **Decision:** `SCHEMA_VIOLATION`, not `MISSING_REQUIRED_FIELD`: under M1's null policy a value is
  missing only when it is empty, and `"N/A"` is text of the wrong type (decision M2-T3-3).
- **Rows affected:** 13 at the door; final count in T13.

## T13 final stream decisions

All 1,813 data messages are accounted for: 1,671 accepted and 142 rejected, each once. The three
Kafka EOS messages are control messages and do not become facts. Counts follow the shared
M1 priority for readable bars and T3's door reasons for unreadable/wrongly shaped inputs.

| Reason | Rejected records |
|---|---:|
| DUPLICATE_BAR | 26 |
| UNKNOWN_SYMBOL | 11 |
| UNKNOWN_RUN | 13 |
| MALFORMED_TIMESTAMP | 26 |
| OUTSIDE_SESSION | 1 |
| INVALID_OHLC | 13 |
| INVALID_NUMERIC_RANGE | 13 |
| MISSING_REQUIRED_FIELD | 13 |
| UNPARSEABLE_RECORD | 13 |
| SCHEMA_VIOLATION | 13 |
| **Total** | **142** |

Detected by `clean_replay`, proven in [test_consumer.py](../tests/test_consumer.py) and the real
Kafka/PostgreSQL run. Every reject preserves the original payload and source row. Late accepted
bars retain M1's LATE flag; no LATE_BEYOND_WATERMARK decision is made before T15. INDEX is resolved
through July using the supplied calendar: 56 INDEX bars are accepted, with its other source records
subject to the same quality rules as every instrument. The batch-only interval from M1 is unchanged.

## T15 optional late-record proof

The original replay adds **zero** LATE_BEYOND_WATERMARK rejects: optional totals remain 1,671
accepted and 142 rejected. It produces 360 five-minute summaries, containing all 1,671 accepted
bars and volume 17,426,735. Arrival delay in received_at is not the event-time watermark.

A separate Kafka experiment delays the unchanged ASTR 09:31 record (source row 50) until after
its 09:35 record. The cutoff is then 09:34, so the delayed record gets one reason,
LATE_BEYOND_WATERMARK. The other three records yield two windows with independently verified
volumes 15,464 and 5,130. The test changes message order, never the raw pack or its values.
[Evidence](evidence/watermark.json); [full replay](evidence/watermark_full_replay.json).
