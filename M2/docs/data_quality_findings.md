# M2 data quality and open findings

The 27 November 2026 [result review](evidence/results_review_2026-11-27.json) confirms the original
production results. The subsequent [warehouse/metric verification](evidence/fixes_2_3.json)
preserves warehouse counts/checksums and adds three volume ratios. Findings inherited from M1 remain in
[M1's findings](../../M1/docs/data_quality_findings.md); this register covers M2 additions.
Each entry states the evidence, detection, decision and affected population.

## Data findings

| ID | Evidence and detection | Decision | Affected records |
|---|---|---|---:|
| DOOR-1 | All seven batch files pass their raw record contracts; [door report](../output/door_report.csv). | No structural quarantine. Business-rule violations still reach M1's cleaning. | 0 quarantined of 4,287,235 |
| ZONE-1 | Rebuilt tables equal M1, and all [zone checks](../output/zone_checks.csv) pass. | No additional zone rejects. | 0 additional rejects among 4,240,455 accepted bars |
| STR-1 | Thirteen stream entries are cut-off JSON text; JSON parsing fails. | `UNPARSEABLE_RECORD`; preserve original text and source row. | 13 |
| STR-2 | Thirteen stream bars have `close: "N/A"`; the numeric model rejects text. | `SCHEMA_VIOLATION`. A separate null close receives `MISSING_REQUIRED_FIELD`. | 13 |

Normal streaming accounts for **1,813 data records: 1,671 accepted and 142 rejected**. End markers
are control messages. The [late-start proof](evidence/late_start.json) checks every source row once.

| Reject reason | Count |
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

The original optional replay adds no watermark rejection. The separate four-record
[watermark experiment](evidence/watermark.json) catches ASTR source row 50, delivered after
its cutoff, as one `LATE_BEYOND_WATERMARK`. Its three accepted bars produce window volumes
15,464 and 5,130. These test records do not add to the production reject total.

## Fixed implementation findings

| ID | Problem and detection | Fix and verification | Affected records |
|---|---|---|---|
| HANDOVER-1 | Downstream parsers could inspect already-quarantined malformed events. Found by inspection and [regression fixtures](../tests/test_event_handover.py). | Filter rejected positions before T4/T5 parsing; retain original positions/payloads. Tests cover mixed and all-rejected events. Latest real-pack comparisons remain unchanged. | Three bad events per fixture; no extra supplied-pack rejects |
| CERT-1 | The crisis confidence band treated overlapping stock pairs as independent. Found in S5 review and [rule fixtures](../tests/test_crisis_rule.py). | Use strictly positive paired increase as a descriptive pass. Both database scorecards now have threshold zero and descriptive notes. | Three scorecard rows; verdicts unchanged |
| PACE-1 | The producer sent without the fixed pace required by M2 task 4. | Default 100 data messages/second, configurable with `--rate`; monotonic waits prevent catch-up bursts. [20 focused tests](evidence/replay_pacing.json) and the [three Kafka stages](evidence/kafka_rerun.json) pass. | 1,813 original data records and three end markers verified; warehouse checksums unchanged after normal and watermark consumption |
| COMMIT-1 | Final warehouse comparisons ran after committing the writes. | Dimensions, facts/zone 3 and aggregate comparisons now run inside their stage's write transaction. Injected late failures roll back; all three real-data stages pass. [Tests/evidence](evidence/fixes_2_3.json). | All 17 warehouse tables retain their counts/checksums, including stream records |
| VOLUME-1 | Metric 10 reported the price ratio without an explicit volume ratio. | Add mean company volume per bar, open/close divided by midday, excluding INDEX and early-close days. Independent DuckDB calculation verifies all three ratios. [Policies/results](metrics.md). | Three new metric rows; original 385 agree within 1e-12; CSV/database now hold 388 |

## Open implementation findings

| ID | Evidence and detection | Required correction | Impact |
|---|---|---|---|
| EVIDENCE-1 | [Failure log](evidence/failing_run.txt): structure test exits 1 correctly; freshness test exits `-9` during curation. [Docker inspection](evidence/oom_investigation.json) confirms `OOMKilled: true`; allocation was about 6 GB at diagnosis and is now raised to 8 GB. [Wrapper](../marketsim_m2/broken_pack.py) returns 0 regardless. | Validate each expected exit/diagnostic and rerun the freshness demonstration with the increased memory. | Memory setting applied; one demonstration still awaits a completed rerun; no extra production rejects |
| FILES-1 | [Parquet writer](../marketsim_m2/storage.py) removes old generated files before writing replacements. | Validate a temporary replacement before switching it into place. | Interruption can leave incomplete generated data; raw inputs allow rebuilding |

After the focused pacing test, the [Kafka-only rerun](evidence/kafka_rerun.json) passed the paced
replay with both consumers, late-start proof and watermark proof (seven proof tests, none skipped).
Both modes retain 1,671 accepted/142 rejected records; the optional mode has 360 windows.
Minute, reject and daily fact counts/checksums were unchanged by that rerun. The later warehouse
and metric fixes were verified separately in [focused evidence](evidence/fixes_2_3.json), with
updated notebook examples and cleared stale outputs. The original full-workflow status is retained;
the full workflow, full suite and complete notebooks were not rerun for these fixes.
Earlier focused fix tests and the 25 November full verification are distinct from the latest run;
see the [verification summary](../README.md#verification).
