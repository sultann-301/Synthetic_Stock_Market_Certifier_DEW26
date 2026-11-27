# M2 data dictionary and design choices

This is the reference for field meanings, table grains and current implementation policies.
The project overview and M2 brief require provenance, natural keys, history, contracts,
idempotent loading, Kafka processing and twelve metrics. Choices below explain how M2 implements
those requirements and why. Legacy `M2-T…` identifiers connect them to code and notebook comments;
related decisions are grouped by subject rather than repeated in development order.

M1's [null, time, symbol, deduplication and reconciliation policies](../../M1/docs/data_dictionary.md#policies)
are inherited through imports. M1 files remain unchanged. [Metrics](metrics.md) defines each
metric's population, window, estimator and null policy; [report](report.md) holds measured results;
[findings](data_quality_findings.md) tracks defects and requirement gaps.

## Fields and conventions

| Field or family | Meaning and storage |
|---|---|
| `run_id`, `security_id` | Stable simulation and instrument identities. Ticker spelling is not a company key. `INDEX` identifies the synthetic index. |
| `ticker_as_traded` | Source-date ticker, retained through renames. `dim_symbol` stores latest attributes; `symbol_version` supplies dated attributes. |
| `source_file`, `source_row` | Catalogue filename and zero-based source position; CSV header/blank lines excluded, JSON list positions and Parquet row positions preserved. |
| `bar_id` | `run_id|security_id|UTC minute`; stable accepted minute identity. |
| `_utc`, `_local`, `trading_date` | UTC instant (`timestamptz`), New York wall clock (`timestamp` without zone), exchange-local date. Session hours are `time`. |
| `minute_of_session` | Zero-based position since that day's open; the closing boundary is excluded. |
| `open`, `high`, `low`, `close`, `volume` | Supplied unadjusted prices and share volume. Vendor conventions do not overwrite them. |
| `adj_factor`, `adj_close` | Backward split factor and `close × adj_factor`. Returns use adjusted prices. |
| `lateness_s`, `quality_flags` | Receipt delay from minute-end and nonfatal pipe-separated flags. Empty flags mean checked with no flag, not null. |
| `reject_reason`, `reject_detail`, `raw_payload` | One closed-enum reason, explanation, and original record text. Unknown run/ticker values remain storable in rejects. |
| Returns | Natural-log ratios; daily close-to-close, overnight and intraday moves are distinct. Annualisation uses 252 trading days. |
| `regime`, `regime_ours`, `p_*` | Our climate labels and probabilities, never the held-out truth during fitting. |
| `value`, `numerator`, `denominator`, `n` | Metric result, optional counting components and sample size. Undefined/unused components may be null. `ALL` is a documented pooled population. |

## Warehouse model

DDL and exact column types: [warehouse/schema.sql](../marketsim_m2/warehouse/schema.sql).
`dw` holds the warehouse, `analytics` Spark outputs, and `stream` recovery/bonus tables.
PostgreSQL comments state each table's grain. The schema has 17 `dw` tables, including
the source catalogue, symbol versions and our regimes.

```mermaid
erDiagram
    source_file_catalog ||--o{ fact_bar_1m : source_file
    source_file_catalog ||--o{ fact_rejected_record : source_file
    dim_run ||--o{ fact_bar_1m : run_id
    dim_symbol ||--o{ fact_bar_1m : security_id
    dim_date ||--o{ fact_bar_1m : trading_date
    dim_time ||--o{ fact_bar_1m : minute_of_session
    dim_symbol ||--o{ symbol_history : security_id
    dim_symbol ||--o{ symbol_version : security_id
    dim_run ||--o{ fact_bar_daily : run_id
    dim_symbol ||--o{ fact_bar_daily : security_id
    dim_date ||--o{ fact_bar_daily : trading_date
    dim_symbol ||--o{ fact_event : security_id
    dim_run ||--o{ run_certification : run_id
```

The diagram shows core relationships; DDL also enforces vendor, event and catalogue links.
Counts below distinguish batch populations from the normal July stream.

| Table | One row and key | Source / count |
|---|---|---|
| `source_file_catalog` | Source file; `source_file` | Nine raw pack files |
| `dim_run` | Run; `run_id`, also unique with `config_version` | Three flattened runs |
| `dim_symbol` | Instrument; `security_id` | 30 companies plus INDEX |
| `symbol_history` | Delivered change; `(security_id, change_type, effective_date)` | Three history records |
| `symbol_version` | Dated instrument version; `(security_id, valid_from)` | 34 versions from M1 |
| `dim_date` | Calendar weekday; `date` | 129 rows, including 124 trading days |
| `dim_time` | Session minute; `minute_of_session` | 390 minutes, 09:30–15:59 |
| `fact_bar_1m` | Accepted bar; `bar_id`; unique `(run_id, security_id, bar_start_utc)` and `(source_file, source_row)` | 4,240,455 batch + 1,671 stream |
| `fact_bar_daily` | Derived daily bar plus vendor verdict; `(run_id, security_id, trading_date)` | 10,926 batch days |
| `fact_vendor_daily` | Vendor bar; `(run_id, security_id, trading_date)`, unique source position | 10,831 vendor rows |
| `fact_event` | Accepted event; `event_id`, unique source position | 59; applies across runs |
| `fact_rejected_record` | Rejected input; `(source_file, source_row)` | 35,723 batch + 142 stream |
| `symbol_daily_stats` | Return/range terms; `(run_id, security_id, trading_date)` | 10,926 derived rows |
| `run_daily_market` | Market day; `(run_id, trading_date)` | 369 run-days |
| `data_quality_metrics` | Metric/scope; `(metric, run_id)` | 34 SQL metric rows |
| `regime_ours` | Climate/evidence/probabilities; `(run_id, trading_date)` | 369 run-days |
| `run_certification` | Fact verdict; `(run_id, stylized_fact)` | 15 Spark scorecard rows |

Views: `trading_minute` expands actual daily sessions and bands (48,180 rows);
`expected_bars` gives session minutes minus halts for every eligible run/security/day (10,926);
`vendor_comparison` independently reconstructs delivered and vendor-convention verdicts (10,926).
The catalogue holds path, format, size, SHA-256, record count/unit, ingestion time and format metadata.

### Identity and history choices

| Policy / legacy IDs | Choice and reason |
|---|---|
| Natural keys, T7-4; T9-8 | Retain supplied stable text identities rather than surrogate counters: repeats need no external mapping and keys cannot shift when rows are added. Measured additional key/index cost is about 490 MB; [key-cost evidence](evidence/key_costs.csv). |
| Dated attributes, T7-2/6; T8-3 | `dim_symbol` uses the latest cleaned version; history remains as delivered and `symbol_version` materializes M1's dated lookup. VALX is currently Technology, but pre-May rows join its earlier Energy version. This avoids repeating history reconstruction in SQL. |
| Denormalisation, T7-3/5 | Facts retain `ticker_as_traded` and minute bars retain UTC/local time for direct interpretation. The daily vendor verdict shares the daily bar's grain. Company name, sector and shares remain in dimensions to avoid update anomalies. |
| Provenance, T7-7/8 | Every stored source filename references the catalogue. Reject `run_id` has no foreign key because unknown runs must be retained. Structural keys/links live in PostgreSQL; detailed value rules live in Pandera. |
| Rejected-record identity, T3-5 | Unlike the other four facts, `fact_rejected_record` carries no `security_id` or `ticker_as_traded`: it keeps M1's reject columns, with `ticker` exactly as received and the whole record in `raw_payload`. A reject's identity is often the very thing that is wrong (an unlisted ticker, an unknown run, an empty or unparseable field), so resolving it at load time would either fail or invent an identity, and a normalised ticker would hide what was delivered. Where the received ticker does resolve on its date, S4 joins it to `security_id` (`analytics.completeness_and_rejects`) and keeps the unresolvable ones as their own rows. |
| Calendar, T8-1/5/6 | Build dates/minutes from the supplied calendar. Trading-day numbers skip holidays. Bands give the last 30 minutes priority, then open, then 12:00–13:29 midday. The early close therefore has a different close band; the normal-day intraday analysis excludes it to avoid mixing close with midday. |

For example, SEC017's February fact retains ORBT, its current dimension says ORBX, and history
records the rename effective 17 March. Dated joins use stable security plus validity interval,
not the current ticker. The supplied index has no source row in `symbols.csv`; its definition
comes from run configuration.

### Loading and derived values

| Policy / legacy IDs | Choice and reason |
|---|---|
| Dimensions, T8-4/7/8 | Stage then upsert changed rows only, catalogue first, all in one transaction. Retain/report dimension keys absent from the new source so existing fact links remain valid. Read back every loaded table; test folders never load the warehouse. |
| Facts, T9-2/3 | Replace only each batch source slice; preserve stream rows. In one transaction, set aside outside rows, truncate, temporarily remove keys, `COPY` in 250,000-row chunks, restore outside rows and exact constraints, then `ANALYZE`. Rebuilding indexes once beat per-row checks; failure inside loading rolls back all five facts. Queries wait on the replacement lock. |
| Load performance, T9-3 | Transaction-local maintenance memory is 512 MB. The recorded comparison found 63 seconds for this method versus 93 for staged upsert and 293 for delete/COPY with constraints in place. [Measurements](evidence/load_methods.csv) were rolled back; timings are machine-specific. |
| Repeat checks, T9-1/5/6; T26-5/8 | Compare counts and sums of `hashtextextended(row as text, 0)`, then read back values/types, rerun bar/daily/reject schemas and check links/provenance. Tests measure pre-existing stream rows and plant non-colliding keys. Counts alone cannot detect changed values; checksums are change detectors, not cryptographic proof. |
| Aggregates, T10-2/3/6 | Rebuild small SQL summaries transactionally. Daily adjusted returns use date-ordered prior closes; first returns are null. Market intraday realised volatility uses adjacent minute returns only. Preserve classified regimes; certification is loaded separately by S5. |
| Reconciliation, T9-4; T10-5/7 | Keep M1's verdict on daily facts and independently recompute it in SQL. Compare adjusted prices within half a cent and volume in its inferred power-of-ten unit. Missing sides are separate. Use double-precision half-even rounding and exact float parsing so all M1 numerators, denominators and values agree. |

The pipeline validates dimensions, facts (including zone 3) and aggregates inside each stage's
write transaction. A failed final comparison rolls back that stage. Low-level helpers also accept
an existing connection, so notebook examples use the same transaction for writes and checks.

## Contracts and quarantine

Source: M2 task 1 and the shared rejection vocabulary; implementation choices T2–T4.
[Record models](../marketsim_m2/contracts/records.py), [reason selection](../marketsim_m2/contracts/reasons.py),
[zone schemas](../marketsim_m2/contracts/schemas.py).

| Choice | Reason |
|---|---|
| Validate original records per format; CSV values remain text, JSON remains nested, Parquet uses 200,000-row batches. Explicitly parse numeric CSV fields and reject inappropriate booleans/fractional integers. | Models must see delivered structure; batch reads bound memory. |
| Forbid missing/extra keys, but allow present-null bar fields and preserve raw timestamp text. Keep original inputs rather than model dumps. | Structural checking must not pre-empt M1's business priority or erase evidence; a duplicate with empty close still receives `DUPLICATE_BAR`. |
| Validate nested run arrays and event-type-specific details; EOS is its own model. Test the regime-label model with invented rows only. | Nested dictionaries and control messages require actual structure checks without exposing held-out answers. |
| Unparseable JSON → `UNPARSEABLE_RECORD`; required empty value → `MISSING_REQUIRED_FIELD`; other broken structure → `SCHEMA_VIOLATION`, selecting one reason by priority. | Text `"N/A"` differs from null. Readable bars continue to M1's established cross-record/business checks. |
| Halt on invalid reference rows or broken whole-file structures/types; quarantine individual event/vendor/bar records. | A defective reference or missing column can invalidate every downstream interpretation. |
| Filter quarantined event positions before flattening or curation; retain positions and rejected payloads. | A parser must not fail on an event already refused at the door. Empty event-type detail columns remain available even when all such events are rejected. |
| Raw tables check shape/accounting; curated bars check finite positive prices/factors, nonnegative volume/lateness, valid OHLC, unique identities, valid references/session and allowed flags. | Raw dirty values belong to cleaning; curated guarantees protect downstream calculations. |
| Quarantine failing curated bar rows before building daily bars. Halt on failed derived/reference/reject rows or table-level checks. Name row checks by their enum reason and collect failures lazily. | A bad bar is isolatable; a broken derived table indicates an implementation or structural failure requiring a halt. |
| Freshness requires newest bars on each run's final date and no receipt after that run's selected export. | Late bars are permitted by M1; an arbitrary delay cap would contradict that policy, while receipt after export is impossible. |
| Rebuild curated outputs through M1's functions, compare with saved M1 tables, and write reports only for real raw inputs. | Proves compatibility under M2's dependencies and prevents broken fixtures overwriting production evidence. |

The enum order is `DUPLICATE_BAR`, `UNKNOWN_SYMBOL`, `UNKNOWN_RUN`, `MALFORMED_TIMESTAMP`,
`OUTSIDE_SESSION`, `INVALID_OHLC`, `INVALID_NUMERIC_RANGE`, `MISSING_REQUIRED_FIELD`,
`LATE_BEYOND_WATERMARK`, `UNPARSEABLE_RECORD`, `SCHEMA_VIOLATION`.
Cross-record decisions are not made by an isolated Pydantic model.
Broken copies are generated from raw files into ignored `data/`; real inputs are never edited.
The evidence wrapper accepts a demonstration only when the run exits 1 with the contract message
that should stop it (the door's missing `close`; curated freshness naming the planted row), and
itself exits 1 otherwise, so an out-of-memory kill can no longer pass as a demonstration.

## Flattening and catalogue

M2 task 3; choices T5–T6. [Flattening SQL](../marketsim_m2/flatten/) and
[catalogue](../marketsim_m2/catalog.py) preserve these rules:

- Declare JSON/CSV types rather than infer them. Cast offset timestamps to UTC instants explicitly;
  keep an event's source-local date separately. Automatic inference can lose zones or move its date.
- Flatten each run's fixed-state arrays/matrix into columns, but event lists into rows with original
  zero-based positions. File-level exchange metadata is not repeated on every fact. This preserves grain.
- Keep latest equivalent run export per key, convert percentage sigma while retaining its original,
  normalize tickers and split ratios, and halt on conflicting exports or invalid nested/history values.
  These are M1 decisions re-expressed in DuckDB, not new interpretations.
- Use in-memory UTC DuckDB and external `.sql` files; match M1's output types, including nullable halt
  minutes. Compare flattened values/types with M1 on each real-pack run.
- Catalogue all nine inputs. Hash SHA-256 in 1 MB chunks and reject delivery checksum differences.
  CSV counts exclude header/blank lines, JSON counts elements, and Parquet uses footer rows;
  reader counts must agree. Format-specific header/footer metadata explains what each count means.
- Keep the first ingestion time for unchanged `(name, hash)` and commit the small catalogue CSV.
  This makes fresh-clone provenance stable. Labels are hashed and line-counted without inspecting
  their truth values for classification. Raw files remain in M1 rather than adding object storage.

## Storage choices

M2 task 2; choices T11. Full measurements are linked in the [report](report.md#storage-benchmark).
The lake retains 20 canonical columns with warehouse-compatible types and microsecond timestamps:
Spark cannot read the curated nanosecond timestamp encoding. Files are sorted by run, security and
time to help row-group pruning. Hive folders expose partition keys as columns.

Benchmark CSV, single-file snappy/zstd, and zstd partitions by run, run/month and run/day. Verify
whole-row hashes and equal query answers before comparing median timings after a warm-up, on both
host-shared and container-local disks. Quote empty CSV flags and disable quoted-null recognition
so empty text survives. Write one folder with one `COPY` to retain sorting and stable file counts;
DuckDB's partition writer otherwise split folders and lost ordering. Choose by-run zstd for few
files, useful run pruning and much smaller size than CSV. Rebuild ignored lake files from curated
data; the full workflow separately runs the benchmark. The pipeline writes the new lake beside the
current one, checks its fingerprint there, and only then swaps it in, so an interrupted or wrong write
leaves the previous lake intact.

## Streaming choices

M2 task 4; choices T12–T15 and T26-4. [Producer](../marketsim_m2/stream/producer.py),
[consumer](../marketsim_m2/stream/consumer.py), [stream DDL](../marketsim_m2/stream/schema.sql).

| Choice | Reason |
|---|---|
| Raw `marketsim.bars`, curated `marketsim.bars.curated`, rejected `marketsim.bars.rejected`: three partitions, one replica, ticker keys. Reject incompatible existing layouts without resetting topics. | Preserves per-ticker order and existing progress on the single broker. |
| Send source order, source-row headers and original malformed string bytes; recover routing keys without repairing payloads. Confirm data delivery before copying EOS to every partition. | All bad inputs must reach validation, and completion must cover all partitions. |
| Pace data at 100 messages/second by default, configurable with `--rate` or `replay(..., rate=...)`; require a finite positive rate. Use monotonic deadlines and wait a full interval after each send; do not pace EOS after delivery confirmation. | Implements M2 task 4 without altering event timestamps. Backpressure may slow replay but cannot create catch-up bursts; EOS remains a completion signal. Verified by deterministic clocks and an isolated live replay. |
| Producer idempotence, `acks=all`, bounded queue/flush checks; each invocation appends a replay. | Acknowledged completion is explicit; producer retries do not provide exactly-once results across separate invocations. |
| Buffer one session, pause finished partitions, require matching EOS on all three, cap at 10,000 data records and default 30-second idle timeout. | Earliest recorded receipt decides duplicates, not cross-partition Kafka arrival order. Incomplete/oversized sessions halt without progress. |
| Apply shared raw contracts then M1 cleaning; extend only INDEX lookup through the supplied calendar and explicitly reject malformed receipt text. | July INDEX bars remain valid without altering M1's batch window; malformed JSON timestamps cannot silently become null. |
| Upsert baseline facts and exact output journal in one database transaction, then publish Kafka outputs and offsets transactionally. Output readers use `read_committed`. | Recovery after database commit reuses identical saved decisions, without claiming an atomic commit across both systems. |
| Advisory lock, stable transactional identity, explicit partition assignment, group `marketsim-t13`. | One local consumer avoids concurrent writers racing over the same finite replay. |
| Journal identity includes group/topic/ending offsets and input hash; retain it for recovery. New replays preserve source-keyed facts but append Kafka outputs. | A retry and a deliberate replay differ. Do not delete topics/reset offsets under a saved journal. |
| `auto.offset.reset = earliest`: a group with no committed offset starts at the beginning; restarts resume from committed positions. The late-start proof measures both settings on a finished topic, then runs the real consumer, using temporary topics/groups, acknowledged producer completion and source-row/offset assertions. | Kafka's default, `latest`, would read nothing when the consumer starts after the producer has finished; `earliest` reads every retained message. Test resources do not reset production progress. |
| Retry only coordinator-not-ready errors with 0.5-second exponential backoff capped at 8 seconds, for at most 60 seconds; wait up to 30 seconds for topic metadata. | Broker health/creation acknowledgements do not prove immediate coordinator/metadata readiness. Permanent/fatal errors still halt. |

### Watermark and windows

The optional group is `marketsim-t15`. Outputs are `marketsim.bars.watermarked`,
`marketsim.bars.watermark-rejected`, and `marketsim.bars.windows-5m`, read with `read_committed`.
Track maximum valid event minute per run/ticker while messages arrive; reject strictly before
maximum minus 60 seconds and allow equality. Invalid records cannot advance the clock. Earlier
business reasons win over watermark lateness. Receipt-delay `LATE` flags are a separate concept.

UTC five-minute intervals are start-inclusive/end-exclusive, grouped by run/security. OHLC,
volume and bar count use accepted bars only, with no filling. Finalize at all EOS markers to
preserve duplicate selection; this is finite-session Python aggregation, not Spark's global
watermark or an unbounded continuously emitted window. State resets per session. Separate
latest-replay snapshots and a versioned journal identity prevent mixing bonus/baseline decisions.

| Stream table | Key and values | Null/meaning rules |
|---|---|---|
| `completed_session` | `session_id`; `input_hash`, `results` JSON, `saved_at` | Required fields; persistent replay recovery, not market observations |
| `watermarked_record` | `(source_file, source_row)`; `kind`, `reason`, `record` JSON | Reason null exactly for accepted rows; original canonical/reject fields preserved |
| `window_5m` | `(run_id, security_id, window_start)`; `record` JSON | Window start/end, ticker, OHLC, volume/count; latest optional replay only |

## Spark and analysis policies

M2 task 5; choices T16, T18–T23. Read minute bars from partitioned Parquet and small references
from PostgreSQL queries; send SQL `time` and reject enums as text to avoid Spark type changes.
Broadcast dimensions explicitly because JDBC size is unknown to the planner; adaptive execution
can otherwise decide to broadcast only after the expensive bar shuffle. Retain four shuffle
partitions, adaptive coalescing/skew handling, and run/security partition keys when moving bars.
No symbol is a true hot row key, so salting would add complexity without addressing the cause.
INDEX is excluded from cross-stock sums; DALN's concentration is described rather than removed.

### Analytics tables

Every result is overwritten through JDBC, then receives a primary key and grain comment.
That makes repeat runs replace results and makes duplicate grain an explicit database failure.
A1 is computed/cached once and reused, so derived analyses share daily-bar definitions.

| Table | Grain (primary key) | Columns |
|---|---|---|
| `analytics.daily_ohlcv` (A1, 10,926 rows) | `run_id`, `security_id`, `trading_date` | `ticker_as_traded`, `is_index`, `open`, `high`, `low`, `close` (as delivered), `volume`, `adj_factor`, `adj_close`, `bars` (minute bars used), `log_return` (empty on a run's first day), `abs_log_return` |
| `analytics.volatility_by_regime` (A2, 368) | `run_id`, `security_id`, `regime` (`calm`, `normal`, `stressed`, `all`) | `ticker`, `sector`, `is_index`, `days` (returns used), `realised_vol`, `parkinson_vol` (both annualised), `parkinson_to_realised` |
| `analytics.rolling_correlation` (A3, 144,480) | `run_id`, `security_a`, `security_b`, `trading_date` | `days` (days in the 20-day frame where both had a return), `correlation` (empty unless 20) |
| `analytics.intraday_profile` (A4, 1,170) | `run_id`, `minute_of_session` | `clock_time_local`, `band_normal_day`, `days`, `company_returns`, `company_mean_abs_return`, `index_mean_abs_return`, `company_mean_volume` (empty returns at minute 0) |
| `analytics.volatility_memory` (A5, 279) | `run_id`, `security_id`, `lag` (1, 5, 20) | `ticker`, `is_index`, `pairs` (pairs of days used), `autocorrelation` |

| Table | Grain (primary key) | Columns |
|---|---|---|
| `analytics.most_volatile_stocks` (S1, 15 rows) | `run_id`, `volatility_rank` (1 to 5) | `security_id`, `ticker`, `sector`, `days`, `realised_vol` (annualised), `companies_ranked`, `companies_too_short` |
| `analytics.index_drops` (S2, 15) | `run_id`, `drop_rank` (1 to 5) | `trading_date`, `index_return`, `regime`, `next_date`, `next_regime`, `next_abs_return`, `next_abs_vs_median`, `next_range_log`, `next_range_vs_mean`, `median_abs_return` |
| `analytics.sector_correlation` (S3, 27) | `run_id`, `regime`, `relation` (`within`, `across`, `all`) | `pairs`, `min_days`, `max_days`, `mean_correlation`, `median_correlation` |
| `analytics.completeness_and_rejects` (S4, 95) | `run_id`, `symbol` | `security_id` (empty when no security), `expected_bars` (empty for RUN-TEST and unknown tickers), `accepted_bars`, `completeness`, `rejected_bars`, `received_bars`, `reject_rate`, and one count per reason: `duplicate_bar`, `unknown_symbol`, `unknown_run`, `malformed_timestamp`, `outside_session`, `invalid_ohlc`, `invalid_numeric_range`, `missing_required_field`, `late_beyond_watermark`, `unparseable_record`, `schema_violation` |
| `analytics.certification_scorecard` (S5, 15) | `run_id`, `stylized_fact` (`volatility_clustering`, `fat_tails`, `leverage_effect`, `intraday_shape`, `crisis_correlation`) | `measure`, `value`, `threshold`, `passed`, `observations` (n), `null_model`, `note`; copied into `dw.run_certification` |

`analytics.required_metrics` is keyed by `(number, metric, run_id, subject)`; values/counts/sample
size follow [metric-specific null policies](metrics.md). All metric numbers appear among its 388 rows.

| Analysis / legacy IDs | Choice and reason |
|---|---|
| A1, T18-5 | Minute-order first open/last close, daily split factor and prior-date adjusted close reproduce M1; first daily return remains null. |
| A2, T18-6 | Assign a return to its ending day's regime. Realised/Parkinson use the same days; absent regime/security combinations have no row, one-return sample volatility is null. |
| A3, T18-7; T23 | Form unordered company pairs (`a < b`), use calendar trading-day range −19…0, and require 20 paired returns. A row-count frame could bridge missing days. A range self-join independently checks every window; time calculations by summing result columns so optimization cannot discard them. |
| A4, T18-8 | Adjacent minute returns only; no overnight return at minute zero. Exclude early-close days because their closing minutes occupy normal-day midday positions. |
| A5, T18-9 | Join on calendar trading-day numbers at lags 1, 5, 20; correlate only valid pairs. Row offsets would change the meaning of a lag across gaps. |
| S1, T19-3 | Rank top five companies using at least 60 daily returns; break ties by security ID. This prevents a short recent listing dominating on little evidence. |
| S2, T19-4 | Rank five negative INDEX days with a next trading day; compare next-day absolute return with typical median absolute return and range with mean range. Approximate median accuracy 10,000 states its rank error. |
| S3, T19-5 | Join date-valid sector versions and our regimes. Require ten common days per pair/regime; within/across relation follows sectors on that day. This retains C's short calm period while respecting VALX's sector change. |
| S4, T19-6 | Count each received bar once; retain unresolved tickers and RUN-TEST as separate rows with nothing expected. Dropping them would understate rejects. |
| Plans/validation, T20–T21 | Compare identical S3 with/without broadcast hints, clearing cached A1 first; retain planned and adaptive executed plans. Validate persisted A1/S4 using independent files and fixed seed 2026; counts exact, prices 0.005, ratios 1e-9. Other analyses have independent regression calculations. |

### Regime classification

Choices T17-1–8. Classifier features use adjacent adjusted-minute returns and at least 30 company
returns per day. The evidence is index log-volatility minus mean company log-volatility; common
volatility level/news/intraday effects largely cancel. With market weight `m` and capitalization
concentration `H = sum(w_i^2)`, predict spread as `0.5 ln(m + (1−m)H)`. This names states from
configuration rather than arbitrary cluster labels.

Decode each run with its configured transition matrix and stationary initial probabilities.
Fit three emission offsets and shared Gaussian noise by EM across runs; a 2% outlier floor
prevents one extreme day forcing two climate changes. Viterbi supplies labels and forward/backward
probabilities quantify uncertainty. Transitions are not fitted: configured persistence reduces
noise without a chosen smoothing window. Features use one minute window/aggregation to avoid
duplicated work. Checks use configured volatility multipliers, state shares/change counts and
synthetic sequences, not truth labels.

Write complete labels/evidence/probabilities to `dw.regime_ours` and the market summary in one
transaction; reject incomplete run-day coverage. The scorer alone opens held-out truth once.
Fingerprint checks and label-access tests prevent fitting/rescoring against answers. The scored
`regime.py` retains its historical `docs/regime.md` comment: changing even that comment would
invalidate its recorded code fingerprint. This section replaces that former document.

### Certification policy

Choice M2-T19-7, revised 27 November. Thresholds are our implementation policy, not supplied
instructor thresholds. Let `z=1.6449`; observations are those used for each measure.

| Fact | PASS rule | Reason / interpretation |
|---|---|---|
| Clustering | Lag-1 absolute-return correlation > `z/sqrt(n)` | Approximate one-sided null band |
| Fat tails | Population excess kurtosis > `z sqrt(24/n)` | Approximate null band for this estimator |
| Leverage | Return/next absolute-return correlation < `−z/sqrt(n)` | Direction is negative |
| Intraday shape | Edge/midday absolute-return ratio > `1 + z sd(daily ratios)/sqrt(days)` | Uses observed day-to-day spread around a flat-day baseline |
| Crisis correlation | Mean stressed-minus-calm correlation over shared eligible pairs > 0 | Descriptive direction only; overlapping pairs do not justify an independent-pair confidence band |

Missing, zero or negative crisis increases fail. Its paired population can differ from metric
11's separate regime means. S5 overwrites `analytics.certification_scorecard`, then replaces
`dw.run_certification` transactionally without dropping warehouse constraints; the note retains
sample size and interpretation. Values/verdicts are in the [report](report.md#certification).

## Runtime and reproducibility

Choices T0–T1, T24–T26. Python 3.11 and pinned dependencies reuse M1's working environment and
course tools; M2 uses pyarrow 26 while M1's artifacts came from an older version, so comparisons
guard compatibility. Keep code in one importable package; notebooks demonstrate it rather than
copying implementations. PostgreSQL/Adminer, single-broker KRaft Kafka and Spark Connect run in
Docker; separate ports/project name avoid M1 conflicts. Use service names inside containers,
127.0.0.1 outside. Spark mounts only generated M2 data, keeping truth labels out of its filesystem.

Only workbench builds the shared Python image; workflow reuses it to avoid simultaneous tag
exports. Fourteen stages run sequentially in fresh processes to release client memory, preserve
first stage failure and write status. Replay stages drain pending sessions without resetting
offsets. Reuse the one-time score only when all fingerprints match. Use LF checkouts so Windows
does not alter the recorded classifier hash. Default Spark heap is 1 GB; about 8 GB Docker memory
leaves space for batch work. Bounded download retries avoid hanging builds without hiding failure.
The [verification record](../README.md#verification) distinguishes current workflow results from
the earlier isolated clean-clone, full-suite and notebook checks. Documentation cannot resolve
the [open implementation findings](data_quality_findings.md#open-implementation-findings).
