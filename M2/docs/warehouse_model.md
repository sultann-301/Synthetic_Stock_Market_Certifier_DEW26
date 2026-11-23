# The warehouse model: MarketSim Milestone 2

A star schema in PostgreSQL (brief: target data model), created by
[`marketsim_m2/warehouse/schema.sql`](../marketsim_m2/warehouse/schema.sql) (T7) and filled in T8
(dimensions), T9 (facts) and T10 (aggregates). Two schemas:

- **`dw`**: the star: dimensions, the symbol history, facts, aggregates and the source-file catalogue.
- **`analytics`**: Spark's results (T18 to T22), one table per analysis.

Every table states its grain as a PostgreSQL comment, so `\d+` in `psql` or Adminer shows it too.
The decisions behind this model are M2-T7-1 to M2-T7-9 in the [data dictionary](data_dictionary.md).

## The diagram

Only keys are shown; the columns are listed below. `||--o{` reads "one ... to many".

```mermaid
erDiagram
    source_file_catalog ||--o{ fact_bar_1m : "source_file"
    source_file_catalog ||--o{ fact_vendor_daily : "source_file"
    source_file_catalog ||--o{ fact_event : "source_file"
    source_file_catalog ||--o{ fact_rejected_record : "source_file"
    source_file_catalog ||--o{ dim_run : "source_file"
    source_file_catalog ||--o{ dim_symbol : "source_file"
    dim_run ||--o{ fact_bar_1m : "run_id"
    dim_run ||--o{ fact_bar_daily : "run_id"
    dim_run ||--o{ fact_vendor_daily : "run_id"
    dim_symbol ||--o{ fact_bar_1m : "security_id"
    dim_symbol ||--o{ fact_bar_daily : "security_id"
    dim_symbol ||--o{ fact_vendor_daily : "security_id"
    dim_symbol ||--o{ fact_event : "security_id"
    dim_symbol ||--o{ symbol_history : "security_id"
    dim_symbol ||--o{ symbol_version : "security_id"
    dim_date ||--o{ fact_bar_1m : "trading_date"
    dim_date ||--o{ fact_bar_daily : "trading_date"
    dim_date ||--o{ fact_vendor_daily : "trading_date"
    dim_date ||--o{ fact_event : "event_date"
    dim_time ||--o{ fact_bar_1m : "minute_of_session"
    dim_run ||--o{ symbol_daily_stats : "run_id"
    dim_run ||--o{ run_daily_market : "run_id"
    dim_run ||--o{ run_certification : "run_id"

    fact_bar_1m {
        text bar_id PK
        text run_id FK
        text security_id FK
        text ticker_as_traded
        date trading_date FK
        int minute_of_session FK
        text source_file FK
        bigint source_row
    }
    fact_bar_daily {
        text run_id PK
        text security_id PK
        date trading_date PK
    }
    fact_vendor_daily {
        text run_id PK
        text security_id PK
        date trading_date PK
        text source_file FK
    }
    fact_event {
        text event_id PK
        text security_id FK
        date event_date FK
        text source_file FK
    }
    fact_rejected_record {
        text source_file PK
        bigint source_row PK
        enum reject_reason
        text run_id "no foreign key"
    }
    dim_run {
        text run_id PK
        text config_version "unique with run_id"
    }
    dim_symbol {
        text security_id PK
        text ticker "current"
    }
    symbol_history {
        text security_id PK
        text change_type PK
        date effective_date PK
    }
    symbol_version {
        text security_id PK
        date valid_from PK
        date valid_to
    }
    dim_date {
        date date PK
    }
    dim_time {
        int minute_of_session PK
    }
    source_file_catalog {
        text source_file PK
        char sha256
    }
    symbol_daily_stats {
        text run_id PK
        text security_id PK
        date trading_date PK
    }
    run_daily_market {
        text run_id PK
        date trading_date PK
    }
    run_certification {
        text run_id PK
        text stylized_fact PK
    }
```

## The tables

Rows are those expected from the real pack; the stream (T13) adds to `fact_bar_1m` and
`fact_rejected_record`.

### Catalogue and dimensions

| Table | Grain: one row is | Key | Rows | Filled from (task) |
|---|---|---|---|---|
| `source_file_catalog` | one source file of the pack | `source_file` | 9 | T6's catalogue (T8, first: the dimensions point to it) |
| `dim_run` | one simulation run, with every setting | `run_id` (unique with `config_version`) | 3 | T5's flattened runs (T8) |
| `dim_symbol` | one security: 30 companies and the index | `security_id` | 31 | each security's latest version, so VALX is Technology (T8) |
| `symbol_history` | one change to a company's record, as delivered | (`security_id`, `change_type`, `effective_date`) | 3 | T5's history (T8) |
| `symbol_version` | one dated version of a security's record | (`security_id`, `valid_from`) | 34 | M1's symbol versions (T8) |
| `dim_date` | one weekday of the calendar, trading or not | `date` | 129 | the cleaned calendar (T8) |
| `dim_time` | one minute of the session | `minute_of_session` (0 to 389) | 390 | built from the session (T8) |

### Facts

| Table | Grain: one row is | Key | Rows | Filled from (task) |
|---|---|---|---|---|
| `fact_bar_1m` | one accepted minute bar of one security in one run | `bar_id`; unique (`run_id`, `security_id`, `bar_start_utc`) and (`source_file`, `source_row`) | 4,240,455 | the curated canonical bars (T9), the stream (T13) |
| `fact_bar_daily` | one trading day of one security in one run, with its vendor comparison | (`run_id`, `security_id`, `trading_date`) | 10,926 | the curated daily bars and reconciliation (T9) |
| `fact_vendor_daily` | one row of the vendor's file | (`run_id`, `security_id`, `trading_date`); unique (`source_file`, `source_row`) | 10,831 | the resolved vendor rows (T9) |
| `fact_event` | one accepted corporate event (events apply to every run) | `event_id`; unique (`source_file`, `source_row`) | 59 | T5's flattened events, less the 3 rejected (T9) |
| `fact_rejected_record` | one rejected record of any source file | (`source_file`, `source_row`) | 35,723 | the curated rejects (T9), the stream (T13) |

### Aggregates

| Table | Grain: one row is | Key | Rows | Filled from (task) |
|---|---|---|---|---|
| `symbol_daily_stats` | one run, security and trading day: returns and range terms | (`run_id`, `security_id`, `trading_date`) | 10,926 | SQL over `fact_bar_daily` (T10) |
| `run_daily_market` | one run and trading day: the market as a whole | (`run_id`, `trading_date`) | 369 | SQL over the daily stats and the index's minute bars (T10); `regime_ours` from T17 |
| `run_certification` | one run and stylized fact: value, threshold, verdict | (`run_id`, `stylized_fact`) | 15 | Spark SQL (T19) |
| `data_quality_metrics` | one metric (1 to 4) for one run or for all runs (`ALL`) | (`metric`, `run_id`) | 34 | SQL over the facts (T10); equal to M1's metrics |

T10 rebuilds `symbol_daily_stats`, `run_daily_market` and `data_quality_metrics` in one transaction.
T19 separately fills `run_certification`; it is not rebuilt by T10.

T17 additionally creates `dw.regime_ours`: 369 rows keyed by (`run_id`, `trading_date`). Its columns
are `index_log_vol`, `stock_log_vol`, `spread`, `companies`, `herfindahl`, `p_calm`, `p_normal`,
`p_stressed` and `regime`. The probabilities lie between zero and one; the three regime names are
`calm`, `normal`, `stressed`. See [the classifier](regime.md) for the evidence and estimation policy.
The current schema therefore has **17 dw tables**, rather than the original T7 count of 16.
Spark output tables and their keys are documented in the [data dictionary](data_dictionary.md);
stream recovery and bonus tables use the separate `stream` schema.

### Views

| View | Grain: one row is | Rows | What it adds |
|---|---|---|---|
| `trading_minute` | one minute of one trading day's own session | 48,180 | that day's band: the last 30 minutes are `close` (and win), the first 30 `open`, 12:00-13:29 `midday`; on the 17 April early close, `close` is 12:30-12:59 and `midday` 12:00-12:29 (T8) |
| `expected_bars` | one run, security and trading day that should trade | 10,926 | the bars it should have: that day's session minutes less announced halts, for every company listed that day and the index (metric 1; T10) |
| `vendor_comparison` | one run, security and day found on either side | 10,926 | M1's vendor comparison done again in SQL: status and mismatched fields on the vendor's conventions and as delivered, and the vendor's volume unit (metric 3; T10) |

The columns of every table, with their types and comments, are in `schema.sql`; notebook 02 lists them
as PostgreSQL reports them.

## How each table is loaded, so that loading twice changes nothing

| Tables | Method | What a second load does |
|---|---|---|
| The catalogue and the dimensions (T8) | **Upsert**: stage the rows, then one `INSERT ... ON CONFLICT ... DO UPDATE ... WHERE` the row differs. Never delete: facts point at these rows. | Inserts 0, updates 0 |
| The facts (T9) | **Replace the batch's slice**: set aside the rows outside it, `TRUNCATE`, drop the keys and links, `COPY` the slice, put the set-aside rows back, add the keys and links back (which checks every row at once). All five facts in one transaction. | Rewrites every row; every table's count and checksum stay the same |
| The aggregates (T10) | Rebuilt fully from the facts: `TRUNCATE`, then `INSERT ... SELECT`, in one transaction; `regime_ours` (T17) is set aside and put back | The same rows and checksums |

The batch's slice of a fact is its rows from the batch files (`source_file` is not `stream_bars.json`); for
`fact_bar_daily`, derived from the batch's bars alone, the whole table. So the stream's rows (T13) survive a
batch load, and a fact that left the source leaves the warehouse. While a fact is being replaced its table is
locked, so a query on it waits for the load to commit (about a minute) instead of seeing a half-written table.
After every load, each fact is read back and checked again (zone 3): `output/warehouse_checks.csv`.

## How a bar traded under an old ticker finds its company

SEC017 traded as ORBT until 16 March 2025 and as ORBX from 17 March (M1's HIS-1).

| Where | What it says |
|---|---|
| a February bar in `fact_bar_1m` | `security_id` = SEC017, `ticker_as_traded` = ORBT |
| `dim_symbol` | one row for SEC017: its current ticker, ORBX |
| `symbol_history` | SEC017, `ticker`, ORBT → ORBX, effective 2025-03-17, as delivered |
| `symbol_version` | SEC017 as ORBT up to 2025-03-16, as ORBX from 2025-03-17 |

So "who is it" is always `security_id`, "what was it called then" is `ticker_as_traded`, and "what was its
sector on that day" is one join to `symbol_version` on `security_id` with the date between `valid_from`
and `valid_to`.

## Where each rule lives

- **In PostgreSQL** (structure): primary, foreign and unique keys, NOT NULL, a few CHECKs on allowed values,
  and the reject reason as the enum `dw.reject_reason`, so the database refuses any other value.
- **In Pandera** (values): prices above 0, low ≤ open, close ≤ high, the session, freshness, the accounting.
  T9 runs the curated schemas of T4 again on the tables read back from PostgreSQL: the warehouse zone
  (bars, daily bars and rejects; the vendor rows and events rely on the database's own rules).
- **Times**: `_utc` columns are `timestamptz` (an instant); `_local` columns are `timestamp` without a zone
  (New York wall-clock time), as in M1; session hours are `time`.
