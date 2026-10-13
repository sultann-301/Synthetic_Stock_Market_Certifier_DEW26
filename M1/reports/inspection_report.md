# Initial data inspection

Full scan of the six requested files. No source records were modified.

## Inventory

| File | Rows | Columns | Exact extra duplicates | Rows in duplicate key groups |
|---|---:|---:|---:|---:|
| bars_1m.parquet | 4,276,175 | 9 | 0 | 30153 |
| exchange_calendar.csv | 129 | 6 | 0 | 0 |
| sim_runs.json | 4 | 24 | 0 | 2 |
| symbol_history.csv | 3 | 5 | 0 | 0 |
| symbols.csv | 31 | 7 | 0 | 2 |
| vendor_daily.csv | 10,831 | 8 | 0 | 0 |

## Checks with findings

| File | Check | Affected rows |
|---|---|---:|
| bars_1m.parquet | OHLC envelope invalid | 1,282 |
| bars_1m.parquet | Negative volume | 853 |
| bars_1m.parquet | Unknown run | 260 |
| bars_1m.parquet | Unknown ticker including history/index | 392 |
| symbols.csv | Ticker differs from uppercase | 1 |
| sim_runs.json | Annual sigma greater than 1 | 1 |
| bars_1m.parquet | Unparseable timestamp | 266 |
| bars_1m.parquet | Receipt precedes bar start | 78 |
| bars_1m.parquet | Date absent or nontrading in supplied calendar | 11,346 |
| bars_1m.parquet | Outside session [open, close) | 5,475 |
| bars_1m.parquet | Observed day has minute-count mismatch | 1,352 |
| cross_file | Daily keys absent from one source | 128 |
| cross_file | Daily open mismatch | 182 |
| cross_file | Daily high mismatch | 234 |
| cross_file | Daily low mismatch | 233 |
| cross_file | Daily close mismatch | 201 |
| cross_file | Daily volume mismatch | 8,694 |

## bars_1m.parquet

Candidate key: `run_id, ticker, ts`.

| Column | Inferred type | Missing | Distinct |
|---|---|---:|---:|
| run_id | object | 0 | 4 |
| ticker | object | 0 | 33 |
| ts | object | 0 | 96213 |
| open | float64 | 0 | 99143 |
| high | float64 | 0 | 99575 |
| low | float64 | 0 | 99478 |
| close | float64 | 854 | 99694 |
| volume | int64 | 0 | 124275 |
| received_at | datetime64[ms, UTC] | 0 | 179463 |

## exchange_calendar.csv

Candidate key: `date`.

| Column | Inferred type | Missing | Distinct |
|---|---|---:|---:|
| date | object | 0 | 129 |
| is_trading_day | bool | 0 | 2 |
| session_open | object | 5 | 1 |
| session_close | object | 5 | 2 |
| timezone | object | 0 | 1 |
| note | object | 123 | 6 |

## sim_runs.json

Candidate key: `run_id`.

| Column | Inferred type | Missing | Distinct |
|---|---|---:|---:|
| run_id | object | 0 | 3 |
| config_version | object | 0 | 2 |
| created_at | object | 0 | 2 |
| seed | int64 | 0 | 3 |
| window.start | object | 0 | 1 |
| window.end | object | 0 | 1 |
| universe.stocks | int64 | 0 | 1 |
| universe.index.ticker | object | 0 | 1 |
| universe.index.method | object | 0 | 1 |
| universe.index.base_level | int64 | 0 | 1 |
| parameters.volatility.sigma_annual | float64 | 0 | 2 |
| parameters.climate.states | object | 0 | 1 |
| parameters.climate.variance_multiplier | object | 0 | 1 |
| parameters.climate.transition_matrix | object | 0 | 2 |
| parameters.news_memory.alpha | float64 | 0 | 2 |
| parameters.news_memory.beta | float64 | 0 | 1 |
| parameters.news_memory.gamma | float64 | 0 | 2 |
| parameters.intraday.open_boost | float64 | 0 | 2 |
| parameters.intraday.close_boost | float64 | 0 | 2 |
| parameters.shocks.distribution | object | 0 | 1 |
| parameters.shocks.df | int64 | 0 | 1 |
| parameters.jumps.rate_per_day | float64 | 0 | 1 |
| parameters.factors.market_weight | object | 0 | 1 |
| parameters.factors.sector_share | float64 | 0 | 1 |

## symbol_history.csv

Candidate key: `security_id, change_type, effective_date`.

| Column | Inferred type | Missing | Distinct |
|---|---|---:|---:|
| security_id | object | 0 | 3 |
| change_type | object | 0 | 3 |
| old_value | object | 0 | 3 |
| new_value | object | 0 | 3 |
| effective_date | object | 0 | 3 |

## symbols.csv

Candidate key: `security_id`.

| Column | Inferred type | Missing | Distinct |
|---|---|---:|---:|
| security_id | object | 0 | 30 |
| ticker | object | 0 | 31 |
| company_name | object | 0 | 31 |
| sector | object | 0 | 7 |
| listing_date | object | 0 | 30 |
| delisting_date | object | 30 | 1 |
| shares_outstanding | int64 | 0 | 30 |

## vendor_daily.csv

Candidate key: `run_id, date, ticker`.

| Column | Inferred type | Missing | Distinct |
|---|---|---:|---:|
| run_id | object | 0 | 3 |
| date | object | 0 | 123 |
| ticker | object | 0 | 32 |
| open | float64 | 0 | 8535 |
| high | float64 | 0 | 8501 |
| low | float64 | 0 | 8429 |
| close | float64 | 0 | 8492 |
| volume | int64 | 0 | 10730 |

## Method and limits

- CSV types are inferred. Empty fields count as missing; missing delisting dates and calendar notes may be expected.
- Nested run fields are flattened with dotted names. Arrays remain arrays in JSON samples.
- Explicit timestamp offsets/Z are honored. Naive ts values are interpreted in America/New_York, inferred from session stamps and receipt times. Slash dates use day/month/year. Timestamp ranges are normalized to UTC. Sessions assume minute-start stamps and exclude session close. Invalid timestamps are excluded from temporal comparisons and daily aggregation and reported separately.
- Minute coverage counts unique timestamps within observed daily groups. Entirely absent groups and listing/delisting eligibility need a separate lifecycle-aware completeness check.
- Daily OHLCV uses chronological first non-null open, maximum high, minimum low, last non-null close and summed volume (pandas skips null values). Vendor keys are joined as supplied; duplicates can multiply matched rows. Minute uniqueness uses the raw ts field, so equivalent timestamps in different formats can be counted separately.
- Price comparison tolerance is 0.011 to allow cent rounding. Volume tolerance is zero.
- Examples (up to five per check), SHA-256 source fingerprints, numeric percentiles and run coverage are in profiles.json. All zero-result checks are retained in quality_checks.csv.
- No market-calendar verification, corrections, outlier removal, or model-performance conclusions were attempted.
