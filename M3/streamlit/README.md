# Streamlit dashboard

The certification dashboard over the warehouse that the Airflow pipeline builds. It
uses the shared `M3/.venv` environment (see the [M3 README](../README.md)) and only
reads the warehouse: every connection is read-only and has a 15-second statement
timeout.

## Run it

Start the M3 stack and let the pipeline finish once (`cd M3; docker compose up -d`).
The stack publishes its warehouse on `127.0.0.1:5436`, which is the dashboard's
default. Then, from `M3/`:

```powershell
.\.venv\Scripts\streamlit run streamlit/app.py --server.address 127.0.0.1
```

On macOS or Linux, use `.venv/bin/streamlit` instead. The app opens at
http://127.0.0.1:8501.

To read another MarketSim warehouse, for example M2's on port 5435, set
`MARKETSIM_POSTGRES_URL` first:

```powershell
$env:MARKETSIM_POSTGRES_URL = "postgresql+psycopg://marketsim:marketsim@127.0.0.1:5435/marketsim"
```

If the warehouse does not answer, the app shows that error and stops.

## Layout

| File | What it holds |
| --- | --- |
| `app.py` | The entry point. It checks the warehouse, shows **Data as of** above every page, draws the sidebar filters and registers the pages with `st.navigation`. |
| `db.py` | The one cached read-only engine (`st.cache_resource`) and `query()`, the single cached helper (`st.cache_data`, 10 minutes) that every page queries through, always with bound parameters. |
| `filters.py` | The shared filters: run, sector, symbol, date range and regime. An empty choice means all. `where()` turns them into the SQL condition for a table. It names the filters that table cannot apply, so a page can say so rather than ignore them. |
| `ui.py` | `empty_state()`, the one message every chart shows when its filtered query is empty. It also holds the fixed colour-blind-safe colours: regimes calm `#0072B2`, normal grey and stressed `#D55E00`; pass blue and fail orange. |
| `pages/overview.py` | The KPI row and the certification scorecard. |
| `pages/market_behaviour.py` | The five market-behaviour charts. |
| `market.py` | M2's measures in pandas: rolling volatility, excess kurtosis, the leverage pairs, volatility memory (A5), sector correlation (S3) and the intraday profile query (A4). The page uses them when a filter narrows the data. |
| `tests/test_market.py` | Checks that, unfiltered, each `market.py` measure reproduces M2's stored table or scorecard value within 1e-9. |
| `pages/*.py` | Data quality, Stream and Drill-down (T6). These are placeholders for now. |

## Overview page

- **KPI row:**
  - **Bar completeness and accepted bars.** Completeness is the sum of `dw.fact_bar_daily.bars` divided by `dw.expected_bars`. It follows every filter. The regime filter keeps only the run and day pairs that our classifier (`dw.regime_ours`) labelled with a chosen regime.
  - **Rejected bars and reject rate.** They come from `analytics.completeness_and_rejects` and follow run, sector and symbol. A rejected record has no reliable trading date, so the date and regime filters do not apply. The page says so whenever either one is set.
  - **Facts passed per run**, for example "4 of 5 facts".
- **Certification scorecard.** It is a grid of runs against the five stylized facts. Each cell shows the measured value against its threshold, with ✓ for a pass and ✗ for a fail, so a reader does not rely on colour. The title states the finding, for example "Leverage effect fails in every run; 11 of 15 checks pass". The measures cover the whole batch window, so the scorecard follows the run filter only. An expander gives each fact's measure, its null model and the note for each run.

## Market behaviour page

There is one chart per question in the brief. Each title states what the chart finds for the current
filters; for example, "Stressed days are 2.0× to 3.9× as volatile as calm days in every run".

| # | Chart | Source |
| --- | --- | --- |
| 1 | The 20-day rolling volatility (annualised) over time, one panel per run, with our regime labels shaded behind it | `analytics.daily_ohlcv`, `dw.regime_ours` |
| 2 | A histogram of the index's daily log returns against a fitted normal curve, with the excess kurtosis in each panel's title | `analytics.daily_ohlcv` (index) |
| 3 | The leverage effect: today's return against the size of tomorrow's move, with the five worst index days ringed. Volatility memory: the autocorrelation of absolute returns at lags 1, 5 and 20 | `analytics.daily_ohlcv`, `analytics.index_drops`, `analytics.volatility_memory` |
| 4 | The intraday shape: the mean absolute minute return and the mean volume by minute of the session, in two charts rather than a second y-axis | `analytics.intraday_profile` |
| 5 | The mean pair correlation within and across sectors, on calm, normal and stressed days | `analytics.sector_correlation` |

How the filters apply:

- **Run:** every chart.
- **Symbol and sector:** these choose the subject of charts 1 and 3. That subject is the index by default, or the mean of the chosen securities. They also choose the companies in charts 4 and 5. Chart 2 always reads the index, as the fat-tails check does, and says so when either filter is set.
- **Dates:** every chart. Chart 1 computes its rolling window on the full series first, then crops it, so the first days in the range have a full 20-day window.
- **Regime:** this keeps the chosen regimes' days in charts 1 to 5, and blanks the line in chart 1 outside them. The one exception is volatility memory: a lag needs consecutive trading days, and the page says the filter does not apply there.
- **Recomputing:** M2 stored each measure for the whole window. When a filter narrows a chart's data, the page recomputes that measure with M2's own rules in `market.py`, and the caption names which source was used. The intraday profile is then recomputed from `dw.fact_bar_1m` in SQL. One run takes about 5 s. A selection that needs longer than the 15 s statement timeout shows a warning asking for narrower filters.
- **Empty results:** a chart whose filtered data is empty shows `empty_state()`.

Lab 9's rules:

- Bars start at zero, including the histogram, which uses an explicit `y2 = 0`.
- Regimes always use the same Okabe-Ito colours (calm `#0072B2`, normal grey and stressed `#D55E00`) and never red against green. Runs use the remaining Okabe-Ito colours plus a dash pattern each.
- Categories keep their natural order: calm, normal, stressed, and lags 1, 5 and 20.
- No chart has a second y-axis.
- Legends are single lines above each chart group, so no chart loses plot height to its legend.

Check the measures against M2 (this needs the warehouse), from `M3/`:

```powershell
.\.venv\Scripts\python -m unittest discover -s streamlit/tests -v
```

## Data as of

`dashboard_prep` refreshes `dw.symbol_daily_stats`, `dw.run_daily_market` and
`dw.data_quality_metrics` after the analyses and metrics finish. The `analytics`
tables, `dw.run_certification` and the stream results supply the other panels.
`app.py` reads the timestamp with:

```sql
SELECT data_as_of, dag_run_id FROM dashboard.refresh_status WHERE singleton;
```

There is one row, for the latest committed refresh. A failed refresh keeps the
previous timestamp and summaries. Before the first success there is no row, and the
app shows "not refreshed yet". The timestamp marks when the data refresh finished,
not when the Airflow DAG run ends.
