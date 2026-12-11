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
| `pages/*.py` | Market behaviour (T5); Data quality, Stream and Drill-down (T6). These are placeholders for now. |

## Overview page

- **KPI row:**
  - **Bar completeness and accepted bars.** Completeness is the sum of `dw.fact_bar_daily.bars` divided by `dw.expected_bars`. It follows every filter. The regime filter keeps only the run and day pairs that our classifier (`dw.regime_ours`) labelled with a chosen regime.
  - **Rejected bars and reject rate.** They come from `analytics.completeness_and_rejects` and follow run, sector and symbol. A rejected record has no reliable trading date, so the date and regime filters do not apply. The page says so whenever either one is set.
  - **Facts passed per run**, for example "4 of 5 facts".
- **Certification scorecard.** It is a grid of runs against the five stylized facts. Each cell shows the measured value against its threshold, with ✓ for a pass and ✗ for a fail, so a reader does not rely on colour. The title states the finding, for example "Leverage effect fails in every run; 11 of 15 checks pass". The measures cover the whole batch window, so the scorecard follows the run filter only. An expander gives each fact's measure, its null model and the note for each run.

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
