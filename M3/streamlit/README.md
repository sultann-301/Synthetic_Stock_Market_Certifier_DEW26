# Streamlit dashboard

The certification dashboard over the warehouse that the Airflow pipeline builds. It
uses the shared `M3/.venv` environment (see the [M3 README](../README.md)) and only
reads the warehouse: every connection is read-only and has a 15-second statement
timeout.

## Run it

`docker compose up -d` in `M3/` starts the dashboard as the `dashboard` service at http://127.0.0.1:8501. It is
built from `streamlit/Dockerfile` and reads the warehouse over the Compose network. The steps below run the same
app from `.venv` instead; stop the service first (`docker compose stop dashboard`), because both use port 8501.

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
| `filters.py` | The shared filters: run, sector, symbol, date range and regime. An empty choice means all. `where()` turns them into the SQL condition for a table. It names the filters that table cannot apply, so a page can say so rather than ignore them. `from_address()` seeds the filters from the page address (see [Filters in the address](#filters-in-the-address)). |
| `ui.py` | `empty_state()`, the one message every chart shows when its filtered query is empty, and `not_applied()`. It also holds the fixed colour-blind-safe colours (regimes calm `#0072B2`, normal grey and stressed `#D55E00`; pass blue and fail orange; one colour per run), the legend lines (`regime_legend`, `run_legend`, `swatches`) and the label of each reject reason. |
| `pages/overview.py` | The KPI row and the certification scorecard. |
| `pages/market_behaviour.py` | The five market-behaviour charts. |
| `pages/data_quality.py` | Completeness by run and symbol, rejects by reason, and the reconciliation with the vendor's daily file. |
| `pages/stream.py` | The monitor for the last stream replay: accepted, rejected and late records. |
| `pages/drill_down.py` | One run, symbol and day as minute bars, with halts and corporate events on the same time axis. |
| `market.py` | M2's measures in pandas: rolling volatility, excess kurtosis, the leverage pairs, volatility memory (A5), sector correlation (S3) and the intraday profile query (A4). The page uses them when a filter narrows the data. |
| `tests/test_market.py` | Checks that, unfiltered, each `market.py` measure reproduces M2's stored table or scorecard value within 1e-9. |
| `check_app.py` | The headless check: every page under five filter cases, with `streamlit.testing.v1.AppTest`. |
| `take_screenshots.py` | Writes `screenshots/`: every page and one empty state, taken with headless Chrome or Edge. |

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
| 3a | The leverage effect: today's return against the size of tomorrow's move, with the five worst index days ringed | `analytics.daily_ohlcv`, `analytics.index_drops` |
| 3b | Volatility memory: the autocorrelation of absolute returns at lags 1, 5 and 20 | `analytics.volatility_memory` |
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

## Data quality page

| # | Chart | Source |
| --- | --- | --- |
| 1 | Completeness: missing bars for each symbol, one dot per run, sorted with the most missing first. Hover a dot for its completeness. | `dw.expected_bars`, `dw.fact_bar_daily` |
| 2 | Rejects by reason, stacked by run and sorted. The expander lists the first 50 rejected records for a chosen reason, with the payload as delivered. | `analytics.completeness_and_rejects`, `dw.fact_rejected_record` |
| 3 | Reconciliation with the vendor: symbol-days matched, with a volume difference, with a price difference, or missing at the vendor, per run. A table splits them by whether we are missing minute bars that day, and an expander lists the days where a price differs. | `dw.fact_bar_daily` (`vendor_status`, `vendor_mismatched_fields`), `dw.fact_vendor_daily` |

- **Completeness** is computed per day, so it follows every filter, including dates and regime. Unfiltered, its 93 run and symbol pairs equal `analytics.completeness_and_rejects` exactly. That table has two more rows: the unknown symbol ZZZT and the unknown run RUN-TEST, which only have rejects.
- **Rejects** follow run, sector and symbol. A rejected record has no trustworthy trading date, so the page says that the date and regime filters do not apply.
- **The reconciliation's finding:** every volume-only difference falls on a day where we are missing minute bars. Our volume is the sum of the bars we accepted, so those days are short. The comparison is M2's (`dw.vendor_comparison`): prices must agree within half a cent after the split adjustment, and volume exactly, once each security's vendor unit is applied (some securities are reported in hundreds).

## Stream page

The monitor for the last replay of `stream_bars.json`. It reads `stream.watermarked_record`, the output of the consumer with the keyed event-time watermark. That consumer flags a bar as `LATE_BEYOND_WATERMARK` when its minute is more than 60 s behind the latest minute already seen for its run and ticker.

- **KPI row:** records received, accepted, rejected, and late beyond the watermark.
- **Records arriving per minute**, accepted and rejected stacked. The 13 unparseable records carry no arrival time, and the caption says so.
- **Delivery delay of accepted bars:** a histogram of `lateness_s`.
- **Rejected records by reason**, sorted.
- **The five-minute summaries:** bars per security and window, from `stream.window_5m`.

The last replay has **no late records**. Every accepted bar arrived within 3.0 s of its minute closing, far inside the 60 s watermark, so the page says "0" and shows the delays that explain it. Run, sector and symbol filter the page. The replay is 1 July 2025, after the batch window and its regime labels, so the date and regime filters do not apply, and the page says so.

## Drill-down page

Pick a run, a symbol and a day; the sidebar filters limit the choices. It opens on GALR on 12 February 2025, the day of the one trading halt. Three charts share one time axis, from 09:30 to the close:

- **Minute candles** from `dw.fact_bar_1m`. Halts from `dw.fact_event` are a grey band labelled with their length. Splits and earnings are dashed lines; a pre-open event is drawn at the open.
- **Volume per minute.**
- **Every session minute without an accepted bar**, marked with its cause:
  - **Halted:** inside an announced halt.
  - **Rejected:** a row of `bars_1m.parquet` for that minute is in `dw.fact_rejected_record`, and the tooltip gives the reason. The file writes timestamps as exchange-local text or as UTC with a `Z`. A row whose timestamp is malformed is placed by its `received_at` instead, and the reason says so.
  - **Never delivered:** the file has no row for that minute.

The title sums it up; for example, "ASTR on 16 Jan 2025 in RUN-2025A: 364 of 390 expected bars; 26 never delivered".

## Filters in the address

The sidebar reads its first selection from the page address, once per session. A filtered view can therefore be bookmarked or shared:

```text
http://127.0.0.1:8501/market_behaviour?run=RUN-2025B&from=2025-01-02&to=2025-01-31&regime=stressed
```

`run`, `sector`, `symbol` (a ticker) and `regime` may repeat. `from` and `to` are ISO dates, clamped to the batch window. Values the warehouse does not know are ignored. After the first load, the sidebar is in charge.

## Check it

`check_app.py` runs the app headless with `streamlit.testing.v1.AppTest`, as Lab 9's `check_app.py` does. It needs the warehouse. From `M3/`:

```powershell
.\.venv\Scripts\python streamlit/check_app.py
```

It renders every page under five filter cases:

- no filter;
- one run;
- one sector;
- a run, two months and the stressed regime;
- a filter that matches nothing: RUN-2025B, January and stressed.

It also opens four chosen drill-down days (a halt, missing minutes, a split and malformed timestamps), and runs once with the warehouse down. Each page must:

- render without an exception;
- show its title;
- draw a chart or an empty state, never a blank page.

The filter that matches nothing must produce at least one empty state. The check prints one line per case and exits 1 if any fails. It takes two to three minutes, most of it the first, uncached queries.

## Screenshots

`screenshots/` holds one full-page shot of each page and one empty state, in the light theme at 1440 px wide:

- `1_overview.png`
- `2_market_behaviour.png`
- `3_data_quality.png`
- `4_stream.png`
- `5_drill_down.png`
- `6_empty_state_market_behaviour.png`: the Market page under the filter that matches nothing.

To take them again, keep the app running and, from `M3/`:

```powershell
.\.venv\Scripts\python streamlit/take_screenshots.py
```

It needs Chrome, Chromium or Edge, which it drives through the DevTools protocol. It waits until each page has finished its run and drawn every chart, then captures the page at the height of its content. Add `--dark` for the dark theme.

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
