# Streamlit dashboard

This folder will hold dashboard pages, charts, database queries and screenshots.
It uses the shared `M3/.venv` environment and reads the warehouse results prepared
by the Airflow pipeline. The application is not implemented yet.

`dashboard_prep` refreshes `dw.symbol_daily_stats`, `dw.run_daily_market` and
`dw.data_quality_metrics` after the analyses and metrics finish. The existing
`analytics` tables, `dw.run_certification` and stream results supply the other panels.

Read the **data as of** timestamp with:

```sql
SELECT data_as_of, dag_run_id FROM dashboard.refresh_status WHERE singleton;
```

There is one row for the latest committed refresh. A failed refresh retains the
previous timestamp and summaries; before the first success, no row is present.
This is the data-refresh completion time, not the eventual Airflow DAG end time.
