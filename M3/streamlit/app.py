"""MarketSim certification dashboard: one page per area, over the warehouse the Airflow pipeline builds.

    cd M3 && .venv/Scripts/streamlit run streamlit/app.py      (Windows; .venv/bin/streamlit elsewhere)

This file runs before every page: it checks the warehouse, shows when its data was last refreshed, draws the
shared sidebar filters and hands them to the page through st.session_state.
"""
import streamlit as st

import db
import filters

st.set_page_config(page_title="MarketSim certification", page_icon=":material/monitoring:", layout="wide")

problem = db.reachable()
if problem:
    st.error(f"The warehouse does not answer at {db.url().split('@')[-1]}: {problem}")
    st.caption("Start the M3 stack (`cd M3; docker compose up -d`) and run the pipeline once, or set "
               "MARKETSIM_POSTGRES_URL to another MarketSim warehouse.")
    st.stop()

refreshed = db.data_as_of()
if refreshed is None:
    st.caption(":material/schedule: Data as of: **not refreshed yet**. Run the Airflow pipeline once.")
else:
    stamp = refreshed["data_as_of"].tz_convert("UTC").strftime("%d %b %Y, %H:%M UTC")
    st.caption(f":material/schedule: Data as of **{stamp}**, from Airflow run `{refreshed['dag_run_id']}`")

if not db.pipeline_loaded():
    st.info("The warehouse has no pipeline results yet. Trigger `marketsim_pipeline` in Airflow "
            "(http://localhost:8083) and reload this page once the run has finished; a first run takes about "
            "15 to 20 minutes.", icon=":material/hourglass_empty:")
    st.stop()

st.session_state.filters = filters.sidebar()

page = st.navigation([
    st.Page("pages/overview.py", title="Overview", icon=":material/fact_check:", default=True),
    st.Page("pages/market_behaviour.py", title="Market behaviour", icon=":material/show_chart:"),
    st.Page("pages/data_quality.py", title="Data quality", icon=":material/rule:"),
    st.Page("pages/stream.py", title="Stream", icon=":material/stream:"),
    st.Page("pages/drill_down.py", title="Drill-down", icon=":material/zoom_in:"),
])
page.run()
