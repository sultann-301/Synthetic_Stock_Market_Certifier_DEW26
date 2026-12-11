"""Headless check of the dashboard, as in Lab 9: every page renders without an exception, under no filter, under
narrowing filters, and under a filter that matches nothing. Each page must show its title and draw a chart or an
empty state (never a blank page); the filter that matches nothing must produce at least one empty state.

    cd M3 && .venv/Scripts/python streamlit/check_app.py        (Windows; .venv/bin/python elsewhere)

It needs the warehouse the dashboard reads (the M3 stack, after one pipeline run). It exits 1 if any check fails.
"""
import datetime as dt
import os
import sys
import time
from pathlib import Path

import sqlalchemy as sa
import streamlit as st
from streamlit.testing.v1 import AppTest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import db  # noqa: E402  (after the path insert, so this runs from any folder)

APP = str(HERE / "app.py")
PAGES = {"pages/overview.py": "Overview", "pages/market_behaviour.py": "Market behaviour",
         "pages/data_quality.py": "Data quality", "pages/stream.py": "Stream", "pages/drill_down.py": "Drill-down"}
NOTHING = "matches nothing"
# Sidebar widget keys (filters.sidebar) preset before the first run: AppTest loses the sidebar of a navigation app
# when a widget is changed after it, so each case starts a fresh app with its filters already chosen.
CASES = {
    "no filter": {},
    "one run": {"f_runs": ["RUN-2025C"]},
    "one sector": {"f_sectors": ["Energy"]},
    "run, months and regime": {"f_runs": ["RUN-2025A"], "f_dates": (dt.date(2025, 2, 3), dt.date(2025, 3, 31)),
                               "f_regimes": ["stressed"]},
    # RUN-2025B has no stressed day in January, so every date-bound chart must fall back to its empty state.
    NOTHING: {"f_runs": ["RUN-2025B"], "f_dates": (dt.date(2025, 1, 2), dt.date(2025, 1, 31)),
              "f_regimes": ["stressed"]},
}


def security(ticker: str) -> str:
    with sa.create_engine(db.url()).connect() as connection:
        return connection.execute(sa.text("SELECT security_id FROM dw.dim_symbol WHERE ticker = :t"),
                                  {"t": ticker}).scalar_one()


def render(page: str, state: dict) -> tuple[AppTest, float]:
    started = time.perf_counter()
    app = AppTest.from_file(APP, default_timeout=180)
    for key, value in state.items():
        app.session_state[key] = value
    app.run()
    if page != "pages/overview.py":
        app.switch_page(page)
        app.run()
    return app, time.perf_counter() - started


def check(page: str, case: str, state: dict, failures: list) -> None:
    app, seconds = render(page, state)
    charts = len(app.get("vega_lite_chart"))
    empty = sum("No data for" in info.value for info in app.info)
    problems = [f"exception: {e.value}" for e in app.exception]
    titles = [t.value for t in app.title]
    if PAGES[page] not in titles:
        problems.append(f"title {PAGES[page]!r} not shown (titles: {titles})")
    if case == NOTHING and not empty:
        problems.append("no empty state for a filter that matches nothing")
    if not charts and not empty:
        problems.append("a blank page: neither a chart nor an empty state")
    print(f"  {'FAIL' if problems else 'ok  '}  {case:<36} {charts:>2} charts  {empty} empty states  {seconds:5.1f} s")
    for problem in problems:
        print(f"        {problem}")
        failures.append(f"{page} / {case}: {problem}")


def main() -> int:
    failures = []
    print("warehouse down")
    os.environ["MARKETSIM_POSTGRES_URL"] = "postgresql+psycopg://marketsim:marketsim@127.0.0.1:1/marketsim"
    app, _ = render("pages/overview.py", {})
    os.environ.pop("MARKETSIM_POSTGRES_URL")
    st.cache_resource.clear()
    st.cache_data.clear()
    ok = not app.exception and any("does not answer" in e.value for e in app.error)
    print(f"  {'ok  ' if ok else 'FAIL'}  shows the start-the-stack message instead of failing")
    if not ok:
        failures.append("warehouse down: no clear message")

    for page in PAGES:
        print(page)
        for case, state in CASES.items():
            check(page, case, state, failures)
    print("pages/drill_down.py, chosen days")
    for case, (run, ticker, day) in {"a halt (GALR 12 Feb)": ("RUN-2025A", "GALR", dt.date(2025, 2, 12)),
                                     "missing minutes (ASTR 16 Jan)": ("RUN-2025A", "ASTR", dt.date(2025, 1, 16)),
                                     "a split (JORV 1 Apr)": ("RUN-2025B", "JORV", dt.date(2025, 4, 1)),
                                     "malformed timestamps (ASTR 14 Jan)": ("RUN-2025A", "ASTR",
                                                                            dt.date(2025, 1, 14))}.items():
        check("pages/drill_down.py", case, {"dd_run": run, "dd_symbol": security(ticker), "dd_day": day}, failures)

    print()
    if failures:
        print(f"{len(failures)} check(s) failed")
        return 1
    print("All pages render under every filter case, and a filter that matches nothing shows an empty state.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
