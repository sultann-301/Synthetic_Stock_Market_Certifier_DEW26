"""The sidebar filters every page shares, and the SQL conditions that apply them.

An empty multiselect means "all". Each page asks where() for the conditions that fit its table, naming the
columns it has; a filter whose column the table lacks is reported back so the page can say it does not apply.
Values only ever reach SQL as bound parameters.
"""
from dataclasses import dataclass, field
from datetime import date

import streamlit as st

import db

REGIMES = ("calm", "normal", "stressed")


@dataclass(frozen=True)
class Filters:
    runs: tuple = ()
    securities: tuple = ()  # security_id values
    sectors: tuple = ()
    start: date | None = None
    end: date | None = None
    regimes: tuple = ()
    window: tuple = field(default=(None, None), compare=False)  # the whole batch window, for "is it narrowed?"

    def active(self) -> list:
        """Plain-language list of the filters that narrow the data, for captions and empty states."""
        parts = []
        if self.runs:
            parts.append("run " + ", ".join(self.runs))
        if self.sectors:
            parts.append("sector " + ", ".join(self.sectors))
        if self.securities:
            parts.append(f"{len(self.securities)} symbol(s)")
        if (self.start, self.end) != self.window:
            parts.append(f"{self.start} to {self.end}")
        if self.regimes:
            parts.append("regime " + ", ".join(self.regimes))
        return parts


def where(f: Filters, *, run=None, security=None, date_col=None, regime_join=True) -> tuple:
    """(SQL condition, bound parameters, filters that do not apply) for a table with these columns.

    run, security and date_col are column expressions such as "d.run_id". The regime filter needs a run and a
    date: it keeps rows whose (run, date) our classifier labelled with one of the chosen regimes.
    """
    clauses, params, skipped = ["TRUE"], {}, []
    if f.runs:
        if run:
            clauses.append(f"{run} = ANY(:f_runs)")
            params["f_runs"] = list(f.runs)
        else:
            skipped.append("run")
    if f.securities or f.sectors:
        if security:
            if f.securities:
                clauses.append(f"{security} = ANY(:f_securities)")
                params["f_securities"] = list(f.securities)
            if f.sectors:
                clauses.append(f"{security} IN (SELECT security_id FROM dw.dim_symbol WHERE sector = ANY(:f_sectors))")
                params["f_sectors"] = list(f.sectors)
        else:
            skipped += ["symbol"] * bool(f.securities) + ["sector"] * bool(f.sectors)
    if (f.start, f.end) != f.window:
        if date_col:
            clauses.append(f"{date_col} BETWEEN :f_start AND :f_end")
            params.update(f_start=f.start, f_end=f.end)
        else:
            skipped.append("date range")
    if f.regimes:
        if run and date_col and regime_join:
            clauses.append(f"EXISTS (SELECT 1 FROM dw.regime_ours r WHERE r.run_id = {run} "
                           f"AND r.trading_date = {date_col} AND r.regime = ANY(:f_regimes))")
            params["f_regimes"] = list(f.regimes)
        else:
            skipped.append("regime")
    return " AND ".join(clauses), params, skipped


def from_address(runs: list, symbols, first: date, last: date) -> None:
    """Seed the filters from the page address once per session, so a filtered view can be bookmarked or shared:
    ?run=RUN-2025B&sector=Energy&symbol=GALR&from=2025-01-02&to=2025-01-31&regime=stressed (run, sector, symbol
    and regime may repeat). Values the warehouse does not know are ignored; the sidebar can change all of it."""
    if st.session_state.get("_filters_seeded"):
        return
    st.session_state["_filters_seeded"] = True
    address = st.query_params
    sectors = [s for s in address.get_all("sector") if s in set(symbols["sector"]) - {"Index"}]
    pickable = symbols[symbols["sector"].isin(sectors)] if sectors else symbols
    picks = {"f_runs": [r for r in address.get_all("run") if r in runs], "f_sectors": sectors,
             "f_symbols": pickable.loc[pickable["ticker"].isin(address.get_all("symbol")), "security_id"].tolist(),
             "f_regimes": [r for r in address.get_all("regime") if r in REGIMES]}
    for key, values in picks.items():
        if values and key not in st.session_state:
            st.session_state[key] = values

    def day(name: str, default: date) -> date:
        try:
            return min(max(date.fromisoformat(address.get(name, "")), first), last)
        except ValueError:
            return default
    if ("from" in address or "to" in address) and "f_dates" not in st.session_state:
        st.session_state["f_dates"] = (day("from", first), day("to", last))


def sidebar() -> Filters:
    """Draw the shared filters once, in app.py, so every page reads the same selection."""
    runs = db.query("SELECT run_id FROM dw.dim_run ORDER BY run_id")["run_id"].tolist()
    symbols = db.query("SELECT security_id, ticker, coalesce(sector, 'Index') AS sector, is_index "
                       "FROM dw.dim_symbol ORDER BY is_index DESC, ticker")
    window = db.query("SELECT min(date) AS first, max(date) AS last FROM dw.dim_date "
                      "WHERE in_batch_window AND is_trading_day").iloc[0]
    first, last = window["first"], window["last"]
    from_address(runs, symbols, first, last)

    st.sidebar.header("Filters")
    chosen_runs = st.sidebar.multiselect("Run", runs, placeholder="All runs", key="f_runs")
    sectors = sorted(s for s in symbols["sector"].unique() if s != "Index")
    chosen_sectors = st.sidebar.multiselect("Sector", sectors, placeholder="All sectors", key="f_sectors")
    pickable = symbols[symbols["sector"].isin(chosen_sectors)] if chosen_sectors else symbols
    labels = {row.security_id: f"{row.ticker} ({row.sector})" for row in pickable.itertuples()}
    chosen_symbols = st.sidebar.multiselect("Symbol", list(labels), format_func=labels.get,
                                            placeholder="All symbols", key="f_symbols")
    # The default goes through session state, not value=, so a range seeded from the address raises no warning.
    st.session_state.setdefault("f_dates", (first, last))
    span = st.sidebar.date_input("Dates", min_value=first, max_value=last, key="f_dates")
    # While a range is half picked, date_input returns one date: keep the window until both ends exist.
    start, end = span if isinstance(span, tuple) and len(span) == 2 else (first, last)
    chosen_regimes = st.sidebar.multiselect("Regime (our classifier)", REGIMES, placeholder="All regimes",
                                            key="f_regimes")
    return Filters(runs=tuple(chosen_runs), securities=tuple(chosen_symbols), sectors=tuple(chosen_sectors),
                   start=start, end=end, regimes=tuple(chosen_regimes), window=(first, last))
