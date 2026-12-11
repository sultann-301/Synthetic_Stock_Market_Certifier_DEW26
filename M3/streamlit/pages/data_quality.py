"""Data quality: completeness by run and symbol, rejects by reason, and reconciliation with the vendor's daily file."""
import altair as alt
import pandas as pd
import streamlit as st

import db
import ui
from filters import where

f = st.session_state.filters
INK = ui.ink()
REASONS = ("duplicate_bar", "unknown_symbol", "unknown_run", "malformed_timestamp", "outside_session", "invalid_ohlc",
           "invalid_numeric_range", "missing_required_field", "late_beyond_watermark", "unparseable_record",
           "schema_violation")
STATUS_COLOURS = {"Matched": ui.PASS_COLOUR, "Volume differs": ui.FAIL_COLOUR, "Price differs": "#CC79A7",
                  "Missing at vendor": "#999999"}

st.title("Data quality")

# ================================================================================================================
# 1. Completeness by run and symbol
# ================================================================================================================
st.markdown("##### 1 · Completeness: accepted minute bars against the bars the session should have")
condition, params, skipped = where(f, run="e.run_id", security="e.security_id", date_col="e.trading_date")
complete = db.query(f"""
    WITH e AS MATERIALIZED (
        SELECT e.run_id, e.security_id, e.trading_date, e.expected_bars FROM dw.expected_bars e WHERE {condition})
    SELECT e.run_id, s.ticker, coalesce(s.sector, 'Index') AS sector,
           sum(coalesce(d.bars, 0)) AS accepted, sum(e.expected_bars) AS expected, count(*) AS days
    FROM e
    LEFT JOIN dw.fact_bar_daily d USING (run_id, security_id, trading_date)
    JOIN dw.dim_symbol s USING (security_id)
    GROUP BY e.run_id, s.ticker, s.sector""", params)

if complete.empty:
    ui.empty_state(f, "completeness")
else:
    complete["missing"] = complete["expected"] - complete["accepted"]
    complete["completeness"] = complete["accepted"] / complete["expected"]
    worst = complete.sort_values(["completeness", "missing"], ascending=[True, False]).iloc[0]
    total = complete["accepted"].sum() / complete["expected"].sum()
    st.subheader(f"Every symbol keeps at least {worst['completeness']:.2%} of its expected bars "
                 f"({total:.2%} overall); the most are missing for {worst['ticker']} in {worst['run_id']} "
                 f"({ui.number(worst['missing'])} bars)")
    order = complete.groupby("ticker")["missing"].max().sort_values(ascending=False).index.tolist()
    runs_here = sorted(complete["run_id"].unique())
    ui.swatches("Run", {r: ui.run_colour(r) for r in runs_here})
    tooltip = [alt.Tooltip("ticker:N", title="Symbol"), alt.Tooltip("run_id:N", title="Run"),
               alt.Tooltip("sector:N", title="Sector"), alt.Tooltip("days:Q", title="Days"),
               alt.Tooltip("accepted:Q", title="Accepted bars", format=","),
               alt.Tooltip("expected:Q", title="Expected bars", format=","),
               alt.Tooltip("missing:Q", title="Missing bars", format=","),
               alt.Tooltip("completeness:Q", title="Completeness", format=".3%")]
    y = alt.Y("ticker:N", title=None, sort=order, axis=alt.Axis(labelOverlap=False))
    span = complete.groupby("ticker")["missing"].agg(["min", "max"]).reset_index()
    rules = alt.Chart(span).mark_rule(color="#999999", strokeWidth=1).encode(y=y, x="min:Q", x2="max:Q")
    dots = alt.Chart(complete).mark_circle(size=70, opacity=0.9).encode(
        y=y, x=alt.X("missing:Q", title="Missing bars", scale=alt.Scale(domainMin=0, nice=True)),
        color=alt.Color("run_id:N", scale=alt.Scale(domain=runs_here, range=[ui.run_colour(r) for r in runs_here]),
                        legend=None),
        tooltip=tooltip)
    st.altair_chart((rules + dots).properties(height=max(90, 17 * len(order) + 30)), width="stretch")
    st.caption("Missing bars = expected bars (the session's minutes on each listed day, less any announced halt, "
               "from dw.expected_bars) minus the accepted bars in dw.fact_bar_daily, for each run and symbol. "
               "Symbols are sorted with the most bars missing first; the x-axis starts at zero. Hover a dot for "
               "its completeness.")

# ================================================================================================================
# 2. Rejects by reason
# ================================================================================================================
st.markdown("##### 2 · Rejected records by reason")
reject_condition, reject_params, reject_skipped = where(f, run="c.run_id", security="c.security_id")
unpivot = ", ".join(f"('{reason.upper()}', c.{reason})" for reason in REASONS)
rejects = db.query(f"""
    SELECT c.run_id, r.reason, sum(r.n) AS rejected
    FROM analytics.completeness_and_rejects c
    CROSS JOIN LATERAL (VALUES {unpivot}) AS r(reason, n)
    WHERE {reject_condition}
    GROUP BY c.run_id, r.reason
    HAVING sum(r.n) > 0""", reject_params)
if rejects.empty:
    ui.empty_state(f, "rejects")
else:
    rejects["label"] = rejects["reason"].map(ui.reject_label)
    by_reason = rejects.groupby("reason")["rejected"].sum().sort_values(ascending=False)
    total = by_reason.sum()
    top_two = by_reason.iloc[:2]
    if len(top_two) > 1:
        phrase = ui.join([ui.reject_phrase(r) for r in top_two.index])
        st.subheader(f"{phrase[0].upper()}{phrase[1:]} make up {top_two.sum() / total:.0%} of the "
                     f"{ui.number(total)} rejected bars")
    else:
        st.subheader(f"All {ui.number(total)} rejected bars are {ui.reject_phrase(top_two.index[0])}")
    runs_here = sorted(rejects["run_id"].unique())
    ui.swatches("Run", {r: ui.run_colour(r) for r in runs_here})
    chart = alt.Chart(rejects).mark_bar().encode(
        y=alt.Y("label:N", title=None, sort=[ui.reject_label(r) for r in by_reason.index],
                axis=alt.Axis(labelOverlap=False, labelLimit=260)),
        x=alt.X("rejected:Q", title="Rejected bars", stack="zero"),
        color=alt.Color("run_id:N", scale=alt.Scale(domain=runs_here, range=[ui.run_colour(r) for r in runs_here]),
                        legend=None),
        order=alt.Order("run_id:N"),
        tooltip=[alt.Tooltip("label:N", title="Reason"), alt.Tooltip("run_id:N", title="Run"),
                 alt.Tooltip("rejected:Q", title="Rejected bars", format=",")])
    st.altair_chart(chart.properties(height=max(90, 28 * len(by_reason))), width="stretch")
    st.caption("Rows of bars_1m.parquet that the cleaning rejected, by the first rule each broke "
               "(analytics.completeness_and_rejects). Bars are sorted, longest first, and start at zero.")
    ui.not_applied(reject_skipped, "the reject counts", "a rejected record has no trustworthy trading date")

    with st.expander("Look at rejected records"):
        code = st.selectbox("Reason", list(by_reason.index), format_func=ui.reject_label,
                            key="dq_reason")
        sample_condition, sample_params, _ = where(f, run="r.run_id")
        tickers = ""
        if f.securities or f.sectors:
            ticker_condition, ticker_params, _ = where(f, security="v.security_id")
            tickers = (" AND r.ticker IN (SELECT v.ticker FROM dw.symbol_version v WHERE "
                       f"{ticker_condition})")
            sample_params = {**sample_params, **ticker_params}
        sample = db.query(f"""
            SELECT r.source_file, r.source_row, r.run_id, r.ticker, r.reject_detail, r.raw_payload
            FROM dw.fact_rejected_record r
            WHERE r.reject_reason::text = :reason AND {sample_condition}{tickers}
            ORDER BY r.source_file, r.source_row LIMIT 50""", {**sample_params, "reason": code})
        if sample.empty:
            ui.empty_state(f, "rejected records with this reason")
        else:
            st.dataframe(sample, hide_index=True, width="stretch")
            st.caption("The first 50 rejected records with this reason, from every source file "
                       "(dw.fact_rejected_record), with the payload exactly as delivered.")

# ================================================================================================================
# 3. Reconciliation with the vendor's daily file
# ================================================================================================================
st.markdown("##### 3 · Reconciliation: our daily bars against the vendor's daily file")
vendor_condition, vendor_params, _ = where(f, run="d.run_id", security="d.security_id", date_col="d.trading_date")
vendor = db.query(f"""
    WITH e AS MATERIALIZED (SELECT * FROM dw.expected_bars)
    SELECT d.run_id,
           CASE WHEN d.vendor_status = 'missing_at_vendor' THEN 'Missing at vendor'
                WHEN d.vendor_status = 'matched' THEN 'Matched'
                WHEN d.vendor_mismatched_fields ~ '(open|high|low|close)' THEN 'Price differs'
                ELSE 'Volume differs' END AS status,
           d.bars < e.expected_bars AS short_day, count(*) AS days
    FROM dw.fact_bar_daily d JOIN e USING (run_id, security_id, trading_date)
    WHERE {vendor_condition}
    GROUP BY 1, 2, 3""", vendor_params)
if vendor.empty:
    ui.empty_state(f, "the vendor reconciliation")
else:
    days = vendor["days"].sum()
    matched = vendor.loc[vendor["status"] == "Matched", "days"].sum()
    volume = vendor[vendor["status"] == "Volume differs"]
    volume_short = volume.loc[volume["short_day"], "days"].sum()
    if volume["days"].sum():
        st.subheader(f"The vendor agrees on {matched / days:.1%} of symbol-days; {volume_short / volume['days'].sum():.0%} "
                     f"of the volume differences fall on days we are missing minute bars")
    else:
        st.subheader(f"The vendor agrees on {matched / days:.1%} of symbol-days")
    totals = vendor.groupby(["run_id", "status"])["days"].sum().reset_index()
    ui.swatches("Symbol-days", {s: c for s, c in STATUS_COLOURS.items() if s in set(totals["status"])})
    totals["rank"] = totals["status"].map({s: i for i, s in enumerate(STATUS_COLOURS)})
    chart = alt.Chart(totals).mark_bar().encode(
        y=alt.Y("run_id:N", title=None, axis=alt.Axis(labelOverlap=False)),
        x=alt.X("days:Q", title="Symbol-days", stack="zero"),
        color=alt.Color("status:N", scale=alt.Scale(domain=list(STATUS_COLOURS), range=list(STATUS_COLOURS.values())),
                        legend=None),
        order=alt.Order("rank:Q"),
        tooltip=[alt.Tooltip("run_id:N", title="Run"), alt.Tooltip("status:N", title="Status"),
                 alt.Tooltip("days:Q", title="Symbol-days", format=",")])
    st.altair_chart(chart.properties(height=40 * totals["run_id"].nunique() + 30), width="stretch")
    split = vendor.groupby(["status", "short_day"])["days"].sum().unstack(fill_value=0)
    split = split.rename(columns={False: "Complete days", True: "Days missing bars"}).reindex(
        [s for s in STATUS_COLOURS if s in split.index]).rename_axis("Vendor check")
    st.dataframe(split, width="stretch")
    st.caption("Each symbol-day of dw.fact_bar_daily against dw.fact_vendor_daily: prices must agree within half "
               "a cent after the split adjustment, and volume exactly once each security's vendor unit (some "
               "report in hundreds) is applied. A day missing minute bars has less volume than the vendor counted.")

    price = db.query(f"""
        SELECT d.run_id, d.security_id, d.trading_date, d.vendor_mismatched_fields AS fields,
               round((d.close * d.adj_factor)::numeric, 4) AS our_close, v.close AS vendor_close,
               d.volume AS our_volume, v.volume AS vendor_volume
        FROM dw.fact_bar_daily d JOIN dw.fact_vendor_daily v USING (run_id, security_id, trading_date)
        WHERE d.vendor_mismatched_fields ~ '(open|high|low|close)' AND {vendor_condition}
        ORDER BY d.trading_date, d.security_id LIMIT 100""", vendor_params)
    if not price.empty:
        with st.expander(f"The {len(price)}{'+' if len(price) == 100 else ''} days where a price differs"):
            st.dataframe(price, hide_index=True, width="stretch")
