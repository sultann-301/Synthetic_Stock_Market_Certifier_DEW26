"""Stream: a monitor for the last replay of stream_bars.json through Kafka, as the watermark consumer saw it."""
import json

import altair as alt
import pandas as pd
import streamlit as st

import db
import ui

f = st.session_state.filters
WATERMARK_S = 60  # M2's keyed event-time watermark (marketsim_m2/stream/windows.py)
KIND_COLOURS = {"Accepted": ui.PASS_COLOUR, "Rejected": ui.FAIL_COLOUR, "Late": "#CC79A7"}

st.title("Stream")

records = db.query("""
    SELECT w.source_row, w.kind, w.reason::text AS reason,
           w.record->>'run_id' AS run_id,
           coalesce(w.record->>'security_id', v.security_id) AS security_id,
           coalesce(w.record->>'ticker_as_traded', w.record->>'ticker') AS ticker,
           (w.record->>'bar_start_utc')::timestamptz AS bar_start_utc,
           (w.record->>'received_at_utc')::timestamptz AS received_at_utc,
           (w.record->>'lateness_s')::float AS lateness_s,
           w.record->>'raw_payload' AS raw_payload
    FROM stream.watermarked_record w
    LEFT JOIN dw.symbol_version v ON v.ticker = w.record->>'ticker' AND v.valid_to IS NULL""")
session = db.query("SELECT max(saved_at) AS saved_at, count(*) AS sessions FROM stream.completed_session")
symbols = db.query("SELECT security_id, ticker, sector FROM dw.dim_symbol")

if records.empty:
    st.info("No replay has been consumed yet: run the Airflow pipeline's stream_analytics group once.",
            icon=":material/stream:")
    st.stop()


def arrival(row) -> pd.Timestamp:
    """When the record reached the consumer: received_at_utc once accepted, else from the raw payload."""
    if pd.notna(row["received_at_utc"]):
        return row["received_at_utc"]
    try:
        return pd.Timestamp(json.loads(row["raw_payload"])["received_at"])
    except (TypeError, ValueError, KeyError):
        return pd.NaT


records["arrived"] = pd.to_datetime(records.apply(arrival, axis=1), utc=True)
records["status"] = records["kind"].str.capitalize()
records.loc[records["reason"] == "LATE_BEYOND_WATERMARK", "status"] = "Late"

# Sidebar filters: run, symbol and sector apply. The replay is 1 July 2025, after the batch window, which has
# no regime labels, so the date and regime filters do not.
shown = records
if f.runs:
    shown = shown[shown["run_id"].isin(f.runs)]
if f.securities:
    shown = shown[shown["security_id"].isin(f.securities)]
if f.sectors:
    shown = shown[shown["security_id"].isin(symbols.loc[symbols["sector"].isin(f.sectors), "security_id"])]
skipped = [name for name, on in (("date range", (f.start, f.end) != f.window), ("regime", f.regimes)) if on]

day = records["bar_start_utc"].dropna().min()
saved = session["saved_at"].iloc[0]
when = f"{day.tz_convert('America/New_York'):%d %B %Y}" if pd.notna(day) else "the replay day"
st.caption(f":material/history: Last replay consumed {pd.Timestamp(saved).tz_convert('UTC'):%d %b %Y, %H:%M UTC}"
           f" ({session['sessions'].iloc[0]} consumer sessions saved); market time {when}.")
ui.not_applied(skipped, "this page", "the replay is 1 July 2025, after the batch window and its regime labels")

if shown.empty:
    ui.empty_state(f, "the stream monitor")
    st.stop()

n = len(shown)
counts = shown["status"].value_counts()
accepted, rejected, late = (int(counts.get(k, 0)) for k in ("Accepted", "Rejected", "Late"))
late_text = f"{late} arrived late" if late else f"none arrived more than {WATERMARK_S} s behind its watermark"
st.subheader(f"The last replay accepted {accepted:,} of {n:,} records ({accepted / n:.1%}); "
             f"{rejected:,} were rejected and {late_text}")
kpis = st.columns(4)
kpis[0].metric("Records received", f"{n:,}")
kpis[1].metric("Accepted", f"{accepted:,}", help="Loaded into dw.fact_bar_1m from stream_bars.json.")
kpis[2].metric("Rejected", f"{rejected:,}", help="Failed a cleaning rule; kept with the reason.")
kpis[3].metric("Late beyond the watermark", f"{late:,}",
               help=f"A record is late when its event minute is more than {WATERMARK_S} s behind the latest minute "
                    "already seen for its run and ticker (reason LATE_BEYOND_WATERMARK).")

# --- arrivals per minute -------------------------------------------------------------------------------------
st.markdown("##### Records arriving per minute")
timed = shown.dropna(subset=["arrived"]).copy()
timed["minute"] = timed["arrived"].dt.tz_convert("America/New_York").dt.tz_localize(None).dt.floor("min")
per_minute = timed.groupby(["minute", "status"]).size().reset_index(name="records")
ui.swatches("Records", {s: c for s, c in KIND_COLOURS.items() if s in set(per_minute["status"])})
per_minute["rank"] = per_minute["status"].map({s: i for i, s in enumerate(KIND_COLOURS)})
chart = alt.Chart(per_minute).mark_bar().encode(
    x=alt.X("minute:T", title="Arrival time (exchange time)", axis=alt.Axis(format="%H:%M")),
    y=alt.Y("records:Q", title="Records", stack="zero"),
    color=alt.Color("status:N", scale=alt.Scale(domain=list(KIND_COLOURS), range=list(KIND_COLOURS.values())),
                    legend=None),
    order=alt.Order("rank:Q"),
    tooltip=[alt.Tooltip("minute:T", title="Minute", format="%H:%M"), alt.Tooltip("status:N", title="Status"),
             alt.Tooltip("records:Q", title="Records")])
st.altair_chart(chart.properties(height=200), width="stretch")
untimed = len(shown) - len(timed)
st.caption("Each record placed at the minute it reached the consumer. Bars start at zero."
           + (f" {untimed} unparseable records carry no arrival time and are left out of this chart." if untimed else ""))

left, right = st.columns(2)
# --- delivery delay ----------------------------------------------------------------------------------------------
with left:
    st.markdown("##### Delivery delay of accepted bars")
    delays = shown.loc[shown["status"] == "Accepted", "lateness_s"].dropna()
    if delays.empty:
        ui.empty_state(f, "the delivery delays")
    else:
        st.markdown(f"**Every accepted bar arrived within {delays.max():.1f} s of its minute closing; the watermark "
                    f"allows {WATERMARK_S} s**")
        hist = alt.Chart(pd.DataFrame({"lateness_s": delays})).mark_bar(color=ui.PASS_COLOUR).encode(
            x=alt.X("lateness_s:Q", bin=alt.Bin(step=0.25), title="Seconds after the bar's minute closed",
                    axis=alt.Axis(format=".2~f")),
            y=alt.Y("count():Q", title="Bars"),
            tooltip=[alt.Tooltip("lateness_s:Q", bin=alt.Bin(step=0.25), title="Delay (s)"),
                     alt.Tooltip("count():Q", title="Bars")])
        st.altair_chart(hist.properties(height=220), width="stretch")
        st.caption("Delay from the end of the bar's minute to its arrival (lateness_s). The watermark itself compares "
                   "event times: it flags a bar whose minute is behind the latest one already seen for its run and "
                   "ticker by more than 60 s.")

# --- rejects by reason ------------------------------------------------------------------------------------------
with right:
    st.markdown("##### Rejected records by reason")
    reasons = shown[shown["status"] != "Accepted"].groupby("reason").size().sort_values(ascending=False)
    if reasons.empty:
        ui.empty_state(f, "the rejected records")
    else:
        st.markdown(f"**{len(reasons)} different rules caught the {reasons.sum()} rejects; the most common are "
                    f"{ui.reject_phrase(reasons.index[0])} ({reasons.iloc[0]})**")
        frame = reasons.reset_index(name="records")
        frame["label"] = frame["reason"].map(ui.reject_label)
        bars = alt.Chart(frame).mark_bar(color=ui.FAIL_COLOUR).encode(
            y=alt.Y("label:N", title=None, sort=list(frame["label"]), axis=alt.Axis(labelOverlap=False, labelLimit=220)),
            x=alt.X("records:Q", title="Records"),
            tooltip=[alt.Tooltip("label:N", title="Reason"), alt.Tooltip("records:Q", title="Records")])
        st.altair_chart(bars.properties(height=26 * len(frame) + 30), width="stretch")
        st.caption("Sorted, longest first. The replay file mixes in faulty records on purpose; each is kept with "
                   "its reason in stream.watermarked_record.")

# --- five-minute windows ------------------------------------------------------------------------------------------
st.markdown("##### Five-minute summaries: bars per security and window")
windows = db.query("""SELECT run_id, security_id, window_start, (record->>'bars')::int AS bars
                      FROM stream.window_5m""")
if f.runs:
    windows = windows[windows["run_id"].isin(f.runs)]
windows = windows[windows["security_id"].isin(shown["security_id"].dropna().unique())]
if windows.empty:
    ui.empty_state(f, "the five-minute windows")
else:
    windows = windows.merge(symbols[["security_id", "ticker"]], on="security_id")
    windows["window"] = pd.to_datetime(windows["window_start"], utc=True).dt.tz_convert("America/New_York").dt.strftime("%H:%M")
    windows["missing"] = 5 - windows["bars"]
    full = (windows["bars"] == 5).mean()
    st.markdown(f"**{full:.0%} of the {len(windows)} windows hold all five minutes; the rest lost bars to the "
                "rejects above**")
    ui.swatches("Minutes in the window", {"5": "#fee6ce", "4": "#fdae6b", "3": "#f16913", "2 or fewer": "#a63603"})
    order = windows.groupby("ticker")["bars"].sum().sort_values().index.tolist()
    base = alt.Chart(windows).encode(
        x=alt.X("window:O", title="Window start (exchange time)", axis=alt.Axis(labelAngle=0)),
        y=alt.Y("ticker:N", title=None, sort=order, axis=alt.Axis(labelOverlap=False)),
        tooltip=[alt.Tooltip("ticker:N", title="Symbol"), alt.Tooltip("window:O", title="Window"),
                 alt.Tooltip("bars:Q", title="Bars in window")])
    cells = base.mark_rect(stroke="white", strokeWidth=1).encode(
        color=alt.Color("missing:Q", scale=alt.Scale(domain=[1, 2, 3], range=["#fee6ce", "#fdae6b", "#f16913", "#a63603"],
                                                     type="threshold"), legend=None))
    text = base.mark_text(fontSize=10).encode(
        text="bars:Q", color=alt.condition(alt.datum.missing >= 2, alt.value("white"), alt.value("black")))
    st.altair_chart((cells + text).properties(height=18 * len(order) + 30), width="stretch")
    st.caption("stream.window_5m: the watermark consumer's five-minute OHLCV summaries, built only from accepted "
               "bars. The label is the number of minutes in the window; worst symbols first.")
