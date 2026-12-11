"""Drill-down: one run, symbol and day as minute bars, with halts and corporate events on the same time axis, and
every minute the session should have but has no accepted bar for, with the reason."""
import json

import altair as alt
import pandas as pd
import streamlit as st

import db
import ui

f = st.session_state.filters
INK = ui.ink()
DEFAULT = ("SEC007", pd.Timestamp("2025-02-12").date())  # GALR's 45-minute halt: a day worth opening on
GAP_COLOURS = {"Halted": "#999999", "Rejected": ui.FAIL_COLOUR, "Never delivered": "#CC79A7"}
AXIS = alt.Axis(minExtent=92, maxExtent=92, labelOverlap=False)  # one y-axis width on all three charts: their time axes line up

st.title("Drill-down")

# --- the choices the sidebar allows -------------------------------------------------------------------------------
runs = db.query("SELECT run_id FROM dw.dim_run ORDER BY run_id")["run_id"].tolist()
runs = [r for r in runs if not f.runs or r in f.runs]
symbols = db.query("SELECT security_id, ticker, coalesce(sector, 'Index') AS sector, sector AS raw_sector "
                   "FROM dw.dim_symbol ORDER BY is_index DESC, ticker")
if f.securities:
    symbols = symbols[symbols["security_id"].isin(f.securities)]
if f.sectors:
    symbols = symbols[symbols["raw_sector"].isin(f.sectors)]
if not runs or symbols.empty:
    ui.empty_state(f, "the drill-down")
    st.stop()

pick = st.columns(3)
if st.session_state.get("dd_run") not in runs:
    st.session_state.pop("dd_run", None)
run = pick[0].selectbox("Run", runs, key="dd_run")

labels = {row.security_id: f"{row.ticker} ({row.sector})" for row in symbols.itertuples()}
if st.session_state.get("dd_symbol") not in labels:
    st.session_state["dd_symbol"] = DEFAULT[0] if DEFAULT[0] in labels else next(iter(labels))
security = pick[1].selectbox("Symbol", list(labels), format_func=labels.get, key="dd_symbol")

regime_clause = "AND r.regime = ANY(:regimes)" if f.regimes else ""
days = db.query(f"""
    SELECT d.date FROM dw.dim_date d
    LEFT JOIN dw.regime_ours r ON r.run_id = :run AND r.trading_date = d.date
    WHERE d.in_batch_window AND d.is_trading_day AND d.date BETWEEN :start AND :end {regime_clause}
    ORDER BY d.date""", {"run": run, "start": f.start, "end": f.end, "regimes": list(f.regimes)})["date"].tolist()
if not days:
    ui.empty_state(f, "the drill-down")
    st.stop()
if st.session_state.get("dd_day") not in days:
    st.session_state["dd_day"] = DEFAULT[1] if DEFAULT[1] in days else days[0]
day = pick[2].selectbox("Day", days, format_func=lambda d: f"{d:%a %d %b %Y}", key="dd_day")

# --- the day's bars, session, events and rejects ---------------------------------------------------------------
lo = pd.Timestamp(day).tz_localize("UTC")
bars = db.query("""
    SELECT b.bar_start_local, b.minute_of_session, b.open, b.high, b.low, b.close, b.volume, b.ticker_as_traded
    FROM dw.fact_bar_1m b
    WHERE b.run_id = :run AND b.security_id = :security AND b.trading_date = :day
      AND b.bar_start_utc >= :lo AND b.bar_start_utc < :hi
    ORDER BY b.minute_of_session""",
                {"run": run, "security": security, "day": day, "lo": lo, "hi": lo + pd.Timedelta(days=1)})
session = db.query("SELECT minute_of_session, clock_time_local::text AS clock FROM dw.trading_minute "
                   "WHERE trading_date = :day ORDER BY minute_of_session", {"day": day})
events = db.query("""
    SELECT e.type, e.event_time_utc AT TIME ZONE 'America/New_York' AS at_local, e.halt_minutes, e.split_ratio,
           e.earnings_session
    FROM dw.fact_event e WHERE e.security_id = :security AND e.event_date = :day""",
                  {"security": security, "day": day})
ticker = (bars["ticker_as_traded"].iloc[0] if not bars.empty else
          db.query("SELECT ticker FROM dw.symbol_version WHERE security_id = :security AND valid_from <= :day "
                   "AND (valid_to IS NULL OR :day <= valid_to)", {"security": security, "day": day})
          ["ticker"].iloc[0])
rejected = db.query("""
    SELECT r.reject_reason::text AS reason, r.raw_payload
    FROM dw.fact_rejected_record r
    WHERE r.source_file = 'bars_1m.parquet' AND r.run_id = :run AND r.ticker = :ticker
      AND r.raw_payload LIKE :pattern""", {"run": run, "ticker": ticker, "pattern": f"%{day:%Y-%m-%d}%"})


def reject_minute(payload: str) -> tuple[pd.Timestamp, bool]:
    """The exchange-clock minute a rejected row was for, and whether it had to be read from the arrival time.

    The file writes ts as exchange-local text or as UTC with a Z; a malformed ts is placed by received_at, which
    is the bar's minute end plus a few seconds of delivery delay."""
    try:
        row = json.loads(payload)
    except ValueError:
        return pd.NaT, False
    ts = pd.to_datetime(row.get("ts"), errors="coerce", utc=str(row.get("ts", "")).endswith("Z"))
    if pd.notna(ts):
        return (ts.tz_convert("America/New_York").tz_localize(None) if ts.tzinfo else ts), False
    arrived = pd.to_datetime(row.get("received_at"), errors="coerce", utc=True)
    if pd.isna(arrived):
        return pd.NaT, False
    return (arrived.tz_convert("America/New_York").tz_localize(None) - pd.Timedelta(minutes=1)).floor("min"), True

if bars.empty and session.empty:
    ui.empty_state(f, f"{labels[security]} on {day:%d %b %Y}")
    st.stop()

# --- which session minutes have no accepted bar, and why ---------------------------------------------------------
session["at"] = pd.to_datetime(f"{day:%Y-%m-%d} " + session["clock"])
halts = events[events["type"] == "halt"].copy()
halted = set()
for halt in halts.itertuples():
    start = pd.Timestamp(halt.at_local)
    halted |= set(session.loc[(session["at"] >= start)
                              & (session["at"] < start + pd.Timedelta(minutes=int(halt.halt_minutes))), "at"])
placed = [reject_minute(payload) for payload in rejected["raw_payload"]]
rejected["at"] = pd.to_datetime([at for at, _ in placed])
rejected["by_arrival"] = [by_arrival for _, by_arrival in placed]
rejected = rejected[rejected["at"].dt.date == day]
rejected["reason"] = rejected["reason"].map(ui.reject_label).str.lower() + rejected["by_arrival"].map(
    {True: " (placed by arrival time)", False: ""})
reject_reasons = rejected.groupby("at")["reason"].agg(lambda r: ", ".join(sorted(set(r)))).to_dict()
have = set(pd.to_datetime(bars["bar_start_local"]))
gaps = []
for at in session["at"]:
    if at in have:
        continue
    kind = "Halted" if at in halted else "Rejected" if at in reject_reasons else "Never delivered"
    gaps.append({"at": at, "kind": kind, "detail": reject_reasons.get(at, "")})
gaps = pd.DataFrame(gaps, columns=["at", "kind", "detail"])

expected = len(session) - len(halted)
counts = gaps["kind"].value_counts()
parts = [f"{len(bars)} of {expected} expected bars"]
for halt in halts.itertuples():
    start = pd.Timestamp(halt.at_local)
    parts.append(f"trading halted {start:%H:%M}–{start + pd.Timedelta(minutes=int(halt.halt_minutes)):%H:%M}")
if counts.get("Rejected"):
    reasons = sorted({r.split(" (")[0] for v in gaps.loc[gaps["kind"] == "Rejected", "detail"] for r in v.split(", ")})
    parts.append(f"{counts['Rejected']} {'minute' if counts['Rejected'] == 1 else 'minutes'} rejected "
                 f"({', '.join(reasons)})")
if counts.get("Never delivered"):
    parts.append(f"{counts['Never delivered']} never delivered")
for event in events[events["type"] != "halt"].itertuples():
    parts.append(f"a {event.split_ratio:g}-for-1 split" if event.type == "split"
                 else f"earnings {str(event.earnings_session).replace('_', '-')}")
st.subheader(f"{labels[security].split(' ')[0]} on {day:%d %b %Y} in {run}: " + "; ".join(parts))

# --- charts -----------------------------------------------------------------------------------------------------
domain = [session["at"].min(), session["at"].max() + pd.Timedelta(minutes=1)]
x_scale = alt.Scale(domain=[alt.DateTime(year=d.year, month=d.month, date=d.day, hours=d.hour, minutes=d.minute)
                            for d in domain], padding=0)  # no bar padding: every chart spans 09:30 to the close
x = alt.X("at:T", title=None, scale=x_scale, axis=alt.Axis(format="%H:%M"))
if bars.empty:
    ui.empty_state(f, f"{labels[security]}'s bars on {day:%d %b %Y}")
else:
    bars["at"] = pd.to_datetime(bars["bar_start_local"])
    bars["direction"] = (bars["close"] >= bars["open"]).map({True: "Up", False: "Down"})
    price_scale = alt.Scale(zero=False, padding=8)
    base = alt.Chart(bars).encode(x=x, tooltip=[
        alt.Tooltip("at:T", title="Minute", format="%H:%M"), alt.Tooltip("open:Q", title="Open"),
        alt.Tooltip("high:Q", title="High"), alt.Tooltip("low:Q", title="Low"), alt.Tooltip("close:Q", title="Close"),
        alt.Tooltip("volume:Q", title="Volume", format=",")])
    colour = alt.Color("direction:N", scale=alt.Scale(domain=["Up", "Down"], range=[ui.PASS_COLOUR, ui.FAIL_COLOUR]),
                       legend=None)
    wicks = base.mark_rule(strokeWidth=1).encode(
        y=alt.Y("low:Q", title="Price", scale=price_scale, axis=AXIS), y2="high:Q", color=colour)
    bodies = base.mark_bar(width=2).encode(y="open:Q", y2="close:Q", color=colour)
    layers = [wicks, bodies]
    if not halts.empty:
        spans = pd.DataFrame([{"at": pd.Timestamp(h.at_local), "end": pd.Timestamp(h.at_local)
                               + pd.Timedelta(minutes=int(h.halt_minutes)), "label": f"Halted {h.halt_minutes} min"}
                              for h in halts.itertuples()])
        layers.insert(0, alt.Chart(spans).mark_rect(color="#999999", opacity=0.3).encode(x=x, x2="end:T"))
        layers.append(alt.Chart(spans).mark_text(align="left", dx=4, dy=8, baseline="top", color=INK, fontSize=11)
                      .encode(x=x, y=alt.value(0), text="label:N"))
    marks = events[events["type"] != "halt"].copy()
    if not marks.empty:
        marks["at"] = pd.to_datetime(marks["at_local"]).clip(lower=domain[0])
        marks["label"] = [f"Split {r:g}-for-1" if t == "split" else f"Earnings ({str(s).replace('_', '-')})"
                          for t, r, s in zip(marks["type"], marks["split_ratio"], marks["earnings_session"])]
        layers.append(alt.Chart(marks).mark_rule(color=INK, strokeDash=[4, 3]).encode(x=x))
        layers.append(alt.Chart(marks).mark_text(align="left", dx=4, dy=8, baseline="top", color=INK, fontSize=11)
                      .encode(x=x, y=alt.value(0), text="label:N"))
    st.markdown(f'<span style="font-size:.85rem">Candles:&ensp;<span style="color:{ui.PASS_COLOUR}">■</span> close at '
                f'or above open&ensp;<span style="color:{ui.FAIL_COLOUR}">■</span> close below open'
                + ("&ensp;· grey band: announced halt" if not halts.empty else "")
                + ("&ensp;· dashed line: corporate event" if not marks.empty else "") + "</span>",
                unsafe_allow_html=True)
    st.altair_chart(alt.layer(*layers).properties(height=280), width="stretch")
    volume = alt.Chart(bars).mark_bar(width=2, color="#888888").encode(
        x=x, y=alt.Y("volume:Q", title="Volume", axis=AXIS),
        tooltip=[alt.Tooltip("at:T", title="Minute", format="%H:%M"), alt.Tooltip("volume:Q", title="Volume", format=",")])
    st.altair_chart(volume.properties(height=110), width="stretch")

if gaps.empty:
    st.caption(f"All {len(session)} minutes of the session have an accepted bar.")
else:
    kinds = [k for k in GAP_COLOURS if k in set(gaps["kind"])]
    ui.swatches("Minutes with no accepted bar", {k: GAP_COLOURS[k] for k in kinds})
    strip = alt.Chart(gaps).mark_tick(thickness=2, size=22).encode(
        x=alt.X("at:T", title="Time of day (exchange time)", scale=x_scale, axis=alt.Axis(format="%H:%M")),
        y=alt.Y("kind:N", title="No bar", sort=kinds, axis=AXIS),
        color=alt.Color("kind:N", scale=alt.Scale(domain=list(GAP_COLOURS), range=list(GAP_COLOURS.values())),
                        legend=None),
        tooltip=[alt.Tooltip("at:T", title="Minute", format="%H:%M"), alt.Tooltip("kind:N", title="Why"),
                 alt.Tooltip("detail:N", title="Reject reason")])
    st.altair_chart(strip.properties(height=34 * len(kinds) + 30), width="stretch")
st.caption("Minute bars from dw.fact_bar_1m on the exchange clock. Halts and corporate events are from "
           "dw.fact_event; rejected minutes are rows of bars_1m.parquet in dw.fact_rejected_record whose timestamp "
           "falls on this day. The sidebar filters limit the runs, symbols and days you can pick.")
