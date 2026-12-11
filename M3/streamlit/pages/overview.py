"""Overview: the KPI row and the certification scorecard (runs against the five stylized facts)."""
import altair as alt
import pandas as pd
import streamlit as st

import db
import ui
from filters import where

f = st.session_state.filters

FACTS = {"volatility_clustering": "Volatility clustering", "fat_tails": "Fat tails",
         "leverage_effect": "Leverage effect", "intraday_shape": "Intraday U-shape",
         "crisis_correlation": "Crisis correlation"}

st.title("Overview")

# --- KPI row -----------------------------------------------------------------------------------------
condition, params, skipped = where(f, run="e.run_id", security="e.security_id", date_col="e.trading_date")
complete = db.query(f"""
    SELECT sum(coalesce(d.bars, 0)) AS accepted, sum(e.expected_bars) AS expected
    FROM dw.expected_bars e
    LEFT JOIN dw.fact_bar_daily d USING (run_id, security_id, trading_date)
    WHERE {condition}""", params).iloc[0]

reject_condition, reject_params, reject_skipped = where(f, run="c.run_id", security="c.security_id")
rejects = db.query(f"""
    SELECT sum(c.rejected_bars) AS rejected, sum(c.received_bars) AS received
    FROM analytics.completeness_and_rejects c WHERE {reject_condition}""", reject_params).iloc[0]

run_condition, run_params, _ = where(f, run="s.run_id")
scorecard = db.query(f"""
    SELECT s.run_id, s.stylized_fact, s.measure, s.value, s.threshold, s.passed, s.observations,
           s.null_model, s.note
    FROM analytics.certification_scorecard s WHERE {run_condition}
    ORDER BY s.run_id, s.stylized_fact""", run_params)

kpis = st.columns(4)
if pd.notna(complete["expected"]) and complete["expected"] > 0:
    kpis[0].metric("Bar completeness", ui.pct(complete["accepted"] / complete["expected"]),
                   help="Accepted minute bars / expected bars (session minutes less announced halts), "
                        "for every filter in the sidebar.")
    kpis[1].metric("Accepted bars", ui.number(complete["accepted"]),
                   help=f"Of {ui.number(complete['expected'])} expected.")
else:
    kpis[0].metric("Bar completeness", "–")
    kpis[1].metric("Accepted bars", "–")
if pd.notna(rejects["received"]) and rejects["received"] > 0:
    kpis[2].metric("Rejected bars", ui.number(rejects["rejected"]),
                   help="Rows of bars_1m.parquet the cleaning rejected, with the reason kept in the warehouse.")
    kpis[3].metric("Reject rate", ui.pct(rejects["rejected"] / rejects["received"]),
                   help="Rejected bars / received bars.")
else:
    kpis[2].metric("Rejected bars", "–")
    kpis[3].metric("Reject rate", "–")
if not (pd.notna(complete["expected"]) and complete["expected"] > 0):
    ui.empty_state(f, "bar completeness")
if not (pd.notna(rejects["received"]) and rejects["received"] > 0):
    ui.empty_state(f, "the reject figures")
ui.not_applied(reject_skipped, "the reject figures", "a rejected record has no reliable trading date")
ui.not_applied(skipped, "bar completeness")

if scorecard.empty:
    ui.empty_state(f, "the certification scorecard")
    st.stop()

passed = scorecard.groupby("run_id")["passed"].agg(["sum", "count"])
facts_row = st.columns(len(passed))
for column, (run, row) in zip(facts_row, passed.iterrows()):
    column.metric(run, f"{int(row['sum'])} of {int(row['count'])} facts",
                  help="Stylized facts this run passes on the certification scorecard below.")

# --- certification scorecard ------------------------------------------------------------------------
scorecard["fact"] = scorecard["stylized_fact"].map(FACTS).fillna(scorecard["stylized_fact"])
scorecard["below"] = scorecard["measure"].str.contains("passes below")
scorecard["verdict"] = scorecard["passed"].map({True: "Pass", False: "Fail"})
# A passing cell states the comparison that holds; a failing one states what the rule needs.
scorecard["cell"] = [
    f"✓ {value:.3f} {'<' if below else '>'} {threshold:.3f}" if ok
    else f"✗ {value:.3f}, needs {'<' if below else '>'} {threshold:.3f}"
    for ok, value, below, threshold in zip(scorecard["passed"], scorecard["value"], scorecard["below"],
                                           scorecard["threshold"])]

runs = sorted(scorecard["run_id"].unique())
by_fact = scorecard.groupby("fact")["passed"]
always_fail = sorted(fact for fact, ok in by_fact if not ok.any())
always_pass = sorted(fact for fact, ok in by_fact if ok.all())
total_passed, total = int(scorecard["passed"].sum()), len(scorecard)
scope = "every run" if len(runs) > 1 else runs[0]
if always_fail:
    finding = f"{' and '.join(always_fail)} fail{'s' if len(always_fail) == 1 else ''} in {scope}"
else:
    finding = f"no fact fails in {scope}"
st.subheader(f"Certification: {finding}; {total_passed} of {total} checks pass")
st.caption("Each cell is the run's measured value against the threshold a market without the fact would "
           "not reach by noise alone. ✓ passes, ✗ fails. Measures span the whole batch window, so the scorecard "
           "follows the run filter only.")

order = [fact for fact in FACTS.values() if fact in set(scorecard["fact"])]
base = alt.Chart(scorecard).encode(
    x=alt.X("run_id:N", title=None, sort=runs, axis=alt.Axis(orient="top", labelAngle=0)),
    y=alt.Y("fact:N", title=None, sort=order),
    tooltip=[alt.Tooltip("run_id:N", title="Run"), alt.Tooltip("fact:N", title="Stylized fact"),
             alt.Tooltip("verdict:N", title="Verdict"), alt.Tooltip("value:Q", title="Value", format=".4f"),
             alt.Tooltip("threshold:Q", title="Threshold", format=".4f"),
             alt.Tooltip("observations:Q", title="Observations"), alt.Tooltip("measure:N", title="Measure")])
cells = base.mark_rect(stroke="white", strokeWidth=2).encode(
    color=alt.Color("verdict:N", title="Verdict",
                    scale=alt.Scale(domain=["Pass", "Fail"], range=[ui.PASS_COLOUR, ui.FAIL_COLOUR])))
labels = base.mark_text(fontSize=14, fontWeight="bold").encode(
    text="cell:N", color=alt.condition(alt.datum.verdict == "Pass", alt.value("white"), alt.value("black")))
st.altair_chart((cells + labels).properties(height=60 * len(order)), width="stretch")

always_pass_text = ", ".join(always_pass) if always_pass else "none"
st.caption(f"Passed in every shown run: {always_pass_text}.")

with st.expander("How each fact is measured"):
    details = (scorecard.drop_duplicates("stylized_fact").set_index("fact")
               .loc[order, ["measure", "null_model"]]
               .rename(columns={"measure": "Measure and rule", "null_model": "A market without the fact gives"}))
    st.dataframe(details, width="stretch")
    notes = scorecard.pivot(index="fact", columns="run_id", values="note").loc[order]
    st.markdown("**What each verdict means**")
    st.dataframe(notes, width="stretch")
