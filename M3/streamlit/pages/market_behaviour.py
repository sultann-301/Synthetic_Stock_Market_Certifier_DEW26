"""Market behaviour: one chart per question in the brief, each titled with what it finds.

The charts read M2's analyses (analytics.*) when no filter narrows them. When one does, market.py recomputes the
measure from daily returns (or the minute bars) with M2's own rules, so every chart follows the sidebar.
"""
import math

import altair as alt
import numpy as np
import pandas as pd
import sqlalchemy as sa
import streamlit as st

import db
import market
import ui
from filters import where

f = st.session_state.filters
INK = ui.ink()
alt.data_transformers.disable_max_rows()  # the largest chart here is one run's company-days, under 4,000 rows

st.title("Market behaviour")

# --- shared data: every security's daily returns for the chosen runs, with our regime label per day ------------
run_condition, run_params, _ = where(f, run="o.run_id")
daily = db.query(f"""
    SELECT o.run_id, o.security_id, o.is_index, o.trading_date, o.log_return, o.abs_log_return,
           d.trading_day_number, r.regime
    FROM analytics.daily_ohlcv o
    JOIN dw.dim_date d ON d.date = o.trading_date
    LEFT JOIN dw.regime_ours r ON r.run_id = o.run_id AND r.trading_date = o.trading_date
    WHERE {run_condition}""", run_params)
regime_condition, regime_params, _ = where(f, run="r.run_id")
regimes = db.query(f"SELECT r.run_id, r.trading_date, r.regime FROM dw.regime_ours r WHERE {regime_condition}",
                   regime_params)
symbols = db.query("SELECT security_id, ticker, sector, is_index FROM dw.dim_symbol")
for frame in (daily, regimes):
    frame["trading_date"] = pd.to_datetime(frame["trading_date"])

if daily.empty:
    ui.empty_state(f, "the market-behaviour charts")
    st.stop()

runs = sorted(daily["run_id"].unique())
start, end = pd.Timestamp(f.start), pd.Timestamp(f.end)
dates_narrowed = (f.start, f.end) != f.window
in_dates = daily["trading_date"].between(start, end)
in_regimes = daily["regime"].isin(f.regimes) if f.regimes else pd.Series(True, index=daily.index)

# Charts 1 and 3 follow one subject: the index by default, or the securities the sidebar picks.
if not f.securities and not f.sectors:
    subject = {"INDEX"}
else:
    subject = set(symbols["security_id"])
    if f.securities:
        subject &= set(f.securities)
    if f.sectors:
        subject &= set(symbols.loc[symbols["sector"].isin(f.sectors), "security_id"])
tickers = symbols.set_index("security_id")["ticker"]
if subject == {"INDEX"}:
    subject_label = "the index"
elif len(subject) == 1:
    subject_label = tickers.get(next(iter(subject)), next(iter(subject)))
else:
    subject_label = f"the {len(subject)} chosen securities (mean)"
companies = set(symbols.loc[~symbols["is_index"], "security_id"])
pair_subject = companies if subject == {"INDEX"} else subject & companies

st.caption(f"Charts 1 and 3 follow **{subject_label}**: the index unless the sidebar picks symbols or sectors. "
           "Regime colours are fixed on every chart: calm blue, normal grey, stressed vermillion.")


def when(ts: pd.Timestamp) -> alt.DateTime:
    """A date for a scale domain (Altair cannot serialise pandas Timestamps there)."""
    return alt.DateTime(year=ts.year, month=ts.month, date=ts.day)


def pct(x: float) -> str:
    return f"{x:.0%}"


def per_run(values: dict, fmt="{:.2f}") -> str:
    """'RUN-2025A 0.50, RUN-2025B 0.36', or just the value when one run is shown."""
    def show(v):
        text = fmt.format(v)
        return text[1:] if text.startswith("-") and not text.strip("-0.×") else text  # no "-0.00"
    if len(values) == 1:
        return show(next(iter(values.values())))
    return ui.join([f"{run} {show(v)}" for run, v in values.items()])


def runs_phrase(names: list) -> str:
    return "every run" if len(names) == len(runs) and len(runs) > 1 else ui.join(names)


def columns_for(items: list):
    return st.columns(len(items)) if len(items) > 1 else [st.container()]


# ================================================================================================================
# 1. Volatility over time, with our regimes behind it
# ================================================================================================================
st.markdown("##### 1 · Volatility over time, with our regime classification")
mine = daily[daily["security_id"].isin(subject)]
rolling = market.rolling_volatility(mine)
series = rolling.groupby(["run_id", "trading_date"]).agg(rolling_vol=("rolling_vol", "mean"),
                                                         regime=("regime", "first")).reset_index()
series = series[series["trading_date"].between(start, end)]
if f.regimes:  # keep the dates, blank the line outside the chosen regimes so it breaks there
    series.loc[~series["regime"].isin(f.regimes), "rolling_vol"] = np.nan
realised = (mine[in_dates.loc[mine.index] & in_regimes.loc[mine.index] & mine["regime"].notna()]
            .groupby(["run_id", "regime"])["log_return"].std() * math.sqrt(market.ANNUAL_DAYS))

if series["rolling_vol"].notna().sum() == 0:
    ui.empty_state(f, "the volatility chart")
else:
    ratios = {run: realised[run]["stressed"] / realised[run]["calm"] for run in runs
              if run in realised and {"calm", "stressed"} <= set(realised[run].index)}
    if ratios:
        lo, hi = min(ratios.values()), max(ratios.values())
        span = f"{lo:.1f}×" if len(ratios) == 1 else f"{lo:.1f}× to {hi:.1f}×"
        rises = all(r > 1 for r in ratios.values())
        st.subheader(f"Stressed days are {span} as volatile as calm days in {runs_phrase(list(ratios))}" if rises
                     else f"Stressed days are not reliably more volatile than calm ones ({span})")
    else:
        level = realised.groupby("regime").mean()
        st.subheader(f"Volatility of {subject_label}: " + ui.join(
            [f"{pct(v)} a year on {regime} days" for regime, v in level.items()]))

    spans = market.regime_spans(regimes)
    spans = spans[(spans["end"] > start) & (spans["start"] <= end)].copy()
    spans["start"] = spans["start"].clip(lower=start)
    spans["end"] = spans["end"].clip(upper=end + pd.Timedelta(days=1))
    if f.regimes:
        spans = spans[spans["regime"].isin(f.regimes)]
    top = float(series["rolling_vol"].max()) * 1.05
    ui.regime_legend("Shading: our regime", f.regimes or None)
    for run in runs:
        x = alt.X("trading_date:T", title=None, scale=alt.Scale(domain=[when(start), when(end + pd.Timedelta(days=1))]))
        bands = alt.Chart(spans[spans["run_id"] == run]).mark_rect(opacity=0.3).encode(
            x=alt.X("start:T", title=None, scale=alt.Scale(domain=[when(start), when(end + pd.Timedelta(days=1))])), x2="end:T",
            color=alt.Color("regime:N", scale=ui.regime_scale(), legend=None),
            tooltip=[alt.Tooltip("regime:N", title="Regime"), alt.Tooltip("start:T", title="From"),
                     alt.Tooltip("end:T", title="Until")])
        line = alt.Chart(series[series["run_id"] == run]).mark_line(color=INK, strokeWidth=1.6).encode(
            x=x, y=alt.Y("rolling_vol:Q", title="Annual vol", axis=alt.Axis(format="%", tickCount=4),
                         scale=alt.Scale(domain=[0, top])),
            tooltip=[alt.Tooltip("trading_date:T", title="Day"),
                     alt.Tooltip("rolling_vol:Q", title="20-day volatility", format=".1%"),
                     alt.Tooltip("regime:N", title="Regime")])
        st.altair_chart((bands + line).properties(height=160, title=run), width="stretch")
    st.caption(f"The line is the 20-trading-day rolling standard deviation of daily log returns, × √252, for "
               f"{subject_label}. The shading is our classifier's label for each day (dw.regime_ours). The title "
               "compares the standard deviation of daily returns on stressed and calm days.")

# ================================================================================================================
# 2. Fat tails: the index's daily returns against a normal curve
# ================================================================================================================
st.markdown("##### 2 · Fat tails: the index's daily returns against a normal curve")
index_days = daily[daily["is_index"] & in_dates & in_regimes & daily["log_return"].notna()]
kurtosis = {run: market.excess_kurtosis(d["log_return"]) for run, d in index_days.groupby("run_id")
            if len(d) >= 4}
if not kurtosis:
    ui.empty_state(f, "the return distribution")
else:
    counts = index_days.groupby("run_id").size()
    fat = [run for run, k in kurtosis.items() if k > market.kurtosis_threshold(counts[run])]
    values = per_run(kurtosis)
    if len(fat) == len(kurtosis):
        st.subheader(f"Index returns are fat-tailed in {runs_phrase(fat)}: excess kurtosis {values}, "
                     "where a normal curve gives 0")
    elif not fat:
        st.subheader(f"No fat tails in the days shown: excess kurtosis {values} is within noise of a normal curve's 0")
    else:
        thin = [run for run in kurtosis if run not in fat]
        st.subheader(f"Index returns are fat-tailed in {ui.join(fat)} but not in {ui.join(thin)}: "
                     f"excess kurtosis {values}")

    edges = np.histogram_bin_edges(index_days["log_return"], bins=36)
    width = edges[1] - edges[0]
    hists, curves = [], []
    for run, d in index_days.groupby("run_id"):
        if run not in kurtosis:
            continue
        n, _ = np.histogram(d["log_return"], bins=edges)
        hists.append(pd.DataFrame({"run_id": run, "bin_start": edges[:-1], "bin_end": edges[1:], "count": n}))
        curves.append(market.normal_curve(d["log_return"], width).assign(run_id=run))
    hists, curves = pd.concat(hists), pd.concat(curves)
    top = max(hists["count"].max(), curves["count"].max()) * 1.05
    shown = list(kurtosis)
    for column, run in zip(columns_for(shown), shown):
        x = alt.X("bin_start:Q", title="Daily log return", axis=alt.Axis(format="%"),
                  scale=alt.Scale(domain=[edges[0], edges[-1]]))
        bars = alt.Chart(hists[hists["run_id"] == run]).mark_bar(color=ui.run_colour(run), opacity=0.85).encode(
            # y2 = 0 makes these vertical bars from zero; an x range alone reads as a horizontal bar
            x=x, x2="bin_end:Q", y=alt.Y("count:Q", title="Days", scale=alt.Scale(domain=[0, top])), y2=alt.datum(0),
            tooltip=[alt.Tooltip("bin_start:Q", title="From", format=".2%"),
                     alt.Tooltip("bin_end:Q", title="To", format=".2%"), alt.Tooltip("count:Q", title="Days")])
        curve = alt.Chart(curves[curves["run_id"] == run]).mark_line(color=INK, strokeDash=[5, 3]).encode(
            x=alt.X("log_return:Q", scale=alt.Scale(domain=[edges[0], edges[-1]])), y="count:Q")
        column.altair_chart((bars + curve).properties(height=230, title=f"{run}: excess kurtosis {kurtosis[run]:.2f}"),
                            width="stretch")
    st.caption("Daily log returns of the index's adjusted close. The dashed curve is a normal distribution with "
               "the same mean and standard deviation. Excess kurtosis is the fat-tails check's measure (a "
               "population moment); its noise band is 1.645 × √(24 / days).")
    ui.not_applied([n for n, on in (("symbol", f.securities), ("sector", f.sectors)) if on],
                   "this chart", "the fat-tails check reads the index")

# ================================================================================================================
# 3. The leverage effect and volatility memory
# ================================================================================================================
st.markdown("##### 3a · The leverage effect: does a fall today mean a bigger move tomorrow?")
moves = market.next_day_moves(mine)
moves = moves[moves["trading_date"].between(start, end)]
if f.regimes:
    moves = moves[moves["regime"].isin(f.regimes)]
leverage = {run: market.correlation(d["log_return"], d["next_abs_return"]) for run, d in moves.groupby("run_id")
            if len(d) > 2}
if not leverage:
    ui.empty_state(f, "the leverage chart")
else:
    n_moves = moves.groupby("run_id").size()
    hit = [run for run, c in leverage.items() if c < market.leverage_threshold(n_moves[run])]
    needed = market.leverage_threshold(int(n_moves.mean()))
    values = per_run(leverage)
    if len(hit) == len(leverage):
        st.subheader(f"Falls are followed by bigger moves in {runs_phrase(hit)}: correlation of today's return "
                     f"with tomorrow's size {values}")
    elif not hit:
        st.subheader(f"No leverage effect: today's return barely predicts the size of tomorrow's move "
                     f"(correlation {values}; the check needs below about {needed:.2f})")
    else:
        st.subheader(f"A leverage effect in {ui.join(hit)} only: correlation of today's return with tomorrow's "
                     f"size {values}")

    drops = pd.DataFrame()
    if subject == {"INDEX"}:
        drop_condition, drop_params, _ = where(f, run="x.run_id", date_col="x.trading_date")
        drops = db.query(f"""SELECT x.run_id, x.drop_rank, x.trading_date, x.index_return AS log_return,
                                    x.next_abs_return, x.regime
                             FROM analytics.index_drops x WHERE {drop_condition}""", drop_params)
        drops["trading_date"] = pd.to_datetime(drops["trading_date"])
        if f.regimes:
            drops = drops[drops["regime"].isin(f.regimes)]
    x_domain = [float(moves["log_return"].min()) * 1.05, float(moves["log_return"].max()) * 1.05]
    y_top = float(moves["next_abs_return"].max()) * 1.05
    shown = list(leverage)
    ui.regime_legend("Points: regime today", f.regimes or None)
    for column, run in zip(columns_for(shown), shown):
        x = alt.X("log_return:Q", title="Today's return", axis=alt.Axis(format="%"), scale=alt.Scale(domain=x_domain))
        y = alt.Y("next_abs_return:Q", title="|Tomorrow's return|", axis=alt.Axis(format="%"),
                  scale=alt.Scale(domain=[0, y_top]))
        base = alt.Chart(moves[moves["run_id"] == run])
        points = base.mark_circle(size=22, opacity=0.6).encode(
            x=x, y=y, color=alt.Color("regime:N", scale=ui.regime_scale(), legend=None),
            tooltip=[alt.Tooltip("trading_date:T", title="Day"), alt.Tooltip("security_id:N", title="Security"),
                     alt.Tooltip("log_return:Q", title="Return", format=".2%"),
                     alt.Tooltip("next_abs_return:Q", title="Next day's size", format=".2%"),
                     alt.Tooltip("regime:N", title="Regime")])
        trend = base.transform_regression("log_return", "next_abs_return").mark_line(color=INK, strokeWidth=1.5).encode(
            x=x, y=y)
        layers = [points, trend]
        worst = drops[drops["run_id"] == run] if not drops.empty else drops
        if not worst.empty:
            ring = alt.Chart(worst).mark_point(size=160, filled=False, strokeWidth=2, color=INK).encode(
                x=x, y=y, tooltip=[alt.Tooltip("drop_rank:Q", title="Drop rank"),
                                   alt.Tooltip("trading_date:T", title="Day"),
                                   alt.Tooltip("log_return:Q", title="Index return", format=".2%"),
                                   alt.Tooltip("next_abs_return:Q", title="Next day's size", format=".2%")])
            label = alt.Chart(worst).mark_text(dx=10, dy=-8, align="left", fontSize=10, color=INK).encode(
                x=x, y=y, text=alt.Text("trading_date:T", format="%d %b"))
            layers += [ring, label]
        column.altair_chart(alt.layer(*layers).properties(height=260, title=f"{run}: correlation {leverage[run]:.2f}"),
                            width="stretch")
    note = " Rings mark the five worst index days of the window (analytics.index_drops)." if subject == {"INDEX"} else ""
    st.caption(f"Each point is one day of {subject_label}: its log return against the absolute return of its next "
               f"trading day. The line is a least-squares fit; a leverage effect tilts it down to the right.{note}")

st.markdown("##### 3b · Volatility memory: how long does a big move echo?")
memory_subject = sorted(subject)
if dates_narrowed:
    memory = market.volatility_memory(mine[mine["trading_date"].between(start, end)])
else:
    memory_condition, memory_params, _ = where(f, run="v.run_id")
    memory = db.query(f"""SELECT v.run_id, v.security_id, v.lag, v.pairs, v.autocorrelation
                          FROM analytics.volatility_memory v
                          WHERE {memory_condition} AND v.security_id = ANY(:subject)""",
                      {**memory_params, "subject": memory_subject})
memory = memory.dropna(subset=["autocorrelation"])
if memory.empty:
    ui.empty_state(f, "the volatility-memory chart")
else:
    by_lag = memory.groupby(["run_id", "lag"]).agg(autocorrelation=("autocorrelation", "mean"),
                                                   pairs=("pairs", "mean")).reset_index()
    lag1 = by_lag[by_lag["lag"] == 1].set_index("run_id")
    lag20 = by_lag[by_lag["lag"] == 20].set_index("run_id")["autocorrelation"].to_dict()
    clustered = [run for run, row in lag1.iterrows() if row["autocorrelation"] > market.Z / math.sqrt(row["pairs"])]
    first = per_run(lag1["autocorrelation"].to_dict())
    if clustered:
        st.subheader(f"Big moves cluster in {runs_phrase(clustered)}: the size of a day's move echoes the next "
                     f"day ({first}) and fades by 20 days ({per_run(lag20)})")
    else:
        st.subheader(f"No volatility clustering in the days shown: lag-1 autocorrelation {first}")
    by_lag["lag_label"] = by_lag["lag"].map({1: "1 day", 5: "5 days", 20: "20 days"})
    lo = min(0.0, float(by_lag["autocorrelation"].min()) * 1.1)
    hi = max(0.05, float(by_lag["autocorrelation"].max()) * 1.15)
    shown = sorted(by_lag["run_id"].unique())
    for column, run in zip(columns_for(shown), shown):
        base = alt.Chart(by_lag[by_lag["run_id"] == run]).encode(
            x=alt.X("lag_label:N", title="Lag", sort=["1 day", "5 days", "20 days"], axis=alt.Axis(labelAngle=0)),
            y=alt.Y("autocorrelation:Q", title="Autocorrelation", scale=alt.Scale(domain=[lo, hi])))
        bars = base.mark_bar(color=ui.run_colour(run)).encode(
            tooltip=[alt.Tooltip("lag:Q", title="Lag (trading days)"),
                     alt.Tooltip("autocorrelation:Q", title="Autocorrelation", format=".3f"),
                     alt.Tooltip("pairs:Q", title="Pairs of days", format=".0f")])
        text = base.mark_text(dy=-8, color=INK).encode(text=alt.Text("autocorrelation:Q", format=".2f"))
        column.altair_chart((bars + text).properties(height=220, title=run), width="stretch")
    source = ("recomputed for the chosen dates with A5's rules" if dates_narrowed
              else "analytics.volatility_memory")
    st.caption(f"Correlation of a day's absolute log return with the one k trading days earlier, for {subject_label} "
               f"({source}). Bars start at zero; a market without memory gives 0.")
    ui.not_applied(["regime"] if f.regimes else [], "this chart", "a lag needs the consecutive trading days")

# ================================================================================================================
# 4. The intraday shape
# ================================================================================================================
st.markdown("##### 4 · The intraday shape: volatility and volume through the session")
intraday_narrowed = bool(f.securities or f.sectors or dates_narrowed or f.regimes)
profile = pd.DataFrame()
if intraday_narrowed:
    bar_condition, bar_params, _ = where(f, run="b.run_id", security="b.security_id", date_col="b.trading_date")
    try:
        with st.spinner("Recomputing the intraday profile from the minute bars…"):
            profile = db.query(market.intraday_sql(bar_condition), bar_params)
    except sa.exc.OperationalError as error:
        if "statement timeout" not in str(error):
            raise
        st.warning("Recomputing the profile for this selection reads too many minute bars to finish in 15 s. "
                   "Pick one run, a sector or a shorter date range.", icon=":material/timer:")
else:
    profile_condition, profile_params, _ = where(f, run="p.run_id")
    profile = db.query(f"""SELECT p.run_id, p.minute_of_session, p.clock_time_local::text AS clock_time_local,
                                  p.band_normal_day, p.company_mean_abs_return, p.index_mean_abs_return,
                                  p.company_mean_volume
                           FROM analytics.intraday_profile p WHERE {profile_condition}""", profile_params)

if not profile.empty:
    use = "company_mean_abs_return" if profile["company_mean_abs_return"].notna().any() else "index_mean_abs_return"
    who = "the companies" if use.startswith("company") else "the index"
    if not intraday_narrowed:
        who = "the 30 companies"
    elif f.securities or f.sectors:
        who = f"the chosen {'companies' if use.startswith('company') else 'index'}"
    profile = profile.dropna(subset=[use])
if profile.empty:
    ui.empty_state(f, "the intraday profile")
else:
    profile["clock"] = pd.Timestamp("2025-01-01 09:30") + pd.to_timedelta(profile["minute_of_session"], unit="m")
    moves_ratio = {run: market.edge_ratio(p, use) for run, p in profile.groupby("run_id")}
    volume_ratio = {run: market.edge_ratio(p, "company_mean_volume") for run, p in profile.groupby("run_id")}
    shaped = [run for run, r in moves_ratio.items() if r > 1.05]
    flat = [run for run in moves_ratio if run not in shaped]
    if len(shaped) == len(moves_ratio):
        st.subheader(f"Prices move {per_run(moves_ratio, '{:.2f}×')} as much in the first and last half hour as "
                     "at midday")
    elif not shaped:
        st.subheader(f"No intraday U-shape: the open and close move about as much as midday "
                     f"({per_run(moves_ratio, '{:.2f}×')})")
    else:
        st.subheader(f"U-shaped sessions in {ui.join(shaped)}, flat in {ui.join(flat)}: the open and close move "
                     f"{per_run(moves_ratio, '{:.2f}×')} as much as midday")
    runs_here = sorted(profile["run_id"].unique())
    colour = alt.Color("run_id:N", title="Run", scale=alt.Scale(domain=runs_here,
                                                                range=[ui.run_colour(r) for r in runs_here]),
                       legend=None)
    dash = alt.StrokeDash("run_id:N", scale=alt.Scale(domain=runs_here, range=[ui.RUN_DASHES.get(r, [1, 0])
                                                                                for r in runs_here]), legend=None)
    x = alt.X("clock:T", title="Time of day (exchange time)", axis=alt.Axis(format="%H:%M", tickCount=8))
    tooltip = [alt.Tooltip("run_id:N", title="Run"), alt.Tooltip("clock_time_local:N", title="Minute"),
               alt.Tooltip(f"{use}:Q", title="Mean |minute return|", format=".3%"),
               alt.Tooltip("company_mean_volume:Q", title="Mean volume per bar", format=",.0f")]
    top = alt.Chart(profile).mark_line(strokeWidth=1.4).encode(
        x=x, y=alt.Y(f"{use}:Q", title="|Minute return|", axis=alt.Axis(format=".2%", tickCount=4),
                     scale=alt.Scale(zero=True)),
        color=colour, strokeDash=dash, tooltip=tooltip).properties(height=230)
    ui.run_legend(runs_here)
    st.altair_chart(top, width="stretch")
    if profile["company_mean_volume"].notna().any():
        bottom = alt.Chart(profile).mark_line(strokeWidth=1.4).encode(
            x=x, y=alt.Y("company_mean_volume:Q", title="Volume per bar", axis=alt.Axis(tickCount=4),
                         scale=alt.Scale(zero=True)),
            color=colour, strokeDash=dash, tooltip=tooltip).properties(height=200)
        st.altair_chart(bottom, width="stretch")
    source = ("recomputed from the filtered minute bars with A4's rules" if intraday_narrowed
              else "analytics.intraday_profile")
    st.caption(f"Per minute of the session, the mean absolute one-minute log return of {who} and the companies' mean "
               f"volume per bar ({source}; the 17 April early close is left out). The ratio compares the first and "
               f"last 30 minutes with 12:00 to 13:30; volume there is {per_run(volume_ratio, '{:.2f}×')} midday's. "
               "Two charts rather than a second y-axis.")

# ================================================================================================================
# 5. Correlation in calm against stressed periods
# ================================================================================================================
st.markdown("##### 5 · Do stocks move together more in stress?")
correlation_narrowed = bool(f.securities or f.sectors or dates_narrowed)
if correlation_narrowed:
    versions = db.query("SELECT security_id, valid_from, valid_to, sector FROM dw.symbol_version WHERE NOT is_index")
    for column_name in ("valid_from", "valid_to"):
        versions[column_name] = pd.to_datetime(versions[column_name])
    chosen = daily[daily["security_id"].isin(pair_subject) & in_dates & daily["regime"].notna()]
    corr = market.sector_correlation(market.sector_on_day(chosen, versions))
else:
    corr_condition, corr_params, _ = where(f, run="c.run_id")
    corr = db.query(f"""SELECT c.run_id, c.regime, c.relation, c.pairs, c.mean_correlation
                        FROM analytics.sector_correlation c WHERE {corr_condition}""", corr_params)
if f.regimes:
    corr = corr[corr["regime"].isin(f.regimes)]
corr = corr.dropna(subset=["mean_correlation"])
if corr.empty:
    ui.empty_state(f, "the correlation chart")
else:
    every = corr[corr["relation"] == "all"].pivot(index="run_id", columns="regime", values="mean_correlation")
    if {"calm", "stressed"} <= set(every.columns):
        pairs_shown = every.dropna(subset=["calm", "stressed"])
        rise = [run for run, row in pairs_shown.iterrows() if row["stressed"] > row["calm"]]
        moves_text = ui.join([("" if len(pairs_shown) == 1 else f"{run} ") + f"{row['calm']:.2f} → {row['stressed']:.2f}"
                              for run, row in pairs_shown.iterrows()])
        if len(rise) == len(pairs_shown):
            st.subheader(f"Stocks move together more in stress in {runs_phrase(rise)}: mean pair correlation "
                         f"{moves_text} from calm to stressed days")
        else:
            st.subheader(f"Correlation does not rise in stress everywhere: calm → stressed {moves_text}")
    else:
        highest = every.idxmax(axis=1).to_dict()
        st.subheader("Mean pair correlation by regime: highest on " + ui.join(
            [f"{regime} days ({run})" for run, regime in highest.items()]))
    corr["relation_label"] = corr["relation"].map({"within": "Within a sector", "across": "Across sectors",
                                                   "all": "All pairs"})
    order = ["Within a sector", "Across sectors", "All pairs"]
    regimes_here = [r for r in ui.REGIME_COLOURS if r in set(corr["regime"])]
    lo = min(0.0, float(corr["mean_correlation"].min()) * 1.1)
    hi = float(corr["mean_correlation"].max()) * 1.1
    shown = sorted(corr["run_id"].unique())
    ui.regime_legend("Bars: regime", regimes_here)
    for column, run in zip(columns_for(shown), shown):
        chart = alt.Chart(corr[corr["run_id"] == run]).mark_bar().encode(
            x=alt.X("relation_label:N", title=None, sort=order, axis=alt.Axis(labelAngle=0)),
            xOffset=alt.XOffset("regime:N", sort=regimes_here),
            y=alt.Y("mean_correlation:Q", title="Mean correlation", scale=alt.Scale(domain=[lo, hi])),
            color=alt.Color("regime:N", scale=ui.regime_scale(), legend=None),
            tooltip=[alt.Tooltip("regime:N", title="Regime"), alt.Tooltip("relation_label:N", title="Pairs"),
                     alt.Tooltip("mean_correlation:Q", title="Mean correlation", format=".3f"),
                     alt.Tooltip("pairs:Q", title="Pairs")])
        column.altair_chart(chart.properties(height=240, title=run), width="stretch")
    source = ("recomputed for the chosen companies and dates with S3's rules" if correlation_narrowed
              else "analytics.sector_correlation")
    st.caption("The mean over company pairs of the correlation of their daily returns on the days of each regime "
               f"({source}). A pair is within a sector on the days both share one; it needs 10 common days. "
               "Bars start at zero, in the order calm, normal, stressed; the index is left out.")
