"""The measures behind the Market behaviour page, in pandas, with M2's definitions.

M2 computed each one once over the whole batch window (M2/marketsim_m2/spark/analyses_df.py and analyses_sql.py)
and stored it in analytics.*. The page reads those tables when no filter narrows the data. When one does, it
recomputes here from analytics.daily_ohlcv (11k rows) with the same rules, so a filtered chart means the same
thing as the stored one. tests/test_market.py checks that, unfiltered, each function reproduces M2's table.
"""
import math

import numpy as np
import pandas as pd

ANNUAL_DAYS = 252      # M2's annualisation
ROLLING_DAYS = 20      # M2's rolling window
LAGS = (1, 5, 20)      # A5's lags, in trading days
MIN_PAIR_DAYS = 10     # S3: a pair's correlation needs this many common days
Z = 1.6449             # S5's one-sided 5 % band


def rolling_volatility(daily: pd.DataFrame) -> pd.DataFrame:
    """Annualised 20-day rolling standard deviation of daily log returns, per run and security."""
    d = daily.sort_values(["run_id", "security_id", "trading_date"]).copy()
    rolling = (d.groupby(["run_id", "security_id"])["log_return"]
               .transform(lambda r: r.rolling(ROLLING_DAYS, min_periods=ROLLING_DAYS).std()))
    d["rolling_vol"] = rolling * math.sqrt(ANNUAL_DAYS)
    return d


def regime_spans(regimes: pd.DataFrame) -> pd.DataFrame:
    """Consecutive trading days with one label, as [start, end) spans for shading; end is the next span's start."""
    spans = []
    for run, days in regimes.sort_values("trading_date").groupby("run_id"):
        block = (days["regime"] != days["regime"].shift()).cumsum()
        starts = days.groupby(block).agg(regime=("regime", "first"), start=("trading_date", "first"))
        ends = list(starts["start"].iloc[1:]) + [days["trading_date"].iloc[-1] + pd.Timedelta(days=1)]
        spans.append(starts.assign(run_id=run, end=ends))
    columns = ["run_id", "regime", "start", "end"]
    return pd.concat(spans)[columns] if spans else pd.DataFrame(columns=columns)


def excess_kurtosis(returns: pd.Series) -> float:
    """Population excess kurtosis, as Spark's kurtosis() in S5's fat-tails check: m4 / m2^2 - 3."""
    x = returns.dropna().to_numpy(dtype=float)
    if len(x) < 4:
        return float("nan")
    centred = x - x.mean()
    m2 = np.mean(centred ** 2)
    return float(np.mean(centred ** 4) / m2 ** 2 - 3) if m2 > 0 else float("nan")


def kurtosis_threshold(n: int) -> float:
    """S5's noise band for excess kurtosis: Z x sqrt(24 / n)."""
    return Z * math.sqrt(24 / n)


def normal_curve(returns: pd.Series, bin_width: float, points: int = 200) -> pd.DataFrame:
    """A normal density fitted to the returns (mean, sample sd), scaled to histogram counts."""
    x = returns.dropna().to_numpy(dtype=float)
    mu, sd = x.mean(), x.std(ddof=1)
    grid = np.linspace(x.min(), x.max(), points)
    density = np.exp(-0.5 * ((grid - mu) / sd) ** 2) / (sd * math.sqrt(2 * math.pi))
    return pd.DataFrame({"log_return": grid, "count": density * len(x) * bin_width})


def next_day_moves(daily: pd.DataFrame) -> pd.DataFrame:
    """Today's return beside tomorrow's absolute return (LEAD over the security's days with a return)."""
    d = daily[daily["log_return"].notna()].sort_values(["run_id", "security_id", "trading_date"]).copy()
    d["next_abs_return"] = d.groupby(["run_id", "security_id"])["abs_log_return"].shift(-1)
    return d[d["next_abs_return"].notna()]


def correlation(x: pd.Series, y: pd.Series) -> float:
    return float(x.corr(y)) if len(x) > 2 else float("nan")


def leverage_threshold(n: int) -> float:
    """S5's leverage band: -Z / sqrt(n)."""
    return -Z / math.sqrt(n)


def volatility_memory(daily: pd.DataFrame) -> pd.DataFrame:
    """A5: per run, security and lag k, Pearson's correlation of |r_t| with |r_(t-k)|, where t and t-k are k
    trading days apart on the exchange calendar (trading_day_number), over the pairs where both exist."""
    absolute = daily.loc[daily["abs_log_return"].notna(),
                         ["run_id", "security_id", "trading_day_number", "abs_log_return"]]
    rows = []
    for lag in LAGS:
        earlier = absolute.rename(columns={"abs_log_return": "earlier"}).assign(
            trading_day_number=absolute["trading_day_number"] + lag)
        pairs = absolute.merge(earlier, on=["run_id", "security_id", "trading_day_number"])
        for (run, security), p in pairs.groupby(["run_id", "security_id"]):
            rows.append({"run_id": run, "security_id": security, "lag": lag, "pairs": len(p),
                         "autocorrelation": correlation(p["abs_log_return"], p["earlier"])})
    return pd.DataFrame(rows, columns=["run_id", "security_id", "lag", "pairs", "autocorrelation"])


def sector_on_day(daily: pd.DataFrame, versions: pd.DataFrame) -> pd.DataFrame:
    """Each row's sector valid on its trading date (dw.symbol_version), as S3 joins it."""
    m = daily.merge(versions[["security_id", "valid_from", "valid_to", "sector"]], on="security_id")
    valid = (m["trading_date"] >= m["valid_from"]) & (m["valid_to"].isna() | (m["trading_date"] <= m["valid_to"]))
    return m[valid].drop(columns=["valid_from", "valid_to"])


def _corr_from_sums(g: pd.DataFrame) -> pd.Series:
    n = g["n"]
    cov = g["xy"] - g["x"] * g["y"] / n
    var_x = g["xx"] - g["x"] ** 2 / n
    var_y = g["yy"] - g["y"] ** 2 / n
    return cov / np.sqrt(var_x * var_y)


def sector_correlation(companies: pd.DataFrame) -> pd.DataFrame:
    """S3: per run, regime and relation, the mean of every company pair's correlation of daily returns over the
    days of that regime. A pair is 'within' a sector on the days both share one (the sector valid that day),
    'across' on the others, and 'all' counts every day; a pair needs MIN_PAIR_DAYS common days.

    companies: run_id, trading_date, security_id, log_return, sector (that day's), regime; no index rows.
    """
    r = companies[companies["log_return"].notna()]
    a = r.rename(columns={"security_id": "security_a", "log_return": "x", "sector": "sector_a"})
    b = r[["run_id", "trading_date", "security_id", "log_return", "sector"]].rename(
        columns={"security_id": "security_b", "log_return": "y", "sector": "sector_b"})
    p = a.merge(b, on=["run_id", "trading_date"])
    p = p[p["security_a"] < p["security_b"]].copy()
    if p.empty:
        return pd.DataFrame(columns=["run_id", "regime", "relation", "pairs", "mean_correlation"])
    p["relation"] = np.where(p["sector_a"] == p["sector_b"], "within", "across")
    p = p.assign(xx=p["x"] ** 2, yy=p["y"] ** 2, xy=p["x"] * p["y"])
    sums = {"n": ("x", "size"), "x": ("x", "sum"), "y": ("y", "sum"), "xx": ("xx", "sum"),
            "yy": ("yy", "sum"), "xy": ("xy", "sum")}
    keys = ["run_id", "regime", "security_a", "security_b"]
    by_relation = p.groupby(keys + ["relation"]).agg(**sums).reset_index()
    every_day = p.groupby(keys).agg(**sums).reset_index().assign(relation="all")
    pairs = pd.concat([by_relation, every_day])
    pairs = pairs[pairs["n"] >= MIN_PAIR_DAYS].assign(correlation=_corr_from_sums)
    return (pairs.groupby(["run_id", "regime", "relation"])
            .agg(pairs=("correlation", "size"), mean_correlation=("correlation", "mean")).reset_index())


def intraday_sql(condition: str) -> str:
    """A4 from the minute bars, for the rows `condition` keeps (columns of dw.fact_bar_1m as b): a minute's return
    is the log change of adj_close from the minute before on the same day; the early close and the stream
    replay's day outside the batch window are left out, as in M2."""
    return f"""
        WITH moves AS (
            SELECT b.run_id, b.trading_date, b.minute_of_session, b.volume, s.is_index,
                   CASE WHEN b.minute_of_session - lag(b.minute_of_session) OVER w = 1
                        THEN abs(ln(b.adj_close) - lag(ln(b.adj_close)) OVER w) END AS abs_return
            FROM dw.fact_bar_1m b
            JOIN dw.dim_date d ON d.date = b.trading_date
             AND d.in_batch_window AND d.is_trading_day AND NOT d.is_early_close
            JOIN dw.dim_symbol s ON s.security_id = b.security_id
            WHERE {condition}
            WINDOW w AS (PARTITION BY b.run_id, b.security_id, b.trading_date ORDER BY b.minute_of_session))
        SELECT m.run_id, m.minute_of_session, t.clock_time_local::text AS clock_time_local, t.band_normal_day,
               avg(m.abs_return) FILTER (WHERE NOT m.is_index) AS company_mean_abs_return,
               avg(m.abs_return) FILTER (WHERE m.is_index) AS index_mean_abs_return,
               avg(m.volume) FILTER (WHERE NOT m.is_index) AS company_mean_volume
        FROM moves m JOIN dw.dim_time t USING (minute_of_session)
        GROUP BY m.run_id, m.minute_of_session, t.clock_time_local, t.band_normal_day"""


def edge_ratio(profile: pd.DataFrame, column: str) -> float:
    """Mean of `column` over the first and last 30 minutes divided by its mean over 12:00 to 13:30."""
    edges = profile.loc[profile["band_normal_day"].isin(["open", "close"]), column].mean()
    midday = profile.loc[profile["band_normal_day"] == "midday", column].mean()
    return float(edges / midday) if midday else float("nan")
