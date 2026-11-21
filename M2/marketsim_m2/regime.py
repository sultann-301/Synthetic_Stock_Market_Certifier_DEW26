"""T17: our own regime classification. Every run-day is labelled calm, normal or stressed.

The rule reads only the minute bars (the lake, T11), the reference tables (T8) and each run's own
configuration (dw.dim_run, from sim_runs.json). The held-out labels of the pack are never opened here: they
are scored once, in T22 (DD section 3.8, decision M2-T17-1). A test fails if this file names them.

The idea, in three steps (decisions M2-T17-2 to M2-T17-6, docs/regime.md):

1. **One number per run-day, in Spark.** The spread between the index's volatility and the average company's
   volatility that day, both from adjacent one-minute log returns:

       spread = ln(index volatility per minute) - mean over companies of ln(company volatility per minute)

   An index is an average of its companies, so it moves less than they do; how much less depends on how much
   of each company's move is shared with the market. The simulator sets that share per climate
   (market_weight 0.12 calm, 0.22 normal, 0.45 stressed). The spread cancels everything else that moves
   volatility (a run's own level, the variance multiplier, bursts of news, the open and close boosts, a short
   day), so it measures the climate itself.

2. **What each climate predicts.** With cap weights w_i (close x shares, Herfindahl H = sum of w_i squared)
   and market share m, the index's variance against a company's is m + (1 - m) H, so the predicted spread is
   1/2 ln(m + (1 - m) H): about -0.87 calm, -0.66 normal, -0.36 stressed at H = 0.06.

3. **Decode the climate, not each day alone.** Climates last (the run's transition matrix keeps the same state
   95 to 98 % of days), so each run is decoded as a hidden Markov model with the run's own transition matrix
   and starting from its stationary mix: the emission of a state is a normal distribution around the
   predicted spread plus a small state offset, with a 2 % outlier floor so one odd day cannot flip a climate.
   The offsets and the spread's day-to-day noise are fitted by EM on the three runs together; the labels are
   the Viterbi path (the single most likely sequence of climates).

    docker compose exec workbench python -m marketsim_m2.regime

writes dw.regime_ours (features, probabilities and label per run-day), fills dw.run_daily_market.regime_ours,
and writes output/regime_ours.csv and output/regime_checks.csv.
"""
import argparse
import sys
import time

import numpy as np
import pandas as pd

from marketsim_m2 import config

STATES = ("calm", "normal", "stressed")
OUTLIER_SHARE = 0.02      # the floor under every emission: one odd day costs at most this much (M2-T17-5)
MIN_RETURNS = 30          # a company needs this many adjacent minute returns that day to count
EM_ITERATIONS = 500
EM_TOLERANCE = 1e-10
LABELS_CSV = config.OUTPUT_DIR / "regime_ours.csv"
CHECKS_CSV = config.OUTPUT_DIR / "regime_checks.csv"


# --- 1. The daily features, in Spark --------------------------------------------------------------

def daily_features(spark, bars, dims):
    """One row per run and trading day: the index's and the companies' log volatility, the spread, and H.

    Minute returns come from a window over each company's minutes of one day, keyed on run and security
    (M2-T16-6); only adjacent minutes count, so a missing bar never makes a two-minute return. Every
    dimension is broadcast (M2-T16-4).
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    symbols = F.broadcast(dims["dim_symbol"].select("security_id", "is_index"))
    minutes = Window.partitionBy("run_id", "security_id", "trading_date").orderBy("minute_of_session")
    adjacent = (F.col("minute_of_session") - F.lag("minute_of_session").over(minutes)) == 1
    r = F.log("adj_close") - F.lag(F.log("adj_close")).over(minutes)
    # One window and one aggregation over the 4.2 million bars: a company-day's adjacent minute returns, and
    # its last close (for the cap weights). Spark's memory is tight in a 3 GB Docker (decision M2-T17-7).
    per_security = (bars.select("run_id", "security_id", "trading_date", "minute_of_session", "adj_close", "close")
                    .join(symbols, "security_id")
                    .withColumn("r2", F.when(adjacent, r * r))
                    .groupBy("run_id", "security_id", "is_index", "trading_date")
                    .agg(F.count("r2").alias("returns"), F.avg("r2").alias("mean_square"),
                         F.max_by("close", "minute_of_session").alias("last_close")))
    measured = (per_security.where((F.col("returns") >= MIN_RETURNS) & (F.col("mean_square") > 0))
                .withColumn("log_vol", 0.5 * F.log("mean_square")))
    index = (measured.where("is_index")
             .select("run_id", "trading_date", F.col("log_vol").alias("index_log_vol"),
                     F.col("returns").alias("index_returns")))
    companies = (measured.where("NOT is_index").groupBy("run_id", "trading_date")
                 .agg(F.avg("log_vol").alias("stock_log_vol"), F.count("*").alias("companies")))

    # Cap weights at each day's close: the last close times the shares valid that day (symbol_version).
    versions = F.broadcast(dims["symbol_version"].where("NOT is_index")
                           .select(F.col("security_id").alias("version_of"), "valid_from", "valid_to",
                                   "shares_outstanding"))
    closes = per_security.where("NOT is_index")
    caps = (closes.join(versions, (closes.security_id == versions.version_of)
                        & (closes.trading_date >= versions.valid_from)
                        & (versions.valid_to.isNull() | (closes.trading_date <= versions.valid_to)))
            .select("run_id", "trading_date", (F.col("last_close") * F.col("shares_outstanding")).alias("cap")))
    day = Window.partitionBy("run_id", "trading_date")
    herfindahl = (caps.withColumn("weight", F.col("cap") / F.sum("cap").over(day))
                  .groupBy("run_id", "trading_date").agg(F.sum(F.col("weight") * F.col("weight")).alias("herfindahl")))

    return (index.join(companies, ["run_id", "trading_date"]).join(herfindahl, ["run_id", "trading_date"])
            .withColumn("spread", F.col("index_log_vol") - F.col("stock_log_vol")))


# --- 2. What the configuration predicts -------------------------------------------------------------

def run_settings(dim_run: pd.DataFrame) -> dict:
    """Per run: the market weight of each climate and the transition matrix (rows: from; columns: to)."""
    settings = {}
    for row in dim_run.itertuples(index=False):
        weights = np.array([row.market_weight_calm, row.market_weight_normal, row.market_weight_stressed])
        matrix = np.array([[row.p_calm_to_calm, row.p_calm_to_normal, row.p_calm_to_stressed],
                           [row.p_normal_to_calm, row.p_normal_to_normal, row.p_normal_to_stressed],
                           [row.p_stressed_to_calm, row.p_stressed_to_normal, row.p_stressed_to_stressed]])
        if not np.allclose(matrix.sum(axis=1), 1.0):
            raise ValueError(f"{row.run_id}: a row of the transition matrix does not add up to 1")
        settings[row.run_id] = {"market_weights": weights, "transitions": matrix}
    return settings


def predicted_spread(market_weights: np.ndarray, herfindahl: np.ndarray) -> np.ndarray:
    """1/2 ln(m + (1 - m) H): one column per climate, one row per day."""
    m = market_weights[None, :]
    return 0.5 * np.log(m + (1 - m) * herfindahl[:, None])


def stationary(matrix: np.ndarray) -> np.ndarray:
    """The long-run share of each climate under the transition matrix."""
    values, vectors = np.linalg.eig(matrix.T)
    vector = np.real(vectors[:, np.argmin(np.abs(values - 1))])
    return vector / vector.sum()


# --- 3. Decoding: a hidden Markov model per run, fitted by EM on all runs ----------------------------

def _emission(x, means, sigma, floor_density):
    """Likelihood of each day's spread under each climate: a normal around its mean, over an outlier floor."""
    normal = np.exp(-0.5 * ((x[:, None] - means) / sigma) ** 2) / (sigma * np.sqrt(2 * np.pi))
    return (1 - OUTLIER_SHARE) * normal + OUTLIER_SHARE * floor_density, normal


def _forward_backward(likelihood, matrix, start):
    """Posterior probability of each climate on each day (scaled forward-backward), and the log-likelihood."""
    n, k = likelihood.shape
    alpha, beta, scale = np.zeros((n, k)), np.ones((n, k)), np.zeros(n)
    alpha[0] = start * likelihood[0]
    scale[0] = alpha[0].sum()
    alpha[0] /= scale[0]
    for t in range(1, n):
        alpha[t] = (alpha[t - 1] @ matrix) * likelihood[t]
        scale[t] = alpha[t].sum()
        alpha[t] /= scale[t]
    for t in range(n - 2, -1, -1):
        beta[t] = matrix @ (likelihood[t + 1] * beta[t + 1]) / scale[t + 1]
    posterior = alpha * beta
    return posterior / posterior.sum(axis=1, keepdims=True), float(np.log(scale).sum())


def viterbi(likelihood, matrix, start) -> np.ndarray:
    """The single most likely sequence of climates."""
    n, k = likelihood.shape
    log_l, log_a = np.log(likelihood), np.log(matrix)
    score = np.log(start) + log_l[0]
    back = np.zeros((n, k), dtype=int)
    for t in range(1, n):
        candidates = score[:, None] + log_a
        back[t] = candidates.argmax(axis=0)
        score = candidates.max(axis=0) + log_l[t]
    path = np.zeros(n, dtype=int)
    path[-1] = score.argmax()
    for t in range(n - 1, 0, -1):
        path[t - 1] = back[t, path[t]]
    return path


def decode(features: pd.DataFrame, settings: dict, fitted: dict | None = None) -> tuple[pd.DataFrame, dict]:
    """Fit the state offsets and the noise by EM on every run together, then decode each run.

    With `fitted` (the parameters of an earlier fit), no fitting: the runs are only decoded with them.

    features: one row per run-day with run_id, trading_date, spread and herfindahl. Returns the rows with
    p_calm, p_normal, p_stressed and regime added, and the fitted parameters.
    """
    runs = []
    for run_id, rows in features.sort_values(["run_id", "trading_date"]).groupby("run_id", sort=True):
        rows = rows.reset_index(drop=True)
        setting = settings[run_id]
        runs.append({"run_id": run_id, "rows": rows, "x": rows["spread"].to_numpy(float),
                     "predicted": predicted_spread(setting["market_weights"], rows["herfindahl"].to_numpy(float)),
                     "matrix": setting["transitions"], "start": stationary(setting["transitions"])})
    every = np.concatenate([r["x"] for r in runs])
    floor_density = 1.0 / (every.max() - every.min() + 1.0)
    offsets, sigma = np.zeros(len(STATES)), 0.1
    previous, iterations = -np.inf, 0
    if fitted is not None:
        offsets = np.array([fitted["offsets"][state] for state in STATES])
        sigma, floor_density = fitted["sigma"], fitted["floor_density"]
    for iterations in range(1, 0 if fitted is not None else EM_ITERATIONS + 1):
        total, weight, shift, squares = 0.0, np.zeros(3), np.zeros(3), 0.0
        for r in runs:
            likelihood, normal = _emission(r["x"], r["predicted"] + offsets, sigma, floor_density)
            posterior, log_likelihood = _forward_backward(likelihood, r["matrix"], r["start"])
            total += log_likelihood
            # Responsibility of the normal part (not the outlier floor) of each climate on each day.
            inlier = posterior * (1 - OUTLIER_SHARE) * normal / likelihood
            residual = r["x"][:, None] - r["predicted"]
            weight += inlier.sum(axis=0)
            shift += (inlier * residual).sum(axis=0)
            r["inlier"], r["residual"] = inlier, residual
        offsets = shift / weight
        squares = sum((r["inlier"] * (r["residual"] - offsets) ** 2).sum() for r in runs)
        sigma = float(np.sqrt(squares / weight.sum()))
        converged = total - previous < EM_TOLERANCE
        previous = total
        if converged:
            break

    decoded = []
    for r in runs:
        likelihood, _ = _emission(r["x"], r["predicted"] + offsets, sigma, floor_density)
        posterior, _ = _forward_backward(likelihood, r["matrix"], r["start"])
        path = viterbi(likelihood, r["matrix"], r["start"])
        rows = r["rows"].copy()
        for i, state in enumerate(STATES):
            rows[f"p_{state}"] = posterior[:, i]
            rows[f"predicted_{state}"] = r["predicted"][:, i]
        rows["regime"] = [STATES[i] for i in path]
        decoded.append(rows)
    if fitted is None:
        fitted = {"offsets": dict(zip(STATES, offsets)), "sigma": sigma, "log_likelihood": previous,
                  "iterations": iterations, "outlier_share": OUTLIER_SHARE, "floor_density": floor_density}
    return pd.concat(decoded, ignore_index=True), fitted


# --- 4. Checks that need no labels ----------------------------------------------------------------------

def checks(labels: pd.DataFrame, settings: dict, dim_run: pd.DataFrame) -> pd.DataFrame:
    """Per run and climate: days, share against the run's long-run share, and two independent agreements.

    - The companies' own volatility should rise with the climate by the simulator's variance multiplier:
      ln of its square root is -0.35 (calm, 0.5) and +0.51 (stressed, 2.8) against normal.
    - The number of climate changes should be near what the run's transition matrix expects.
    """
    variance = dim_run.set_index("run_id")[["variance_multiplier_calm", "variance_multiplier_normal",
                                             "variance_multiplier_stressed"]]
    rows = []
    for run_id, g in labels.groupby("run_id"):
        matrix = settings[run_id]["transitions"]
        share = stationary(matrix)
        normal_level = g.loc[g["regime"] == "normal", "stock_log_vol"].mean()
        changes = int((g["regime"] != g["regime"].shift()).sum() - 1)
        expected_changes = (len(g) - 1) * float((share * (1 - np.diag(matrix))).sum())
        for i, state in enumerate(STATES):
            days = g[g["regime"] == state]
            rows.append({
                "run_id": run_id, "regime": state, "days": len(days), "share": len(days) / len(g),
                "long_run_share": share[i],
                "mean_spread": days["spread"].mean() if len(days) else np.nan,
                "predicted_spread": days[f"predicted_{state}"].mean() if len(days) else np.nan,
                "stock_vol_vs_normal": (days["stock_log_vol"].mean() - normal_level) if len(days) else np.nan,
                "stock_vol_vs_normal_expected": 0.5 * np.log(variance.loc[run_id].iloc[i] / variance.loc[run_id].iloc[1]),
                "changes": changes, "expected_changes": expected_changes,
            })
    return pd.DataFrame(rows)


# --- 5. The whole rule, and where its labels go ---------------------------------------------------------

def classify(spark) -> tuple[pd.DataFrame, dict, pd.DataFrame]:
    """Features in Spark, decoding in Python; returns the labels, the fitted parameters and the checks."""
    from marketsim_m2.spark import session

    bars = session.read_bars(spark)
    dims = session.read_dimensions(spark)
    features = daily_features(spark, bars, dims).toPandas()
    dim_run = dims["dim_run"].toPandas()
    settings = run_settings(dim_run)
    labels, fitted = decode(features, settings)
    return labels, fitted, checks(labels, settings, dim_run)


COLUMNS = ["run_id", "trading_date", "index_log_vol", "stock_log_vol", "spread", "companies", "herfindahl",
           "p_calm", "p_normal", "p_stressed", "regime"]


def store(labels: pd.DataFrame, connectable=None) -> int:
    """Replace dw.regime_ours and fill dw.run_daily_market.regime_ours, in one transaction.

    Every run-day of run_daily_market must get exactly one label, or nothing changes.
    """
    import sqlalchemy as sa

    from marketsim_m2 import warehouse

    engine = connectable or sa.create_engine(config.POSTGRES_URL)
    warehouse.create_schema(engine)
    table = labels[COLUMNS].copy()
    table["trading_date"] = pd.to_datetime(table["trading_date"]).dt.date
    with engine.begin() as connection:
        connection.exec_driver_sql("DELETE FROM dw.regime_ours")
        table.to_sql("regime_ours", connection, schema="dw", if_exists="append", index=False, method="multi")
        updated = connection.exec_driver_sql(
            "UPDATE dw.run_daily_market m SET regime_ours = r.regime FROM dw.regime_ours r "
            "WHERE m.run_id = r.run_id AND m.trading_date = r.trading_date").rowcount
        days = connection.exec_driver_sql("SELECT count(*) FROM dw.run_daily_market").scalar()
        if updated != days or updated != len(table):
            raise RuntimeError(f"{updated} of {days} run-days labelled from {len(table)} labels: nothing stored")
    return updated


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="T17: label every run-day calm, normal or stressed.")
    parser.add_argument("--no-store", action="store_true", help="classify and print, but write nothing")
    args = parser.parse_args(argv)
    pd.set_option("display.width", 200)
    pd.set_option("display.max_columns", 20)

    from marketsim_m2.spark import session

    started = time.perf_counter()
    spark = session.get_spark()
    try:
        labels, fitted, checked = classify(spark)
    finally:
        spark.stop()
    print(f"{len(labels)} run-days classified in {time.perf_counter() - started:.0f} s; "
          f"EM: {fitted['iterations']} iterations, noise {fitted['sigma']:.4f}, offsets "
          + ", ".join(f"{k} {v:+.4f}" for k, v in fitted["offsets"].items()))
    print(checked.round(3).to_string(index=False))
    if not args.no_store:
        stored = store(labels)
        labels[COLUMNS].to_csv(LABELS_CSV, index=False, float_format="%.6f", lineterminator="\n")
        checked.to_csv(CHECKS_CSV, index=False, float_format="%.6f", lineterminator="\n")
        print(f"stored {stored} labels in dw.regime_ours and dw.run_daily_market; wrote {LABELS_CSV.name}, {CHECKS_CSV.name}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
