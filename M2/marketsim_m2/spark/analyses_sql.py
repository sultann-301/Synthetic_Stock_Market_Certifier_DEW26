"""T19: the five Spark SQL analyses of Appendix C (the right column), ending with the certification scorecard.

    S1  most_volatile_stocks         the five most volatile companies per run, with a minimum-days threshold
    S2  index_drops                  the largest index drops and the volatility on the following day
    S3  sector_correlation           average correlation within and across sectors, calm against stressed
    S4  completeness_and_rejects     bar completeness and rejects by run, symbol and reason
    S5  certification_scorecard      each run against each of the five stylized facts: value, threshold, verdict

Spark SQL on temporary views: the same engine as the DataFrame API (T18), written as SQL. The views are the
lake's bars, T18's A1 and A5, the dimensions, our regime labels (T17), the rejected records and the expected
bars (both from the warehouse). Every dimension is broadcast with a SQL hint (M2-T16-4). S3 is the multi-table
join the brief asks for: daily returns with each company's sector on that day (symbol_version), our regimes, and
the returns again. S5 is written to analytics.certification_scorecard and to dw.run_certification.
"""
from marketsim_m2.spark import analyses_df, session

MIN_DAYS_S1 = 60          # a company needs this many daily returns to be ranked (M2-T19-3)
TOP = 5                   # S1's five most volatile, S2's five largest drops
MIN_PAIR_DAYS = 10        # a pair's correlation within one regime needs this many common days (M2-T19-5)
Z = 1.6449                # approximate one-sided 5 % bands for facts 1–4; crisis correlation uses direction only
PERCENTILE_ACCURACY = 10_000  # percentile_approx: relative error 1 / 10,000
REASONS = ("DUPLICATE_BAR", "UNKNOWN_SYMBOL", "UNKNOWN_RUN", "MALFORMED_TIMESTAMP", "OUTSIDE_SESSION",
           "INVALID_OHLC", "INVALID_NUMERIC_RANGE", "MISSING_REQUIRED_FIELD", "LATE_BEYOND_WATERMARK",
           "UNPARSEABLE_RECORD", "SCHEMA_VIOLATION")  # DD section 4, in order
FACTS = ("volatility_clustering", "fat_tails", "leverage_effect", "intraday_shape", "crisis_correlation")


def register_views(spark, data: dict, daily, memory) -> None:
    """Every input as a temporary view, so the analyses below are plain SQL."""
    views = {
        "bars": data["bars"], "daily_ohlcv": daily, "volatility_memory": memory,
        "dim_symbol": data["dim_symbol"], "symbol_version": data["symbol_version"], "dim_date": data["dim_date"],
        "dim_time": data["dim_time"], "regimes": data["regimes"],
        "rejects": session.read_rejects(spark),
        "expected_bars": session.read_query(spark, "SELECT run_id, security_id, trading_date, expected_bars FROM dw.expected_bars"),
    }
    for name, frame in views.items():
        frame.createOrReplaceTempView(name)


S1 = f"""
-- S1: the five most volatile companies per run. A company needs {MIN_DAYS_S1} daily returns to be ranked, so a late
-- listing (DOVV, 33 days) does not top the list on a few weeks of data.
WITH volatility AS (
    SELECT run_id, security_id, count(log_return) AS days,
           stddev_samp(log_return) * sqrt({analyses_df.ANNUAL_DAYS}) AS realised_vol
    FROM daily_ohlcv
    WHERE NOT is_index AND log_return IS NOT NULL
    GROUP BY run_id, security_id),
ranked AS (
    SELECT v.*,
           ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY realised_vol DESC, security_id) AS volatility_rank,
           count(*) OVER (PARTITION BY run_id) AS companies_ranked
    FROM volatility v
    WHERE days >= {MIN_DAYS_S1}),
too_short AS (
    SELECT run_id, count(*) AS companies_too_short
    FROM volatility WHERE days < {MIN_DAYS_S1} GROUP BY run_id)
SELECT /*+ BROADCAST(s) */
       r.run_id, r.volatility_rank, r.security_id, s.ticker, s.sector, r.days, r.realised_vol,
       r.companies_ranked, coalesce(t.companies_too_short, 0) AS companies_too_short
FROM ranked r
JOIN dim_symbol s ON s.security_id = r.security_id
LEFT JOIN too_short t ON t.run_id = r.run_id
WHERE r.volatility_rank <= {TOP}
"""

S2 = f"""
-- S2: the five largest one-day drops of the index per run, and what the next trading day did. LEAD reads the
-- next day's row (the index trades every trading day). Next-day size is compared with the run's typical day:
-- the median absolute return (percentile_approx, relative error 1/{PERCENTILE_ACCURACY}) and the mean daily range.
WITH index_days AS (
    SELECT run_id, trading_date, log_return, abs_log_return, ln(high / low) AS range_log,
           LEAD(trading_date) OVER w AS next_date,
           LEAD(abs_log_return) OVER w AS next_abs_return,
           LEAD(ln(high / low)) OVER w AS next_range_log
    FROM daily_ohlcv
    WHERE is_index
    WINDOW w AS (PARTITION BY run_id ORDER BY trading_date)),
typical AS (
    SELECT run_id, percentile_approx(abs_log_return, 0.5, {PERCENTILE_ACCURACY}) AS median_abs_return,
           avg(range_log) AS mean_range_log
    FROM index_days GROUP BY run_id),
ranked AS (
    SELECT d.*, ROW_NUMBER() OVER (PARTITION BY run_id ORDER BY log_return, trading_date) AS drop_rank
    FROM index_days d
    WHERE log_return IS NOT NULL AND next_date IS NOT NULL)
SELECT /*+ BROADCAST(g), BROADCAST(n) */
       r.run_id, r.drop_rank, r.trading_date, r.log_return AS index_return, g.regime,
       r.next_date, n.regime AS next_regime, r.next_abs_return,
       r.next_abs_return / t.median_abs_return AS next_abs_vs_median,
       r.next_range_log, r.next_range_log / t.mean_range_log AS next_range_vs_mean,
       t.median_abs_return
FROM ranked r
JOIN typical t ON t.run_id = r.run_id
JOIN regimes g ON g.run_id = r.run_id AND g.trading_date = r.trading_date
JOIN regimes n ON n.run_id = r.run_id AND n.trading_date = r.next_date
WHERE r.drop_rank <= {TOP}
"""

PAIRS = f"""
-- Every pair of companies, per run and regime: the correlation of their daily returns over the days of that
-- regime. The multi-table join: returns, each company's sector valid that day (symbol_version, so VALX counts as
-- Energy until 30 April and Technology from 1 May), our regime labels, and the returns again for the partner.
-- A pair is 'within' a sector on the days both share one, 'across' on the others, and 'all' counts every day.
WITH r AS (
    SELECT /*+ BROADCAST(v), BROADCAST(g) */
           d.run_id, d.trading_date, d.security_id, d.log_return, v.sector, g.regime
    FROM daily_ohlcv d
    JOIN symbol_version v
      ON v.security_id = d.security_id AND d.trading_date >= v.valid_from
     AND (v.valid_to IS NULL OR d.trading_date <= v.valid_to)
    JOIN regimes g ON g.run_id = d.run_id AND g.trading_date = d.trading_date
    WHERE NOT d.is_index AND d.log_return IS NOT NULL),
p AS (
    SELECT a.run_id, a.regime, a.security_id AS security_a, b.security_id AS security_b,
           CASE WHEN a.sector = b.sector THEN 'within' ELSE 'across' END AS relation,
           a.log_return AS return_a, b.log_return AS return_b
    FROM r a
    JOIN r b ON b.run_id = a.run_id AND b.trading_date = a.trading_date AND a.security_id < b.security_id)
SELECT run_id, regime, security_a, security_b, relation, count(*) AS days, corr(return_a, return_b) AS correlation
FROM p GROUP BY run_id, regime, security_a, security_b, relation
HAVING count(*) >= {MIN_PAIR_DAYS}
UNION ALL
SELECT run_id, regime, security_a, security_b, 'all' AS relation, count(*) AS days, corr(return_a, return_b)
FROM p GROUP BY run_id, regime, security_a, security_b
HAVING count(*) >= {MIN_PAIR_DAYS}
"""

S3 = """
-- S3: per run, regime and relation (within a sector, across sectors, all pairs): the mean of the pairs'
-- correlations. Metric 11 is the 'all' row of calm against stressed.
SELECT run_id, regime, relation, count(*) AS pairs, min(days) AS min_days, max(days) AS max_days,
       avg(correlation) AS mean_correlation, percentile_approx(correlation, 0.5, 10000) AS median_correlation
FROM pair_regime_correlation
GROUP BY run_id, regime, relation
"""


def _reason_columns() -> str:
    return ",\n           ".join(f"sum(CASE WHEN reject_reason = '{r}' THEN 1 ELSE 0 END) AS {r.lower()}" for r in REASONS)


S4 = f"""
-- S4: per run and symbol: the bars expected (dw.expected_bars: the session minutes of every day the security is
-- listed, minus announced halts), the bars accepted, completeness = accepted / expected, and the batch's rejected
-- bars by reason. A rejected bar is put to the security its ticker belongs to (each ticker names exactly one
-- security in symbol_version); a ticker that names none, or a run that does not exist (RUN-TEST), keeps its own
-- row, with nothing expected. The symbol is the security's ticker at the end of the window, or the ticker as
-- delivered when it names no security.
WITH expected AS (
    SELECT run_id, security_id, sum(expected_bars) AS expected_bars FROM expected_bars GROUP BY run_id, security_id),
accepted AS (
    SELECT run_id, security_id, count(*) AS accepted_bars FROM bars GROUP BY run_id, security_id),
tickers AS (
    SELECT DISTINCT security_id, ticker FROM symbol_version),
refused AS (
    SELECT /*+ BROADCAST(k) */ j.run_id, k.security_id, j.ticker, j.reject_reason
    FROM rejects j LEFT JOIN tickers k ON k.ticker = j.ticker
    WHERE j.source_file = 'bars_1m.parquet'),
refused_by AS (
    SELECT run_id, security_id, CASE WHEN security_id IS NULL THEN ticker END AS unresolved_ticker,
           count(*) AS rejected_bars,
           {_reason_columns()}
    FROM refused
    GROUP BY run_id, security_id, CASE WHEN security_id IS NULL THEN ticker END),
known AS (
    SELECT coalesce(e.run_id, a.run_id) AS run_id, coalesce(e.security_id, a.security_id) AS security_id,
           e.expected_bars, coalesce(a.accepted_bars, 0) AS accepted_bars
    FROM expected e FULL JOIN accepted a ON a.run_id = e.run_id AND a.security_id = e.security_id),
together AS (
    SELECT coalesce(k.run_id, f.run_id) AS run_id, coalesce(k.security_id, f.security_id) AS security_id,
           f.unresolved_ticker, k.expected_bars, coalesce(k.accepted_bars, 0) AS accepted_bars,
           coalesce(f.rejected_bars, 0) AS rejected_bars,
           {", ".join(f"coalesce(f.{r.lower()}, 0) AS {r.lower()}" for r in REASONS)}
    FROM known k
    FULL JOIN refused_by f ON f.run_id = k.run_id AND f.security_id = k.security_id AND f.unresolved_ticker IS NULL)
SELECT /*+ BROADCAST(s) */
       t.run_id, coalesce(s.ticker, t.unresolved_ticker) AS symbol, t.security_id,
       t.expected_bars, t.accepted_bars, t.accepted_bars / t.expected_bars AS completeness,
       t.rejected_bars, t.accepted_bars + t.rejected_bars AS received_bars,
       t.rejected_bars / (t.accepted_bars + t.rejected_bars) AS reject_rate,
       {", ".join(f"t.{r.lower()}" for r in REASONS)}
FROM together t
LEFT JOIN dim_symbol s ON s.security_id = t.security_id
"""

S5 = f"""
-- S5: the certification scorecard. One row per run and stylized fact (project overview, section 1): the measured
-- value, threshold, and verdict. Facts 1–4 retain their approximate one-sided 5 % noise bands (z = {Z}).
-- Crisis correlation passes on a positive mean paired increase, a descriptive rule with no confidence claim.
WITH index_days AS (
    SELECT run_id, trading_date, log_return,
           LEAD(abs_log_return) OVER (PARTITION BY run_id ORDER BY trading_date) AS next_abs_return
    FROM daily_ohlcv
    WHERE is_index AND log_return IS NOT NULL),
clustering AS (
    -- 1. Calm and turbulent periods come in long spells: today's size of move predicts tomorrow's.
    SELECT run_id, 'volatility_clustering' AS stylized_fact,
           'lag-1 autocorrelation of the absolute daily index log return (A5); passes above the threshold' AS measure,
           autocorrelation AS value, {Z} / sqrt(pairs) AS threshold, pairs AS observations,
           'no clustering gives 0, with noise 1/sqrt(n)' AS null_model
    FROM volatility_memory WHERE is_index AND lag = 1),
tails AS (
    -- 2. Extreme days are far more common than a bell curve allows.
    SELECT run_id, 'fat_tails' AS stylized_fact,
           'excess kurtosis of daily index log returns (Spark kurtosis, a population moment); passes above the threshold' AS measure,
           kurtosis(log_return) AS value, {Z} * sqrt(24.0 / count(*)) AS threshold, count(*) AS observations,
           'a normal distribution gives 0, with noise sqrt(24/n)' AS null_model
    FROM index_days GROUP BY run_id),
leverage AS (
    -- 3. Bad news raises future volatility more than good news lowers it.
    SELECT run_id, 'leverage_effect' AS stylized_fact,
           'correlation of today''s index return with tomorrow''s absolute return; passes below the threshold' AS measure,
           corr(log_return, next_abs_return) AS value, -{Z} / sqrt(count(next_abs_return)) AS threshold,
           count(next_abs_return) AS observations, 'no leverage gives 0, with noise 1/sqrt(n)' AS null_model
    FROM index_days GROUP BY run_id),
index_minutes AS (
    SELECT /*+ BROADCAST(t), BROADCAST(d) */
           b.run_id, b.trading_date, t.band_normal_day AS band,
           abs(ln(b.adj_close) - LAG(ln(b.adj_close)) OVER w) AS abs_return,
           b.minute_of_session - LAG(b.minute_of_session) OVER w AS gap
    FROM bars b
    JOIN dim_time t ON t.minute_of_session = b.minute_of_session
    JOIN dim_date d ON d.date = b.trading_date AND NOT d.is_early_close
    WHERE b.security_id = 'INDEX'
    WINDOW w AS (PARTITION BY b.run_id, b.trading_date ORDER BY b.minute_of_session)),
intraday_days AS (
    SELECT run_id, trading_date,
           avg(CASE WHEN band IN ('open', 'close') THEN abs_return END) AS edges,
           avg(CASE WHEN band = 'midday' THEN abs_return END) AS midday,
           sum(CASE WHEN band IN ('open', 'close') THEN abs_return END) AS edges_sum,
           count(CASE WHEN band IN ('open', 'close') THEN abs_return END) AS edges_n,
           sum(CASE WHEN band = 'midday' THEN abs_return END) AS midday_sum,
           count(CASE WHEN band = 'midday' THEN abs_return END) AS midday_n
    FROM index_minutes WHERE gap = 1
    GROUP BY run_id, trading_date),
intraday AS (
    -- 4. The open and the close are busier and more volatile than midday (metric 10's ratio).
    SELECT run_id, 'intraday_shape' AS stylized_fact,
           'mean absolute index minute return in the first and last 30 minutes / the same over 12:00 to 13:30; passes above the threshold' AS measure,
           (sum(edges_sum) / sum(edges_n)) / (sum(midday_sum) / sum(midday_n)) AS value,
           1 + {Z} * stddev_samp(edges / midday) / sqrt(count(*)) AS threshold, count(*) AS observations,
           'a flat day gives 1, with the day-to-day noise of the daily ratio' AS null_model
    FROM intraday_days GROUP BY run_id),
pair_change AS (
    SELECT c.run_id, c.security_a, c.security_b, s.correlation - c.correlation AS rise
    FROM pair_regime_correlation c
    JOIN pair_regime_correlation s
      ON s.run_id = c.run_id AND s.security_a = c.security_a AND s.security_b = c.security_b
     AND s.relation = 'all' AND s.regime = 'stressed'
    WHERE c.relation = 'all' AND c.regime = 'calm'),
crisis AS (
    -- 5. In a crisis, stocks that normally move independently start falling together (metric 11).
    SELECT run_id, 'crisis_correlation' AS stylized_fact,
           'mean over pairs of (correlation on stressed days - correlation on calm days), S3; passes above the threshold' AS measure,
           avg(rise) AS value, CAST(0 AS DOUBLE) AS threshold, count(*) AS observations,
           'positive mean paired increase; descriptive only, no statistical confidence claim' AS null_model
    FROM pair_change GROUP BY run_id),
facts AS (
    SELECT * FROM clustering UNION ALL SELECT * FROM tails UNION ALL SELECT * FROM leverage
    UNION ALL SELECT * FROM intraday UNION ALL SELECT * FROM crisis)
SELECT /*+ BROADCAST(r) */ r.run_id, k.stylized_fact, f.measure, f.value, f.threshold,
       coalesce(CASE WHEN f.stylized_fact = 'leverage_effect' THEN f.value < f.threshold ELSE f.value > f.threshold END,
                false) AS passed,
       f.observations, f.null_model,
       CASE WHEN f.value IS NULL THEN 'not measurable: no data for this run'
            WHEN f.stylized_fact = 'crisis_correlation' THEN
                 CASE WHEN f.value > 0 THEN 'higher correlation during stress in this dataset; descriptive pass only'
                      ELSE 'no positive mean correlation increase during stress in this dataset' END
            WHEN (CASE WHEN f.stylized_fact = 'leverage_effect' THEN f.value < f.threshold ELSE f.value > f.threshold END)
                 THEN 'the fact is visible: beyond the noise of a market without it'
            WHEN (CASE WHEN f.stylized_fact = 'leverage_effect' THEN f.value < 0 ELSE f.value > (CASE WHEN f.stylized_fact = 'intraday_shape' THEN 1 ELSE 0 END) END)
                 THEN 'the right direction, but within the noise a market without the fact would show'
            ELSE 'the wrong direction, or none at all'
       END AS note
FROM dim_run_ids r
CROSS JOIN (VALUES {", ".join(f"('{fact}')" for fact in FACTS)}) AS k (stylized_fact)
LEFT JOIN facts f ON f.run_id = r.run_id AND f.stylized_fact = k.stylized_fact
"""

# name -> (code, primary key, grain), as analyses_df.TABLES
TABLES = {
    "most_volatile_stocks": ("S1", ("run_id", "volatility_rank"),
                             f"one run and rank (1 to {TOP}): the most volatile companies with at least {MIN_DAYS_S1} daily returns"),
    "index_drops": ("S2", ("run_id", "drop_rank"),
                    f"one run and rank (1 to {TOP}): the largest one-day index drops and the next trading day"),
    "sector_correlation": ("S3", ("run_id", "regime", "relation"),
                           "one run, regime and relation (within a sector, across sectors, all pairs): mean pair correlation"),
    "completeness_and_rejects": ("S4", ("run_id", "symbol"),
                                 "one run and symbol: expected, accepted and rejected bars, completeness, rejects by reason"),
    "certification_scorecard": ("S5", ("run_id", "stylized_fact"),
                                "one run and stylized fact: the measured value, the threshold and the verdict"),
}


def build(spark, data: dict, frames: dict) -> dict:
    """Every SQL analysis as a Spark DataFrame, by table name (T18's frames give A1 and A5)."""
    register_views(spark, data, frames["daily_ohlcv"], frames["volatility_memory"])
    data["dim_run"].select("run_id").createOrReplaceTempView("dim_run_ids")
    spark.sql(PAIRS).createOrReplaceTempView("pair_regime_correlation")
    return {
        "most_volatile_stocks": spark.sql(S1),
        "index_drops": spark.sql(S2),
        "sector_correlation": spark.sql(S3),
        "completeness_and_rejects": spark.sql(S4),
        "certification_scorecard": spark.sql(S5),
    }
