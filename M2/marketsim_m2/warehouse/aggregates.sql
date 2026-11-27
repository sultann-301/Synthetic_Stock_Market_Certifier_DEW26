-- T10: the aggregates, rebuilt from the facts on every run (decision M2-T10-6).
--
-- Each step starts with a line "-- step: <name>". marketsim_m2/warehouse/aggregates.py runs the steps in
-- order, all in one transaction, so a failure anywhere leaves every aggregate as it was. Running them
-- twice gives the same rows. run_certification is not touched: Spark fills it in T19.
--
-- Conventions (Dataset Description, Appendix A): log returns on adjusted prices (adj_close =
-- close x adj_factor), close to close; the overnight move is kept apart from the intraday one; the index
-- stays out of cross-stock averages. A security's first day in a run has no previous close, so its
-- returns are empty, never 0 (M1's null policy). Only the batch's bars count (source_file =
-- 'bars_1m.parquet') and only the days of each run's window; the stream is counted after T13.

-- step: clear an earlier rebuild's temporary tables
-- A temporary table lives until the transaction ends, so a second rebuild in the same transaction (the
-- run-twice demonstration) first drops the tables the first one left behind.
DROP TABLE IF EXISTS kept_regimes, received_bars;

-- step: set aside our regime labels
-- T17 writes regime_ours into run_daily_market; a rebuild must not wipe it.
CREATE TEMP TABLE kept_regimes ON COMMIT DROP AS
SELECT run_id, trading_date, regime_ours
FROM dw.run_daily_market
WHERE regime_ours IS NOT NULL;

-- step: empty the aggregates
TRUNCATE dw.symbol_daily_stats, dw.run_daily_market, dw.data_quality_metrics;

-- step: symbol_daily_stats
-- LAG reads the same security's previous trading day in the same run: the window is split by run and
-- security (PARTITION BY) and ordered by date, so weekends and holidays are skipped by themselves.
INSERT INTO dw.symbol_daily_stats (run_id, security_id, trading_date, adj_close, log_return, abs_log_return,
                                   overnight_return, intraday_return, parkinson_term, volume, bars)
SELECT run_id, security_id, trading_date, adj_close,
       ln(adj_close / previous_close)               AS log_return,
       abs(ln(adj_close / previous_close))          AS abs_log_return,
       ln(open * adj_factor / previous_close)       AS overnight_return,   -- previous close to this open
       ln(close / open)                             AS intraday_return,    -- this open to this close
       power(ln(high / low), 2)                     AS parkinson_term,
       volume, bars
FROM (
    SELECT d.*,
           lag(d.adj_close) OVER (PARTITION BY d.run_id, d.security_id ORDER BY d.trading_date) AS previous_close
    FROM dw.fact_bar_daily d
) AS days;

-- step: run_daily_market
-- One row per run and trading day of its window. The index's intraday volatility is its realised
-- volatility: the square root of the sum of its squared minute log returns that day, each between two
-- adjacent minutes of the same day (a return across a missing bar, or from yesterday's close, is left out).
WITH run_days AS (
    SELECT r.run_id, d.date AS trading_date
    FROM dw.dim_run r
    JOIN dw.dim_date d ON d.is_trading_day AND d.date BETWEEN r.window_start AND r.window_end),
index_days AS (
    SELECT s.run_id, s.trading_date, s.log_return
    FROM dw.symbol_daily_stats s JOIN dw.dim_symbol y USING (security_id)
    WHERE y.is_index),
stock_days AS (
    SELECT s.run_id, s.trading_date,
           count(*) FILTER (WHERE s.log_return > 0) AS stocks_up,
           count(*) FILTER (WHERE s.log_return < 0) AS stocks_down,
           avg(s.log_return)                        AS mean_stock_return   -- empty when no stock has a return
    FROM dw.symbol_daily_stats s JOIN dw.dim_symbol y USING (security_id)
    WHERE NOT y.is_index
    GROUP BY s.run_id, s.trading_date),
index_minutes AS (
    SELECT b.run_id, b.trading_date,
           ln(b.adj_close / lag(b.adj_close) OVER minutes)                    AS minute_return,
           b.minute_of_session - lag(b.minute_of_session) OVER minutes       AS gap
    FROM dw.fact_bar_1m b JOIN dw.dim_symbol y USING (security_id)
    WHERE y.is_index AND b.source_file = 'bars_1m.parquet'
    WINDOW minutes AS (PARTITION BY b.run_id, b.trading_date ORDER BY b.minute_of_session)),
index_volatility AS (
    SELECT run_id, trading_date, sqrt(sum(minute_return * minute_return) FILTER (WHERE gap = 1)) AS realised
    FROM index_minutes
    GROUP BY run_id, trading_date)
INSERT INTO dw.run_daily_market (run_id, trading_date, index_log_return, index_intraday_vol, stocks_up,
                                 stocks_down, mean_stock_return, regime_ours)
SELECT rd.run_id, rd.trading_date, i.log_return, v.realised,
       coalesce(s.stocks_up, 0), coalesce(s.stocks_down, 0), s.mean_stock_return, k.regime_ours
FROM run_days rd
LEFT JOIN index_days i USING (run_id, trading_date)
LEFT JOIN stock_days s USING (run_id, trading_date)
LEFT JOIN index_volatility v USING (run_id, trading_date)
LEFT JOIN kept_regimes k USING (run_id, trading_date);

-- step: received bars
-- Every row of bars_1m.parquet once: the accepted bars, and the rejected ones read back from the raw
-- record they were refused with (prices missing from it are empty). As M1's received_bars.
CREATE TEMP TABLE received_bars ON COMMIT DROP AS
SELECT run_id, open, high, low, close, false AS rejected
FROM dw.fact_bar_1m
WHERE source_file = 'bars_1m.parquet'
UNION ALL
SELECT p ->> 'run_id', (p ->> 'open')::float8, (p ->> 'high')::float8, (p ->> 'low')::float8,
       (p ->> 'close')::float8, true
FROM (SELECT raw_payload::jsonb AS p FROM dw.fact_rejected_record WHERE source_file = 'bars_1m.parquet') AS refused;

-- step: metric 1, bar completeness
-- GROUPING SETS ((run_id), ()) gives one row per run and one for all runs together (run_id 'ALL'):
-- pooled, the summed numerator over the summed denominator, so every bar weighs the same (M1's rule).
WITH accepted AS (
    SELECT run_id, security_id, trading_date, count(*) AS bars
    FROM dw.fact_bar_1m
    WHERE source_file = 'bars_1m.parquet'
    GROUP BY run_id, security_id, trading_date),
days AS (
    SELECT e.run_id, e.expected_bars, coalesce(a.bars, 0) AS accepted_bars
    FROM dw.expected_bars e
    LEFT JOIN accepted a USING (run_id, security_id, trading_date))
INSERT INTO dw.data_quality_metrics (metric, run_id, numerator, denominator, value, population)
SELECT 'bar_completeness', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       sum(accepted_bars), sum(expected_bars),
       sum(accepted_bars)::float8 / nullif(sum(expected_bars), 0)::float8,
       'accepted bars / expected bars (dw.expected_bars): every trading day of the window, every company '
       'listed that day and the index; session minutes less announced halts'
FROM days
GROUP BY GROUPING SETS ((run_id), ());

-- step: metric 2, OHLC validity
-- A bar is checked when its four prices are present; valid when low <= open, close <= high and all four
-- are above 0. least() and greatest() skip empty values, so validity requires a checked bar first.
INSERT INTO dw.data_quality_metrics (metric, run_id, numerator, denominator, value, population)
SELECT 'ohlc_validity_rate', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       count(*) FILTER (WHERE valid), count(*) FILTER (WHERE checked),
       (count(*) FILTER (WHERE valid))::float8 / nullif(count(*) FILTER (WHERE checked), 0)::float8,
       'valid bars / bars checked: every received row of bars_1m.parquet with its four prices present'
FROM (
    SELECT run_id,
           open IS NOT NULL AND high IS NOT NULL AND low IS NOT NULL AND close IS NOT NULL AS checked,
           (open IS NOT NULL AND high IS NOT NULL AND low IS NOT NULL AND close IS NOT NULL)
             AND low <= least(open, close) AND greatest(open, close) <= high
             AND least(open, high, low, close) > 0                                          AS valid
    FROM received_bars
) AS bars
GROUP BY GROUPING SETS ((run_id), ());

-- step: metric 3, reconciliation
-- On the vendor's conventions: the verdicts in fact_bar_daily (M1's, loaded in T9; dw.vendor_comparison
-- reaches the same verdict on every day, checked by the pipeline). As delivered: dw.vendor_comparison.
-- Days compared = matched + mismatched; the days missing on either side are reported apart.
INSERT INTO dw.data_quality_metrics (metric, run_id, numerator, denominator, value, population)
SELECT metric, CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       count(*) FILTER (WHERE status = numerator_status),
       count(*) FILTER (WHERE status = ANY (denominator_statuses)),
       (count(*) FILTER (WHERE status = numerator_status))::float8
         / nullif(count(*) FILTER (WHERE status = ANY (denominator_statuses)), 0)::float8,
       population
FROM (
    SELECT d.run_id, m.metric, m.numerator_status, m.denominator_statuses, m.population,
           CASE WHEN m.as_delivered THEN c.status_as_delivered ELSE coalesce(d.vendor_status, c.status) END AS status
    FROM dw.vendor_comparison c
    LEFT JOIN dw.fact_bar_daily d USING (run_id, security_id, trading_date)
    CROSS JOIN (VALUES
        ('reconciliation_rate', false, 'matched', ARRAY['matched', 'mismatched'],
         'matched days / days compared (matched or mismatched), on the vendor''s conventions'),
        ('reconciliation_rate_as_delivered', true, 'matched', ARRAY['matched', 'mismatched'],
         'matched days / days compared, on the raw values'),
        ('reconciliation_missing_at_vendor', false, 'missing_at_vendor',
         ARRAY['matched', 'mismatched', 'missing_at_vendor', 'missing_in_ours'],
         'days only in our daily bars / days on either side'),
        ('reconciliation_missing_in_ours', false, 'missing_in_ours',
         ARRAY['matched', 'mismatched', 'missing_at_vendor', 'missing_in_ours'],
         'days only in the vendor''s file / days on either side')
    ) AS m (metric, as_delivered, numerator_status, denominator_statuses, population)
) AS days
GROUP BY GROUPING SETS ((metric, numerator_status, denominator_statuses, population, run_id),
                        (metric, numerator_status, denominator_statuses, population));

-- step: metric 4, rejected rate
INSERT INTO dw.data_quality_metrics (metric, run_id, numerator, denominator, value, population)
SELECT 'rejected_rate', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       count(*) FILTER (WHERE rejected), count(*),
       (count(*) FILTER (WHERE rejected))::float8 / count(*)::float8,
       'rejected bars / received bars: every row of bars_1m.parquet counted once'
FROM received_bars
GROUP BY GROUPING SETS ((run_id), ());

-- step: metric 4, late rate
INSERT INTO dw.data_quality_metrics (metric, run_id, numerator, denominator, value, population)
SELECT 'late_rate', CASE WHEN grouping(run_id) = 1 THEN 'ALL' ELSE run_id END,
       count(*) FILTER (WHERE lateness_s > 60), count(*),
       (count(*) FILTER (WHERE lateness_s > 60))::float8 / count(*)::float8,
       'accepted bars received more than 60 s after the bar ended / accepted bars of bars_1m.parquet'
FROM dw.fact_bar_1m
WHERE source_file = 'bars_1m.parquet'
GROUP BY GROUPING SETS ((run_id), ());
