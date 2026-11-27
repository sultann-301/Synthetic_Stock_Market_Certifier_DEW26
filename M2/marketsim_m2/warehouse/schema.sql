-- T7: the MarketSim warehouse, a star schema in PostgreSQL (brief: target data model).
--
-- Schema dw holds the star: the dimensions, the symbol history, the facts, the aggregates and the
-- source-file catalogue. Schema analytics will hold Spark's results (T18 to T22).
-- Keys are the data's own natural keys (decision M2-T7-4). Structure rules live here (primary,
-- foreign and unique keys, NOT NULL, the closed reject-reason enum); value rules (prices above 0,
-- low <= high, ...) live in the Pandera schemas, which T9 runs again on the tables read back.
--
-- Running this file twice changes nothing: every object is created only if it does not exist yet.
-- T8 fills the dimensions, T9 the facts, T10 the aggregates. Grain and keys: docs/data_dictionary.md#warehouse-model.

CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS analytics;

-- The closed list of DD §4, in its priority order. PostgreSQL refuses any other value.
DO $$
BEGIN
    CREATE TYPE dw.reject_reason AS ENUM (
        'DUPLICATE_BAR', 'UNKNOWN_SYMBOL', 'UNKNOWN_RUN', 'MALFORMED_TIMESTAMP', 'OUTSIDE_SESSION', 'INVALID_OHLC',
        'INVALID_NUMERIC_RANGE', 'MISSING_REQUIRED_FIELD', 'LATE_BEYOND_WATERMARK', 'UNPARSEABLE_RECORD',
        'SCHEMA_VIOLATION');
EXCEPTION WHEN duplicate_object THEN NULL;  -- already there: leave it
END $$;


-- === The source-file catalogue (T6) ============================================================

CREATE TABLE IF NOT EXISTS dw.source_file_catalog (
    source_file      text PRIMARY KEY,                -- the name warehouse rows carry in source_file
    path             text NOT NULL,
    format           text NOT NULL CHECK (format IN ('csv', 'json', 'parquet')),
    size_bytes       bigint NOT NULL,
    sha256           char(64) NOT NULL,
    matches_delivery boolean,                         -- empty when the raw folder has no SHA256SUMS
    row_count        bigint NOT NULL,
    row_unit         text NOT NULL,
    details          jsonb NOT NULL,                  -- per-type metadata from the header or footer
    ingested_at_utc  timestamptz NOT NULL             -- when this exact content was first catalogued
);
COMMENT ON TABLE dw.source_file_catalog IS 'Grain: one source file of the pack. Every fact''s source_file points here (T6).';


-- === Dimensions =================================================================================

CREATE TABLE IF NOT EXISTS dw.dim_run (
    run_id                       text PRIMARY KEY,
    config_version               text NOT NULL,
    created_at_utc               timestamptz NOT NULL,  -- when the kept export was written
    seed                         bigint NOT NULL,
    window_start                 date NOT NULL,
    window_end                   date NOT NULL,
    universe_stocks              integer NOT NULL,
    index_ticker                 text NOT NULL,
    index_method                 text NOT NULL,
    index_base_level             double precision NOT NULL,
    sigma_annual_raw             double precision NOT NULL,  -- as delivered (18 for RUN-2025C)
    sigma_annual                 double precision NOT NULL,  -- as a fraction (M1's RUN-2)
    variance_multiplier_calm     double precision NOT NULL,
    variance_multiplier_normal   double precision NOT NULL,
    variance_multiplier_stressed double precision NOT NULL,
    p_calm_to_calm               double precision NOT NULL,
    p_calm_to_normal             double precision NOT NULL,
    p_calm_to_stressed           double precision NOT NULL,
    p_normal_to_calm             double precision NOT NULL,
    p_normal_to_normal           double precision NOT NULL,
    p_normal_to_stressed         double precision NOT NULL,
    p_stressed_to_calm           double precision NOT NULL,
    p_stressed_to_normal         double precision NOT NULL,
    p_stressed_to_stressed       double precision NOT NULL,
    news_memory_alpha            double precision NOT NULL,
    news_memory_beta             double precision NOT NULL,
    news_memory_gamma            double precision NOT NULL,
    intraday_open_boost          double precision NOT NULL,
    intraday_close_boost         double precision NOT NULL,
    shocks_distribution          text NOT NULL,
    shocks_df                    integer NOT NULL,
    jumps_rate_per_day           double precision NOT NULL,
    market_weight_calm           double precision NOT NULL,
    market_weight_normal         double precision NOT NULL,
    market_weight_stressed       double precision NOT NULL,
    sector_share                 double precision NOT NULL,
    quality_flags                text NOT NULL DEFAULT '',
    source_file                  text NOT NULL REFERENCES dw.source_file_catalog (source_file),
    source_row                   bigint NOT NULL,         -- the kept export's position in sim_runs.json
    UNIQUE (run_id, config_version),                      -- DD §3.4's natural key, one version per run here
    CHECK (window_start <= window_end)
);
COMMENT ON TABLE dw.dim_run IS 'Grain: one simulation run, with every setting of its configuration (T5''s flattened runs).';

CREATE TABLE IF NOT EXISTS dw.dim_symbol (
    security_id        text PRIMARY KEY,     -- never changes (DD §3.1)
    ticker             text NOT NULL UNIQUE, -- the ticker in use at the end of the window
    company_name       text NOT NULL,
    sector             text,                 -- empty for the index
    listing_date       date,                 -- empty for the index
    delisting_date     date,                 -- empty while listed
    shares_outstanding bigint,               -- at the end of the window; empty for the index
    is_index           boolean NOT NULL,
    source_file        text NOT NULL REFERENCES dw.source_file_catalog (source_file),
    source_row         bigint                -- the row in symbols.csv; empty for the index
);
COMMENT ON TABLE dw.dim_symbol IS 'Grain: one security (30 companies and the index), keyed on security_id, with its current attributes.';

CREATE TABLE IF NOT EXISTS dw.symbol_history (
    security_id    text NOT NULL REFERENCES dw.dim_symbol (security_id),
    change_type    text NOT NULL CHECK (change_type IN ('ticker', 'sector', 'shares_outstanding')),
    old_value      text NOT NULL,
    new_value      text NOT NULL,
    effective_date date NOT NULL,           -- the first trading day the new value applies
    source_file    text NOT NULL REFERENCES dw.source_file_catalog (source_file),
    PRIMARY KEY (security_id, change_type, effective_date)
);
COMMENT ON TABLE dw.symbol_history IS 'Grain: one change to a company''s record, loaded as it is from symbol_history.csv.';

CREATE TABLE IF NOT EXISTS dw.symbol_version (
    security_id        text NOT NULL REFERENCES dw.dim_symbol (security_id),
    valid_from         date NOT NULL,
    valid_to           date,                -- inclusive; empty while still valid
    ticker             text NOT NULL,
    company_name       text NOT NULL,
    sector             text,
    shares_outstanding bigint,
    is_index           boolean NOT NULL,
    PRIMARY KEY (security_id, valid_from),
    CHECK (valid_to IS NULL OR valid_to >= valid_from)
);
COMMENT ON TABLE dw.symbol_version IS 'Grain: one dated version of a security''s record (M1''s symbol versions): the ticker, sector and shares valid from valid_from to valid_to.';

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date                date PRIMARY KEY,
    is_trading_day      boolean NOT NULL,
    session_open_local  time,                -- New York wall-clock time; empty on a closed day
    session_close_local time,
    session_minutes     integer NOT NULL CHECK (session_minutes BETWEEN 0 AND 390),
    is_early_close      boolean NOT NULL,
    note                text,                -- holiday name or session note
    in_batch_window     boolean NOT NULL,    -- 2 January to 30 June 2025; 1 July is the stream's day
    trading_day_number  integer,             -- 1, 2, 3, ... over the trading days; empty when closed
    year                integer NOT NULL,
    quarter             integer NOT NULL,
    month               integer NOT NULL,
    month_name          text NOT NULL,
    iso_week            integer NOT NULL,
    iso_weekday         integer NOT NULL,    -- 1 Monday ... 5 Friday
    day_name            text NOT NULL
);
COMMENT ON TABLE dw.dim_date IS 'Grain: one weekday of the exchange calendar, trading or not (built from the calendar, DD §1).';

CREATE TABLE IF NOT EXISTS dw.dim_time (
    minute_of_session        integer PRIMARY KEY CHECK (minute_of_session BETWEEN 0 AND 389),
    clock_time_local         time NOT NULL,     -- 09:30 for minute 0, 15:59 for minute 389
    hour                     integer NOT NULL,
    minute                   integer NOT NULL,
    minutes_to_normal_close  integer NOT NULL,  -- 390 - minute_of_session
    band_normal_day          text NOT NULL CHECK (band_normal_day IN ('open', 'midday', 'close', 'other'))
);
COMMENT ON TABLE dw.dim_time IS 'Grain: one minute of the trading session (built from the session, DD §1). On the early close, the close band comes from dim_date.session_minutes.';


-- === Facts ======================================================================================

CREATE TABLE IF NOT EXISTS dw.fact_bar_1m (
    bar_id            text PRIMARY KEY,         -- run_id|security_id|bar start in UTC (DD §5)
    source_file       text NOT NULL REFERENCES dw.source_file_catalog (source_file),
    source_row        bigint NOT NULL,
    run_id            text NOT NULL REFERENCES dw.dim_run (run_id),
    security_id       text NOT NULL REFERENCES dw.dim_symbol (security_id),
    ticker_as_traded  text NOT NULL,            -- the ticker the bar was traded under (denormalised)
    bar_start_local   timestamp NOT NULL,       -- New York wall-clock time, no zone
    bar_start_utc     timestamptz NOT NULL,
    trading_date      date NOT NULL REFERENCES dw.dim_date (date),
    minute_of_session integer NOT NULL REFERENCES dw.dim_time (minute_of_session),
    open              double precision NOT NULL,
    high              double precision NOT NULL,
    low               double precision NOT NULL,
    close             double precision NOT NULL,
    volume            bigint NOT NULL,
    adj_factor        double precision NOT NULL,
    adj_close         double precision NOT NULL,
    received_at_utc   timestamptz NOT NULL,
    lateness_s        double precision NOT NULL,
    quality_flags     text NOT NULL DEFAULT '',
    UNIQUE (run_id, security_id, bar_start_utc),  -- one bar per run, security and minute
    UNIQUE (source_file, source_row)              -- a received record is accepted at most once
);
COMMENT ON TABLE dw.fact_bar_1m IS 'Grain: one accepted one-minute bar of one security in one run (the canonical bar model, DD §5).';

CREATE TABLE IF NOT EXISTS dw.fact_bar_daily (
    run_id                  text NOT NULL REFERENCES dw.dim_run (run_id),
    security_id             text NOT NULL REFERENCES dw.dim_symbol (security_id),
    ticker_as_traded        text NOT NULL,
    trading_date            date NOT NULL REFERENCES dw.dim_date (date),
    open                    double precision NOT NULL,
    high                    double precision NOT NULL,
    low                     double precision NOT NULL,
    close                   double precision NOT NULL,
    volume                  bigint NOT NULL,
    adj_factor              double precision NOT NULL,
    adj_close               double precision NOT NULL,
    bars                    integer NOT NULL,    -- the accepted minute bars it is derived from
    vendor_status           text NOT NULL CHECK (vendor_status IN ('matched', 'mismatched', 'missing_at_vendor')),
    vendor_mismatched_fields text NOT NULL DEFAULT '',
    PRIMARY KEY (run_id, security_id, trading_date)
);
COMMENT ON TABLE dw.fact_bar_daily IS 'Grain: one trading day of one security in one run, derived from its accepted minute bars, with the vendor comparison of that day.';

CREATE TABLE IF NOT EXISTS dw.fact_vendor_daily (
    run_id           text NOT NULL REFERENCES dw.dim_run (run_id),
    security_id      text NOT NULL REFERENCES dw.dim_symbol (security_id),
    ticker_as_traded text NOT NULL,              -- as the vendor knew it on that date
    trading_date     date NOT NULL REFERENCES dw.dim_date (date),
    open             double precision NOT NULL,
    high             double precision NOT NULL,
    low              double precision NOT NULL,
    close            double precision NOT NULL,
    volume           bigint NOT NULL,            -- in the vendor's own unit (M1's REC-5)
    source_file      text NOT NULL REFERENCES dw.source_file_catalog (source_file),
    source_row       bigint NOT NULL,
    PRIMARY KEY (run_id, security_id, trading_date),
    UNIQUE (source_file, source_row)
);
COMMENT ON TABLE dw.fact_vendor_daily IS 'Grain: one row of the vendor''s daily file, resolved to its security.';

CREATE TABLE IF NOT EXISTS dw.fact_event (
    event_id         text PRIMARY KEY,
    type             text NOT NULL CHECK (type IN ('earnings', 'split', 'halt')),
    security_id      text NOT NULL REFERENCES dw.dim_symbol (security_id),
    ticker_as_traded text NOT NULL,
    time_raw         text NOT NULL,              -- as written, with its offset
    event_time_utc   timestamptz NOT NULL,
    event_date       date NOT NULL REFERENCES dw.dim_date (date),  -- the local date written in it
    earnings_session text,
    split_ratio      double precision,
    halt_minutes     integer,
    source_file      text NOT NULL REFERENCES dw.source_file_catalog (source_file),
    source_row       bigint NOT NULL,
    UNIQUE (source_file, source_row),
    CHECK ((type = 'earnings') = (earnings_session IS NOT NULL)
       AND (type = 'split') = (split_ratio IS NOT NULL)
       AND (type = 'halt') = (halt_minutes IS NOT NULL))
);
COMMENT ON TABLE dw.fact_event IS 'Grain: one accepted corporate event; events apply to every run (DD §3.7).';

CREATE TABLE IF NOT EXISTS dw.fact_rejected_record (
    source_file   text NOT NULL REFERENCES dw.source_file_catalog (source_file),
    source_row    bigint NOT NULL,
    reject_reason dw.reject_reason NOT NULL,
    reject_detail text NOT NULL,
    run_id        text,                         -- no foreign key: an unknown run (RUN-TEST) must be storable
    ticker        text,
    raw_payload   text NOT NULL,                -- as delivered; not always valid JSON (UNPARSEABLE_RECORD)
    PRIMARY KEY (source_file, source_row)
);
COMMENT ON TABLE dw.fact_rejected_record IS 'Grain: one rejected record of any source file, with exactly one closed-enum reason.';


-- === Aggregates (rebuilt from the facts in T10; T17 and T19 add to them) ========================

CREATE TABLE IF NOT EXISTS dw.symbol_daily_stats (
    run_id           text NOT NULL REFERENCES dw.dim_run (run_id),
    security_id      text NOT NULL REFERENCES dw.dim_symbol (security_id),
    trading_date     date NOT NULL REFERENCES dw.dim_date (date),
    adj_close        double precision NOT NULL,
    log_return       double precision,          -- close to close on adj_close; empty on a run's first day
    abs_log_return   double precision,
    overnight_return double precision,          -- previous close to this open, kept apart
    intraday_return  double precision,          -- this open to this close
    parkinson_term   double precision NOT NULL, -- ln(high / low) squared
    volume           bigint NOT NULL,
    bars             integer NOT NULL,
    PRIMARY KEY (run_id, security_id, trading_date)
);
COMMENT ON TABLE dw.symbol_daily_stats IS 'Grain: one run, security and trading day: the daily returns and range terms the metrics use.';

CREATE TABLE IF NOT EXISTS dw.run_daily_market (
    run_id             text NOT NULL REFERENCES dw.dim_run (run_id),
    trading_date       date NOT NULL REFERENCES dw.dim_date (date),
    index_log_return   double precision,        -- empty on a run's first day
    index_intraday_vol double precision,        -- from the index's minute returns that day
    stocks_up          integer NOT NULL,
    stocks_down        integer NOT NULL,
    mean_stock_return  double precision,        -- the index left out (cross-stock average)
    regime_ours        text CHECK (regime_ours IN ('calm', 'normal', 'stressed')),  -- filled in T17
    PRIMARY KEY (run_id, trading_date)
);
COMMENT ON TABLE dw.run_daily_market IS 'Grain: one run and trading day: the market as a whole.';

-- T17: our own regime classification, with the evidence for each label. The label is also written into
-- run_daily_market.regime_ours, which a rebuild of the aggregates keeps (T10). No link to run_daily_market:
-- its rows are replaced on every rebuild.
CREATE TABLE IF NOT EXISTS dw.regime_ours (
    run_id        text NOT NULL REFERENCES dw.dim_run (run_id),
    trading_date  date NOT NULL REFERENCES dw.dim_date (date),
    index_log_vol double precision NOT NULL,  -- ln of the index's volatility per minute that day
    stock_log_vol double precision NOT NULL,  -- the same, averaged over the companies trading that day
    spread        double precision NOT NULL,  -- index_log_vol - stock_log_vol: the rule's evidence
    companies     integer NOT NULL,
    herfindahl    double precision NOT NULL,  -- concentration of the companies' cap weights at that day's close
    p_calm        double precision NOT NULL,  -- probability of each climate given the whole run (forward-backward)
    p_normal      double precision NOT NULL,
    p_stressed    double precision NOT NULL,
    regime        text NOT NULL CHECK (regime IN ('calm', 'normal', 'stressed')),  -- the most likely sequence (Viterbi)
    PRIMARY KEY (run_id, trading_date)
);
COMMENT ON TABLE dw.regime_ours IS 'Grain: one run and trading day: our climate label (T17), its evidence and its probabilities. Built without the held-out labels.';

CREATE TABLE IF NOT EXISTS dw.run_certification (
    run_id         text NOT NULL REFERENCES dw.dim_run (run_id),
    stylized_fact  text NOT NULL,
    measure        text NOT NULL,
    value          double precision,
    threshold      double precision,
    passed         boolean,
    note           text,
    PRIMARY KEY (run_id, stylized_fact)
);
COMMENT ON TABLE dw.run_certification IS 'Grain: one run and stylized fact: the measured value, its threshold and the verdict (filled by Spark in T19).';

CREATE TABLE IF NOT EXISTS dw.data_quality_metrics (
    metric      text NOT NULL,
    run_id      text NOT NULL,                  -- a run, or ALL; no foreign key because of ALL
    numerator   double precision,
    denominator double precision,
    value       double precision,
    population  text,
    PRIMARY KEY (metric, run_id)
);
COMMENT ON TABLE dw.data_quality_metrics IS 'Grain: one metric (1 to 4 of the overview) for one run or for all runs.';


-- === Views ======================================================================================

-- T8: every minute of every trading day's own session, with that day's band (decision M2-T8-5).
-- Close is the day's last 30 minutes and wins over the other bands, so on the 17 April early close
-- (210 minutes) the close band is 12:30-12:59 and midday shrinks to 12:00-12:29.
CREATE OR REPLACE VIEW dw.trading_minute AS
SELECT d.date                                   AS trading_date,
       t.minute_of_session,
       t.clock_time_local,
       d.session_minutes - t.minute_of_session  AS minutes_to_close,
       CASE WHEN d.session_minutes - t.minute_of_session <= 30 THEN 'close'
            WHEN t.minute_of_session < 30 THEN 'open'
            WHEN t.clock_time_local >= TIME '12:00' AND t.clock_time_local < TIME '13:30' THEN 'midday'
            ELSE 'other' END                    AS band
FROM dw.dim_date d
JOIN dw.dim_time t ON t.minute_of_session < d.session_minutes
WHERE d.is_trading_day;
COMMENT ON VIEW dw.trading_minute IS 'Grain: one minute of one trading day''s own session, with that day''s band (open, midday, close, other).';

-- T10: the bars each run, security and trading day should have (Appendix A, metric 1; decision M2-T10-4):
-- every trading day of the run's window, every company listed that day (from its listing date, until the
-- day before its delisting date) and the index; that day's session minutes, less any announced halt.
CREATE OR REPLACE VIEW dw.expected_bars AS
WITH run_days AS (
    SELECT r.run_id, d.date AS trading_date, d.session_minutes
    FROM dw.dim_run r
    JOIN dw.dim_date d ON d.is_trading_day AND d.date BETWEEN r.window_start AND r.window_end),
halts AS (
    SELECT security_id, event_date AS trading_date, sum(halt_minutes) AS halt_minutes
    FROM dw.fact_event
    WHERE type = 'halt'
    GROUP BY security_id, event_date)
SELECT rd.run_id, s.security_id, rd.trading_date,
       rd.session_minutes - coalesce(h.halt_minutes, 0) AS expected_bars
FROM run_days rd
JOIN dw.dim_symbol s
  ON s.is_index OR (s.listing_date <= rd.trading_date
                    AND (s.delisting_date IS NULL OR rd.trading_date < s.delisting_date))
LEFT JOIN halts h ON h.security_id = s.security_id AND h.trading_date = rd.trading_date;
COMMENT ON VIEW dw.expected_bars IS 'Grain: one run, security and trading day that should trade, with the bars it should have.';

-- T10: M1's vendor comparison, done again in SQL from the two facts (decision M2-T10-5). On the vendor's
-- conventions: our prices x adj_factor, our volume / adj_factor / the vendor's unit for the company,
-- rounded half to even (round() on double precision does, as numpy does); the unit is the power of ten, at
-- least 1, nearest the median ratio of our volume to the vendor's, when within one per cent of it (FENM: 100). As
-- delivered: the raw values. Prices match within half a cent, volume exactly. The tolerance is computed in
-- double precision, as in M1, so a difference of exactly half a cent is judged the same way.
CREATE OR REPLACE VIEW dw.vendor_comparison AS
WITH both_sides AS (
    SELECT d.run_id, d.security_id, d.trading_date, d.adj_factor,
           d.open, d.high, d.low, d.close, d.volume,
           v.open AS vendor_open, v.high AS vendor_high, v.low AS vendor_low, v.close AS vendor_close,
           v.volume AS vendor_volume
    FROM dw.fact_bar_daily d
    JOIN dw.fact_vendor_daily v USING (run_id, security_id, trading_date)),
ratios AS (
    SELECT security_id,
           percentile_cont(0.5) WITHIN GROUP (ORDER BY volume / adj_factor / vendor_volume) AS ratio
    FROM both_sides
    GROUP BY security_id),
units AS (
    SELECT security_id,
           CASE WHEN power(10.0::float8, round(log(ratio))) >= 1
                 AND abs(ratio / power(10.0::float8, round(log(ratio))) - 1) < 0.01
                THEN power(10.0::float8, round(log(ratio))) ELSE 1 END AS volume_unit
    FROM ratios),
compared AS (
    SELECT b.run_id, b.security_id, b.trading_date, u.volume_unit,
           abs(b.open * b.adj_factor - b.vendor_open) > 0.005::float8 + 1e-9::float8 AS open_off,
           abs(b.high * b.adj_factor - b.vendor_high) > 0.005::float8 + 1e-9::float8 AS high_off,
           abs(b.low * b.adj_factor - b.vendor_low) > 0.005::float8 + 1e-9::float8 AS low_off,
           abs(b.close * b.adj_factor - b.vendor_close) > 0.005::float8 + 1e-9::float8 AS close_off,
           round(b.volume / b.adj_factor / u.volume_unit) <> b.vendor_volume AS volume_off,
           abs(b.open - b.vendor_open) > 0.005::float8 + 1e-9::float8 AS open_off_raw,
           abs(b.high - b.vendor_high) > 0.005::float8 + 1e-9::float8 AS high_off_raw,
           abs(b.low - b.vendor_low) > 0.005::float8 + 1e-9::float8 AS low_off_raw,
           abs(b.close - b.vendor_close) > 0.005::float8 + 1e-9::float8 AS close_off_raw,
           b.volume <> b.vendor_volume AS volume_off_raw
    FROM both_sides b
    JOIN units u USING (security_id))
SELECT run_id, security_id, trading_date, volume_unit,
       CASE WHEN open_off OR high_off OR low_off OR close_off OR volume_off
            THEN 'mismatched' ELSE 'matched' END AS status,
       concat_ws('|', CASE WHEN open_off THEN 'open' END, CASE WHEN high_off THEN 'high' END,
                 CASE WHEN low_off THEN 'low' END, CASE WHEN close_off THEN 'close' END,
                 CASE WHEN volume_off THEN 'volume' END) AS mismatched_fields,
       CASE WHEN open_off_raw OR high_off_raw OR low_off_raw OR close_off_raw OR volume_off_raw
            THEN 'mismatched' ELSE 'matched' END AS status_as_delivered,
       concat_ws('|', CASE WHEN open_off_raw THEN 'open' END, CASE WHEN high_off_raw THEN 'high' END,
                 CASE WHEN low_off_raw THEN 'low' END, CASE WHEN close_off_raw THEN 'close' END,
                 CASE WHEN volume_off_raw THEN 'volume' END) AS mismatched_fields_as_delivered
FROM compared
UNION ALL
SELECT d.run_id, d.security_id, d.trading_date, NULL, 'missing_at_vendor', '', 'missing_at_vendor', ''
FROM dw.fact_bar_daily d
WHERE NOT EXISTS (SELECT 1 FROM dw.fact_vendor_daily v
                  WHERE v.run_id = d.run_id AND v.security_id = d.security_id AND v.trading_date = d.trading_date)
UNION ALL
SELECT v.run_id, v.security_id, v.trading_date, NULL, 'missing_in_ours', '', 'missing_in_ours', ''
FROM dw.fact_vendor_daily v
WHERE NOT EXISTS (SELECT 1 FROM dw.fact_bar_daily d
                  WHERE d.run_id = v.run_id AND d.security_id = v.security_id AND d.trading_date = v.trading_date);
COMMENT ON VIEW dw.vendor_comparison IS 'Grain: one run, security and trading day found on either side: the vendor comparison, on the vendor''s conventions and as delivered.';
