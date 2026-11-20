-- T5: sim_runs.json, flattened in DuckDB. One row per (run_id, config_version), every setting in its
-- own column (Dataset Description §3.4). M1's rules (M1 T5), now in SQL; marketsim_m2/flatten runs it.
--
-- Types are stated, never guessed (decision M2-T5-3): the file is read as text and turned into a list
-- of runs with the shape below. created_at stays text here and is converted with its own offset later,
-- because DuckDB's automatic detection would turn "08:00:00+02:00" into a plain 06:00 and drop the offset.

WITH file AS (
    SELECT CAST(content AS JSON) AS doc FROM read_text('{raw_dir}/sim_runs.json')
),

-- Objects become columns; the array of runs becomes rows. source_index is each run's 0-based
-- position in the file, so a run can always be traced back to its object.
runs_all AS (
    SELECT generate_subscripts(runs, 1) - 1 AS source_index, unnest(runs) AS run
    FROM (SELECT from_json(doc, '[{
        "run_id": "VARCHAR", "config_version": "VARCHAR", "created_at": "VARCHAR", "seed": "BIGINT",
        "window": {"start": "DATE", "end": "DATE"},
        "universe": {"stocks": "BIGINT", "index": {"ticker": "VARCHAR", "method": "VARCHAR", "base_level": "DOUBLE"}},
        "parameters": {
            "volatility": {"sigma_annual": "DOUBLE"},
            "climate": {"states": ["VARCHAR"], "variance_multiplier": ["DOUBLE"], "transition_matrix": [["DOUBLE"]]},
            "news_memory": {"alpha": "DOUBLE", "beta": "DOUBLE", "gamma": "DOUBLE"},
            "intraday": {"open_boost": "DOUBLE", "close_boost": "DOUBLE"},
            "shocks": {"distribution": "VARCHAR", "df": "BIGINT"},
            "jumps": {"rate_per_day": "DOUBLE"},
            "factors": {"market_weight": ["DOUBLE"], "sector_share": "DOUBLE"}
        }
    }]') AS runs FROM file)
),

-- M1's rules that stop the flattening when broken:
--   two copies of a key may differ only in created_at (then they are one run exported twice);
--   the climate states are calm, normal, stressed, in that order (the columns below rely on it).
conflicts AS (
    SELECT string_agg(DISTINCT run.run_id, ', ') AS runs
    FROM runs_all
    GROUP BY run.run_id, run.config_version
    HAVING count(DISTINCT to_json(struct_pack(s := run.seed, w := run."window", u := run.universe,
                                              p := run.parameters))) > 1
),
guarded AS (
    SELECT *
    FROM runs_all
    WHERE CASE
        WHEN EXISTS (SELECT 1 FROM conflicts)
            THEN error('copies of a run differ in more than created_at: ' || (SELECT string_agg(runs, ', ') FROM conflicts))
        WHEN run.parameters.climate.states IS DISTINCT FROM ['calm', 'normal', 'stressed']
            THEN error('unexpected climate states in run ' || run.run_id || ': ' || CAST(run.parameters.climate.states AS VARCHAR))
        ELSE true
    END
),

-- One run exported twice: keep the latest export (M1's RUN-1).
latest AS (
    SELECT *, run.created_at::TIMESTAMPTZ AS created_at_utc
    FROM guarded
    QUALIFY row_number() OVER (PARTITION BY run.run_id, run.config_version
                               ORDER BY run.created_at::TIMESTAMPTZ DESC) = 1
)

SELECT
    run.run_id,
    run.config_version,
    created_at_utc,
    source_index,
    run.seed,
    run."window"."start"                            AS window_start,   -- "window" and "end" are SQL words: quoted
    run."window"."end"                              AS window_end,
    run.universe.stocks                             AS universe_stocks,
    run.universe."index".ticker                     AS index_ticker,
    run.universe."index"."method"                   AS index_method,
    run.universe."index".base_level                 AS index_base_level,
    -- M1's RUN-2: a yearly volatility above 1 is read as a percent; the delivered value is kept.
    run.parameters.volatility.sigma_annual          AS sigma_annual_raw,
    CASE WHEN run.parameters.volatility.sigma_annual > 1
         THEN run.parameters.volatility.sigma_annual / 100
         ELSE run.parameters.volatility.sigma_annual END AS sigma_annual,
    -- Lists with a fixed meaning become columns. DuckDB counts list positions from 1.
    run.parameters.climate.variance_multiplier[1]   AS variance_multiplier_calm,
    run.parameters.climate.variance_multiplier[2]   AS variance_multiplier_normal,
    run.parameters.climate.variance_multiplier[3]   AS variance_multiplier_stressed,
    run.parameters.climate.transition_matrix[1][1]  AS p_calm_to_calm,
    run.parameters.climate.transition_matrix[1][2]  AS p_calm_to_normal,
    run.parameters.climate.transition_matrix[1][3]  AS p_calm_to_stressed,
    run.parameters.climate.transition_matrix[2][1]  AS p_normal_to_calm,
    run.parameters.climate.transition_matrix[2][2]  AS p_normal_to_normal,
    run.parameters.climate.transition_matrix[2][3]  AS p_normal_to_stressed,
    run.parameters.climate.transition_matrix[3][1]  AS p_stressed_to_calm,
    run.parameters.climate.transition_matrix[3][2]  AS p_stressed_to_normal,
    run.parameters.climate.transition_matrix[3][3]  AS p_stressed_to_stressed,
    run.parameters.news_memory.alpha                AS news_memory_alpha,
    run.parameters.news_memory.beta                 AS news_memory_beta,
    run.parameters.news_memory.gamma                AS news_memory_gamma,
    run.parameters.intraday.open_boost              AS intraday_open_boost,
    run.parameters.intraday.close_boost             AS intraday_close_boost,
    run.parameters.shocks.distribution              AS shocks_distribution,
    run.parameters.shocks.df                        AS shocks_df,
    run.parameters.jumps.rate_per_day               AS jumps_rate_per_day,
    run.parameters.factors.market_weight[1]         AS market_weight_calm,
    run.parameters.factors.market_weight[2]         AS market_weight_normal,
    run.parameters.factors.market_weight[3]         AS market_weight_stressed,
    run.parameters.factors.sector_share             AS sector_share,
    CASE WHEN run.parameters.volatility.sigma_annual > 1 THEN 'SIGMA_PERCENT_UNITS' ELSE '' END AS quality_flags
FROM latest
ORDER BY run.run_id
