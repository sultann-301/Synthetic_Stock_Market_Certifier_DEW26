"""T18: the five DataFrame-API analyses, as PostgreSQL holds them, against independent calculations.

Spark wrote analytics.daily_ohlcv, volatility_by_regime, rolling_correlation, intraday_profile and
volatility_memory (python -m marketsim_m2.spark.run). Each is recomputed here another way, without Spark:
from M1's daily bars and T10's SQL returns in the warehouse (pandas), or straight from the lake (DuckDB).
The tests are skipped, with the reason, until the tables exist. About half a minute.
"""
import itertools
import unittest

import numpy as np
import pandas as pd

from marketsim_m2 import config, storage
from marketsim_m2.spark import analyses_df

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_analyses_df`
    from tests.test_services import needs


@needs("postgres", "psycopg")
class TestAnalysesDF(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import sqlalchemy as sa

        cls.engine = sa.create_engine(config.POSTGRES_URL)
        present = set(cls.sql("SELECT table_name FROM information_schema.tables WHERE table_schema = 'analytics'")["table_name"])
        missing = set(analyses_df.TABLES) - present
        if missing:
            cls.engine.dispose()
            raise unittest.SkipTest(f"run python -m marketsim_m2.spark.run first: {sorted(missing)} missing")

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()

    @classmethod
    def sql(cls, query):
        return pd.read_sql(query, cls.engine)

    def test_every_table_has_its_key_and_grain(self):
        keys = self.sql("""
            SELECT c.relname AS table_name, a.attname AS column_name
            FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace
            JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY (i.indkey)
            WHERE i.indisprimary AND n.nspname = 'analytics'""")
        for name, (code, key, _) in analyses_df.TABLES.items():
            with self.subTest(table=name):
                self.assertEqual(set(keys.loc[keys["table_name"] == name, "column_name"]), set(key))
                comment = self.sql(f"SELECT obj_description('analytics.{name}'::regclass) AS c")["c"].iloc[0]
                self.assertTrue(comment.startswith(f"{code} (T18): Grain: "), comment)

    def test_a1_equals_m1s_daily_bars(self):
        """Every daily bar equals the one M1 derived in pandas (dw.fact_bar_daily), and every return T10's SQL one."""
        compared = self.sql("""
            SELECT count(*) AS rows, count(a.run_id) AS ours, count(d.run_id) AS m1,
                   count(*) FILTER (WHERE a.open <> d.open OR a.high <> d.high OR a.low <> d.low OR a.close <> d.close
                                    OR a.volume <> d.volume OR a.adj_factor <> d.adj_factor OR a.adj_close <> d.adj_close
                                    OR a.bars <> d.bars OR a.ticker_as_traded <> d.ticker_as_traded) AS different
            FROM analytics.daily_ohlcv a FULL JOIN dw.fact_bar_daily d USING (run_id, security_id, trading_date)""").iloc[0]
        self.assertEqual((compared["rows"], compared["ours"], compared["m1"], compared["different"]),
                         (10_926, 10_926, 10_926, 0))
        returns = self.sql("""
            SELECT count(*) FILTER (WHERE (a.log_return IS NULL) <> (s.log_return IS NULL)) AS null_differ,
                   max(abs(a.log_return - s.log_return)) AS largest
            FROM analytics.daily_ohlcv a JOIN dw.symbol_daily_stats s USING (run_id, security_id, trading_date)""").iloc[0]
        self.assertEqual(returns["null_differ"], 0)
        self.assertLess(returns["largest"], 1e-12)

    def test_a2_realised_and_parkinson_volatility(self):
        days = self.sql("""
            SELECT s.run_id, s.security_id, r.regime, s.log_return, s.parkinson_term
            FROM dw.symbol_daily_stats s JOIN dw.regime_ours r USING (run_id, trading_date)
            WHERE s.log_return IS NOT NULL""")
        days = pd.concat([days, days.assign(regime="all")])
        annual = np.sqrt(analyses_df.ANNUAL_DAYS)
        expected = days.groupby(["run_id", "security_id", "regime"]).agg(
            days=("log_return", "size"),
            realised=("log_return", lambda r: r.std(ddof=1) * annual),
            parkinson=("parkinson_term", lambda t: np.sqrt(t.mean() / (4 * np.log(2))) * annual)).reset_index()
        ours = self.sql("SELECT * FROM analytics.volatility_by_regime")
        both = ours.merge(expected, on=["run_id", "security_id", "regime"], how="outer", indicator=True)
        self.assertTrue((both["_merge"] == "both").all())
        self.assertTrue((both["days_x"] == both["days_y"]).all())
        np.testing.assert_allclose(both["realised_vol"], both["realised"], rtol=1e-12, equal_nan=True)
        np.testing.assert_allclose(both["parkinson_vol"], both["parkinson"], rtol=1e-12)
        index = ours[(ours["security_id"] == "INDEX") & (ours["regime"] == "all")]
        self.assertEqual(len(index), 3)  # the index has its own rows, flagged
        self.assertTrue(index["is_index"].all())

    def test_a3_rolling_correlation_against_pandas(self):
        """Every pair and day of one run, against pandas' rolling(20).corr on the trading-day calendar."""
        returns = self.sql("""
            SELECT s.security_id, d.trading_day_number AS t, s.log_return AS r
            FROM dw.symbol_daily_stats s JOIN dw.dim_date d ON d.date = s.trading_date
            JOIN dw.dim_symbol y USING (security_id)
            WHERE s.run_id = 'RUN-2025B' AND NOT y.is_index AND s.log_return IS NOT NULL""")
        wide = returns.pivot(index="t", columns="security_id", values="r")
        wide = wide.reindex(range(wide.index.min(), wide.index.max() + 1))
        parts = []
        for a, b in itertools.combinations(sorted(wide.columns), 2):
            present = wide[[a, b]].notna().all(axis=1)
            rolling = wide[a].rolling(analyses_df.ROLLING_DAYS, min_periods=analyses_df.ROLLING_DAYS).corr(wide[b])
            parts.append(pd.DataFrame({"security_a": a, "security_b": b, "t": wide.index[present],
                                       "expected": rolling[present].to_numpy()}))
        expected = pd.concat(parts)
        ours = self.sql("""SELECT a.security_a, a.security_b, d.trading_day_number AS t, a.correlation
                           FROM analytics.rolling_correlation a JOIN dw.dim_date d ON d.date = a.trading_date
                           WHERE a.run_id = 'RUN-2025B'""")
        both = ours.merge(expected, on=["security_a", "security_b", "t"], how="outer", indicator=True)
        self.assertTrue((both["_merge"] == "both").all())
        self.assertTrue((both["correlation"].isna() == both["expected"].isna()).all())
        np.testing.assert_allclose(both["correlation"], both["expected"], atol=1e-12, equal_nan=True)
        # 30 companies give 435 pairs, each once; YARL (delisted 30 April) and DOVV (listed 12 May) never trade
        # on the same day, so their pair has no day at all.
        self.assertEqual(ours.groupby(["security_a", "security_b"]).ngroups, 434)
        self.assertTrue(ours[ours["security_a"].isin(["SEC025", "SEC030"]) & ours["security_b"].isin(["SEC025", "SEC030"])].empty)

    @unittest.skipUnless(storage.LAKE_BARS.exists(), "run the pipeline first: its parquet stage writes the lake")
    def test_a4_intraday_profile_against_duckdb(self):
        early = [str(d) for d in self.sql("SELECT date FROM dw.dim_date WHERE is_early_close")["date"]]
        con = storage.connect()
        expected = con.execute(f"""
            WITH m AS (
                SELECT run_id, security_id, trading_date, minute_of_session, volume,
                       ln(adj_close) - lag(ln(adj_close)) OVER w AS r,
                       minute_of_session - lag(minute_of_session) OVER w AS gap
                FROM read_parquet('{storage.LAKE_BARS.as_posix()}/*/*.parquet', hive_partitioning = true)
                WHERE run_id = 'RUN-2025A' AND trading_date NOT IN ({", ".join(f"DATE '{d}'" for d in early)})
                WINDOW w AS (PARTITION BY run_id, security_id, trading_date ORDER BY minute_of_session))
            SELECT minute_of_session,
                   avg(abs(r)) FILTER (WHERE gap = 1 AND security_id <> 'INDEX') AS company,
                   avg(abs(r)) FILTER (WHERE gap = 1 AND security_id = 'INDEX') AS idx,
                   avg(volume) FILTER (WHERE security_id <> 'INDEX') AS volume
            FROM m GROUP BY ALL""").df()
        con.close()
        ours = self.sql("SELECT * FROM analytics.intraday_profile WHERE run_id = 'RUN-2025A'")
        both = ours.merge(expected, on="minute_of_session")
        self.assertEqual(len(both), 390)
        np.testing.assert_allclose(both["company_mean_abs_return"], both["company"], rtol=1e-9, equal_nan=True)
        np.testing.assert_allclose(both["index_mean_abs_return"], both["idx"], rtol=1e-9, equal_nan=True)
        np.testing.assert_allclose(both["company_mean_volume"], both["volume"], rtol=1e-12)
        first = both[both["minute_of_session"] == 0].iloc[0]
        self.assertTrue(np.isnan(first["company_mean_abs_return"]))  # no minute before the open: no overnight move

    def test_a5_volatility_memory_against_pandas(self):
        days = self.sql("""SELECT s.run_id, s.security_id, d.trading_day_number AS t, s.abs_log_return AS a
                           FROM dw.symbol_daily_stats s JOIN dw.dim_date d ON d.date = s.trading_date
                           WHERE s.abs_log_return IS NOT NULL""")
        rows = []
        for (run, security), g in days.groupby(["run_id", "security_id"]):
            series = g.set_index("t")["a"]
            for lag in analyses_df.LAGS:
                pairs = pd.concat([series, series.rename(lambda t: t + lag)], axis=1, join="inner")
                rows.append((run, security, lag, len(pairs), pairs.iloc[:, 0].corr(pairs.iloc[:, 1])))
        expected = pd.DataFrame(rows, columns=["run_id", "security_id", "lag", "pairs", "expected"])
        ours = self.sql("SELECT * FROM analytics.volatility_memory").merge(expected, on=["run_id", "security_id", "lag"])
        self.assertEqual(len(ours), 279)  # 31 securities, 3 runs, 3 lags
        self.assertTrue((ours["pairs_x"] == ours["pairs_y"]).all())
        np.testing.assert_allclose(ours["autocorrelation"], ours["expected"], atol=1e-12)


if __name__ == "__main__":
    unittest.main()
