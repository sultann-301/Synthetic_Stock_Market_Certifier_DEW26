"""T19: the five Spark SQL analyses and the certification scorecard, against independent calculations.

Spark wrote analytics.most_volatile_stocks, index_drops, sector_correlation, completeness_and_rejects and
certification_scorecard, and copied the scorecard into dw.run_certification (python -m marketsim_m2.spark.run).
Each is recomputed here without Spark: pandas on the warehouse (M1's daily bars, T10's returns, the regimes,
the rejects) and DuckDB on the lake. Skipped, with the reason, until the tables exist.
"""
import itertools
import unittest

import numpy as np
import pandas as pd

from marketsim_m2 import config, storage
from marketsim_m2.spark import analyses_sql

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_analyses_sql`
    from tests.test_services import needs

Z = analyses_sql.Z


@needs("postgres", "psycopg")
class TestAnalysesSQL(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import sqlalchemy as sa

        cls.engine = sa.create_engine(config.POSTGRES_URL)
        present = set(cls.sql("SELECT table_name FROM information_schema.tables WHERE table_schema = 'analytics'")["table_name"])
        missing = set(analyses_sql.TABLES) - present
        if missing:
            cls.engine.dispose()
            raise unittest.SkipTest(f"run python -m marketsim_m2.spark.run first: {sorted(missing)} missing")
        # Daily returns from T10's SQL (dw.symbol_daily_stats), not from Spark's A1.
        cls.daily = cls.sql("""
            SELECT s.run_id, s.security_id, y.is_index, s.trading_date, d.trading_day_number AS t, s.log_return,
                   s.abs_log_return, s.parkinson_term, r.regime
            FROM dw.symbol_daily_stats s JOIN dw.dim_symbol y USING (security_id)
            JOIN dw.dim_date d ON d.date = s.trading_date
            JOIN dw.regime_ours r USING (run_id, trading_date)""")

    @classmethod
    def tearDownClass(cls):
        cls.engine.dispose()

    @classmethod
    def sql(cls, query):
        return pd.read_sql(query, cls.engine)

    def test_every_table_has_its_key_and_grain(self):
        for name, (code, key, _) in analyses_sql.TABLES.items():
            with self.subTest(table=name):
                comment = self.sql(f"SELECT obj_description('analytics.{name}'::regclass) AS c")["c"].iloc[0]
                self.assertTrue(comment.startswith(f"{code} (T19): Grain: "), comment)
                columns = self.sql(f"""SELECT a.attname FROM pg_index i JOIN pg_attribute a
                                       ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey)
                                       WHERE i.indisprimary AND i.indrelid = 'analytics.{name}'::regclass""")
                self.assertEqual(set(columns["attname"]), set(key))

    def test_s1_most_volatile_companies(self):
        returns = self.daily[~self.daily["is_index"] & self.daily["log_return"].notna()]
        vol = returns.groupby(["run_id", "security_id"])["log_return"].agg(["size", "std"]).reset_index()
        vol["realised"] = vol["std"] * np.sqrt(252)
        ranked = vol[vol["size"] >= analyses_sql.MIN_DAYS_S1].sort_values(["run_id", "realised"], ascending=[True, False])
        expected = ranked.groupby("run_id").head(analyses_sql.TOP)
        ours = self.sql("SELECT * FROM analytics.most_volatile_stocks ORDER BY run_id, volatility_rank")
        self.assertEqual(list(ours["security_id"]), list(expected["security_id"]))
        np.testing.assert_allclose(ours["realised_vol"], expected["realised"], rtol=1e-12)
        self.assertTrue((ours["companies_too_short"] == 1).all())  # DOVV, listed 12 May
        self.assertNotIn("SEC030", set(ours["security_id"]))

    def test_s2_largest_index_drops(self):
        index = self.daily[self.daily["is_index"]].sort_values(["run_id", "t"])
        ours = self.sql("SELECT * FROM analytics.index_drops ORDER BY run_id, drop_rank")
        for run, g in index.groupby("run_id"):
            with self.subTest(run=run):
                g = g.assign(next_abs=g["abs_log_return"].shift(-1), next_date=g["trading_date"].shift(-1))
                drops = g[g["log_return"].notna() & g["next_abs"].notna()].nsmallest(analyses_sql.TOP, "log_return")
                mine = ours[ours["run_id"] == run]
                self.assertEqual(list(pd.to_datetime(mine["trading_date"])), list(pd.to_datetime(drops["trading_date"])))
                np.testing.assert_allclose(mine["index_return"], drops["log_return"], rtol=1e-12)
                np.testing.assert_allclose(mine["next_abs_return"], drops["next_abs"], rtol=1e-12)
                middle = np.sort(g["abs_log_return"].dropna().to_numpy())[[60, 61]]  # 122 returns: the two middle ones
                self.assertTrue(middle[0] <= mine["median_abs_return"].iloc[0] <= middle[1])  # percentile_approx's pick
                self.assertEqual(list(mine["regime"]), list(drops["regime"]))

    def pair_correlations(self):
        """Per run, regime and pair: the correlation over the regime's common days (the 'all' relation)."""
        returns = self.daily[~self.daily["is_index"] & self.daily["log_return"].notna()]
        rows = []
        for (run, regime), g in returns.groupby(["run_id", "regime"]):
            wide = g.pivot(index="trading_date", columns="security_id", values="log_return")
            for a, b in itertools.combinations(sorted(wide.columns), 2):
                both = wide[[a, b]].dropna()
                if len(both) >= analyses_sql.MIN_PAIR_DAYS:
                    rows.append((run, regime, a, b, both[a].corr(both[b])))
        return pd.DataFrame(rows, columns=["run_id", "regime", "security_a", "security_b", "correlation"])

    def test_s3_correlation_by_regime(self):
        pairs = self.pair_correlations()
        expected = pairs.groupby(["run_id", "regime"])["correlation"].agg(["size", "mean"]).reset_index()
        ours = self.sql("SELECT * FROM analytics.sector_correlation WHERE relation = 'all'")
        both = ours.merge(expected, on=["run_id", "regime"])
        self.assertEqual(len(both), 9)
        self.assertTrue((both["pairs"] == both["size"]).all())
        np.testing.assert_allclose(both["mean_correlation"], both["mean"], rtol=1e-10)
        within = self.sql("SELECT * FROM analytics.sector_correlation WHERE relation = 'within'").set_index(["run_id", "regime"]).sort_index()
        across = self.sql("SELECT * FROM analytics.sector_correlation WHERE relation = 'across'").set_index(["run_id", "regime"]).sort_index()
        self.assertTrue((within["mean_correlation"] > across["mean_correlation"]).all())  # sectors move together

        # 'within' exactly: the sector each company had on each day (VALX: Energy, then Technology from 1 May).
        sectors = self.sql("SELECT security_id, valid_from, valid_to, sector FROM dw.symbol_version WHERE NOT is_index")
        returns = self.daily[~self.daily["is_index"] & self.daily["log_return"].notna()].merge(sectors, on="security_id")
        day = pd.to_datetime(returns["trading_date"])
        returns = returns[(day >= pd.to_datetime(returns["valid_from"]))
                          & (returns["valid_to"].isna() | (day <= pd.to_datetime(returns["valid_to"])))]
        means = []
        for (run, regime), g in returns.groupby(["run_id", "regime"]):
            r = g.pivot(index="trading_date", columns="security_id", values="log_return")
            sec = g.pivot(index="trading_date", columns="security_id", values="sector")
            values = []
            for a, b in itertools.combinations(sorted(r.columns), 2):
                same = (sec[a] == sec[b]) & r[a].notna() & r[b].notna()
                if same.sum() >= analyses_sql.MIN_PAIR_DAYS:
                    values.append(r.loc[same, a].corr(r.loc[same, b]))
            means.append((run, regime, len(values), np.mean(values)))
        expected_within = pd.DataFrame(means, columns=["run_id", "regime", "pairs", "mean"]).set_index(["run_id", "regime"]).sort_index()
        self.assertTrue((within["pairs"] == expected_within["pairs"]).all())
        np.testing.assert_allclose(within["mean_correlation"], expected_within["mean"], rtol=1e-10)

    def test_s4_completeness_and_rejects(self):
        ours = self.sql("SELECT * FROM analytics.completeness_and_rejects")
        expected = self.sql("SELECT run_id, security_id, sum(expected_bars) AS e FROM dw.expected_bars GROUP BY 1, 2")
        accepted = self.sql("""SELECT run_id, security_id, count(*) AS a FROM dw.fact_bar_1m
                               WHERE source_file = 'bars_1m.parquet' GROUP BY 1, 2""")
        known = expected.merge(accepted, on=["run_id", "security_id"], how="outer")
        both = ours.merge(known, on=["run_id", "security_id"], how="inner")
        self.assertEqual(len(both), len(known))
        self.assertTrue((both["expected_bars"] == both["e"]).all() and (both["accepted_bars"] == both["a"]).all())
        self.assertAlmostEqual(ours["accepted_bars"].sum() / ours["expected_bars"].sum(), 0.998975, places=6)  # M1's metric 1
        rejects = self.sql("""SELECT r.run_id, v.security_id, r.reject_reason::text AS reason, count(*) AS n
                              FROM dw.fact_rejected_record r
                              LEFT JOIN (SELECT DISTINCT security_id, ticker FROM dw.symbol_version) v USING (ticker)
                              WHERE r.source_file = 'bars_1m.parquet' GROUP BY 1, 2, 3""")
        self.assertEqual(ours["rejected_bars"].sum(), rejects["n"].sum())
        reasons = [r.lower() for r in analyses_sql.REASONS]
        self.assertTrue((ours[reasons].sum(axis=1) == ours["rejected_bars"]).all())
        for reason, n in rejects.groupby("reason")["n"].sum().items():
            self.assertEqual(ours[reason.lower()].sum(), n, reason)
        self.assertEqual(ours.loc[ours["run_id"] == "RUN-TEST", "unknown_run"].sum(), 260)

    def test_s5_scorecard_recomputed(self):
        card = self.sql("SELECT * FROM analytics.certification_scorecard").set_index(["run_id", "stylized_fact"])
        self.assertEqual(len(card), 15)  # three runs, five facts
        index = self.daily[self.daily["is_index"]].sort_values(["run_id", "t"])
        pairs = self.pair_correlations()
        for run, g in index.groupby("run_id"):
            r = g["log_return"].dropna().to_numpy()
            a = g["abs_log_return"].to_numpy()
            n = len(r)
            centred = r - r.mean()
            kurtosis = (centred ** 4).mean() / (centred ** 2).mean() ** 2 - 3
            nxt = g["abs_log_return"].shift(-1)
            mask = g["log_return"].notna() & nxt.notna()
            leverage = np.corrcoef(g.loc[mask, "log_return"], nxt[mask])[0, 1]
            lagged = pd.concat([g.set_index("t")["abs_log_return"],
                                g.set_index("t")["abs_log_return"].rename(lambda t: t + 1)], axis=1, join="inner").dropna()
            clustering = lagged.iloc[:, 0].corr(lagged.iloc[:, 1])
            wide = pairs[pairs["run_id"] == run].pivot_table(index=["security_a", "security_b"], columns="regime",
                                                             values="correlation").dropna(subset=["calm", "stressed"])
            rise = wide["stressed"] - wide["calm"]
            expected = {
                "fat_tails": (kurtosis, Z * np.sqrt(24 / n)),
                "leverage_effect": (leverage, -Z / np.sqrt(mask.sum())),
                "volatility_clustering": (clustering, Z / np.sqrt(len(lagged))),
                "crisis_correlation": (rise.mean(), Z * rise.std(ddof=1) / np.sqrt(len(rise))),
            }
            for fact, (value, threshold) in expected.items():
                with self.subTest(run=run, fact=fact):
                    row = card.loc[(run, fact)]
                    self.assertAlmostEqual(row["value"], value, places=10)
                    self.assertAlmostEqual(row["threshold"], threshold, places=10)
                    passed = value < threshold if fact == "leverage_effect" else value > threshold
                    self.assertEqual(bool(row["passed"]), bool(passed))

    @unittest.skipUnless(storage.LAKE_BARS.exists(), "run the pipeline first: its parquet stage writes the lake")
    def test_s5_intraday_shape_against_duckdb(self):
        early = [str(d) for d in self.sql("SELECT date FROM dw.dim_date WHERE is_early_close")["date"]]
        bands = self.sql("SELECT minute_of_session, band_normal_day AS band FROM dw.dim_time")
        con = storage.connect()
        con.register("bands", bands)
        days = con.execute(f"""
            WITH m AS (
                SELECT run_id, trading_date, minute_of_session,
                       abs(ln(adj_close) - lag(ln(adj_close)) OVER w) AS a,
                       minute_of_session - lag(minute_of_session) OVER w AS gap
                FROM read_parquet('{storage.LAKE_BARS.as_posix()}/*/*.parquet', hive_partitioning = true)
                WHERE security_id = 'INDEX' AND trading_date NOT IN ({", ".join(f"DATE '{d}'" for d in early)})
                WINDOW w AS (PARTITION BY run_id, trading_date ORDER BY minute_of_session))
            SELECT run_id, trading_date,
                   sum(a) FILTER (WHERE band IN ('open', 'close')) AS es, count(a) FILTER (WHERE band IN ('open', 'close')) AS en,
                   sum(a) FILTER (WHERE band = 'midday') AS ms, count(a) FILTER (WHERE band = 'midday') AS mn
            FROM m JOIN bands USING (minute_of_session) WHERE gap = 1 GROUP BY ALL""").df()
        con.close()
        card = self.sql("SELECT * FROM analytics.certification_scorecard WHERE stylized_fact = 'intraday_shape'").set_index("run_id")
        for run, g in days.groupby("run_id"):
            with self.subTest(run=run):
                value = (g["es"].sum() / g["en"].sum()) / (g["ms"].sum() / g["mn"].sum())
                daily_ratio = (g["es"] / g["en"]) / (g["ms"] / g["mn"])
                threshold = 1 + Z * daily_ratio.std(ddof=1) / np.sqrt(len(g))
                self.assertAlmostEqual(card.loc[run, "value"], value, places=10)
                self.assertAlmostEqual(card.loc[run, "threshold"], threshold, places=10)
        self.assertFalse(card.loc["RUN-2025B", "passed"])  # its open and close boosts are 0: a flat day

    def test_run_certification_is_the_scorecard(self):
        card = self.sql("SELECT run_id, stylized_fact, value, threshold, passed FROM analytics.certification_scorecard")
        stored = self.sql("SELECT run_id, stylized_fact, value, threshold, passed, note FROM dw.run_certification")
        both = card.merge(stored, on=["run_id", "stylized_fact"], suffixes=("", "_dw"))
        self.assertEqual(len(both), 15)
        self.assertTrue((both["passed"] == both["passed_dw"]).all())
        np.testing.assert_allclose(both["value"], both["value_dw"], rtol=1e-15)
        self.assertTrue(stored["note"].str.contains("n = ").all())


if __name__ == "__main__":
    unittest.main()
