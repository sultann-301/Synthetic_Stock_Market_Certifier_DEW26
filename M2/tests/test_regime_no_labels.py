"""T17: our regime classification, built without ever reading the held-out labels.

The Dataset Description (section 3.8): a rule that reads the label is a failed deliverable. So:

- no classifier code names the labels file, and classifying opens no file with that name (an audit hook
  watches every file Python opens), and Spark cannot see it at all (only M2/data is mounted into Spark);
- the decoder recovers a known climate sequence from synthetic spreads, and one odd day does not flip it;
- in the warehouse every run-day has exactly one label, the same in dw.regime_ours and run_daily_market.

The live tests need Spark, PostgreSQL and the pipeline's output, and are skipped with the reason otherwise.
"""
import sys
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from marketsim_m2 import config, regime, storage

try:  # run by `unittest discover -s tests`
    from test_services import needs
except ImportError:  # run as `python -m unittest tests.test_regime_no_labels`
    from tests.test_services import needs

HELD_OUT = "regime_labels"  # the held-out file's name; only this test and T22's scorer may write it
CLASSIFIER_CODE = [Path(regime.__file__), *sorted((config.M2_DIR / "marketsim_m2" / "spark").glob("*.py"))]

OPENED = []  # every path Python opens while a test is watching


def _audit(event, args):
    if event == "open" and args and isinstance(args[0], (str, bytes, Path)):
        OPENED.append(str(args[0]))


sys.addaudithook(_audit)  # audit hooks cannot be removed; this one only records


class TestTheLabelsStayClosed(unittest.TestCase):
    def test_no_classifier_code_names_the_labels(self):
        for path in CLASSIFIER_CODE:
            with self.subTest(file=path.name):
                self.assertNotIn(HELD_OUT, path.read_text(encoding="utf-8"))

    def test_spark_cannot_see_the_labels(self):
        """Spark only sees M2/data (/opt/m2/data); the raw pack, labels included, is not in it."""
        self.assertEqual([p for p in config.DATA_DIR.rglob("*") if HELD_OUT in p.name], [])
        compose = (config.M2_DIR / "docker-compose.yml").read_text(encoding="utf-8")
        self.assertIn("./data:/opt/m2/data:ro", compose)


class TestDecoding(unittest.TestCase):
    """The decoder on synthetic spreads drawn from the model itself, so the true climates are known."""

    WEIGHTS = np.array([0.12, 0.22, 0.45])
    MATRIX = np.array([[0.97, 0.025, 0.005], [0.02, 0.96, 0.02], [0.01, 0.03, 0.96]])

    def synthetic(self, seed, days=123, noise=0.05):
        rng = np.random.default_rng(seed)
        states = [1]
        for _ in range(days - 1):
            states.append(rng.choice(3, p=self.MATRIX[states[-1]]))
        herfindahl = rng.uniform(0.057, 0.07, days)
        predicted = regime.predicted_spread(self.WEIGHTS, herfindahl)
        spread = predicted[np.arange(days), states] + rng.normal(0, noise, days)
        rows = pd.DataFrame({"run_id": f"RUN-{seed}", "trading_date": pd.bdate_range("2025-01-02", periods=days),
                             "spread": spread, "herfindahl": herfindahl})
        return rows, np.array(states)

    def settings(self, runs):
        return {run: {"market_weights": self.WEIGHTS, "transitions": self.MATRIX} for run in runs}

    def test_recovers_the_climates(self):
        parts = [self.synthetic(seed) for seed in (1, 2, 3)]
        features = pd.concat([p[0] for p in parts], ignore_index=True)
        truth = np.concatenate([p[1] for p in parts])
        labels, fitted = regime.decode(features, self.settings(features["run_id"].unique()))
        decoded = labels.sort_values(["run_id", "trading_date"])["regime"].map(regime.STATES.index).to_numpy()
        self.assertGreater((decoded == truth).mean(), 0.97)
        self.assertAlmostEqual(fitted["sigma"], 0.05, delta=0.01)
        for offset in fitted["offsets"].values():
            self.assertLess(abs(offset), 0.03)  # the model is right, so nothing to correct

    def test_one_odd_day_does_not_flip_a_climate(self):
        rows = pd.DataFrame({"run_id": "RUN-X", "trading_date": pd.bdate_range("2025-01-02", periods=60),
                             "herfindahl": 0.06})
        normal = regime.predicted_spread(self.WEIGHTS, rows["herfindahl"].to_numpy())[:, 1]
        rows["spread"] = normal + np.random.default_rng(7).normal(0, 0.05, 60)
        rows.loc[30, "spread"] = 0.0  # far above even the stressed level, for one day
        parts = [self.synthetic(seed)[0] for seed in (1, 2, 3)]
        features = pd.concat(parts, ignore_index=True)
        _, fitted = regime.decode(features, self.settings(features["run_id"].unique()))
        labels, _ = regime.decode(rows, self.settings(["RUN-X"]), fitted)  # decoded with the fitted model
        self.assertEqual(set(labels["regime"]), {"normal"})

    def test_stationary_shares(self):
        share = regime.stationary(self.MATRIX)
        self.assertAlmostEqual(share.sum(), 1.0)
        np.testing.assert_allclose(share @ self.MATRIX, share, atol=1e-12)


@needs("spark connect", "pyspark", "psycopg")
@unittest.skipUnless(storage.LAKE_BARS.exists(), "run the pipeline first: its parquet stage writes the lake")
class TestOurLabels(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from marketsim_m2.spark import session

        spark = session.get_spark()
        try:
            OPENED.clear()
            cls.labels, cls.fitted, cls.checks = regime.classify(spark)
            cls.opened = list(OPENED)
        finally:
            spark.stop()

    def test_classifying_opens_no_label_file(self):
        self.assertEqual([p for p in self.opened if HELD_OUT in p], [])

    def test_one_label_per_run_day(self):
        self.assertEqual(len(self.labels), 369)
        self.assertFalse(self.labels.duplicated(["run_id", "trading_date"]).any())
        self.assertTrue(set(self.labels["regime"]) <= set(regime.STATES))
        self.assertEqual(self.labels["companies"].min() >= 28, True)
        probabilities = self.labels[["p_calm", "p_normal", "p_stressed"]].sum(axis=1)
        np.testing.assert_allclose(probabilities, 1.0, atol=1e-9)

    def test_agrees_with_what_the_configuration_says(self):
        """Without labels: the companies' own volatility orders the climates as the variance multipliers do."""
        for run, g in self.checks.groupby("run_id"):
            with self.subTest(run=run):
                vol = g.set_index("regime")["stock_vol_vs_normal"]
                self.assertLess(vol["calm"], 0)
                self.assertGreater(vol["stressed"], 0)
                spread = g.set_index("regime")["mean_spread"]
                self.assertLess(spread["calm"], spread["normal"])
                self.assertLess(spread["normal"], spread["stressed"])
        for offset in self.fitted["offsets"].values():
            self.assertLess(abs(offset), 0.1)  # the configuration predicts each climate's spread within 0.1

    def test_the_warehouse_holds_the_same_labels(self):
        import sqlalchemy as sa

        engine = sa.create_engine(config.POSTGRES_URL)
        try:
            stored = pd.read_sql("SELECT r.run_id, r.trading_date, r.regime, m.regime_ours FROM dw.regime_ours r "
                                 "JOIN dw.run_daily_market m USING (run_id, trading_date)", engine)
            days = pd.read_sql("SELECT count(*) AS n FROM dw.run_daily_market", engine)["n"].iloc[0]
        finally:
            engine.dispose()
        if stored.empty:
            self.skipTest("run python -m marketsim_m2.regime first: it stores the labels")
        self.assertEqual(len(stored), days)
        self.assertTrue((stored["regime"] == stored["regime_ours"]).all())
        fresh = self.labels.assign(trading_date=pd.to_datetime(self.labels["trading_date"]).dt.date)
        both = stored.merge(fresh[["run_id", "trading_date", "regime"]], on=["run_id", "trading_date"],
                            suffixes=("", "_now"))
        self.assertTrue((both["regime"] == both["regime_now"]).all(), "the rule gives the stored labels again")


if __name__ == "__main__":
    unittest.main()
