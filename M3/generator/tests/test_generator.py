"""T9: the generator is reproducible from its seed, and our M2 rules tell it apart from the broken one.

    cd M3 && .venv/Scripts/python -m unittest discover -s generator/tests -v
"""
import sys
import unittest
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import generator as g  # noqa: E402


class Reproducibility(unittest.TestCase):
    sim = g.load_run("RUN-2025A")

    def test_same_seed_gives_identical_returns(self):
        self.assertEqual(g.fingerprint(g.generate(self.sim, 42)), g.fingerprint(g.generate(self.sim, 42)))
        self.assertTrue(g.generate(self.sim, 42).equals(g.generate(self.sim, 42)))

    def test_different_seed_gives_different_returns(self):
        self.assertNotEqual(g.fingerprint(g.generate(self.sim, 42)), g.fingerprint(g.generate(self.sim, 43)))

    def test_broken_is_seeded_too(self):
        self.assertEqual(g.fingerprint(g.broken(self.sim, 7)), g.fingerprint(g.broken(self.sim, 7)))


class Mechanics(unittest.TestCase):
    sim = g.load_run("RUN-2025A")

    def test_shapes_and_climates(self):
        frame = g.generate(self.sim, 1)
        self.assertEqual(len(frame), g.DAYS)
        self.assertLessEqual(set(frame["climate"]), set(self.sim["parameters"]["climate"]["states"]))
        self.assertTrue(np.isfinite(frame["log_return"]).all())

    def test_stationary_distribution(self):
        matrix = np.asarray(self.sim["parameters"]["climate"]["transition_matrix"])
        pi = g.stationary(matrix)
        np.testing.assert_allclose(pi @ matrix, pi, atol=1e-12)
        self.assertAlmostEqual(pi.sum(), 1.0)

    def test_broken_volatility_matches_the_run(self):
        sd = g.broken(self.sim, 3)["log_return"].std()
        self.assertAlmostEqual(sd / g.daily_sigma(self.sim), 1.0, delta=0.05)


class Verdicts(unittest.TestCase):
    """The run's own seed: the real generator passes clustering and fat tails, the broken one fails both."""
    sim = g.load_run("RUN-2025A")

    def verdicts(self, make):
        card = g.certify(make(self.sim, self.sim["seed"]), "x")
        return card.set_index("stylized_fact")["passed"].to_dict()

    def test_generator_passes_clustering_and_fat_tails(self):
        v = self.verdicts(g.generate)
        self.assertTrue(v["volatility_clustering"])
        self.assertTrue(v["fat_tails"])

    def test_broken_fails_clustering_and_fat_tails(self):
        v = self.verdicts(g.broken)
        self.assertFalse(v["volatility_clustering"])
        self.assertFalse(v["fat_tails"])


if __name__ == "__main__":
    unittest.main()
