"""T0: the environment, the paths, M1's module and the raw zone that M2 builds on."""
import tempfile
import unittest
from pathlib import Path

from marketsim_m2 import config, setup_checks


class TestEnvironment(unittest.TestCase):
    def test_python_version(self):
        self.assertTrue(setup_checks.python_ok(), "run with M2/.venv, which is Python 3.11")

    def test_every_package_matches_its_pin(self):
        versions = setup_checks.check_versions()
        self.assertFalse(versions.empty)
        wrong = versions[~versions["ok"]]
        self.assertTrue(wrong.empty, f"installed versions differ from requirements.txt:\n{wrong}")

    def test_an_unpinned_line_is_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            bad = Path(folder) / "requirements.txt"
            bad.write_text("pandas>=2\n", encoding="utf-8")
            with self.assertRaises(AssertionError):
                setup_checks.pinned_versions(bad)


class TestBuildsOnM1(unittest.TestCase):
    def test_paths_point_into_m1(self):
        self.assertTrue((config.M1_DIR / "marketsim" / "cleaning.py").is_file())
        self.assertTrue((config.RAW_DIR / "SHA256SUMS").is_file())
        self.assertEqual(config.REPO_ROOT, config.M2_DIR.parent)

    def test_m1_module_imports_from_m1(self):
        import marketsim.cleaning

        where = Path(marketsim.cleaning.__file__).resolve().parents[1]
        self.assertEqual(where, config.M1_DIR.resolve())

    def test_raw_zone_is_the_graded_pack(self):
        raw = setup_checks.check_raw_files()
        self.assertEqual(sorted(raw["file"]), sorted(config.RAW_FILES))
        self.assertTrue(raw["unchanged"].all(), f"changed raw files:\n{raw[~raw['unchanged']]}")


if __name__ == "__main__":
    unittest.main()
