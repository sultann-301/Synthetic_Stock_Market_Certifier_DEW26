"""T4: the zone contracts. Each row check gives its reason, rows are quarantined, broken tables halt."""
import unittest

import numpy as np
import pandas as pd

from marketsim_m2 import broken_pack, curate, readers
from marketsim_m2.contracts import ContractHalt
from marketsim_m2.contracts import schemas as zs

RUNS = pd.DataFrame({"run_id": pd.array(["RUN-2025A"], dtype="string"),
                     "created_at_utc": pd.to_datetime(["2025-07-02 06:00"]).tz_localize("UTC").as_unit("ns"),
                     "window_start": pd.to_datetime(["2025-01-02"]), "window_end": pd.to_datetime(["2025-01-02"])})
VERSIONS = pd.DataFrame({"security_id": pd.array(["SEC001"], dtype="string"), "ticker": pd.array(["ARVT"], dtype="string"),
                         "valid_from": pd.to_datetime(["2019-01-03"]), "valid_to": pd.to_datetime([None])})
CALENDAR = pd.DataFrame({"date": pd.to_datetime(["2025-01-02"]), "is_trading_day": [True], "session_minutes": [390]})


def curated_bars(n=4) -> pd.DataFrame:
    """n clean canonical bars of ARVT on 2 January 2025, from 09:30 New York time."""
    start = pd.date_range("2025-01-02 14:30", periods=n, freq="min", tz="UTC")
    text = lambda values: pd.array(values, dtype="string")  # noqa: E731
    return pd.DataFrame({
        "bar_id": text([f"RUN-2025A|SEC001|{t:%Y-%m-%dT%H:%M:%SZ}" for t in start]),
        "source_file": text(["bars_1m.parquet"] * n), "source_row": np.arange(n, dtype="int64"),
        "run_id": text(["RUN-2025A"] * n), "security_id": text(["SEC001"] * n), "ticker_as_traded": text(["ARVT"] * n),
        "bar_start_local": start.tz_convert("America/New_York"), "bar_start_utc": start,
        "trading_date": pd.to_datetime(["2025-01-02"] * n), "minute_of_session": np.arange(n, dtype="int64"),
        "open": [10.0] * n, "high": [11.0] * n, "low": [9.0] * n, "close": [10.5] * n,
        "volume": np.full(n, 100, dtype="int64"), "adj_factor": [1.0] * n, "adj_close": [10.5] * n,
        "received_at_utc": (start + pd.Timedelta("2min")).astype("datetime64[ms, UTC]"),
        "lateness_s": [60.0] * n, "quality_flags": text([""] * n),
    })


def schema(**kwargs):
    return zs.curated_bars_schema(RUNS, VERSIONS, CALENDAR, **kwargs)


class TestRowChecks(unittest.TestCase):
    def test_clean_bars_pass(self):
        kept, quarantine, report = zs.check_zone("curated bars", curated_bars(), schema(expected_rows=4), zs.QUARANTINE)
        self.assertIsNone(quarantine)
        self.assertEqual((len(kept), report["action"]), (4, "passed"))

    def test_each_row_check_gives_the_reason_it_guards(self):
        cases = [
            ("volume", -5, "INVALID_NUMERIC_RANGE"),
            ("adj_factor", 0.0, "INVALID_NUMERIC_RANGE"),
            ("high", 8.0, "INVALID_OHLC"),
            ("run_id", "RUN-X", "UNKNOWN_RUN"),
            ("ticker_as_traded", "ZZZT", "UNKNOWN_SYMBOL"),
            ("minute_of_session", 400, "OUTSIDE_SESSION"),
            ("lateness_s", -5.0, "MALFORMED_TIMESTAMP"),
            ("quality_flags", "WEIRD", "SCHEMA_VIOLATION"),
        ]
        for column, value, expected in cases:
            with self.subTest(column=column):
                bars = curated_bars()
                bars.loc[2, column] = value
                kept, quarantine, report = zs.check_zone("curated bars", bars, schema(), zs.QUARANTINE)
                self.assertEqual(quarantine["reject_reason"].tolist(), [expected])
                self.assertEqual(quarantine["source_row"].tolist(), [2])
                self.assertEqual((len(kept), report["quarantined"]), (3, 1))

    def test_a_later_copy_of_a_key_is_a_duplicate(self):
        bars = curated_bars()
        bars.loc[3, ["bar_id", "bar_start_utc", "bar_start_local", "minute_of_session"]] = \
            bars.loc[2, ["bar_id", "bar_start_utc", "bar_start_local", "minute_of_session"]].to_numpy()
        _, quarantine, _ = zs.check_zone("curated bars", bars, schema(), zs.QUARANTINE)
        self.assertEqual(quarantine[["source_row", "reject_reason"]].values.tolist(), [[3, "DUPLICATE_BAR"]])

    def test_several_failures_give_the_first_reason_in_section_4_order(self):
        bars = curated_bars()
        bars.loc[1, ["run_id", "high"]] = ["RUN-X", 8.0]  # UNKNOWN_RUN comes before INVALID_OHLC
        _, quarantine, _ = zs.check_zone("curated bars", bars, schema(), zs.QUARANTINE)
        self.assertEqual(quarantine["reject_reason"].tolist(), ["UNKNOWN_RUN"])

    def test_quarantine_rows_have_the_rejects_table_columns(self):
        bars = curated_bars()
        bars.loc[0, "volume"] = -1
        _, quarantine, _ = zs.check_zone("curated bars", bars, schema(), zs.QUARANTINE)
        self.assertEqual(list(quarantine.columns), readers.REJECT_COLUMNS)
        self.assertIn("volume 0 or more", quarantine["reject_detail"].iloc[0])
        zs.check_zone("rejects", quarantine, zs.rejects_schema())  # and they pass the rejects contract


class TestTableChecksHalt(unittest.TestCase):
    def test_a_bar_received_after_its_run_was_exported_halts_and_is_named(self):
        bars = curated_bars()
        bars.loc[3, "received_at_utc"] = pd.Timestamp("2025-07-05 12:00", tz="UTC")
        with self.assertRaisesRegex(zs.ZoneHalt, r"(?s)freshness.*RUN-2025A\|SEC001\|2025-01-02T14:33:00Z \(source_row 3\)"):
            zs.check_zone("curated bars", bars, schema(), zs.QUARANTINE)

    def test_a_run_ending_before_its_window_halts(self):
        runs = RUNS.assign(window_end=pd.to_datetime(["2025-01-03"]))
        with self.assertRaisesRegex(zs.ZoneHalt, "window ends on 2025-01-03"):
            zs.check_zone("curated bars", curated_bars(), zs.curated_bars_schema(runs, VERSIONS, CALENDAR), zs.QUARANTINE)

    def test_a_lost_row_breaks_the_accounting(self):
        with self.assertRaisesRegex(zs.ZoneHalt, "accounting"):
            zs.check_zone("curated bars", curated_bars(), schema(expected_rows=5), zs.QUARANTINE)

    def test_a_missing_column_or_a_wrong_type_halts(self):
        with self.assertRaises(zs.ZoneHalt):
            zs.check_zone("curated bars", curated_bars().drop(columns=["close"]), schema(), zs.QUARANTINE)
        with self.assertRaises(zs.ZoneHalt):
            zs.check_zone("curated bars", curated_bars().astype({"volume": "float64"}), schema(), zs.QUARANTINE)

    def test_a_bad_row_of_a_derived_table_halts(self):
        daily = curated_bars(1)[["run_id", "security_id", "ticker_as_traded", "trading_date", "open", "high", "low",
                                 "close", "volume", "adj_factor", "adj_close"]].assign(bars=np.array([390], dtype="int64"))
        zs.check_zone("daily bars", daily, zs.daily_bars_schema())
        with self.assertRaises(zs.ZoneHalt):
            zs.check_zone("daily bars", daily.assign(high=8.0), zs.daily_bars_schema())

    def test_a_reason_outside_the_closed_enum_halts(self):
        bars = curated_bars()
        bars.loc[0, "volume"] = -1
        _, quarantine, _ = zs.check_zone("curated bars", bars, schema(), zs.QUARANTINE)
        with self.assertRaises(zs.ZoneHalt):
            zs.check_zone("rejects", quarantine.assign(reject_reason=pd.array(["BAD_BAR"], dtype="string")),
                          zs.rejects_schema())

    def test_raw_bars_must_hold_every_admitted_row_once(self):
        raw = pd.DataFrame({"source_row": np.array([0, 1], dtype="int64"),
                            "run_id": pd.Categorical(["RUN-2025A"] * 2), "ticker": pd.Categorical(["ARVT"] * 2),
                            "ts": np.array(["2025-01-02 09:30:00"] * 2, dtype=object),
                            **{p: [10.0, 10.0] for p in zs.PRICES}, "volume": np.array([1, 1], dtype="int64"),
                            "received_at": pd.to_datetime(["2025-01-02 14:31"] * 2).tz_localize("UTC").as_unit("ms")})
        zs.check_zone("raw bars", raw, zs.raw_bars_schema(2))
        with self.assertRaisesRegex(zs.ZoneHalt, "accounting"):
            zs.check_zone("raw bars", raw, zs.raw_bars_schema(3))
        with self.assertRaises(zs.ZoneHalt):
            zs.check_zone("raw bars", raw.assign(source_row=np.array([0, 0], dtype="int64")), zs.raw_bars_schema(2))


class TestCurateStage(unittest.TestCase):
    def test_an_assertion_in_m1s_cleaning_becomes_a_named_halt(self):
        def broken(_):
            raise AssertionError("unexpected columns")
        with self.assertRaisesRegex(ContractHalt, "M1's cleaning stopped at reading x: unexpected columns"):
            curate._run_m1("reading x", broken, None)

    def test_the_broken_pack_plants_on_clean_accepted_bars(self):
        plants = broken_pack.planted_rows()
        self.assertEqual(len(plants), 4)
        self.assertTrue(plants["source_row"].is_unique)

    def test_the_evidence_wrapper_checks_how_each_run_failed(self):
        """EVIDENCE-1: a demonstration counts only with exit code 1 and the contract that stopped it."""
        needed = broken_pack.expected_stops(broken_pack.planted_rows())[broken_pack.ROWS_PACK]
        stopped = ("STOPPED by a contract: curated bars broke its contract (0 failing rows, 1 table rule(s)):\n"
                   "  freshness: RUN-2025C: 1 bar(s) received after the run was exported, "
                   "the first RUN-2025C|SEC002|2025-03-04T17:50:00Z (source_row 2920589)")
        self.assertEqual(broken_pack.problems(1, stopped, needed), [])
        self.assertEqual(broken_pack.problems(0, stopped, needed), ["exit code 0, not 1"])
        self.assertTrue(broken_pack.problems(-9, "Killed", needed))  # out of memory is not a demonstration
        self.assertIn("missing: freshness", broken_pack.problems(1, "STOPPED by a contract: something else", needed))


if __name__ == "__main__":
    unittest.main()
