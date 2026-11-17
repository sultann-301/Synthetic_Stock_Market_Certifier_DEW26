"""T2: source shapes, deliberate failures, and preservation of M1's decisions."""
import ast
from copy import deepcopy
import csv
import json
import unittest

from pydantic import ValidationError

from marketsim_m2.config import M1_DIR, RAW_DIR
from marketsim_m2.contracts.reasons import REJECT_PRIORITY, RejectReason
from marketsim_m2.contracts.records import (
    BarRecord, CalendarRecord, EndOfStreamRecord, EVENT_ADAPTER, EventsDocument, RegimeLabelRecord,
    SimRunRecord, StreamBarRecord, SymbolHistoryRecord, SymbolRecord, VendorDailyRecord,
)


def clean_bar():
    return dict(run_id="RUN-2025A", ticker="ARVT", ts="2025-01-02 09:30:00",
                open=10.0, high=11.0, low=9.0, close=10.5, volume=100,
                received_at="2025-01-02T14:31:00Z")


class ReasonTests(unittest.TestCase):
    def test_exactly_matches_m1_including_priority(self):
        # Read the constant without importing M1's large data dependencies.
        tree = ast.parse((M1_DIR / "marketsim/cleaning.py").read_text())
        existing = next(ast.literal_eval(node.value) for node in tree.body
                        if isinstance(node, ast.Assign)
                        and any(isinstance(t, ast.Name) and t.id == "REJECT_REASONS" for t in node.targets))
        self.assertEqual([reason.value for reason in REJECT_PRIORITY], existing)
        self.assertEqual(json.dumps(RejectReason.DUPLICATE_BAR), '"DUPLICATE_BAR"')

    def test_unknown_reason_fails(self):
        with self.assertRaises(ValueError):
            RejectReason("BAD_BAR")


class RecordTests(unittest.TestCase):
    def test_all_reference_csv_records_pass_without_mutating_input(self):
        for filename, model in [
            ("symbols.csv", SymbolRecord), ("symbol_history.csv", SymbolHistoryRecord),
            ("exchange_calendar.csv", CalendarRecord), ("vendor_daily.csv", VendorDailyRecord),
        ]:
            with (RAW_DIR / filename).open(newline="", encoding="utf-8") as source:
                for row in csv.DictReader(source):
                    original = row.copy()
                    model.model_validate(row)
                    self.assertEqual(row, original)

    def test_runs_and_nested_events_pass(self):
        for run in json.loads((RAW_DIR / "sim_runs.json").read_text()):
            original = deepcopy(run)
            SimRunRecord.model_validate(run)
            self.assertEqual(run, original)
        events = json.loads((RAW_DIR / "events.json").read_text())
        EventsDocument.model_validate(events)
        for event in events["events"]:
            EVENT_ADAPTER.validate_python(event)

    def test_stream_shapes_and_known_broken_inputs(self):
        rows = json.loads((RAW_DIR / "stream_bars.json").read_text())
        counts = dict(bars=0, broken_json=0, wrong_type=0, eos=0)
        for row in rows:
            if isinstance(row, str):
                with self.assertRaises(json.JSONDecodeError):
                    json.loads(row)
                counts["broken_json"] += 1
            elif row.get("event_type") == "EOS":
                self.assertEqual(EndOfStreamRecord.model_validate(row).model_dump(), row)
                counts["eos"] += 1
            elif row.get("close") == "N/A":
                with self.assertRaises(ValidationError) as error:
                    StreamBarRecord.model_validate(row)
                self.assertEqual([(e["loc"], e["type"]) for e in error.exception.errors()],
                                 [(("close",), "float_type")])
                counts["wrong_type"] += 1
            else:
                self.assertEqual(StreamBarRecord.model_validate(row).model_dump(), row)
                counts["bars"] += 1
        self.assertEqual(counts, dict(bars=1787, broken_json=13, wrong_type=13, eos=1))

    def test_wrong_type_extra_field_and_missing_key_fail(self):
        for changes in [{"volume": True}, {"volume": 1.5}, {"volume": "100"},
                        {"open": "10"}, {"open": False}, {"surprise": 1}]:
            with self.subTest(changes=changes), self.assertRaises(ValidationError):
                BarRecord.model_validate(clean_bar() | changes)
        row = clean_bar()
        del row["close"]
        with self.assertRaises(ValidationError):
            BarRecord.model_validate(row)

    def test_business_problems_are_preserved_for_m1(self):
        for changes in [{"close": None}, {"volume": -5}, {"open": 0.0},
                        {"high": 8.0}, {"ticker": "ZZZT"}, {"run_id": "RUN-TEST"},
                        {"ts": "not-a-time"}, {"ts": "31/03/2025 10:15"},
                        {"ticker": " arvt "}, {"received_at": "bad-time"}]:
            row = clean_bar() | changes
            with self.subTest(changes=changes):
                self.assertEqual(BarRecord.model_validate(row).model_dump(), row)

    def test_nested_structure_and_event_details_are_checked(self):
        run = json.loads((RAW_DIR / "sim_runs.json").read_text())[0]
        for mutate in [
            lambda r: r["parameters"]["climate"]["transition_matrix"].pop(),
            lambda r: r["parameters"]["climate"]["transition_matrix"][0].pop(),
            lambda r: r["universe"]["index"].update(unexpected=True),
        ]:
            bad = deepcopy(run)
            mutate(bad)
            with self.assertRaises(ValidationError):
                SimRunRecord.model_validate(bad)
        event = dict(event_id="E1", type="halt", security={"ticker": "ARVT"},
                     time="2025-01-02T10:00:00-05:00", details={"ratio": "2:1"})
        with self.assertRaises(ValidationError):
            EVENT_ADAPTER.validate_python(event)

    def test_csv_values_are_not_silently_repaired(self):
        row = dict(run_id="RUN-2025A", date="2025-01-02", ticker="arvt",
                   open="10", high="11", low="9", close="10.5", volume="100")
        for changes in [{"volume": "1.5"}, {"volume": ""}, {"volume": True},
                        {"date": "2025-02-30"}, {"date": "01/02/2025"}]:
            with self.subTest(changes=changes), self.assertRaises(ValidationError):
                VendorDailyRecord.model_validate(row | changes)

    def test_regime_contract_uses_synthetic_data_only(self):
        row = dict(run_id="RUN-X", date="2025-01-02", regime="normal")
        RegimeLabelRecord.model_validate(row)
        with self.assertRaises(ValidationError):
            RegimeLabelRecord.model_validate(row | {"regime": "unknown"})


class M1CompatibilityTests(unittest.TestCase):
    def test_parquet_sample_uses_the_same_contract(self):
        import pyarrow.parquet as pq

        batch = next(pq.ParquetFile(RAW_DIR / "bars_1m.parquet").iter_batches(batch_size=2048))
        for row in batch.to_pylist():
            BarRecord.model_validate(row)

    def test_duplicate_still_wins_over_missing_price(self):
        import pandas as pd
        from marketsim import cleaning as c

        rows = [clean_bar(), clean_bar() | {"close": None, "received_at": "2025-01-02T14:31:01Z"}]
        for row in rows:
            BarRecord.model_validate(row)
        frame = pd.DataFrame(rows)
        frame["received_at"] = pd.to_datetime(frame["received_at"], utc=True)
        frame["source_row"] = range(len(frame))
        out = c.flag_bars(frame, "America/New_York")
        for flag in ["flag_unknown_symbol", "flag_unknown_run", "flag_outside_session"]:
            out[flag] = False
        out["session_problem"] = None
        result = c.assign_reject_reason(c.flag_duplicates(out))
        self.assertTrue(pd.isna(result.loc[0, "reject_reason"]))
        self.assertEqual(result.loc[1, "reject_reason"], RejectReason.DUPLICATE_BAR.value)


if __name__ == "__main__":
    unittest.main()
