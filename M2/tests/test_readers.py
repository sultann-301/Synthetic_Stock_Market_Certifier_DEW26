"""T3: the door. One reason per refused record, quarantine or halt, the real pack, and the handover to M1."""
import contextlib
import io
import json
import tempfile
import unittest
from collections import Counter
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pydantic import ValidationError

from marketsim_m2 import config, pipeline, readers
from marketsim_m2.contracts.reasons import RejectReason, door_reason
from marketsim_m2.contracts.records import (
    BarRecord, CalendarRecord, EndOfStreamRecord, SimRunRecord, StreamBarRecord, VendorDailyRecord,
)

VENDOR_HEADER = "run_id,date,ticker,open,high,low,close,volume\n"
CALENDAR_HEADER = "date,is_trading_day,session_open,session_close,timezone,note\n"


def bar(**changes):
    row = dict(run_id="RUN-2025A", ticker="ARVT", ts="2025-07-01 09:30:00", open=10.0, high=11.0, low=9.0,
               close=10.5, volume=100, received_at="2025-07-01T13:31:00Z")
    return row | changes


def reason(model, record):
    with unittest.TestCase().assertRaises(ValidationError) as caught:
        model.model_validate(record)
    return door_reason(caught.exception.errors())


class TestDoorReason(unittest.TestCase):
    def test_an_omitted_key_is_a_schema_violation(self):
        record = bar()
        del record["close"]
        self.assertEqual(reason(StreamBarRecord, record), RejectReason.SCHEMA_VIOLATION)

    def test_an_unknown_key_is_a_schema_violation_even_when_empty(self):
        self.assertEqual(reason(StreamBarRecord, bar(surprise=None)), RejectReason.SCHEMA_VIOLATION)

    def test_text_where_a_number_belongs_is_a_schema_violation(self):
        self.assertEqual(reason(StreamBarRecord, bar(close="N/A")), RejectReason.SCHEMA_VIOLATION)

    def test_an_empty_required_value_is_missing(self):
        vendor = dict(run_id="RUN-2025A", date="2025-01-02", ticker="ARVT", open="1", high="2", low="0.5",
                      close="1.5", volume="")
        self.assertEqual(reason(VendorDailyRecord, vendor), RejectReason.MISSING_REQUIRED_FIELD)
        run = json.loads((config.RAW_DIR / "sim_runs.json").read_text(encoding="utf-8"))[0] | {"seed": None}
        self.assertEqual(reason(SimRunRecord, run), RejectReason.MISSING_REQUIRED_FIELD)

    def test_several_problems_give_the_first_reason_in_section_4_order(self):
        vendor = dict(run_id="RUN-2025A", date="2025-01-02", ticker="ARVT", open="1", high="2", low="0.5",
                      close="N/A", volume="")
        self.assertEqual(reason(VendorDailyRecord, vendor), RejectReason.MISSING_REQUIRED_FIELD)


class TestJsonText(unittest.TestCase):
    def test_text_that_is_not_json_is_unparseable(self):
        record, why, detail = readers.check_json_text('{"run_id":"RUN-2025A","ticker":"JORV","high":1', StreamBarRecord)
        self.assertIsNone(record)
        self.assertEqual(why, RejectReason.UNPARSEABLE_RECORD)
        self.assertIn("not valid JSON", detail)

    def test_a_good_bar_passes_unchanged(self):
        record, why, detail = readers.check_json_text(json.dumps(bar()), StreamBarRecord)
        self.assertEqual((record, why, detail), (bar(), None, None))

    def test_the_streams_broken_records_through_the_same_rule(self):
        counts = Counter()
        for element in json.loads((config.RAW_DIR / "stream_bars.json").read_text(encoding="utf-8")):
            text = element if isinstance(element, str) else json.dumps(element)
            model = EndOfStreamRecord if isinstance(element, dict) and "event_type" in element else StreamBarRecord
            _, why, _ = readers.check_json_text(text, model)
            counts[why.value if why else model.__name__] += 1
        self.assertEqual(counts, {"StreamBarRecord": 1787, "UNPARSEABLE_RECORD": 13, "SCHEMA_VIOLATION": 13,
                                  "EndOfStreamRecord": 1})


class FileTest(unittest.TestCase):
    def setUp(self):
        self._folder = tempfile.TemporaryDirectory()
        self.folder = Path(self._folder.name)

    def tearDown(self):
        self._folder.cleanup()

    def write(self, name, text):
        path = self.folder / name
        path.write_text(text, encoding="utf-8")
        return path


class TestCsvDoor(FileTest):
    def test_a_wrong_header_halts_even_a_record_file(self):
        path = self.write("vendor_daily.csv", "run_id,date,ticker,open,high,low,close\n")
        with self.assertRaisesRegex(readers.DoorHalt, "header"):
            readers.door_csv(path, VendorDailyRecord, readers.QUARANTINE)

    def test_a_bad_row_in_a_reference_file_halts_and_names_it(self):
        path = self.write("exchange_calendar.csv", CALENDAR_HEADER + "2025-01-02,true,09:30,16:00,America/New_York,\n"
                                                                    "2025-02-30,true,09:30,16:00,America/New_York,\n")
        with self.assertRaisesRegex(readers.DoorHalt, r"exchange_calendar\.csv.*1 of 2(.|\n)*row 1: SCHEMA_VIOLATION"):
            readers.door_csv(path, CalendarRecord, readers.HALT)

    def test_bad_rows_in_a_record_file_are_quarantined_with_one_reason_each(self):
        path = self.write("vendor_daily.csv", VENDOR_HEADER
                          + "RUN-2025A,2025-01-02,ARVT,1,2,0.5,1.5,100\n"
                          + "RUN-2025A,2025-01-02,ARVT,1,2,0.5,1.5,100,EXTRA\n"
                          + "RUN-2025A,2025-01-02,ARVT,1,2\n"
                          + "RUN-2025A,2025-01-02,ARVT,1,2,0.5,1.5,\n"
                          + "RUN-2025A,2025-01-02,ARVT,1,2,0.5,N/A,100\n")
        result = readers.door_csv(path, VendorDailyRecord, readers.QUARANTINE)
        self.assertEqual((result.records, result.passed), (5, 1))
        quarantine = result.quarantine
        self.assertEqual(list(quarantine.columns), readers.REJECT_COLUMNS)
        self.assertEqual(list(quarantine["source_row"]), [1, 2, 3, 4])
        self.assertEqual(list(quarantine["reject_reason"]),
                         ["SCHEMA_VIOLATION", "SCHEMA_VIOLATION", "MISSING_REQUIRED_FIELD", "SCHEMA_VIOLATION"])
        self.assertIn("the row has 9 fields; the header has 8", quarantine["reject_detail"].iloc[0])
        self.assertEqual(json.loads(quarantine["raw_payload"].iloc[3])["close"], "N/A")  # kept as delivered
        self.assertEqual(quarantine.loc[3, "ticker"], "ARVT")

    def test_blank_lines_are_skipped_so_positions_match_m1s_reader(self):
        path = self.write("vendor_daily.csv", VENDOR_HEADER + "RUN-2025A,2025-01-02,ARVT,1,2,0.5,1.5,100\n\n"
                          + "RUN-2025A,2025-01-03,ARVT,1,2,0.5,N/A,100\n")
        result = readers.door_csv(path, VendorDailyRecord, readers.QUARANTINE)
        m1_view = pd.read_csv(path, dtype="string", keep_default_na=False)
        self.assertEqual(result.records, len(m1_view))
        self.assertEqual(m1_view.iloc[result.quarantine["source_row"].iloc[0]]["close"], "N/A")


class TestJsonDoors(FileTest):
    def test_a_broken_run_halts(self):
        runs = json.loads((config.RAW_DIR / "sim_runs.json").read_text(encoding="utf-8"))
        runs[1]["parameters"]["climate"]["transition_matrix"].pop()
        with self.assertRaisesRegex(readers.DoorHalt, "sim_runs.json"):
            readers.door_sim_runs(self.write("sim_runs.json", json.dumps(runs)))

    def test_a_broken_events_wrapper_halts(self):
        with self.assertRaises(readers.DoorHalt):
            readers.door_events(self.write("events.json", json.dumps({"events": []})))

    def test_a_broken_event_is_quarantined_and_the_rest_pass(self):
        good = dict(event_id="EV1", type="halt", security={"ticker": "GALR"}, time="2025-02-12T10:00:00-05:00",
                    details={"duration_minutes": 45})
        bad = good | {"event_id": "EV2", "details": {"ratio": "2:1"}}
        result = readers.door_events(self.write("events.json", json.dumps({"exchange": "MarketSim", "events": [good, bad]})))
        self.assertEqual((result.records, result.passed), (2, 1))
        self.assertEqual(result.quarantine.loc[0, ["source_row", "reject_reason", "ticker"]].tolist(),
                         [1, "SCHEMA_VIOLATION", "GALR"])


class TestBarsDoor(FileTest):
    def bars_table(self, rows=5):
        received = pd.Timestamp("2025-07-01 13:31", tz="UTC")
        table = pa.Table.from_pylist([bar(received_at=received.to_pydatetime()) for _ in range(rows)])
        return table.set_column(8, pa.field("received_at", pa.timestamp("ms", tz="UTC")),
                                table.column("received_at").cast(pa.timestamp("ms", tz="UTC")))

    def test_good_bars_pass_and_are_counted_across_batches(self):
        pq.write_table(self.bars_table(), self.folder / "bars_1m.parquet")
        result = readers.door_bars(self.folder / "bars_1m.parquet", batch_rows=2)
        self.assertEqual((result.records, result.passed), (5, 5))

    def test_a_column_of_the_wrong_type_halts(self):
        table = self.bars_table().set_column(7, "volume", pa.array(["100", "100", "100", "N/A", "100"]))
        pq.write_table(table, self.folder / "bars_1m.parquet")
        with self.assertRaisesRegex(readers.DoorHalt, r"bars_1m\.parquet.*volume"):
            readers.door_bars(self.folder / "bars_1m.parquet")

    def test_a_missing_column_halts(self):
        pq.write_table(self.bars_table().drop_columns(["close"]), self.folder / "bars_1m.parquet")
        with self.assertRaisesRegex(readers.DoorHalt, "close"):
            readers.door_bars(self.folder / "bars_1m.parquet")


class TestRealPack(unittest.TestCase):
    def test_every_record_of_the_seven_batch_files_passes(self):
        results = readers.run_door()
        report = readers.door_report(results).set_index("source_file")
        self.assertEqual(report["records"].to_dict(), {
            "exchange_calendar.csv": 129, "symbols.csv": 31, "symbol_history.csv": 3, "sim_runs.json": 4,
            "events.json": 62, "vendor_daily.csv": 10831, "bars_1m.parquet": 4276175})
        self.assertEqual(report["quarantined"].sum(), 0)
        self.assertTrue(readers.door_quarantine(results).empty)
        self.assertEqual(list(readers.door_quarantine(results).columns), readers.REJECT_COLUMNS)


class TestHandover(unittest.TestCase):
    def setUp(self):
        quarantine = readers._quarantine_frame([readers.quarantine_row("f", 1, RejectReason.SCHEMA_VIOLATION, "d", {})])
        self.refused = readers.DoorResult("f", readers.QUARANTINE, 3, quarantine, 0.0)
        self.clean = readers.DoorResult("f", readers.QUARANTINE, 3, readers._quarantine_frame([]), 0.0)

    def test_nothing_quarantined_hands_over_the_same_frame(self):
        frame = pd.DataFrame({"x": [1, 2, 3]})
        self.assertIs(readers.admitted(frame, self.clean, None), frame)

    def test_quarantined_rows_are_left_out_by_position_or_by_column(self):
        frame = pd.DataFrame({"x": [10, 20, 30]})
        self.assertEqual(readers.admitted(frame, self.refused, None)["x"].tolist(), [10, 30])
        bars = pd.DataFrame({"source_row": [2, 1, 0], "x": [30, 20, 10]})
        self.assertEqual(readers.admitted(bars, self.refused)["x"].tolist(), [30, 10])


class TestPipeline(FileTest):
    def test_a_broken_reference_file_stops_the_run_with_exit_code_1(self):
        self.write("exchange_calendar.csv", CALENDAR_HEADER + "2025-01-02,maybe,09:30,16:00,America/New_York,\n")
        errors = io.StringIO()
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(errors):
            code = pipeline.main(["--stage", "door", "--raw-dir", str(self.folder)])
        self.assertEqual(code, 1)
        self.assertIn("STOPPED by a contract: exchange_calendar.csv", errors.getvalue())


if __name__ == "__main__":
    unittest.main()
