"""T15: watermark boundaries, reject priority, and independently checked window totals."""
import json
import os
from pathlib import Path
import time
import unittest
from unittest.mock import patch
import uuid

import sqlalchemy as sa

from marketsim_m2.stream.cleaning import clean_replay, references
from marketsim_m2.stream.windows import Watermark, five_minute_windows


def bar(minute, **changes):
    return dict(dict(run_id="RUN-2025A", ticker="ARVT", ts=f"2025-07-01 09:{minute:02d}:00",
                     open=10., high=12., low=9., close=11., volume=100,
                     received_at=f"2025-07-01T13:{minute + 1:02d}:00Z"), **changes)


def arrivals(rows, refs):
    clock = Watermark(refs)
    output = []
    for i, row in enumerate(rows):
        message = {"source_row": i, "raw_payload": json.dumps(row)}
        message["late_beyond_watermark"] = clock.observe(message)
        output.append(message)
    return output


class WindowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.refs = references()

    def test_cutoff_boundary_and_independent_tickers(self):
        messages = arrivals([bar(35), bar(34), bar(33), bar(30, ticker="BELX")], self.refs)
        self.assertEqual([m["late_beyond_watermark"] for m in messages], [False, False, True, False])
        accepted, rejected = clean_replay(messages, self.refs)
        self.assertEqual(len(accepted), 3)
        self.assertEqual(rejected.reject_reason.tolist(), ["LATE_BEYOND_WATERMARK"])

    def test_invalid_future_record_cannot_advance_clock(self):
        messages = arrivals([bar(30), bar(55, high=1.), bar(31)], self.refs)
        self.assertFalse(any(m["late_beyond_watermark"] for m in messages))
        _, rejected = clean_replay(messages, self.refs)
        self.assertEqual(rejected.reject_reason.tolist(), ["INVALID_OHLC"])

    def test_duplicate_priority_beats_watermark_and_earliest_copy_still_wins(self):
        messages = arrivals([bar(30), bar(35), bar(30, received_at="2025-07-01T13:39:00Z")], self.refs)
        self.assertTrue(messages[-1]["late_beyond_watermark"])
        accepted, rejected = clean_replay(messages, self.refs)
        self.assertEqual(len(accepted), 2)
        self.assertEqual(rejected.reject_reason.tolist(), ["DUPLICATE_BAR"])

    def test_five_minute_boundaries_and_ohlcv(self):
        messages = arrivals([bar(30, volume=100), bar(34, open=11., high=15., close=14., volume=200),
                             bar(35, volume=300), bar(31, volume=999)], self.refs)
        accepted, rejected = clean_replay(messages, self.refs)
        self.assertEqual(rejected.reject_reason.tolist(), ["LATE_BEYOND_WATERMARK"])
        windows = five_minute_windows(accepted)
        self.assertEqual(len(windows), 2)
        first, second = windows
        self.assertEqual([first[k] for k in ("open", "high", "low", "close", "volume", "bars")],
                         [10., 15., 9., 14., 300, 2])
        self.assertEqual(second["volume"], 300)
        self.assertEqual(first["window_end"], second["window_start"])
        self.assertEqual(sum(w["volume"] for w in windows), int(accepted.volume.sum()))

    def test_empty_curated_stream_has_no_windows(self):
        accepted, _ = clean_replay(arrivals([bar(30, high=1.)], self.refs), self.refs)
        self.assertEqual(five_minute_windows(accepted), [])


@unittest.skipUnless(os.environ.get("T15_KAFKA_TEST") == "1", "set T15_KAFKA_TEST=1 for the delayed-record Kafka proof")
class LiveWindowTests(unittest.TestCase):
    def test_delayed_source_record_windows_and_recovery(self):
        from confluent_kafka import Producer, Consumer, TopicPartition, OFFSET_BEGINNING
        from confluent_kafka.admin import AdminClient
        from marketsim_m2.config import RAW_DIR, KAFKA_BOOTSTRAP
        from marketsim_m2.stream import consumer as worker, windows
        from marketsim_m2.stream.producer import replay_records
        from marketsim_m2.stream.topics import ensure_topics
        from marketsim_m2.warehouse.load import checksums

        source, eos = replay_records(RAW_DIR / "stream_bars.json")
        accepted, _ = clean_replay([dict(source_row=i, raw_payload=v.decode()) for _, v, i in source])
        ticker = next(t for t, rows in accepted.groupby("ticker_as_traded", sort=True)
                      if {30, 31, 34, 35}.issubset(set(rows.bar_start_utc.dt.minute)))
        selected = []
        for minute in [30, 34, 35, 31]:
            row = accepted[(accepted.ticker_as_traded == ticker) &
                           (accepted.bar_start_utc.dt.minute == minute)].iloc[0]
            selected.append(source[int(row.source_row)])
        expected_volume = [sum(json.loads(v)["volume"] for _, v, _ in selected[:2]),
                           json.loads(selected[2][1])["volume"]]
        prefix = "marketsim.t15-test-" + uuid.uuid4().hex
        raw, good, bad, summary = [prefix + suffix for suffix in (".raw", ".good", ".bad", ".windows")]
        ensure_topics((raw, good, bad, summary))
        database = worker.engine()
        baseline = checksums(database, ["fact_bar_1m", "fact_rejected_record"])
        with database.begin() as connection:
            connection.exec_driver_sql(Path(worker.__file__).with_name("schema.sql").read_text())
            previous_records = list(connection.execute(sa.text("SELECT * FROM stream.watermarked_record")).mappings())
            previous_windows = list(connection.execute(sa.text("SELECT * FROM stream.window_5m")).mappings())
        reader, result = None, None
        try:
            producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "enable.idempotence": True})
            errors = []
            for key, value, position in selected:
                producer.produce(raw, key=key, value=value, headers={"source_row": str(position).encode()},
                                 on_delivery=lambda e, _: errors.append(str(e)) if e else None)
            self.assertEqual(producer.flush(30), 0)
            self.assertEqual(errors, [])
            for p in range(3):
                producer.produce(raw, key=b"__EOS__", value=eos, partition=p,
                                 on_delivery=lambda e, _: errors.append(str(e)) if e else None)
            self.assertEqual(producer.flush(30), 0)
            self.assertEqual(errors, [])
            with patch.object(windows, "BONUS_CURATED", good), patch.object(windows, "BONUS_REJECTED", bad), patch.object(windows, "WINDOW_TOPIC", summary):
                with patch.object(worker, "publish", side_effect=RuntimeError("stop after optional database commit")):
                    with self.assertRaisesRegex(RuntimeError, "optional database commit"):
                        worker.run(group=prefix, topic=raw, watermark=True)
                with patch.object(worker, "clean_replay", side_effect=AssertionError("must reuse journal")):
                    result = worker.run(group=prefix, topic=raw, watermark=True)
                self.assertEqual([result[k] for k in ("received", "accepted", "rejected", "late_beyond_watermark", "windows")],
                                 [4, 3, 1, 1, 2])
            reader = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": prefix + ".reader",
                               "enable.auto.commit": False, "isolation.level": "read_committed"})
            reader.assign([TopicPartition(t, p, OFFSET_BEGINNING) for t in (good, bad, summary) for p in range(3)])
            received = {good: [], bad: [], summary: []}
            deadline = time.monotonic() + 15
            while sum(map(len, received.values())) < 6 and time.monotonic() < deadline:
                item = reader.poll(0.5)
                if item is not None:
                    self.assertIsNone(item.error())
                    received[item.topic()].append(json.loads(item.value()))
            self.assertEqual([len(received[t]) for t in (good, bad, summary)], [3, 1, 2])
            self.assertEqual(received[bad][0]["reject_reason"], "LATE_BEYOND_WATERMARK")
            self.assertEqual(received[bad][0]["raw_payload"], selected[-1][1].decode())
            totals = [w["volume"] for w in sorted(received[summary], key=lambda w: w["window_start"])]
            self.assertEqual(totals, expected_volume)
            self.assertEqual(checksums(database, ["fact_bar_1m", "fact_rejected_record"]), baseline)
            if os.environ.get("T15_EVIDENCE"):
                Path(os.environ["T15_EVIDENCE"]).write_text(json.dumps({
                    "ticker": ticker, "arrival_minutes": [30, 34, 35, 31], "source_rows": [i for _, _, i in selected],
                    "result": result, "window_volumes": totals, "independent_expected_volumes": expected_volume,
                    "late_reason": received[bad][0]["reject_reason"], "baseline_unchanged": True,
                    "recovery_reused_saved_results": True}, indent=2) + "\n")
        finally:
            if reader is not None:
                reader.close()
            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
            for future in admin.delete_topics([raw, good, bad, summary]).values():
                future.result(30)
            for future in admin.delete_consumer_groups([prefix]).values():
                future.result(30)
            with database.begin() as connection:
                connection.execute(sa.text("DELETE FROM stream.watermarked_record"))
                connection.execute(sa.text("DELETE FROM stream.window_5m"))
                for row in previous_records:
                    params = dict(row, record=json.dumps(row["record"]))
                    connection.execute(sa.text("INSERT INTO stream.watermarked_record VALUES "
                        "(:source_file,:source_row,:kind,:reason,CAST(:record AS jsonb))"), params)
                for row in previous_windows:
                    params = dict(row, record=json.dumps(row["record"]))
                    connection.execute(sa.text("INSERT INTO stream.window_5m VALUES "
                        "(:run_id,:security_id,:window_start,CAST(:record AS jsonb))"), params)
            database.dispose()


if __name__ == "__main__":
    unittest.main()
