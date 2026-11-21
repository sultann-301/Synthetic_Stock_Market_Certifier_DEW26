"""T13: M1 precedence, lossless rejects, completion, and database/Kafka recovery."""
from collections import Counter
import json
import os
import unittest
from unittest.mock import patch
import uuid

import sqlalchemy as sa

from marketsim_m2.config import RAW_DIR, KAFKA_BOOTSTRAP
from marketsim_m2.stream import consumer as worker
from marketsim_m2.stream.cleaning import clean_replay, references
from marketsim_m2.stream.producer import replay_records, replay


def bar(**changes):
    return dict(dict(run_id="RUN-2025A", ticker="ARVT", ts="2025-07-01 09:30:00",
                     open=10., high=11., low=9., close=10.5, volume=100,
                     received_at="2025-07-01T13:31:00Z"), **changes)


def messages(rows):
    return [dict(source_row=i, raw_payload=json.dumps(row)) for i, row in enumerate(rows)]


class CleaningTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.refs = references()

    def test_pack_accounting_and_one_reason(self):
        source, _ = replay_records(RAW_DIR / "stream_bars.json")
        items = [dict(source_row=i, raw_payload=v.decode()) for _, v, i in source]
        accepted, rejected = clean_replay(items, self.refs)
        self.assertEqual((len(accepted), len(rejected)), (1671, 142))
        self.assertEqual(Counter(rejected.reject_reason), {
            "DUPLICATE_BAR": 26, "MALFORMED_TIMESTAMP": 26, "UNKNOWN_RUN": 13,
            "UNKNOWN_SYMBOL": 11, "OUTSIDE_SESSION": 1, "INVALID_OHLC": 13,
            "INVALID_NUMERIC_RANGE": 13, "MISSING_REQUIRED_FIELD": 13,
            "UNPARSEABLE_RECORD": 13, "SCHEMA_VIOLATION": 13})
        self.assertEqual(set(accepted.source_row) | set(rejected.source_row), set(range(1813)))
        self.assertFalse(set(accepted.source_row) & set(rejected.source_row))
        for row in rejected.itertuples():
            self.assertEqual(row.raw_payload, items[row.source_row]["raw_payload"])
        self.assertEqual(len(accepted[accepted.security_id == "INDEX"]), 56)

    def test_earliest_arrival_wins_even_when_it_is_invalid(self):
        rows = messages([bar(received_at="2025-07-01T13:31:02Z"), bar(close=None)])
        accepted, rejected = clean_replay(rows, self.refs)
        self.assertTrue(accepted.empty)
        self.assertEqual(rejected.reject_reason.tolist(), ["DUPLICATE_BAR", "MISSING_REQUIRED_FIELD"])

    def test_receipt_parse_nulls_and_reason_priority(self):
        rows = messages([bar(received_at="bad"), bar(ticker="BELX", received_at=None),
                         bar(ticker="ZZZT", volume=-1), bar(high=8., volume=-1)])
        _, rejected = clean_replay(rows, self.refs)
        self.assertEqual(rejected.reject_reason.tolist(),
                         ["MALFORMED_TIMESTAMP", "MISSING_REQUIRED_FIELD", "UNKNOWN_SYMBOL", "INVALID_OHLC"])

    def test_late_bars_remain_flagged_not_watermark_rejected(self):
        accepted, rejected = clean_replay(messages([bar(received_at="2025-07-01T13:40:00Z")]), self.refs)
        self.assertTrue(rejected.empty)
        self.assertEqual(accepted.quality_flags.tolist(), ["LATE"])

    def test_repeated_source_position_stops_processing(self):
        rows = messages([bar()]) * 2
        with self.assertRaisesRegex(ValueError, "source_row"):
            clean_replay(rows, self.refs)


class DeliveryTests(unittest.TestCase):
    def test_offset_publication_follows_output_and_is_aborted_on_failure(self):
        from unittest.mock import Mock
        producer, consumer = Mock(), Mock()
        producer.flush.return_value = 0
        worker.publish(producer, consumer, [{"kind": "accepted", "key": "ARVT", "record": {}}], {0: 5})
        names = [call[0] for call in producer.mock_calls]
        self.assertLess(names.index("produce"), names.index("send_offsets_to_transaction"))
        self.assertLess(names.index("send_offsets_to_transaction"), names.index("commit_transaction"))
        producer.reset_mock()
        producer.flush.return_value = 1
        with self.assertRaises(RuntimeError):
            worker.publish(producer, consumer, [], {0: 5})
        producer.send_offsets_to_transaction.assert_not_called()
        producer.commit_transaction.assert_not_called()
        producer.abort_transaction.assert_called_once()

    def test_incomplete_replay_never_commits_progress(self):
        from unittest.mock import Mock
        consumer = Mock()
        message = Mock()
        message.error.return_value = None
        message.partition.return_value = 0
        message.offset.return_value = 0
        message.key.return_value = b"ARVT"
        message.value.return_value = json.dumps(bar()).encode()
        message.headers.return_value = [("source_row", b"0")]
        consumer.poll.side_effect = [message, None]
        with self.assertRaises(TimeoutError):
            worker.collect(consumer, idle_timeout=0)
        consumer.commit.assert_not_called()


@unittest.skipUnless(os.environ.get("T13_KAFKA_TEST") == "1", "set T13_KAFKA_TEST=1 with Kafka and T8 dimensions ready")
class RecoveryTests(unittest.TestCase):
    def test_database_commit_then_failure_then_restart(self):
        from confluent_kafka import Producer, Consumer, TopicPartition, OFFSET_BEGINNING
        from confluent_kafka.admin import AdminClient
        from marketsim_m2.stream.topics import ensure_topics

        prefix = "marketsim.t13-test-" + uuid.uuid4().hex
        raw, good, bad = prefix + ".raw", prefix + ".good", prefix + ".bad"
        ensure_topics((raw, good, bad))
        producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "enable.idempotence": True})
        replay(producer, topic=raw)
        db = worker.engine()
        reader = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": prefix,
                           "enable.auto.commit": False, "isolation.level": "read_committed"})
        try:
            with patch.object(worker, "CURATED_TOPIC", good), patch.object(worker, "REJECTED_TOPIC", bad):
                from marketsim_m2.warehouse.load import checksums
                tables = ["fact_bar_1m", "fact_rejected_record"]
                before = checksums(db, tables)
                real_upsert = worker.upsert

                def fail_after_bars(connection, table, frame, keys):
                    if table == "fact_rejected_record":
                        raise RuntimeError("simulated database failure")
                    frame = frame.copy()
                    frame["volume"] += 1  # Force a real change which the failed transaction must undo.
                    return real_upsert(connection, table, frame, keys)

                with patch.object(worker, "upsert", side_effect=fail_after_bars):
                    with self.assertRaisesRegex(RuntimeError, "database failure"):
                        worker.run(group=prefix, topic=raw, idle_timeout=3)
                self.assertEqual(checksums(db, tables), before)
                self.assertTrue(all(p.offset < 0 for p in reader.committed([TopicPartition(raw, p) for p in range(3)], timeout=10)))
                with patch.object(worker, "publish", side_effect=RuntimeError("simulated crash after database commit")):
                    with self.assertRaisesRegex(RuntimeError, "simulated crash"):
                        worker.run(group=prefix, topic=raw, idle_timeout=3)
                self.assertTrue(all(p.offset < 0 for p in reader.committed([TopicPartition(raw, p) for p in range(3)], timeout=10)))
                with patch.object(worker, "clean_replay", side_effect=AssertionError("must reuse saved results")):
                    result = worker.run(group=prefix, topic=raw, idle_timeout=3)
                self.assertEqual((result["accepted"], result["rejected"]), (1671, 142))
                offsets = reader.committed([TopicPartition(raw, p) for p in range(3)], timeout=10)
                self.assertEqual({p.partition: p.offset for p in offsets}, result["offsets_committed"])
                self.assertEqual(worker.run(group=prefix, topic=raw, idle_timeout=1), {"status": "no new replay"})
            reader.assign([TopicPartition(t, p, OFFSET_BEGINNING) for t in (good, bad) for p in range(3)])
            counts = Counter()
            import time
            deadline = time.monotonic() + 15
            while sum(counts.values()) < 1813 and time.monotonic() < deadline:
                item = reader.poll(0.5)
                if item is not None:
                    self.assertIsNone(item.error())
                    counts[item.topic()] += 1
            self.assertEqual(counts, {good: 1671, bad: 142})
            with db.connect() as connection:
                for table, expected in [("fact_bar_1m", 1671), ("fact_rejected_record", 142)]:
                    count = connection.execute(sa.text(f"SELECT count(*) FROM dw.{table} WHERE source_file='stream_bars.json'" )).scalar()
                    self.assertEqual(count, expected)
        finally:
            reader.close()
            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
            for future in admin.delete_topics([raw, good, bad]).values():
                future.result(30)
            for future in admin.delete_consumer_groups([prefix]).values():
                future.result(30)
            db.dispose()


if __name__ == "__main__":
    unittest.main()
