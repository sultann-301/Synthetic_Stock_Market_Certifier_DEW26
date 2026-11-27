"""T12: lossless replay, delivery failures, and optional real Kafka round trip."""
import json
import os
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
import uuid

from marketsim_m2.config import KAFKA_BOOTSTRAP, RAW_DIR
from marketsim_m2.stream.producer import main, replay, replay_records
from marketsim_m2.stream.topics import PARTITIONS, check_topics, ensure_topics, wait_for_topics


class FakeProducer:
    def __init__(self, error=None, pending=0, full=False):
        self.sent = []
        self.sent_at = []
        self.error, self.pending, self.full = error, pending, full

    def produce(self, topic, **kwargs):
        if self.full:
            self.full = False
            raise BufferError("queue full")
        partition = kwargs.get("partition", 0)
        self.sent.append(kwargs)
        self.sent_at.append(time.monotonic())
        kwargs["on_delivery"](self.error, SimpleNamespace(partition=lambda: partition))

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        return self.pending


class ProducerTests(unittest.TestCase):
    def setUp(self):
        self.now = 0.0

        def sleep(seconds):
            self.now += seconds

        self.enterContext(patch("marketsim_m2.stream.producer.time.monotonic", side_effect=lambda: self.now))
        self.enterContext(patch("marketsim_m2.stream.producer.time.sleep", side_effect=sleep))

    def test_pack_payloads_keys_and_source_order(self):
        path = RAW_DIR / "stream_bars.json"
        original = json.loads(path.read_text())
        messages, eos = replay_records(path)
        self.assertEqual(len(messages), 1813)
        self.assertEqual(json.loads(eos), original[-1])
        broken = 0
        for (key, value, index), row in zip(messages, original):
            if isinstance(row, str):
                broken += 1
                self.assertEqual(value.decode(), row)
                self.assertNotEqual(key, b"__unparseable__")
            else:
                self.assertEqual(json.loads(value), row)
                self.assertEqual(key.decode(), row["ticker"])
        self.assertEqual([m[2] for m in messages], list(range(1813)))
        self.assertEqual(broken, 13)

    def test_confirmed_replay_has_one_end_marker_per_partition(self):
        producer = FakeProducer()
        result = replay(producer)
        self.assertEqual(result["delivered"], 1816)
        self.assertEqual(result["source_records"], 1814)
        self.assertEqual([m["partition"] for m in producer.sent[-3:]], [0, 1, 2])
        self.assertTrue(all(json.loads(m["value"])["event_type"] == "EOS" for m in producer.sent[-3:]))

    def test_default_rate_preserves_records_and_paces_only_data(self):
        producer = FakeProducer()
        result = replay(producer)
        expected, _ = replay_records(RAW_DIR / "stream_bars.json")
        self.assertEqual(result["rate"], 100)
        for position, ((key, value, index), sent) in enumerate(zip(expected, producer.sent)):
            self.assertAlmostEqual(producer.sent_at[position], position / 100)
            self.assertEqual((sent["key"], sent["value"], sent["headers"]),
                             (key, value, {"source_row": str(index).encode()}))
        self.assertEqual(producer.sent_at[-3:], [producer.sent_at[1812]] * 3)

    def test_custom_rate_does_not_burst_after_backpressure(self):
        clock = self

        class SlowProducer(FakeProducer):
            def poll(self, timeout):
                if len(self.sent) == 1:
                    clock.now += 0.5

        producer = SlowProducer()
        self.assertEqual(replay(producer, rate=10)["rate"], 10)
        self.assertAlmostEqual(producer.sent_at[1], 0.6)
        for earlier, later in zip(producer.sent_at[:1812], producer.sent_at[1:1813]):
            self.assertGreaterEqual(later - earlier + 1e-12, 0.1)

    def test_invalid_rates_send_nothing_and_cli_rejects_before_kafka_setup(self):
        for rate in (0, -1, float("nan"), float("inf"), -float("inf")):
            with self.subTest(rate=rate):
                producer = FakeProducer()
                with self.assertRaisesRegex(ValueError, "rate"):
                    replay(producer, rate=rate)
                self.assertEqual(producer.sent, [])
        with patch("marketsim_m2.stream.producer.ensure_topics") as setup, patch("sys.stderr"):
            with self.assertRaises(SystemExit) as error:
                main(["--rate", "0"])
            self.assertEqual(error.exception.code, 2)
            setup.assert_not_called()

    def test_cli_passes_custom_rate(self):
        with patch.dict("sys.modules", {"confluent_kafka": SimpleNamespace(Producer=Mock())}), \
                patch("marketsim_m2.stream.producer.ensure_topics"), \
                patch("marketsim_m2.stream.producer.replay", return_value={}) as send, patch("builtins.print"):
            main(["--rate", "10"])
        self.assertEqual(send.call_args.kwargs["rate"], 10)

    def test_failed_delivery_does_not_send_eos(self):
        producer = FakeProducer(error="broker refused")
        with self.assertRaisesRegex(RuntimeError, "delivery failed"):
            replay(producer)
        self.assertFalse(any(m["key"] == b"__EOS__" for m in producer.sent))

    def test_unflushed_messages_do_not_send_eos(self):
        producer = FakeProducer(pending=1)
        with self.assertRaisesRegex(RuntimeError, "Replay incomplete"):
            replay(producer)
        self.assertEqual(len(producer.sent), 1813)

    def test_temporary_full_queue_is_retried_without_loss(self):
        producer = FakeProducer(full=True)
        self.assertEqual(replay(producer)["delivered"], 1816)

    def test_permanently_full_queue_times_out(self):
        class FullProducer(FakeProducer):
            def produce(self, *args, **kwargs):
                raise BufferError("full")
        with self.assertRaises(TimeoutError):
            replay(FullProducer(), timeout=0)

    def test_invalid_envelope_sends_nothing(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "stream.json"
            eos = {"event_type": "EOS", "ts": "2025-07-01 10:30:00", "producer_id": "test"}
            for rows in [[], {}, [{}], [eos, eos]]:
                path.write_text(json.dumps(rows))
                producer = FakeProducer()
                with self.assertRaises(ValueError):
                    replay(producer, path)
                self.assertEqual(producer.sent, [])

    def test_unrecoverable_key_preserves_payload(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "stream.json"
            path.write_text(json.dumps(["broken", {"event_type": "EOS", "ts": "end", "producer_id": "test"}]))
            messages, _ = replay_records(path)
            self.assertEqual(messages, [(b"__unparseable__", b"broken", 0)])

    def test_topic_layout_is_checked(self):
        topic = SimpleNamespace(error=None, partitions={i: SimpleNamespace(replicas=[1]) for i in range(3)})
        metadata = SimpleNamespace(topics={"test": topic})
        self.assertEqual(check_topics(metadata, ("test",)), {"test": 3})
        topic.partitions.pop(2)
        with self.assertRaisesRegex(RuntimeError, "3 partitions"):
            check_topics(metadata, ("test",))
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            check_topics(metadata, ("missing",))

    def test_new_topic_metadata_is_waited_for_but_wrong_layout_is_not_accepted(self):
        from unittest.mock import Mock, patch
        topic = SimpleNamespace(error=None, partitions={i: SimpleNamespace(replicas=[1]) for i in range(3)})
        ready = SimpleNamespace(topics={"new": topic})
        admin = Mock()
        admin.list_topics.side_effect = [SimpleNamespace(topics={}), ready]
        with patch("marketsim_m2.stream.topics.time.sleep"):
            self.assertEqual(wait_for_topics(admin, ("new",)), {"new": 3})
        admin.list_topics.side_effect = None
        admin.list_topics.return_value = SimpleNamespace(topics={})
        with self.assertRaisesRegex(RuntimeError, "unavailable"):
            wait_for_topics(admin, ("new",), timeout=0)
        topic.partitions.pop(2)
        admin.list_topics.return_value = ready
        with self.assertRaisesRegex(RuntimeError, "3 partitions"):
            wait_for_topics(admin, ("new",))


@unittest.skipUnless(os.environ.get("T12_KAFKA_TEST") == "1", "set T12_KAFKA_TEST=1 for the live Kafka test")
class KafkaRoundTripTests(unittest.TestCase):
    def test_all_messages_order_and_partition_end_markers(self):
        from confluent_kafka import Consumer, Producer, TopicPartition, OFFSET_BEGINNING
        from confluent_kafka.admin import AdminClient

        topic = "marketsim.t12-test-" + uuid.uuid4().hex
        ensure_topics((topic,))
        consumer = None
        try:
            self.assertEqual(ensure_topics((topic,)), {topic: PARTITIONS})
            producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "enable.idempotence": True,
                                 "acks": "all", "message.timeout.ms": 30000})
            began = time.monotonic()
            result = replay(producer, topic=topic)
            elapsed = time.monotonic() - began
            self.assertEqual(result["delivered"], 1816)
            self.assertGreaterEqual(elapsed, 1812 / result["rate"])
            consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": topic,
                                 "enable.auto.commit": False, "allow.auto.create.topics": False})
            consumer.assign([TopicPartition(topic, i, OFFSET_BEGINNING) for i in range(PARTITIONS)])
            expected, eos = replay_records(RAW_DIR / "stream_bars.json")
            seen, ended, keys, last = set(), set(), {}, {}
            deadline = time.monotonic() + 45
            while len(ended) < PARTITIONS and time.monotonic() < deadline:
                message = consumer.poll(1)
                if message is None:
                    continue
                self.assertIsNone(message.error())
                partition = message.partition()
                self.assertNotIn(partition, ended)
                if message.key() == b"__EOS__":
                    self.assertEqual(message.value(), eos)
                    ended.add(partition)
                    continue
                index = int(dict(message.headers())["source_row"])
                self.assertNotIn(index, seen)
                self.assertGreater(index, last.get(partition, -1))
                last[partition] = index
                self.assertEqual((message.key(), message.value(), index), expected[index])
                self.assertEqual(keys.setdefault(message.key(), partition), partition)
                seen.add(index)
            self.assertEqual(ended, {0, 1, 2})
            self.assertEqual(seen, set(range(1813)))
            print(json.dumps({"rate": result["rate"], "replay_seconds": round(elapsed, 3),
                              "data_messages_verified": len(seen), "end_markers_verified": len(ended)}))
        finally:
            if consumer is not None:
                consumer.close()
            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
            admin.delete_topics([topic])[topic].result(30)


if __name__ == "__main__":
    unittest.main()
