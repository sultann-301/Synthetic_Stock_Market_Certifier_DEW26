"""T26 fix: the consumer waits, for a bounded time, while a fresh Kafka broker's coordinator is not ready.

On a brand-new broker the first group request creates __consumer_offsets and is answered NOT_COORDINATOR until it is
loaded; T26's clean start stopped there. These tests need no Kafka: a stand-in call raises Kafka's own errors, and a
fake clock replaces waiting. They need the confluent_kafka library (skipped where it cannot load).
"""
import importlib.util
import unittest
from pathlib import Path

HAS_KAFKA = importlib.util.find_spec("confluent_kafka") is not None


class FakeClock:
    def __init__(self):
        self.now, self.pauses = 0.0, []

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.pauses.append(seconds)
        self.now += seconds


@unittest.skipUnless(HAS_KAFKA, "confluent_kafka cannot load here; run the tests in the workbench")
class TestRetryUntilReady(unittest.TestCase):
    def setUp(self):
        from confluent_kafka import KafkaError, KafkaException

        from marketsim_m2.stream import consumer

        self.KafkaError, self.KafkaException, self.consumer = KafkaError, KafkaException, consumer
        self.clock = FakeClock()

    def calls(self, *codes, result="offsets"):
        """A call that raises Kafka errors with these codes, one per attempt, then returns result."""
        codes = list(codes)
        attempts = []

        def call():
            attempts.append(1)
            if codes:
                raise self.KafkaException(self.KafkaError(codes.pop(0)))
            return result
        return call, attempts

    def retry(self, call, wait_s=60):
        return self.consumer.retry_until_ready(call, "test", wait_s=wait_s, sleep=self.clock.sleep, clock=self.clock)

    def test_not_ready_answers_are_asked_again(self):
        """The T26 failure: NOT_COORDINATOR, then the coordinator loading, then the answer."""
        call, attempts = self.calls(self.KafkaError.NOT_COORDINATOR, self.KafkaError.COORDINATOR_LOAD_IN_PROGRESS,
                                    self.KafkaError.COORDINATOR_NOT_AVAILABLE)
        self.assertEqual(self.retry(call), "offsets")
        self.assertEqual(len(attempts), 4)
        self.assertEqual(self.clock.pauses, [0.5, 1.0, 2.0])  # growing pauses

    def test_ready_at_once_means_no_wait(self):
        call, attempts = self.calls()
        self.assertEqual(self.retry(call), "offsets")
        self.assertEqual((len(attempts), self.clock.pauses), (1, []))

    def test_any_other_error_stops_at_once(self):
        for code in (self.KafkaError.UNKNOWN_TOPIC_OR_PART, self.KafkaError.GROUP_AUTHORIZATION_FAILED,
                     self.KafkaError._TRANSPORT):
            with self.subTest(code=code):
                call, attempts = self.calls(code)
                with self.assertRaises(self.KafkaException) as raised:
                    self.retry(call)
                self.assertEqual(raised.exception.args[0].code(), code)
                self.assertEqual(len(attempts), 1)

    def test_a_fatal_error_is_not_retried(self):
        def call():
            raise self.KafkaException(self.KafkaError(self.KafkaError.NOT_COORDINATOR, fatal=True))
        with self.assertRaises(self.KafkaException):
            self.retry(call)
        self.assertEqual(self.clock.pauses, [])

    def test_the_wait_is_bounded(self):
        """A coordinator that never becomes ready: the original error comes back once the time is up."""
        call, attempts = self.calls(*[self.KafkaError.NOT_COORDINATOR] * 1000)
        with self.assertRaises(self.KafkaException) as raised:
            self.retry(call, wait_s=60)
        self.assertEqual(raised.exception.args[0].code(), self.KafkaError.NOT_COORDINATOR)
        self.assertLessEqual(sum(self.clock.pauses), 60)
        self.assertLessEqual(max(self.clock.pauses), 8.0)
        self.assertGreater(len(attempts), 5)


class TestTheConsumerUsesIt(unittest.TestCase):
    def test_both_startup_calls_are_wrapped(self):
        """The offsets request that failed in T26, and the transactional producer's set-up right after it."""
        source = (Path(__file__).resolve().parents[1] / "marketsim_m2" / "stream" / "consumer.py").read_text(encoding="utf-8")
        self.assertIn("retry_until_ready(lambda: consumer.committed(partitions, timeout=30)", source)
        self.assertIn("retry_until_ready(lambda: producer.init_transactions(30)", source)
        self.assertNotIn("committed = consumer.committed(", source)


if __name__ == "__main__":
    unittest.main()
