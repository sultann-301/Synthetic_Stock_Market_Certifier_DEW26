"""T14: finish producing before starting a fresh group, then restart that group."""
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import time
import unittest
from unittest.mock import patch
import uuid

import sqlalchemy as sa

from marketsim_m2.config import KAFKA_BOOTSTRAP
from marketsim_m2.stream import consumer as worker
from marketsim_m2.stream.producer import replay
from marketsim_m2.stream.topics import ensure_topics
from marketsim_m2.warehouse.load import checksums


@unittest.skipUnless(os.environ.get("T14_KAFKA_TEST") == "1",
                     "set T14_KAFKA_TEST=1 with Kafka and T8 dimensions ready")
class LateStartTests(unittest.TestCase):
    def test_retained_replay_and_restart(self):
        from confluent_kafka import Consumer, Producer, TopicPartition, OFFSET_BEGINNING
        from confluent_kafka.admin import AdminClient

        prefix = "marketsim.t14-test-" + uuid.uuid4().hex
        raw, good, bad = prefix + ".raw", prefix + ".good", prefix + ".bad"
        topics = (raw, good, bad)
        ensure_topics(topics)
        db, reader, session_id = worker.engine(), None, None
        report, probes = {}, []
        try:
            producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "enable.idempotence": True})
            sent = replay(producer, topic=raw)
            finished = datetime.now(timezone.utc).isoformat()
            # No consumer or consumer group existed while the replay was being sent.
            reader = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": prefix,
                               "enable.auto.commit": False, "isolation.level": "read_committed"})

            def ends(topic):
                return {p: reader.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
                        for p in range(3)}

            partitions = [TopicPartition(raw, p) for p in range(3)]
            before = {p.partition: p.offset for p in reader.committed(partitions, timeout=10)}
            self.assertTrue(all(offset < 0 for offset in before.values()))
            retained, settle = ends(raw), time.monotonic() + 15
            while sum(retained.values()) < 1816 and time.monotonic() < settle:  # under load, a partition's last
                time.sleep(0.5)                                                  # marker can show a moment late
                retained = ends(raw)
            self.assertEqual(sum(retained.values()), 1816)

            def fresh_group_reads(reset):
                """Messages a brand-new group reads from the finished topic when it subscribes normally, so
                that Kafka's auto.offset.reset alone decides where a group without committed offsets starts."""
                group = f"{prefix}-{reset}"
                probe = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": group,
                                  "auto.offset.reset": reset, "enable.auto.commit": False})
                probes.append(group)
                try:
                    probe.subscribe([raw])
                    seen, quiet_until = 0, time.monotonic() + 10
                    while time.monotonic() < quiet_until:
                        message = probe.poll(0.5)
                        if message is not None and not message.error():
                            seen += 1
                            quiet_until = time.monotonic() + 3  # keep reading while messages keep arriving
                    return seen
                finally:
                    probe.close()

            # What auto_offset_reset does when the consumer starts after the producer has finished: with
            # earliest a new group reads everything retained; with latest (Kafka's default) it reads nothing.
            reset_reads = {reset: fresh_group_reads(reset) for reset in ("earliest", "latest")}
            self.assertEqual(reset_reads, {"earliest": 1816, "latest": 0})
            session_id = hashlib.sha256(json.dumps([prefix, raw, sorted(retained.items())]).encode()).hexdigest()
            started = datetime.now(timezone.utc).isoformat()
            self.assertGreaterEqual(started, finished)
            with patch.object(worker, "CURATED_TOPIC", good), patch.object(worker, "REJECTED_TOPIC", bad):
                first = worker.run(group=prefix, topic=raw, idle_timeout=3)
                self.assertEqual((first["received"], first["accepted"], first["rejected"]), (1813, 1671, 142))
                self.assertEqual(first["offsets_committed"], retained)
                committed = {p.partition: p.offset for p in reader.committed(partitions, timeout=10)}
                self.assertEqual(committed, retained)
                tables = ["fact_bar_1m", "fact_rejected_record"]
                database_before = checksums(db, tables)
                output_before = {t: ends(t) for t in (good, bad)}
                second = worker.run(group=prefix, topic=raw, idle_timeout=1)
                self.assertEqual(second, {"status": "no new replay"})
                self.assertEqual(checksums(db, tables), database_before)
                self.assertEqual({t: ends(t) for t in (good, bad)}, output_before)
                self.assertEqual({p.partition: p.offset for p in reader.committed(partitions, timeout=10)}, committed)

            # Read only committed outputs, including the rejects, rather than trusting the summary.
            reader.assign([TopicPartition(t, p, OFFSET_BEGINNING) for t in (good, bad) for p in range(3)])
            deadline = time.monotonic() + 15
            counts, positions = {good: 0, bad: 0}, set()
            while sum(counts.values()) < 1813 and time.monotonic() < deadline:
                message = reader.poll(0.5)
                if message is None:
                    continue
                self.assertIsNone(message.error())
                record = json.loads(message.value())
                self.assertNotIn(record["source_row"], positions)
                positions.add(record["source_row"])
                counts[message.topic()] += 1
            self.assertEqual(counts, {good: 1671, bad: 142})
            self.assertEqual(positions, set(range(1813)))
            report = {
                "producer_finished_utc": finished, "consumer_started_utc": started,
                "producer_completed_before_consumer": True,
                "source_records": sent["source_records"], "kafka_messages_retained": sum(retained.values()),
                "fresh_group_offsets": before, "retained_end_offsets": retained,
                "auto_offset_reset": {
                    "new_group_reads_with_earliest": reset_reads["earliest"],
                    "new_group_reads_with_latest": reset_reads["latest"],
                    "meaning": "a group with no committed offsets starts where auto.offset.reset says: earliest "
                               "reads every retained message, latest (Kafka's default) only messages sent after it "
                               "joins, so none after a finished replay. The T13 consumer therefore uses earliest.",
                },
                "committed_offsets_after_first_run": committed,
                "accepted_read_back": counts[good], "rejected_read_back": counts[bad],
                "all_source_rows_accounted_for": True, "restart": second,
                "restart_database_unchanged": True, "restart_outputs_unchanged": True,
                "restart_offsets_unchanged": True,
            }
        finally:
            if reader is not None:
                reader.close()
            admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
            for future in admin.delete_topics(list(topics)).values():
                future.result(30)
            groups = ([prefix] if reader is not None else []) + probes
            if groups:
                for group, future in admin.delete_consumer_groups(groups).items():
                    try:
                        future.result(30)
                    except Exception as error:  # a group that never committed an offset may not exist: nothing to clean
                        if "GROUP_ID_NOT_FOUND" not in str(error):
                            raise
            if session_id:
                with db.begin() as connection:
                    if connection.execute(sa.text("SELECT to_regclass('stream.completed_session')")).scalar():
                        connection.execute(sa.text("DELETE FROM stream.completed_session WHERE session_id=:id"),
                                           {"id": session_id})
            db.dispose()
        report["temporary_topics_group_and_journal_removed"] = True
        if os.environ.get("T14_EVIDENCE"):
            path = Path(os.environ["T14_EVIDENCE"])
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    unittest.main()
