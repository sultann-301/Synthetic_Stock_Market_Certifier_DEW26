"""T13: bounded session consumer, durable database results and atomic Kafka progress."""
import hashlib
import json
from pathlib import Path
import sys
import time

import sqlalchemy as sa

from marketsim_m2.config import KAFKA_BOOTSTRAP
from marketsim_m2.contracts.records import EndOfStreamRecord
from marketsim_m2.warehouse import engine
from marketsim_m2.warehouse.load import upsert
from .cleaning import SOURCE, clean_replay, output_records
from .topics import RAW_TOPIC, CURATED_TOPIC, REJECTED_TOPIC, PARTITIONS, ensure_topics

GROUP = "marketsim-t13"

# T26: a brand-new broker creates its internal topics (__consumer_offsets, __transaction_state) on the first group
# or transactional request, and answers "not coordinator" until they are loaded. The health check only proves the
# broker answers, so the first consumer on a fresh stack can arrive too early. These calls are retried for a bounded
# time on exactly those "not ready yet" answers; any other error still stops the run at once (decision M2-T26-4).
COORDINATOR_WAIT_S = 60


def _not_ready_codes() -> set:
    from confluent_kafka import KafkaError

    return {KafkaError.NOT_COORDINATOR, KafkaError.COORDINATOR_LOAD_IN_PROGRESS, KafkaError.COORDINATOR_NOT_AVAILABLE}


def retry_until_ready(call, what: str, wait_s: float = COORDINATOR_WAIT_S, sleep=time.sleep, clock=time.monotonic):
    """call(), retried with growing pauses (0.5 s, 1 s, 2 s ... at most 8 s) while Kafka's coordinator is not ready.

    Only NOT_COORDINATOR, COORDINATOR_LOAD_IN_PROGRESS and COORDINATOR_NOT_AVAILABLE are retried, and only until
    wait_s has passed; a fatal error, any other error, or the deadline raises the error as it came. Offsets are
    never reset or skipped: the call is simply asked again.
    """
    from confluent_kafka import KafkaException

    deadline = clock() + wait_s
    pause, attempt = 0.5, 0
    while True:
        try:
            return call()
        except KafkaException as error:
            kafka_error = error.args[0] if error.args else None
            code = kafka_error.code() if hasattr(kafka_error, "code") else None
            fatal = bool(kafka_error.fatal()) if hasattr(kafka_error, "fatal") else False
            if fatal or code not in _not_ready_codes() or clock() + pause > deadline:
                raise
            attempt += 1
            print(f"Kafka is not ready for {what} ({kafka_error.name()}): asking again in {pause:g} s "
                  f"(attempt {attempt})", file=sys.stderr, flush=True)
            sleep(pause)
            pause = min(pause * 2, 8.0)


def collect(consumer, topic=RAW_TOPIC, idle_timeout=30, max_messages=10000, watermark=None):
    from confluent_kafka import TopicPartition

    messages, ends, marker = [], {}, None
    deadline = time.monotonic() + idle_timeout
    while len(ends) < PARTITIONS:
        message = consumer.poll(0.5)
        if message is None:
            if time.monotonic() < deadline:
                continue
            if not messages and not ends:
                return None
            raise TimeoutError("Replay incomplete: waiting for all partition end markers; offsets unchanged")
        if message.error():
            raise RuntimeError(str(message.error()))
        deadline = time.monotonic() + idle_timeout
        partition = message.partition()
        if partition in ends:
            raise RuntimeError("Received data after a paused partition's EOS")
        if message.key() == b"__EOS__":
            current = json.loads(message.value())
            EndOfStreamRecord.model_validate(current)
            if marker is not None and current != marker:
                raise ValueError("Partition end markers disagree")
            marker = current
            ends[partition] = message.offset() + 1
            consumer.pause([TopicPartition(topic, partition)])
        else:
            headers = dict(message.headers() or [])
            try:
                position = int(headers["source_row"])
                if position < 0:
                    raise ValueError("negative position")
            except (KeyError, TypeError, ValueError) as error:
                raise ValueError("Missing or invalid T12 source_row header; offsets unchanged") from error
            payload = message.value()
            if payload is None:
                raise ValueError("Unexpected Kafka tombstone; offsets unchanged")
            messages.append({"source_row": position, "raw_payload": payload.decode("utf-8"),
                             "partition": partition, "offset": message.offset()})
            if watermark is not None:
                messages[-1]["late_beyond_watermark"] = watermark.observe(messages[-1])
            if len(messages) > max_messages:
                raise ValueError("Replay exceeds the finite-session buffer limit; offsets unchanged")
    return messages, ends


def save_results(connection, messages, ends, group=GROUP, topic=RAW_TOPIC, watermark=False):
    """Caller owns the transaction: facts and recovery journal commit together."""
    identity = json.dumps([group, topic, sorted(ends.items())] + (["watermark-v1"] if watermark else []))
    session_id = hashlib.sha256(identity.encode()).hexdigest()
    fingerprint = hashlib.sha256(json.dumps(sorted(messages, key=lambda m: m["source_row"]),
                                           sort_keys=True).encode()).hexdigest()
    old = connection.execute(sa.text("SELECT input_hash, results FROM stream.completed_session WHERE session_id=:id"),
                             {"id": session_id}).first()
    if old:
        if old.input_hash != fingerprint:
            raise ValueError("Kafka offsets were reused with different data; use a new consumer group")
        return old.results
    accepted, rejected = clean_replay(messages)
    if not watermark and not accepted.empty:
        conflicts = connection.execute(sa.text("SELECT count(*) FROM dw.fact_bar_1m "
            "WHERE bar_id = ANY(:ids) AND source_file <> :source"),
            {"ids": accepted["bar_id"].tolist(), "source": SOURCE}).scalar()
        if conflicts:
            raise ValueError("Stream would overwrite a batch bar; transaction cancelled")
    for table, frame, keys in [("fact_bar_1m", accepted, ["bar_id"]),
                               ("fact_rejected_record", rejected, ["source_file", "source_row"])]:
        if not watermark and not frame.empty:
            upsert(connection, table, frame, keys)
    results = output_records(accepted, rejected)
    if watermark:
        from .windows import five_minute_windows

        # These tables hold the latest optional replay, not the baseline warehouse facts.
        connection.execute(sa.text("DELETE FROM stream.watermarked_record"))
        connection.execute(sa.text("DELETE FROM stream.window_5m"))
        if results:
            connection.execute(sa.text("INSERT INTO stream.watermarked_record "
                "(source_file,source_row,kind,reason,record) VALUES (:source,:row,:kind,:reason,CAST(:record AS jsonb))"),
                [{"source": r["record"]["source_file"], "row": r["record"]["source_row"], "kind": r["kind"],
                  "reason": r["record"].get("reject_reason"), "record": json.dumps(r["record"])} for r in results])
        windows = five_minute_windows(accepted)
        if windows:
            connection.execute(sa.text("INSERT INTO stream.window_5m (run_id,security_id,window_start,record) "
                "VALUES (:run,:security,:start,CAST(:record AS jsonb))"),
                [{"run": w["run_id"], "security": w["security_id"], "start": w["window_start"],
                  "record": json.dumps(w)} for w in windows])
        results.extend({"kind": "window", "key": w["ticker_as_traded"], "record": w} for w in windows)
    connection.execute(sa.text("INSERT INTO stream.completed_session (session_id,input_hash,results) "
                               "VALUES (:id,:hash,CAST(:results AS jsonb))"),
                       {"id": session_id, "hash": fingerprint, "results": json.dumps(results)})
    return results


def publish(producer, consumer, results, ends, topic=RAW_TOPIC, watermark=False):
    """Kafka output and consumed offsets become visible together to read_committed readers."""
    from confluent_kafka import TopicPartition

    errors = []
    producer.begin_transaction()
    try:
        for result in results:
            if watermark:
                from .windows import BONUS_CURATED, BONUS_REJECTED, WINDOW_TOPIC
                destination = {"accepted": BONUS_CURATED, "rejected": BONUS_REJECTED,
                               "window": WINDOW_TOPIC}[result["kind"]]
            else:
                destination = CURATED_TOPIC if result["kind"] == "accepted" else REJECTED_TOPIC
            deadline = time.monotonic() + 30
            while True:
                try:
                    producer.produce(destination, key=result["key"].encode(),
                                     value=json.dumps(result["record"]).encode(),
                                     on_delivery=lambda error, _: errors.append(str(error)) if error else None)
                    producer.poll(0)
                    break
                except BufferError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("Output queue stayed full")
                    producer.poll(0.1)
        if producer.flush(30) or errors:
            raise RuntimeError(f"Output delivery incomplete: {errors[:3]}")
        producer.send_offsets_to_transaction([TopicPartition(topic, p, offset) for p, offset in ends.items()],
                                             consumer.consumer_group_metadata(), 30)
        producer.commit_transaction(30)
    except Exception:
        producer.abort_transaction(30)
        raise


def run(group=None, topic=RAW_TOPIC, idle_timeout=30, watermark=False):
    from confluent_kafka import Consumer, Producer, TopicPartition

    group = group or ("marketsim-t15" if watermark else GROUP)
    ensure_topics()
    clock = None
    if watermark:
        from .windows import Watermark, BONUS_CURATED, BONUS_REJECTED, WINDOW_TOPIC
        ensure_topics((BONUS_CURATED, BONUS_REJECTED, WINDOW_TOPIC))
        clock = Watermark()
    database = engine()
    consumer = None
    try:
        with database.connect() as connection:
            locked = connection.execute(sa.text("SELECT pg_try_advisory_lock(hashtext('marketsim-t13'))")).scalar()
            connection.commit()
            if not locked:
                raise RuntimeError("Another T13 consumer is active")
            try:
                with connection.begin():
                    connection.exec_driver_sql(Path(__file__).with_name("schema.sql").read_text())
                    if not connection.execute(sa.text("SELECT count(*) FROM dw.source_file_catalog "
                                                       "WHERE source_file=:source"), {"source": SOURCE}).scalar():
                        raise RuntimeError("Run T8's dimension/catalogue load before T13")
                # auto.offset.reset decides where a group without committed offsets starts: earliest, so a
                # consumer started after the producer finished still reads every retained message (Kafka's
                # default, latest, would read none of them; tests/test_late_start.py shows both).
                consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": group,
                                     "auto.offset.reset": "earliest",
                                     "enable.auto.commit": False, "enable.auto.offset.store": False,
                                     "isolation.level": "read_committed", "allow.auto.create.topics": False})
                partitions = [TopicPartition(topic, p) for p in range(PARTITIONS)]
                committed = retry_until_ready(lambda: consumer.committed(partitions, timeout=30),
                                              f"group {group}'s committed offsets")
                # A committed offset resumes the group; a partition without one (offset -1001, "invalid")
                # starts where auto.offset.reset says.
                consumer.assign([TopicPartition(topic, p.partition, p.offset) for p in committed])
                producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP,
                                     "transactional.id": f"marketsim-t13-{group}", "transaction.timeout.ms": 60000})
                retry_until_ready(lambda: producer.init_transactions(30), f"transactional producer {group}")
                session = collect(consumer, topic, idle_timeout, watermark=clock)
                if session is None:
                    return {"status": "no new replay"}
                messages, ends = session
                with connection.begin():
                    results = save_results(connection, messages, ends, group, topic, watermark=watermark)
                publish(producer, consumer, results, ends, topic, watermark=watermark)
                accepted = sum(r["kind"] == "accepted" for r in results)
                report = {"received": len(messages), "accepted": accepted,
                          "rejected": sum(r["kind"] == "rejected" for r in results), "offsets_committed": ends}
                if watermark:
                    report["late_beyond_watermark"] = sum(r["record"].get("reject_reason") == "LATE_BEYOND_WATERMARK"
                                                          for r in results)
                    report["windows"] = sum(r["kind"] == "window" for r in results)
                return report
            finally:
                if connection.in_transaction():
                    connection.rollback()
                connection.execute(sa.text("SELECT pg_advisory_unlock(hashtext('marketsim-t13'))"))
                connection.commit()
    finally:
        if consumer is not None:
            consumer.close()
        database.dispose()


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("--watermark", action="store_true", help="T15: optional 60-second cutoff and five-minute summaries")
    print(json.dumps(run(watermark=parser.parse_args().watermark), indent=2))
