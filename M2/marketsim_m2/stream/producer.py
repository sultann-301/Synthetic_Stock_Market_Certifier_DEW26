"""Replay source order at a fixed rate; confirm data before per-partition EOS."""
import argparse
import json
import math
import re
import time

from marketsim_m2.config import KAFKA_BOOTSTRAP, RAW_DIR
from marketsim_m2.contracts.records import EndOfStreamRecord
from .topics import PARTITIONS, RAW_TOPIC, ensure_topics


def replay_records(path):
    rows = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(rows, list) or not rows:
        raise ValueError("Stream must be a nonempty JSON array ending in EOS")
    eos = rows[-1]
    EndOfStreamRecord.model_validate(eos)
    messages = []
    for index, row in enumerate(rows[:-1]):
        if isinstance(row, dict):
            if row.get("event_type") == "EOS":
                raise ValueError("EOS must occur only at the end")
            ticker = row.get("ticker")
            payload = json.dumps(row, ensure_ascii=False, separators=(",", ":"))
        elif isinstance(row, str):
            # Recover only the routing key, never repair or JSON-quote the broken payload.
            match = re.search(r'"ticker"\s*:\s*"([A-Z]+)"', row)
            ticker = match.group(1) if match else None
            payload = row
        else:
            ticker = None
            payload = json.dumps(row)
        key = ticker if isinstance(ticker, str) and ticker else "__unparseable__"
        messages.append((key.encode("utf-8"), payload.encode("utf-8"), index))
    return messages, json.dumps(eos, separators=(",", ":")).encode("utf-8")


def positive_rate(value):
    rate = float(value)
    if not math.isfinite(rate) or rate <= 0:
        raise ValueError("rate must be finite and greater than zero")
    return rate


def replay(producer, path=RAW_DIR / "stream_bars.json", topic=RAW_TOPIC, timeout=30, *, rate=100):
    rate = positive_rate(rate)
    messages, eos = replay_records(path)  # Check the envelope before sending anything.
    delivered = [0] * PARTITIONS
    errors = []

    def delivery(error, message):
        if error is not None:
            errors.append(str(error))
        else:
            delivered[message.partition()] += 1

    def send(key, value, source_row, partition=None):
        deadline = time.monotonic() + timeout
        while True:
            if errors:
                raise RuntimeError(f"Kafka delivery failed: {errors[0]}")
            try:
                options = {} if partition is None else {"partition": partition}
                producer.produce(topic, key=key, value=value, on_delivery=delivery,
                                 headers={"source_row": str(source_row).encode()}, **options)
                producer.poll(0)
                return
            except BufferError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("Kafka producer queue stayed full; replay incomplete")
                producer.poll(0.1)

    def confirm(expected):
        remaining = producer.flush(timeout)
        if remaining or errors or sum(delivered) != expected:
            raise RuntimeError(f"Replay incomplete: delivered {sum(delivered)}/{expected}, "
                               f"pending {remaining}, errors {errors[:3]}")

    next_send = time.monotonic()
    for key, value, index in messages:
        wait = next_send - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        send(key, value, index)
        # Backpressure may slow the replay; never catch up by bursting delayed records.
        next_send = time.monotonic() + 1 / rate
    confirm(len(messages))
    for partition in range(PARTITIONS):
        send(b"__EOS__", eos, len(messages), partition)
    confirm(len(messages) + PARTITIONS)
    return {"topic": topic, "source_records": len(messages) + 1,
            "data_messages": len(messages), "end_markers": PARTITIONS,
            "delivered": sum(delivered), "by_partition": delivered, "rate": rate}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rate", type=positive_rate, default=100,
                        help="data messages per second (default: 100)")
    args = parser.parse_args(argv)
    from confluent_kafka import Producer

    ensure_topics()
    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP,
                         "enable.idempotence": True, "acks": "all",
                         "message.timeout.ms": 30000})
    print(json.dumps(replay(producer, rate=args.rate), indent=2))


if __name__ == "__main__":
    main()
