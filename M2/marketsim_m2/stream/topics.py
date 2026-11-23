"""Create missing topics and refuse incompatible existing ones; never delete data."""
import json
import time

from marketsim_m2.config import KAFKA_BOOTSTRAP

RAW_TOPIC = "marketsim.bars"
CURATED_TOPIC = "marketsim.bars.curated"
REJECTED_TOPIC = "marketsim.bars.rejected"
PARTITIONS = 3
TOPICS = (RAW_TOPIC, CURATED_TOPIC, REJECTED_TOPIC)


def check_topics(metadata, names=TOPICS):
    for name in names:
        topic = metadata.topics.get(name)
        if topic is None or topic.error:
            raise RuntimeError(f"Kafka topic unavailable: {name}")
        if set(topic.partitions) != set(range(PARTITIONS)):
            raise RuntimeError(f"{name} must have exactly {PARTITIONS} partitions; existing data left untouched")
        if any(len(p.replicas) != 1 for p in topic.partitions.values()):
            raise RuntimeError(f"{name} must have one replica per partition on this single-broker stack")
    return {name: len(metadata.topics[name].partitions) for name in names}


def wait_for_topics(admin, names=TOPICS, timeout=30):
    """A creation acknowledgement can precede the broker's metadata visibility."""
    deadline = time.monotonic() + timeout
    while True:
        metadata = admin.list_topics(timeout=max(0.1, min(5, deadline - time.monotonic())))
        pending = [name for name in names if name not in metadata.topics or metadata.topics[name].error]
        if not pending or time.monotonic() >= deadline:
            return check_topics(metadata, names)
        time.sleep(0.2)


def ensure_topics(names=TOPICS):
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    metadata = admin.list_topics(timeout=30)
    existing = tuple(name for name in names if name in metadata.topics)
    check_topics(metadata, existing)
    missing = [NewTopic(name, num_partitions=PARTITIONS, replication_factor=1)
               for name in names if name not in metadata.topics]
    if missing:
        for future in admin.create_topics(missing, request_timeout=30).values():
            try:
                future.result(30)
            except KafkaException as error:
                if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise
    return wait_for_topics(admin, names)


if __name__ == "__main__":
    print(json.dumps(ensure_topics(), indent=2))
