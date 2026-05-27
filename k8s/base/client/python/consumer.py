import os
import sys
from typing import Any

from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.kafka:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = os.getenv("KAFKA_TOPIC", "test-topic")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "python-consumer-group")


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw is not None else default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _preview(value: Any, max_chars: int) -> str:
    text = repr(value)
    if len(text) <= max_chars:
        return text
    return text[:max_chars] + "…"


def _env_str(name: str, default: str) -> str:
    raw = os.getenv(name)
    return raw.strip() if raw else default


def consumer_config(enable_auto_commit: bool) -> dict[str, Any]:
    """Plain Consumer (bytes). Conservative fetch defaults avoid prefetch RAM spikes."""
    return {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": _env_str("KAFKA_AUTO_OFFSET_RESET", "earliest"),
        "enable.auto.commit": enable_auto_commit,
        "fetch.min.bytes": _env_int("KAFKA_FETCH_MIN_BYTES", 1),
        "fetch.wait.max.ms": _env_int("KAFKA_FETCH_WAIT_MAX_MS", 500),
        "fetch.message.max.bytes": _env_int("KAFKA_FETCH_MESSAGE_MAX_BYTES", 1048576),
        "max.partition.fetch.bytes": _env_int("KAFKA_MAX_PARTITION_FETCH_BYTES", 524288),
        "queued.max.messages.kbytes": _env_int("KAFKA_QUEUED_MAX_MESSAGES_KBYTES", 4096),
    }


def main() -> None:
    stats_every = max(1, _env_int("KAFKA_CONSUMER_STATS_EVERY", 500))
    preview_chars = max(8, _env_int("KAFKA_LOG_PREVIEW_CHARS", 160))
    enable_auto_commit = _env_bool("KAFKA_ENABLE_AUTO_COMMIT", True)
    commit_every = max(0, _env_int("KAFKA_COMMIT_EVERY_MESSAGES", 0))
    if not enable_auto_commit and commit_every <= 0:
        commit_every = 100

    print(
        f"Connecting to Kafka at {BOOTSTRAP_SERVERS}, SR at {SCHEMA_REGISTRY_URL} … "
        f"(topic={TOPIC}, group={GROUP_ID}, stats_every={stats_every}, "
        f"auto_commit={enable_auto_commit}, commit_every={commit_every})",
        flush=True,
    )
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_deserializer = AvroDeserializer(schema_registry_client)
    consumer = Consumer(consumer_config(enable_auto_commit))
    consumer.subscribe([TOPIC])

    print(f"Consuming from topic '{TOPIC}' (group '{GROUP_ID}')…", flush=True)
    received = 0
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Consumer error: {msg.error()}", file=sys.stderr)
                continue

            received += 1
            if commit_every > 0 and received % commit_every == 0:
                try:
                    consumer.commit(asynchronous=False)
                except Exception as exc:  # noqa: BLE001
                    # Broker restarts can briefly timeout commits; keep consuming.
                    print(f"Commit error (non-fatal): {exc}", file=sys.stderr)
                    continue

            if received % stats_every != 0:
                continue

            raw = msg.value()
            try:
                ctx = SerializationContext(msg.topic(), MessageField.VALUE)
                value = avro_deserializer(raw, ctx)
            except Exception as exc:  # noqa: BLE001
                print(f"Avro deserialize error at offset {msg.offset()}: {exc}", file=sys.stderr)
                continue

            print(
                f"Consumed {received} msgs — preview {_preview(value, preview_chars)} "
                f"(topic={msg.topic()} partition={msg.partition()} offset={msg.offset()})",
                flush=True,
            )
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print(f"Consumer error: {exc}", file=sys.stderr)
        sys.exit(1)
