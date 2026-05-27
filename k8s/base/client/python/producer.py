import argparse
import os
import sys
import time
from typing import Any

from confluent_kafka import KafkaException, SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer


BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka.kafka:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC = os.getenv("KAFKA_TOPIC", "test-topic")

# librdkafka RD_KAFKA_RESP_ERR__QUEUE_FULL when local producer queue is saturated.
_QUEUE_FULL_ERR = -184


def _is_local_queue_full(exc: BaseException) -> bool:
    if isinstance(exc, BufferError):
        return True
    msg = str(exc).lower()
    if "queue full" in msg:
        return True
    if isinstance(exc, KafkaException) and exc.args:
        try:
            return int(exc.args[0].code()) == _QUEUE_FULL_ERR
        except Exception:
            return False
    return False


VALUE_SCHEMA = """{
  "type": "record",
  "name": "Message",
  "namespace": "com.example",
  "fields": [{"name": "message", "type": "string"}]
}"""


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw is not None else default


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Kafka Avro producer (supports batched load generation).")
    p.add_argument(
        "--sleep-ms",
        type=float,
        default=None,
        help="Sleep after each batch (milliseconds). Default: KAFKA_MESSAGE_INTERVAL_SEC as ms.",
    )
    p.add_argument(
        "--batch-size",
        type=int,
        default=None,
        help="Records per batch before sleeping. Default from KAFKA_BATCH_SIZE (default 1).",
    )
    p.add_argument(
        "--payload-kb",
        type=int,
        default=None,
        help="Approximate UTF-8 size of each Avro message field (KiB). 0 = tiny messages.",
    )
    p.add_argument(
        "--stats-every",
        type=int,
        default=None,
        help="Print throughput stats every N records. Default from KAFKA_STATS_EVERY.",
    )
    return p.parse_args()


def build_message(seq: int, payload_kb: int) -> dict[str, str]:
    """Single Avro field 'message'; pad to ~payload_kb KiB for throughput testing."""
    if payload_kb <= 0:
        return {"message": f"message-{seq}"}
    target = payload_kb * 1024
    header = f"m{seq}|"
    pad_len = max(0, target - len(header.encode("utf-8")))
    return {"message": header + ("x" * pad_len)}


def producer_config(value_serializer: Any) -> dict[str, Any]:
    """Cap librdkafka producer queues; defaults are huge and can OOM small containers."""
    cfg: dict[str, Any] = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "value.serializer": value_serializer,
        "acks": os.getenv("KAFKA_ACKS", "1"),
        "linger.ms": _env_int("KAFKA_LINGER_MS", 10),
        "batch.size": _env_int("KAFKA_BATCH_BYTES", 262144),
        "compression.type": os.getenv("KAFKA_COMPRESSION", "lz4"),
        "queue.buffering.max.messages": _env_int("KAFKA_QUEUE_MAX_MESSAGES", 50000),
        "retries": _env_int("KAFKA_RETRIES", 3),
    }
    buf_kb = _env_int("KAFKA_QUEUE_BUFFER_KBYTES", 131072)
    if buf_kb > 0:
        cfg["queue.buffering.max.kbytes"] = buf_kb
    return cfg


def main() -> None:
    args = parse_args()

    if args.sleep_ms is not None:
        sleep_ms = args.sleep_ms
    else:
        sleep_ms = float(os.getenv("KAFKA_MESSAGE_INTERVAL_SEC", "1.0")) * 1000.0

    batch_size = args.batch_size if args.batch_size is not None else _env_int("KAFKA_BATCH_SIZE", 1)
    payload_kb = args.payload_kb if args.payload_kb is not None else _env_int("KAFKA_PAYLOAD_KB", 0)
    stats_every = args.stats_every if args.stats_every is not None else _env_int("KAFKA_STATS_EVERY", 500)

    batch_size = max(1, batch_size)
    payload_kb = max(0, payload_kb)
    stats_every = max(1, stats_every)

    print(
        f"Connecting to Kafka at {BOOTSTRAP_SERVERS}, SR at {SCHEMA_REGISTRY_URL} … "
        f"(topic={TOPIC}, batch={batch_size}, sleep_ms={sleep_ms}, payload_kb={payload_kb})"
    )
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    value_serializer = AvroSerializer(schema_registry_client, VALUE_SCHEMA)
    producer = SerializingProducer(producer_config(value_serializer))

    seq = 0
    total = 0
    next_stats_at = stats_every
    window_start = time.perf_counter()
    window_count = 0

    try:
        while True:
            for _ in range(batch_size):
                value = build_message(seq, payload_kb)
                while True:
                    try:
                        producer.produce(topic=TOPIC, value=value)
                        seq += 1
                        producer.poll(0)
                        break
                    except Exception as exc:  # noqa: BLE001
                        if not _is_local_queue_full(exc):
                            raise
                        producer.poll(0.25)

            total += batch_size
            window_count += batch_size

            while total >= next_stats_at:
                now = time.perf_counter()
                elapsed = now - window_start
                if elapsed > 0:
                    rate = window_count / elapsed
                    print(f"Sent {total} records (~{rate:.1f} records/s since last stats)")
                window_start = now
                window_count = 0
                next_stats_at += stats_every

            if sleep_ms > 0:
                time.sleep(sleep_ms / 1000.0)
    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush(timeout=30)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:  # noqa: BLE001
        print(f"Producer error: {exc}", file=sys.stderr)
        sys.exit(1)
