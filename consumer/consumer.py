"""Read the Debezium topics, decode the AVRO messages and print them.

    docker compose run --rm consumer                      # follow live, Ctrl+C to stop
    docker compose run --rm consumer --exit-at-end        # read everything, then exit
    docker compose run --rm consumer --latest --ops c u   # only new inserts and updates
    docker compose run --rm consumer --json               # full Debezium envelope

A summary of the events per topic and operation is printed at the end.
"""

import argparse
import json
import os
import signal
import sys
import time
from collections import Counter
from datetime import datetime, timedelta, timezone

from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, Consumer, KafkaError, KafkaException, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

DEFAULT_TOPICS = "bank.public.customers,bank.public.accounts,bank.public.transactions"
OPERATIONS = {"r": "SNAPSHOT", "c": "INSERT", "u": "UPDATE", "d": "DELETE"}
MICRO_TIMESTAMP = "io.debezium.time.MicroTimestamp"
EPOCH = datetime(1970, 1, 1)


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--schema-registry", default=os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081"))
    p.add_argument("--topics", default=os.getenv("KAFKA_TOPICS", DEFAULT_TOPICS), help="comma-separated")
    p.add_argument("--ops", nargs="+", choices=list(OPERATIONS), default=list(OPERATIONS),
                   help="operations to print: r=snapshot, c=insert, u=update, d=delete")
    p.add_argument("--latest", action="store_true", help="start with new messages instead of the oldest")
    p.add_argument("--exit-at-end", action="store_true", help="stop once every partition is read to its end")
    p.add_argument("--json", action="store_true", help="print the full decoded envelope")
    return p.parse_args()


def micro_timestamp_columns(schema: str) -> set[str]:
    """Names of the row columns that Debezium encodes as microseconds since the epoch."""
    found = set()

    def walk(node, column=None):
        if isinstance(node, list):
            for item in node:
                walk(item, column)
        elif isinstance(node, dict):
            if node.get("connect.name") == MICRO_TIMESTAMP and column:
                found.add(column)
            for field in node.get("fields", []):
                walk(field["type"], field["name"])
            if isinstance(node.get("type"), (dict, list)):
                walk(node["type"], column)

    walk(json.loads(schema))
    return found


def main() -> None:
    args = parse_args()
    topics = [t.strip() for t in args.topics.split(",") if t.strip()]

    registry = SchemaRegistryClient({"url": args.schema_registry})
    # Without a reader schema, each message is decoded with the schema whose id is
    # in its 5-byte Confluent header (magic byte + schema id).
    deserialize = AvroDeserializer(registry)
    timestamp_columns: dict[int, set[str]] = {}

    consumer = Consumer({
        "bootstrap.servers": args.bootstrap_servers,
        # Required by the client but unused: partitions are assigned by hand and no
        # offsets are committed, so every run is independent of earlier ones.
        "group.id": "verification-consumer",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })
    counts: Counter = Counter()
    finished: set = set()
    running = True

    def stop(*_):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    try:
        # Debezium creates a topic with its first event, so it may not exist yet.
        while running:
            known = consumer.list_topics(timeout=10).topics
            missing = [t for t in topics if t not in known]
            if not missing:
                break
            print(f"Waiting for topics: {', '.join(missing)}", file=sys.stderr)
            time.sleep(3)
        else:
            return
        start = OFFSET_END if args.latest else OFFSET_BEGINNING
        partitions = [TopicPartition(t, p, start) for t in topics for p in known[t].partitions]
        consumer.assign(partitions)
        print(f"Reading {', '.join(topics)}", file=sys.stderr)

        while running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    raise KafkaException(msg.error())
                finished.add((msg.topic(), msg.partition()))
                if args.exit_at_end and len(finished) == len(partitions):
                    break
                continue
            finished.discard((msg.topic(), msg.partition()))
            if msg.value() is None:
                continue

            event = deserialize(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
            op = event["op"]
            counts[(msg.topic(), op)] += 1
            if op not in args.ops:
                continue

            schema_id = int.from_bytes(msg.value()[1:5], "big")
            if schema_id not in timestamp_columns:
                timestamp_columns[schema_id] = micro_timestamp_columns(
                    registry.get_schema(schema_id).schema_str
                )
            for row in (event["before"], event["after"]):
                for column in timestamp_columns[schema_id] & set(row or ()):
                    if row[column] is not None:
                        row[column] = EPOCH + timedelta(microseconds=row[column])

            if args.json:
                print(json.dumps(event, default=str, ensure_ascii=False))
                continue
            changed_at = datetime.fromtimestamp(event["source"]["ts_ms"] / 1000, timezone.utc)
            row = event["after"] or event["before"] or {}
            print(
                f"{changed_at:%H:%M:%S.%f}"[:-3],
                f"{OPERATIONS.get(op, op):<8} {event['source']['table']:<12} schema={schema_id} offset={msg.offset():<5}",
                " ".join(f"{k}={v}" for k, v in row.items()),
            )
    finally:
        consumer.close()
        print("\nEvents per topic and operation:", file=sys.stderr)
        for (topic, op), n in sorted(counts.items()):
            print(f"  {topic:<28} {OPERATIONS.get(op, op):<8} {n}", file=sys.stderr)


if __name__ == "__main__":
    main()
