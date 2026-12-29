"""Stream the Debezium topics from Kafka into Delta tables on MinIO.

One streaming query per table: decode AVRO, flatten the Debezium envelope,
cast the types, add derived columns and store every change as one row.
The Delta tables therefore hold the full history, not only the current state
(read_delta.py shows how to get the latter).
"""

import json
import logging
import os
import re
import urllib.request
from decimal import Decimal
from functools import lru_cache, partial, reduce

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.avro.functions import from_avro

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
TOPIC_PREFIX = os.getenv("TOPIC_PREFIX", "bank.public")
LAKE_PATH = os.getenv("LAKE_PATH", "s3a://lake")
TRIGGER_INTERVAL = os.getenv("TRIGGER_INTERVAL", "10 seconds")
HIGH_VALUE_THRESHOLD = Decimal(os.getenv("HIGH_VALUE_THRESHOLD", "1000"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("stream")


PRIMARY_KEYS = {
    "customers": "customer_id",
    "accounts": "account_id",
    "transactions": "transaction_id",
}

# Output columns per table as SQL expressions over "row", the flattened record.
# Debezium sends a PostgreSQL TIMESTAMP as microseconds since the epoch.
TABLES = {
    "customers": [
        "CAST(row.customer_id AS BIGINT) AS customer_id",
        "CAST(row.first_name AS STRING) AS first_name",
        "CAST(row.last_name AS STRING) AS last_name",
        "CAST(row.city AS STRING) AS city",
        "CAST(row.segment AS STRING) AS segment",
        "timestamp_micros(row.created_at) AS created_at",
    ],
    "accounts": [
        "CAST(row.account_id AS BIGINT) AS account_id",
        "CAST(row.customer_id AS BIGINT) AS customer_id",
        "CAST(row.account_type AS STRING) AS account_type",
        "CAST(row.currency AS STRING) AS currency",
        "timestamp_micros(row.opened_at) AS opened_at",
    ],
    "transactions": [
        "CAST(row.transaction_id AS BIGINT) AS transaction_id",
        "CAST(row.account_id AS BIGINT) AS account_id",
        "CAST(row.amount AS DECIMAL(18,2)) AS amount",
        "CAST(row.currency AS STRING) AS currency",
        "CAST(row.channel AS STRING) AS channel",
        "CAST(row.merchant_category AS STRING) AS merchant_category",
        "CAST(row.status AS STRING) AS status",
        "timestamp_micros(row.created_at) AS created_at",
        # Compared in the transaction's own currency, without conversion.
        f"row.amount > {HIGH_VALUE_THRESHOLD} AS is_high_value",
    ],
}

# Change metadata, the same for every table.
CHANGE_COLUMNS = [
    "op",                                               # r, c, u or d
    "timestamp_millis(source_ts_ms) AS changed_at",     # commit time in PostgreSQL
    "lsn",                                              # position in the WAL
    "offset AS kafka_offset",
]


@lru_cache(maxsize=None)
def fetch_schema(schema_id: int) -> str:
    """AVRO schema from Schema Registry. A schema id never changes its content."""
    url = f"{SCHEMA_REGISTRY_URL}/schemas/ids/{schema_id}"
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.load(response)["schema"]


def decode(messages: DataFrame) -> DataFrame:
    """Decode Confluent AVRO: byte 0 is a magic byte, bytes 1-4 the schema id.

    Spark's from_avro does not know this header, so it is cut off, and its schema
    id selects the writer schema. Messages written before and after a schema
    change can therefore be in the same batch.
    """
    with_id = messages.withColumn(
        "schema_id", F.conv(F.hex(F.expr("substring(value, 2, 4)")), 16, 10).cast("int")
    )
    ids = [r.schema_id for r in with_id.select("schema_id").distinct().collect()]
    parts = [
        with_id.where(F.col("schema_id") == i)
        .withColumn("event", from_avro(F.expr("substring(value, 6)"), fetch_schema(i)))
        for i in ids
    ]
    # "row" is the state after the change, or the deleted row for a delete.
    flat = [
        p.select(
            F.coalesce("event.after", "event.before").alias("row"),
            F.col("event.op").alias("op"),
            F.col("event.source.ts_ms").alias("source_ts_ms"),
            F.col("event.source.lsn").alias("lsn"),
            F.col("offset"),
        )
        for p in parts
    ]
    return reduce(partial(DataFrame.unionByName, allowMissingColumns=True), flat)


def transform(messages: DataFrame, table: str) -> DataFrame:
    return decode(messages).selectExpr(*TABLES[table], *CHANGE_COLUMNS)


def write_batch(messages: DataFrame, batch_id: int, table: str) -> None:
    """Add the changes of one micro-batch to the Delta table, each exactly once.

    The same change can arrive twice: Spark replays a batch if it stopped between
    the Delta commit and the checkpoint, and Debezium resends events after a crash.
    Primary key, log position and operation identify a change, so an insert-only
    MERGE skips those already stored.
    """
    messages.persist()
    try:
        if messages.isEmpty():
            return
        path = f"{LAKE_PATH}/delta/{table}"
        spark = messages.sparkSession
        identity = [PRIMARY_KEYS[table], "lsn", "op"]
        rows = transform(messages, table).dropDuplicates(identity)

        if DeltaTable.isDeltaTable(spark, path):
            (
                DeltaTable.forPath(spark, path).alias("t")
                .merge(rows.alias("s"), " AND ".join(f"t.{c} = s.{c}" for c in identity))
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            rows.write.format("delta").save(path)
        log.info("%s batch %d: %d events read", table, batch_id, messages.count())
    finally:
        messages.unpersist()


def start_query(spark: SparkSession, table: str):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        # Debezium creates a topic with its first event. Unlike "subscribe", a pattern
        # does not fail if the topic does not exist yet.
        .option("subscribePattern", re.escape(f"{TOPIC_PREFIX}.{table}"))
        .option("startingOffsets", "earliest")
        # Stop instead of silently skipping data that Kafka no longer has.
        .option("failOnDataLoss", "true")
        .load()
        .where("value IS NOT NULL")
        .writeStream.queryName(table)
        .foreachBatch(partial(write_batch, table=table))
        .option("checkpointLocation", f"{LAKE_PATH}/checkpoints/{table}")
        .trigger(processingTime=TRIGGER_INTERVAL)
        .start()
    )


def main() -> None:
    spark = SparkSession.builder.appName("bank-cdc-to-delta").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for table in TABLES:
        start_query(spark, table)
    # If one query fails, exit with an error so that Docker restarts the job and
    # every query resumes from its checkpoint.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
