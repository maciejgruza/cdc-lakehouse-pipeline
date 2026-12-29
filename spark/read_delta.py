"""Read the Delta tables back from MinIO.

    docker compose run --rm --no-deps spark spark-submit read_delta.py
    docker compose run --rm --no-deps spark spark-submit read_delta.py "SELECT ..."

Views available to a query: customers, accounts and transactions hold every
change; customers_current, accounts_current and transactions_current hold the
latest state of each row.
"""

import sys

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from stream_to_delta import LAKE_PATH, PRIMARY_KEYS

spark = SparkSession.builder.appName("read-delta").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

for table, key in PRIMARY_KEYS.items():
    path = f"{LAKE_PATH}/delta/{table}"
    if not DeltaTable.isDeltaTable(spark, path):
        sys.exit(f"{path} does not exist yet. Is the streaming job running?")
    spark.read.format("delta").load(path).createOrReplaceTempView(table)
    spark.sql(f"""
        SELECT *, row_number() OVER (
            PARTITION BY {key} ORDER BY lsn DESC, kafka_offset DESC) AS rn
        FROM {table}
    """).where("rn = 1 AND op <> 'd'").drop("rn").createOrReplaceTempView(f"{table}_current")


def show(title: str, query: str) -> None:
    print(f"\n== {title}")
    spark.sql(query).show(30, truncate=False)


if len(sys.argv) > 1:
    show("Query result", sys.argv[1])
    sys.exit()

show("Stored changes per table and operation", " UNION ALL ".join(
    f"SELECT '{t}' AS table_name, op, count(*) AS changes FROM {t} GROUP BY op" for t in PRIMARY_KEYS
) + " ORDER BY table_name, op")

show("Duplicated changes (must be 0)", " UNION ALL ".join(
    f"SELECT '{t}' AS table_name, count(*) - count(DISTINCT {k}, lsn, op) AS duplicates FROM {t}"
    for t, k in PRIMARY_KEYS.items()
))

show("Current transactions per status", """
    SELECT status, count(*) AS transactions, sum(int(is_high_value)) AS high_value
    FROM transactions_current GROUP BY status ORDER BY status""")

show("History of transactions that were updated", """
    SELECT transaction_id, op, status, amount, currency, is_high_value, changed_at
    FROM transactions
    WHERE transaction_id IN (SELECT transaction_id FROM transactions WHERE op = 'u' ORDER BY 1 LIMIT 3)
    ORDER BY transaction_id, lsn""")
