"""Simulate a bank: load three related CSV files into PostgreSQL over time.

1. Read the CSVs and infer column types, primary keys and foreign keys.
2. Create the tables from that structure.
3. Load the reference tables (customers, accounts) in one go.
4. Insert transactions in batches, every 3-5 seconds by default. Each iteration
   also settles some earlier pending transactions, so Debezium emits updates.

The script can be stopped and started at any point: rows already in the database
are skipped, so a restart continues where the previous run ended.
"""

import csv
import logging
import os
import random
import re
import signal
import sys
import time
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from pathlib import Path

import psycopg
from psycopg import sql

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("simulator")

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
STREAMED_TABLE = "transactions"

MIN_INTERVAL = float(os.getenv("SIMULATOR_MIN_INTERVAL", "3"))
MAX_INTERVAL = float(os.getenv("SIMULATOR_MAX_INTERVAL", "5"))
BATCH_SIZE = int(os.getenv("SIMULATOR_BATCH_SIZE", "10"))
UPDATES_PER_BATCH = int(os.getenv("SIMULATOR_UPDATES_PER_BATCH", "3"))
FAILED_SHARE = 0.15


@dataclass
class Table:
    name: str
    columns: dict[str, str]             # column -> SQL type
    primary_key: str
    foreign_keys: dict[str, str]        # column -> referenced table
    rows: list[tuple]


# --- Reading the CSVs ------------------------------------------------------

def infer_type(values: list[str]) -> str:
    """Return the narrowest PostgreSQL type that fits every non-empty value."""
    present = [v for v in values if v != ""]
    if not present:
        return "TEXT"
    if all(re.fullmatch(r"-?\d+", v) for v in present):
        return "BIGINT"
    if all(re.fullmatch(r"-?\d+(\.\d+)?", v) for v in present):
        scale = max(len(v.partition(".")[2]) for v in present)
        return f"NUMERIC(18,{scale})"
    try:
        for v in present:
            datetime.fromisoformat(v)
        return "TIMESTAMP"
    except ValueError:
        return "TEXT"


def convert(value: str, sql_type: str):
    if value == "":
        return None
    if sql_type == "BIGINT":
        return int(value)
    if sql_type.startswith("NUMERIC"):
        return Decimal(value)
    if sql_type == "TIMESTAMP":
        return datetime.fromisoformat(value)
    return value


def read_tables(data_dir: Path) -> list[Table]:
    """Read every CSV and return the tables ordered so that parents come first."""
    tables = {}
    for path in sorted(data_dir.glob("*.csv")):
        with path.open(newline="", encoding="utf-8") as f:
            header, *raw = list(csv.reader(f))
        types = [infer_type([row[i] for row in raw]) for i in range(len(header))]
        tables[path.stem] = Table(
            name=path.stem,
            columns=dict(zip(header, types)),
            primary_key=header[0],      # convention: the first column is the key
            foreign_keys={},
            rows=[tuple(convert(v, t) for v, t in zip(row, types)) for row in raw],
        )
    if STREAMED_TABLE not in tables:
        raise SystemExit(f"{STREAMED_TABLE}.csv not found in {data_dir}")

    # A column named like another table's primary key references that table.
    owner = {t.primary_key: t.name for t in tables.values()}
    for t in tables.values():
        t.foreign_keys = {
            c: owner[c] for c in t.columns if c != t.primary_key and c in owner
        }

    ordered: list[Table] = []
    while len(ordered) < len(tables):
        done = {t.name for t in ordered}
        ready = [
            t for t in tables.values()
            if t.name not in done and set(t.foreign_keys.values()) <= done
        ]
        if not ready:
            raise SystemExit("Circular foreign keys between the CSV files")
        ordered.extend(ready)
    return ordered


# --- Writing to PostgreSQL -------------------------------------------------

def create_table(conn: psycopg.Connection, t: Table) -> None:
    parts = [
        sql.SQL("{} {}{}").format(
            sql.Identifier(column),
            sql.SQL(sql_type),
            sql.SQL(" PRIMARY KEY") if column == t.primary_key else sql.SQL(""),
        )
        for column, sql_type in t.columns.items()
    ]
    parts += [
        sql.SQL("FOREIGN KEY ({}) REFERENCES {}").format(
            sql.Identifier(column), sql.Identifier(parent)
        )
        for column, parent in t.foreign_keys.items()
    ]
    conn.execute(
        sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
            sql.Identifier(t.name), sql.SQL(", ").join(parts)
        )
    )


def missing_rows(conn: psycopg.Connection, t: Table) -> list[tuple]:
    """Rows from the CSV that are not in the database yet."""
    existing = {
        key for (key,) in conn.execute(
            sql.SQL("SELECT {} FROM {}").format(
                sql.Identifier(t.primary_key), sql.Identifier(t.name)
            )
        )
    }
    key_index = list(t.columns).index(t.primary_key)
    return [row for row in t.rows if row[key_index] not in existing]


def insert_rows(conn: psycopg.Connection, t: Table, rows: list[tuple]) -> None:
    statement = sql.SQL("INSERT INTO {} ({}) VALUES ({})").format(
        sql.Identifier(t.name),
        sql.SQL(", ").join(map(sql.Identifier, t.columns)),
        sql.SQL(", ").join([sql.Placeholder()] * len(t.columns)),
    )
    with conn.cursor() as cur:
        cur.executemany(statement, rows)


def settle_pending(conn: psycopg.Connection, limit: int) -> int:
    """Move some already stored pending transactions to completed or failed."""
    pending = [
        row[0] for row in conn.execute(
            "SELECT transaction_id FROM transactions WHERE status = 'pending'"
        )
    ]
    chosen = random.sample(pending, min(limit, len(pending)))
    for transaction_id in chosen:
        status = "failed" if random.random() < FAILED_SHARE else "completed"
        conn.execute(
            "UPDATE transactions SET status = %s WHERE transaction_id = %s",
            (status, transaction_id),
        )
    return len(chosen)


def main() -> None:
    if not 0 <= MIN_INTERVAL <= MAX_INTERVAL:
        raise SystemExit("SIMULATOR_MIN_INTERVAL must be between 0 and SIMULATOR_MAX_INTERVAL")
    if BATCH_SIZE < 1 or UPDATES_PER_BATCH < 0:
        raise SystemExit("SIMULATOR_BATCH_SIZE must be >= 1 and SIMULATOR_UPDATES_PER_BATCH >= 0")

    # As PID 1 in a container, Python would ignore SIGTERM and be killed after 10 s.
    # The non-zero code keeps "restart: on-failure" working after a Docker restart.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))

    tables = read_tables(DATA_DIR)
    streamed = next(t for t in tables if t.name == STREAMED_TABLE)

    # Connection settings come from the standard PG* environment variables.
    with psycopg.connect(autocommit=True) as conn:
        with conn.transaction():
            for t in tables:
                create_table(conn, t)
                log.info("table %s ready: %s", t.name, t.columns)

        for t in tables:
            if t is not streamed:
                rows = missing_rows(conn, t)
                with conn.transaction():
                    insert_rows(conn, t, rows)
                log.info("%s: inserted %d rows", t.name, len(rows))

        todo = missing_rows(conn, streamed)
        log.info(
            "%s: %d of %d rows left, interval %g-%g s",
            streamed.name, len(todo), len(streamed.rows), MIN_INTERVAL, MAX_INTERVAL,
        )
        for start in range(0, len(todo), BATCH_SIZE):
            if start:
                time.sleep(random.uniform(MIN_INTERVAL, MAX_INTERVAL))
            batch = todo[start:start + BATCH_SIZE]
            # Settle first, so only transactions from earlier batches are updated.
            with conn.transaction():
                updated = settle_pending(conn, UPDATES_PER_BATCH)
            with conn.transaction():
                insert_rows(conn, streamed, batch)
            log.info(
                "batch %d: inserted %d, updated %d, remaining %d",
                start // BATCH_SIZE + 1, len(batch), updated,
                len(todo) - start - len(batch),
            )

    log.info("all CSV rows are in the database, exiting")


if __name__ == "__main__":
    main()
