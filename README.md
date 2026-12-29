# cdc-lakehouse-pipeline

A mini data platform in Docker. It simulates a bank, captures every change in its
database, and stores the change history in a data lake.

A Python simulator writes customers, accounts and transactions to PostgreSQL.
Debezium reads the changes from the PostgreSQL log and publishes them to Kafka in
AVRO. Spark Structured Streaming decodes and transforms them, and writes Delta
tables to MinIO.

## Architecture

```mermaid
flowchart LR
    csv[/"3 CSV files"/] --> sim["Simulator<br/>(Python)"]
    subgraph docker["Docker Compose"]
        sim -->|"INSERT, UPDATE<br/>every 3-5 s"| pg[("PostgreSQL")]
        pg -->|"logical replication"| dbz["Debezium<br/>(Kafka Connect)"]
        dbz -->|"AVRO"| kafka["Kafka<br/>(single node)"]
        dbz -.->|"registers schemas"| sr["Schema Registry"]
        kafka -->|"AVRO"| spark["Spark<br/>Structured Streaming"]
        sr -.->|"schemas"| spark
        spark -->|"Delta tables,<br/>checkpoints"| minio[("MinIO")]
        kafka -.-> consumer["Consumer script<br/>(on demand)"]
        sr -.-> consumer
    end
```

| Service | Image | Role | Address on the host |
|---|---|---|---|
| `postgres` | `postgres:15.19-alpine` | Source database, `wal_level=logical` | `localhost:5432` |
| `simulator` | built from `simulator/` | Loads the CSVs, exits when done | |
| `kafka` | `apache/kafka:3.9.1` | Single broker in KRaft mode | `localhost:9092` |
| `schema-registry` | `confluentinc/cp-schema-registry:7.7.0` | AVRO schemas | <http://localhost:8081> |
| `connect` | built from `connect/` (Debezium 2.7.3) | Change data capture | <http://localhost:8083> |
| `connector-init` | same as `connect` | Registers the connector, then exits | |
| `minio` | `pgsty/minio`, pinned by digest | Object storage | Console: <http://localhost:9001>, S3 API: `localhost:9000` |
| `minio-init` | same as `minio` | Creates the bucket, then exits | |
| `spark` | built from `spark/` (Spark 3.5.1, Delta 3.2.0) | Streaming job | <http://localhost:4040> |
| `consumer` | built from `consumer/` | Prints decoded Kafka messages, on demand | |

### Repository layout

```
docker-compose.yml     every service
.env.example           settings and their defaults
data/                  CSV files and generate_csv.py, which created them
simulator/             Task 1: simulator.py
connect/               Task 2: Debezium image, connector JSON, registration script
consumer/              Task 3: consumer.py
spark/                 Tasks 4 and 5: stream_to_delta.py, read_delta.py
minio/                 Task 5: bucket creation
scripts/verify.sh      Task 6: checks every component
```

## Prerequisites

- Docker Engine with Docker Compose v2 or newer (tested with Docker 29.10 and Compose 5.8).
  Nothing else is needed on the host.
- About 5 GB of free memory and 12 GB of free disk space.
- Internet access for the first build.
- Free ports 4040, 5432, 8081, 8083, 9000, 9001 and 9092. Each can be changed in `.env`.
- The shell commands below assume Linux, macOS or WSL.

The platform was developed and tested on Linux x86-64.

## Deploy from scratch

```bash
git clone https://github.com/MackoSniper/cdc-lakehouse-pipeline
cd cdc-lakehouse-pipeline
cp .env.example .env          # optional: the defaults work without it
docker compose up -d --build
```

That is all. The connector and the bucket are created automatically. The first
build downloads the images and libraries; later starts take under a minute.

`docker compose ps -a` should then show six `healthy` services (`postgres`, `kafka`,
`schema-registry`, `connect`, `minio`, `spark`), the running `simulator`, and
`connector-init` and `minio-init` as `Exited (0)`. `spark` becomes healthy last, up to
half a minute after the command returns.

The simulator needs about 10 minutes for the 1500 transactions and then exits with
code 0. This is expected. The other services keep running.

### Settings

All settings are listed in [.env.example](.env.example). The most useful ones:

| Variable | Default | Meaning |
|---|---|---|
| `SIMULATOR_MIN_INTERVAL`, `SIMULATOR_MAX_INTERVAL` | 3, 5 | Seconds between iterations, drawn at random from this range |
| `SIMULATOR_BATCH_SIZE` | 10 | Transactions inserted per iteration |
| `SIMULATOR_UPDATES_PER_BATCH` | 3 | Earlier transactions settled per iteration |
| `HIGH_VALUE_THRESHOLD` | 1000 | Amount above which `is_high_value` is true |
| `TRIGGER_INTERVAL` | 10 seconds | How often Spark processes a micro-batch |

The credentials are demo values, and the ports are bound to `127.0.0.1` only.

## Verify

Check everything at once (about a minute):

```bash
./scripts/verify.sh
```

It checks every service, pauses the simulator, and compares a checksum of all rows
in PostgreSQL with the current state in the Delta tables. It also checks for duplicated
changes and for a correct `is_high_value`. It ends with `All checks passed.` The first
run takes longer because it builds the consumer image.

If you change `HIGH_VALUE_THRESHOLD` while data is already stored, the `is_high_value`
check fails for the older rows, which keep the value they were written with.

The sections below check one component at a time.

### 1. Simulator and PostgreSQL

```bash
docker compose logs -f simulator
```

A new batch appears every 3 to 5 seconds:

```
2026-12-29 20:49:13,342 INFO batch 4: inserted 10, updated 3, remaining 1460
2026-12-29 20:49:18,140 INFO batch 5: inserted 10, updated 3, remaining 1450
```

Run this a few times to see the counts change:

```bash
docker compose exec postgres psql -U app -d bank \
  -c "SELECT status, count(*) FROM transactions GROUP BY status"
```

### 2. Debezium

```bash
docker compose exec postgres psql -U app -d bank -c "SHOW wal_level"   # logical
curl -s http://localhost:8083/connectors/bank-postgres/status          # RUNNING, twice
```

To apply a change in [connect/postgres-connector.json](connect/postgres-connector.json),
run the registration script again:

```bash
docker compose run --rm connector-init
```

### 3. Kafka, Schema Registry and the consumer

```bash
curl -s http://localhost:8081/subjects                      # one key and value schema per table
docker compose run --rm consumer --latest --ops c u         # live inserts and updates, Ctrl+C to stop
docker compose run --rm consumer --exit-at-end              # everything so far, then a summary
docker compose run --rm consumer --exit-at-end --json       # full Debezium envelope
```

Each line is one decoded AVRO message:

```
20:55:45.575 INSERT   transactions schema=6 offset=12    transaction_id=100011 account_id=1069 amount=1720.14 ...
20:55:45.568 UPDATE   transactions schema=6 offset=10    transaction_id=100001 ... status=completed ...
```

The first rows are marked `SNAPSHOT` instead of `INSERT`. They were already in the
database when Debezium connected.

### 4. Spark

```bash
docker compose logs spark | grep batch
```

```
2026-12-29 21:06:32,097 INFO transactions batch 2: 39 events read
```

The Spark UI at <http://localhost:4040> shows the three streaming queries under
*Structured Streaming*.

### 5. MinIO and Delta

See [Reading the data back](#reading-the-data-back).

## Reading the data back

The bucket contains:

```
lake/
├── delta/customers/        one Delta table per source table:
├── delta/accounts/         Parquet files plus the transaction log in _delta_log/
├── delta/transactions/
└── checkpoints/            Spark's progress, one folder per query
```

Each Delta table holds **every change as its own row**, so a transaction that went
from pending to completed has two rows. Besides the source columns there are:

| Column | Meaning |
|---|---|
| `is_high_value` | Transactions only: the amount is above the threshold, in its own currency |
| `op` | `r` snapshot, `c` insert, `u` update, `d` delete |
| `changed_at` | Commit time in PostgreSQL (UTC) |
| `lsn` | Position in the PostgreSQL log, which orders the changes |
| `kafka_offset` | Position in the Kafka topic |

### From Spark

```bash
docker compose run --rm --no-deps spark spark-submit read_delta.py
```

This prints the changes per operation, a duplicate check, the current status counts
and the history of some updated transactions. It also accepts a query:

```bash
docker compose run --rm --no-deps spark spark-submit read_delta.py \
  "SELECT channel, count(*) AS n FROM transactions_current GROUP BY channel"
```

`customers`, `accounts` and `transactions` contain the history. `customers_current`,
`accounts_current` and `transactions_current` contain the latest state of each row.
In your own Spark code, a table is read with:

```python
spark.read.format("delta").load("s3a://lake/delta/transactions")
```

### From the MinIO console

1. Open <http://localhost:9001> and log in with `admin` / `adminadmin`.
2. Open the bucket `lake`, then `delta/transactions`.
3. The `.parquet` files are the data and `_delta_log/` lists which files belong to
   each table version. Files can be downloaded here.

Read the tables through Delta rather than by opening single Parquet files: only the
transaction log says which files are part of the current version.

## Reliability and consistency

Every service has a restart policy, long-running services have a healthcheck, and
services start only when what they depend on is healthy. PostgreSQL, Kafka and MinIO
keep their data in named volumes.

Each step remembers its own position, so any service can stop and continue:

| Step | What is remembered | After a crash |
|---|---|---|
| CSV to PostgreSQL | The rows themselves | The simulator inserts only the missing rows |
| PostgreSQL to Kafka | Replication slot and Kafka Connect offsets | PostgreSQL keeps its log until Debezium confirms it. Debezium may send some events **twice**, but none is lost |
| Kafka to Delta | Spark checkpoint on MinIO | Spark repeats the unfinished micro-batch |
| Delta table | Primary key, `lsn` and `op` of each change | Changes that are already stored are skipped |

Checkpoints alone are not enough. They stop Spark from reading a Kafka message twice,
but they cannot tell that Debezium sent the same change twice. They also leave a gap:
if Spark stops after writing to Delta but before saving the checkpoint, it writes that
batch again. The job therefore writes with a `MERGE` that inserts a change only if its
primary key, `lsn` and `op` are not in the table yet. A Delta commit is atomic, so a
half-written batch is never visible.

The Kafka topics keep all events (`retention.ms=-1`). Even if the checkpoints are lost,
Spark reads everything again and the result is the same.

These cases were tested while data was flowing, each followed by `scripts/verify.sh`:

- Hard kill and restart of PostgreSQL, Kafka, Schema Registry, Kafka Connect, MinIO and Spark
- `docker compose down` and `up` with the volumes kept
- Deleted Spark checkpoints, so that every event was read again

### Known limits

- There is one Kafka broker and one MinIO node, so losing a volume means losing its data.
- While Debezium is stopped, PostgreSQL keeps its log for it without a size limit.
  Do not leave `connect` stopped for long while data is being written.
- If Debezium is interrupted during its very first snapshot, it takes a new one. The
  history can then contain two `r` rows for the same record. The `_current` views are
  not affected.
- A column added in PostgreSQL does not stop the pipeline, but it reaches the Delta
  tables only after it is added to `TABLES` in `spark/stream_to_delta.py` and the
  platform is started again with empty volumes.
- Only one Spark job may write to the Delta tables at a time. Do not scale `spark`.
- The checkpoints belong to the current Kafka topics. Remove all volumes together, not
  only Kafka's.

## Stop and remove

```bash
docker compose down                          # stop, keep the data
docker compose --profile tools down -v       # also delete all data
docker compose --profile tools down -v --rmi all   # also delete the images
```

## Notes

**Test data.** The CSVs are in the repository. `data/generate_csv.py` creates identical
files from a fixed seed:

```bash
docker compose run --rm --no-deps --user "$(id -u):$(id -g)" \
  -v ./data:/out simulator python /out/generate_csv.py
```

**Differences from the course tutorials**

- **Delta instead of Parquet**, as the project description requires.
- **AVRO instead of JSON.** Debezium images no longer include the Confluent converter,
  so `connect/Dockerfile` adds it. Confluent puts 5 bytes (a magic byte and the schema
  id) before each message. The Spark job uses the id to fetch the schema and removes
  these bytes before calling `from_avro`.
- **Two Kafka listeners**: `kafka:29092` for containers and `localhost:9092` for the host.
  With only `localhost` advertised, other containers cannot connect.
- **`hadoop-aws` 3.3.4** instead of 3.3.6, to match the Hadoop version of Spark 3.5.1.
- **A community build of MinIO.** MinIO has removed its official images and archived its
  repository. [`pgsty/minio`](https://hub.docker.com/r/pgsty/minio) is a maintained fork.

## Troubleshooting

| Problem | Solution |
|---|---|
| `port is already allocated` | Change that port in `.env` |
| `spark` restarts | `docker compose logs spark --tail 50` |
| `connector-init` did not exit with 0 | `docker compose logs connector-init`, then `docker compose run --rm connector-init` |
| Simulator has finished and you want new events | `docker compose --profile tools down -v`, then `docker compose up -d` |
