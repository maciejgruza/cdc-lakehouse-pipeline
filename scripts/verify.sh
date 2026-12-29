#!/usr/bin/env bash
# Check every component of the running stack, then compare PostgreSQL with the
# Delta tables. The simulator is paused during the comparison, because the
# tables would otherwise change while they are being compared.
# Takes about a minute. Run it from anywhere: ./scripts/verify.sh
set -uo pipefail
cd "$(dirname "$0")/.."

failures=0
check() {   # check <description> <actual> <expected>; an empty result never passes
  if [ -n "$2" ] && [ "$2" = "$3" ]; then
    echo "  OK    $1: $2"
  else
    echo "  FAIL  $1: got '$2', expected '$3'"
    failures=$((failures + 1))
  fi
}
psql_() { docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Atc "$0"' "$1"; }

echo "1. Services"
for service in postgres kafka schema-registry connect minio spark; do
  # Right after "docker compose up", Spark needs some seconds to become healthy.
  for _ in $(seq 30); do
    health=$(docker compose ps "$service" --format '{{.Health}}')
    [ "$health" = healthy ] && break
    sleep 3
  done
  check "$service" "$health" healthy
done

echo "2. PostgreSQL"
check "wal_level" "$(psql_ 'SHOW wal_level')" logical
check "replication slot active" "$(psql_ "SELECT active FROM pg_replication_slots WHERE slot_name = 'debezium_bank'")" t

echo "3. Debezium"
states=$(docker compose exec -T connect curl -fsS http://localhost:8083/connectors/bank-postgres/status |
  grep -o '"state":"[A-Z]*"' | cut -d'"' -f4 | xargs)
check "connector and task" "$states" "RUNNING RUNNING"

echo "4. Schema Registry"
subjects=$(docker compose exec -T schema-registry curl -fsS http://localhost:8081/subjects)
for table in customers accounts transactions; do
  check "schema of $table" "$(grep -o "bank.public.$table-value" <<< "$subjects")" "bank.public.$table-value"
done

echo "5. Pausing the simulator"
was_running=$(docker compose ps simulator --status running -q)
resume() { [ -n "$was_running" ] && docker compose start simulator >/dev/null 2>&1; }
trap resume EXIT
[ -n "$was_running" ] && docker compose stop simulator >/dev/null 2>&1
docker compose build -q consumer >/dev/null 2>&1    # only takes time on the first run

echo "6. Kafka (decoded by the consumer script)"
summary=$(docker compose run --rm -T --entrypoint timeout consumer 60 python consumer.py --exit-at-end \
  2>&1 >/dev/null </dev/null | grep '^  bank')
echo "$summary"
check "topics with decoded events" "$(awk 'NF {print $1}' <<< "$summary" | sort -u | grep -c .)" 3

echo "7. Delta tables on MinIO compared with PostgreSQL"
# One checksum per table over every row, sorted by primary key.
pg_sum() {      # pg_sum <table> <key> <columns> <timestamp column>
  echo "SELECT '$1 ' || count(*) || ' ' || md5(string_agg(concat_ws('|', $3, to_char($4, 'YYYY-MM-DD HH24:MI:SS')), ',' ORDER BY $2)) FROM $1"
}
delta_sum() {   # the same for the current state in Delta
  echo "SELECT concat('RESULT $1 ', count(*), ' ', md5(concat_ws(',', transform(array_sort(collect_list(struct($2 AS k, concat_ws('|', $3, date_format($4, 'yyyy-MM-dd HH:mm:ss')) AS v))), x -> x.v)))) AS r FROM $1_current"
}
duplicates() {  # changes stored more than once
  echo "SELECT concat('RESULT duplicates_$1 ', count(*) - count(DISTINCT $2, lsn, op)) FROM $1"
}
customers=(customers customer_id "customer_id, first_name, last_name, city, segment" created_at)
accounts=(accounts account_id "account_id, customer_id, account_type, currency" opened_at)
transactions=(transactions transaction_id
  "transaction_id, account_id, amount, currency, channel, merchant_category, status" created_at)
threshold=$(docker compose exec -T spark printenv HIGH_VALUE_THRESHOLD)

expected=$(psql_ "$(pg_sum "${customers[@]}") UNION ALL $(pg_sum "${accounts[@]}") UNION ALL $(pg_sum "${transactions[@]}")")
query="$(delta_sum "${customers[@]}") UNION ALL $(delta_sum "${accounts[@]}") UNION ALL $(delta_sum "${transactions[@]}")
  UNION ALL $(duplicates customers customer_id) UNION ALL $(duplicates accounts account_id)
  UNION ALL $(duplicates transactions transaction_id)
  UNION ALL SELECT concat('RESULT wrong_high_value ', count_if(NOT (is_high_value <=> (amount > $threshold)))) FROM transactions
  UNION ALL SELECT concat('RESULT has_updates ', count_if(op = 'u') > 0) FROM transactions"

# Spark may still be working on the last events, so retry until the tables match.
for _ in 1 2 3 4 5; do
  sleep 5
  output=$(docker compose run --rm --no-deps -T spark spark-submit read_delta.py "$query" 2>/dev/null </dev/null |
    grep -o 'RESULT [^|]*' | sed 's/^RESULT //; s/ *$//')
  [ "$(grep -E '^(customers|accounts|transactions) ' <<< "$output" | sort)" = "$(sort <<< "$expected")" ] && break
done
value() { grep "^$1 " <<< "$2"; }
for table in customers accounts transactions; do
  check "$table (rows, checksum)" "$(value $table "$output")" "$(value $table "$expected")"
done
for table in customers accounts transactions; do
  check "duplicated changes" "$(value duplicates_$table "$output")" "duplicates_$table 0"
done
check "is_high_value above $threshold" "$(value wrong_high_value "$output")" "wrong_high_value 0"
check "update history is kept" "$(value has_updates "$output")" "has_updates true"

echo
if [ "$failures" -eq 0 ]; then echo "All checks passed."; else echo "$failures check(s) failed."; exit 1; fi
