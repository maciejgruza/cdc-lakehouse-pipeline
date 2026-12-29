#!/usr/bin/env bash
# Register the Debezium connector, or update it if it already exists, then wait
# until its task is running. Safe to run repeatedly.
#
# docker compose runs this automatically (service "connector-init"). By hand:
#   docker compose run --rm connector-init
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONFIG_FILE="${1:-$(dirname "$0")/postgres-connector.json}"
TIMEOUT="${TIMEOUT:-180}"

json() { python3 -c "import json,sys; d=json.load(sys.stdin); print($1)"; }

name=$(json 'd["name"]' < "$CONFIG_FILE")

echo "Waiting for Kafka Connect at $CONNECT_URL"
curl -fsS -o /dev/null --retry 30 --retry-delay 2 --retry-all-errors "$CONNECT_URL/connectors" 2>/dev/null

echo "Registering connector '$name' at $CONNECT_URL"
while true; do
  code=$(curl -sS -o /tmp/response -w '%{http_code}' -X POST "$CONNECT_URL/connectors" \
    -H 'Content-Type: application/json' --data @"$CONFIG_FILE" || true)
  if [ "$code" = 409 ]; then
    # Already registered (or Connect is rebalancing): update the configuration.
    code=$(json 'json.dumps(d["config"])' < "$CONFIG_FILE" |
      curl -sS -o /tmp/response -w '%{http_code}' -X PUT "$CONNECT_URL/connectors/$name/config" \
        -H 'Content-Type: application/json' --data @- || true)
  fi
  case "$code" in
    200) echo "Connector already existed, configuration updated"; break ;;
    201) echo "Connector created"; break ;;
    400) echo "Kafka Connect rejected the configuration:" >&2; cat /tmp/response >&2; exit 1 ;;
  esac
  if [ "$SECONDS" -ge "$TIMEOUT" ]; then
    echo "Giving up, last answer was HTTP $code:" >&2; cat /tmp/response >&2; exit 1
  fi
  sleep 3
done

# On a first start the simulator may still be creating the tables, in which case
# the task fails and has to be restarted.
state=UNKNOWN
while [ "$SECONDS" -lt "$TIMEOUT" ]; do
  sleep 3
  # "RUNNING RUNNING" = connector and its task.
  curl -sS -o /tmp/status "$CONNECT_URL/connectors/$name/status" || continue
  state=$(json '" ".join([d["connector"]["state"]] + [t["state"] for t in d["tasks"]])' < /tmp/status) || continue
  echo "Connector and task state: $state"
  case "$state" in
    "RUNNING RUNNING") exit 0 ;;
    *FAILED*)
      json '"\n".join((p.get("trace") or "").split("\n")[0] for p in [d["connector"]] + d["tasks"]).strip()' < /tmp/status || true
      curl -sS -o /dev/null -X POST \
        "$CONNECT_URL/connectors/$name/restart?includeTasks=true&onlyFailed=true" || true ;;
  esac
done
echo "Connector '$name' is not running after ${TIMEOUT}s (last state: $state)" >&2
exit 1
