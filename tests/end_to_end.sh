#!/usr/bin/env bash
# Runs the whole pipeline in Docker, stops parts of it without warning, sends
# bad messages, and checks that the warehouse still matches the shop exactly.
# Start with an empty pipeline: docker compose down -v
set -euo pipefail
cd "$(dirname "$0")/.."
export PAST_ORDERS=${PAST_ORDERS:-20000}

warehouse() { docker compose exec -T warehouse psql -U warehouse -qAtc "$1"; }
shop() { docker compose exec -T shop-db psql -U postgres -d quickcommerce -qAtc "$1"; }
loaded() { warehouse "SELECT count(*) FROM raw.order_events"; }
wait_for() { # description, seconds, command that prints t when ready
  local deadline=$((SECONDS + $2))
  until [ "$("${@:3}" 2>/dev/null)" = t ]; do
    if [ $SECONDS -gt $deadline ]; then
      echo "FAILED: gave up waiting for $1"; docker compose ps -a; docker compose logs --tail 40 relay spark airflow; exit 1
    fi
    sleep 1
  done
  echo "ok: $1"
}

docker compose up -d "$@"
total=$(shop "SELECT count(*) FROM order_events")

for round in 1 2; do
  before=$(loaded)
  wait_for "round $round, Spark is loading" 180 warehouse "SELECT count(*) > $before FROM raw.order_events"
  docker compose kill relay spark 2>/dev/null
  echo "Killed the relay and Spark with $(loaded) of $total events loaded"
  docker compose up -d relay spark 2>/dev/null
done
wait_for "every past event is loaded" 300 warehouse "SELECT count(*) >= $total FROM raw.order_events"

docker compose exec -T relay python send_bad_events.py
wait_for "7 bad messages are set aside" 60 warehouse "SELECT count(*) = 7 FROM raw.rejected_events"
wait_for "copies are ignored" 60 warehouse "SELECT sum(duplicates) >= 500 FROM raw.load_batches"
warehouse "SELECT reason FROM raw.rejected_events ORDER BY kafka_offset"

wait_for "Airflow has built the reports and compared them" 900 warehouse "SELECT count(*) >= 3 FROM raw.reconciliations"
warehouse "SELECT measure, in_shop, in_warehouse FROM raw.reconciliations ORDER BY id LIMIT 3"
[ "$(warehouse "SELECT bool_and(in_shop = in_warehouse) FROM raw.reconciliations")" = t ]
echo "Passed: the warehouse matches the shop"
