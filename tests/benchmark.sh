#!/usr/bin/env bash
# Measures how fast the pipeline catches up and how far behind it runs.
# It DELETES this project's Docker volumes before each run.
set -euo pipefail
cd "$(dirname "$0")/.."
export PAST_ORDERS=${PAST_ORDERS:-200000}
warehouse() { docker compose exec -T warehouse psql -U warehouse -qAtc "$1"; }

for run in $(seq "${RUNS:-3}"); do
  docker compose down -v 2>/dev/null
  docker compose up -d --wait shop-db warehouse kafka 2>/dev/null
  docker compose up create-topic past-orders 2>/dev/null >/dev/null
  total=$(docker compose exec -T shop-db psql -U postgres -d quickcommerce -qAtc "SELECT count(*) FROM order_events")

  start=$(date +%s.%N)
  docker compose up -d --no-deps relay spark 2>/dev/null
  until [ "$(warehouse "SELECT count(*) FROM raw.order_events")" -ge "$total" ]; do sleep 0.5; done
  warehouse "SELECT 'Run $run: $total events in '
      || round(extract(epoch FROM max(loaded_at))::numeric - $start, 1) || ' s from a cold start, and '
      || round((SELECT sum(added) FROM (SELECT added FROM raw.load_batches WHERE added > 0 ORDER BY id OFFSET 1) b)
         / extract(epoch FROM max(loaded_at) - (SELECT min(loaded_at) FROM raw.load_batches WHERE added > 0)))
      || ' events/s once running' FROM raw.load_batches WHERE added > 0"

  since=$(warehouse "SELECT now()")
  docker compose run --rm -T --no-deps live-orders python simulate.py live --rate "${RATE:-50}" --seconds 40 2>/dev/null
  sleep 6
  warehouse "SELECT 'Run $run: ' || count(*) || ' live events, from shop to warehouse in '
      || round((percentile_cont(0.5) WITHIN GROUP (ORDER BY s))::numeric, 2) || ' s median, '
      || round((percentile_cont(0.95) WITHIN GROUP (ORDER BY s))::numeric, 2) || ' s p95'
    FROM (SELECT extract(epoch FROM loaded_at - occurred_at) AS s FROM raw.order_events WHERE occurred_at > '$since') e"
done
