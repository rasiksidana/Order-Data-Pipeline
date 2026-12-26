-- Spark keeps loading while dbt runs. Without a limit, the items table could hold
-- an order that the orders table, built a moment earlier, doesn't have yet. The
-- minute allows for a load that has begun but hasn't been committed.
SELECT
  event_id,
  order_id,
  event_type,
  occurred_at,
  user_id,
  store_id,
  total_paise,
  items,
  loaded_at,
  -- Payment news doesn't change where the order is.
  event_type NOT IN ('PAYMENT_FAILED', 'REFUND_DUE', 'REFUNDED') AS changes_status
FROM {{ source('raw', 'order_events') }}
WHERE loaded_at < '{{ run_started_at.isoformat() }}'::timestamptz - interval '1 minute'
