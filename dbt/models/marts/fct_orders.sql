{{ config(materialized='incremental', unique_key='order_id', incremental_strategy='delete+insert',
          indexes=[{'columns': ['order_id'], 'unique': True}, {'columns': ['order_date']}]) }}

-- One row per order, built from its events. When any event of an order arrives,
-- however late, the whole order is worked out again.
WITH changed_orders AS (
  SELECT DISTINCT order_id
  FROM {{ ref('stg_order_events') }}
  {% if is_incremental() %}
  WHERE {{ loaded_since_last_run('loaded_at') }}
  {% endif %}
),

orders AS (
  SELECT
    e.order_id,
    min(e.user_id::text)::uuid AS user_id,
    min(e.store_id) AS store_id,
    max(e.total_paise) AS total_paise,
    (array_agg(e.event_type ORDER BY e.occurred_at DESC, e.event_id DESC)
      FILTER (WHERE e.changes_status))[1] AS status,
    min(e.occurred_at) FILTER (WHERE e.event_type = 'PENDING_PAYMENT') AS placed_at,
    min(e.occurred_at) FILTER (WHERE e.event_type = 'CONFIRMED') AS confirmed_at,
    min(e.occurred_at) FILTER (WHERE e.event_type = 'PACKING') AS packing_at,
    min(e.occurred_at) FILTER (WHERE e.event_type = 'OUT_FOR_DELIVERY') AS out_for_delivery_at,
    min(e.occurred_at) FILTER (WHERE e.event_type = 'DELIVERED') AS delivered_at,
    count(*) FILTER (WHERE e.event_type = 'PAYMENT_FAILED') AS failed_payments,
    max(e.loaded_at) AS last_loaded_at
  FROM {{ ref('stg_order_events') }} e
  JOIN changed_orders USING (order_id)
  GROUP BY e.order_id
)

SELECT
  order_id,
  user_id,
  store_id,
  status,
  placed_at,
  confirmed_at,
  packing_at,
  out_for_delivery_at,
  delivered_at,
  (placed_at AT TIME ZONE 'Asia/Kolkata')::date AS order_date,
  extract(hour FROM placed_at AT TIME ZONE 'Asia/Kolkata')::integer AS order_hour,
  failed_payments,
  (total_paise / 100.0)::numeric(12, 2) AS total_inr,
  -- Money the shop keeps: paid for, and not cancelled afterwards.
  (CASE WHEN confirmed_at IS NOT NULL AND status <> 'CANCELLED' THEN total_paise / 100.0 ELSE 0 END)::numeric(12, 2)
    AS revenue_inr,
  (extract(epoch FROM delivered_at - placed_at) / 60)::numeric(8, 2) AS minutes_to_deliver,
  last_loaded_at
FROM orders
WHERE placed_at IS NOT NULL
