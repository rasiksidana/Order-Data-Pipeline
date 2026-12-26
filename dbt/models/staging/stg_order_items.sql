SELECT
  e.order_id,
  (item ->> 'product_id')::integer AS product_id,
  (item ->> 'quantity')::integer AS quantity,
  (item ->> 'price_paise')::bigint AS price_paise,
  e.loaded_at
FROM {{ ref('stg_order_events') }} e
CROSS JOIN LATERAL jsonb_array_elements(e.items) AS item
WHERE e.event_type = 'PENDING_PAYMENT'
