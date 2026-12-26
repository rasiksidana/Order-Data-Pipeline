-- Fails for any order that reached a step before the one it depends on.
SELECT order_id
FROM {{ ref('fct_orders') }}
WHERE confirmed_at < placed_at
   OR packing_at < confirmed_at
   OR out_for_delivery_at < packing_at
   OR delivered_at < out_for_delivery_at
