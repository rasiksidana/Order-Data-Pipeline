{{ config(materialized='incremental', unique_key=['order_id', 'product_id'], incremental_strategy='delete+insert',
          indexes=[{'columns': ['order_id', 'product_id'], 'unique': True}]) }}

-- One row per product in an order, at the price the customer was charged.
SELECT
  order_id,
  product_id,
  quantity,
  (price_paise / 100.0)::numeric(12, 2) AS price_inr,
  (quantity * price_paise / 100.0)::numeric(12, 2) AS line_total_inr,
  loaded_at AS last_loaded_at
FROM {{ ref('stg_order_items') }}
{% if is_incremental() %}
WHERE {{ loaded_since_last_run('loaded_at') }}
{% endif %}
