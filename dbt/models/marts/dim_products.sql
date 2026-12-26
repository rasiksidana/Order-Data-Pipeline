SELECT id AS product_id, name AS product_name, unit, category,
       (price_paise / 100.0)::numeric(12, 2) AS current_price_inr
FROM {{ source('raw', 'products') }}
