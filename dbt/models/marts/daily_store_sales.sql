-- One row per store per day, in Indian time.
SELECT
  o.order_date,
  o.store_id,
  s.store_name,
  count(*) AS orders,
  count(*) FILTER (WHERE o.confirmed_at IS NOT NULL) AS paid_orders,
  count(*) FILTER (WHERE o.status = 'EXPIRED') AS expired_orders,
  count(*) FILTER (WHERE o.status = 'CANCELLED') AS cancelled_orders,
  sum(o.revenue_inr) AS revenue_inr,
  percentile_cont(0.5) WITHIN GROUP (ORDER BY o.minutes_to_deliver) AS median_minutes_to_deliver
FROM {{ ref('fct_orders') }} o
JOIN {{ ref('dim_stores') }} s USING (store_id)
GROUP BY o.order_date, o.store_id, s.store_name
