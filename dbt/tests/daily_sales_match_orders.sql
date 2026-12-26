-- Fails if the daily table lost or repeated any order.
SELECT d.orders, d.revenue, o.orders AS expected_orders, o.revenue AS expected_revenue
FROM (SELECT coalesce(sum(orders), 0) AS orders, coalesce(sum(revenue_inr), 0) AS revenue
      FROM {{ ref('daily_store_sales') }}) d
CROSS JOIN (SELECT count(*) AS orders, coalesce(sum(revenue_inr), 0) AS revenue FROM {{ ref('fct_orders') }}) o
WHERE d.orders <> o.orders OR d.revenue <> o.revenue
