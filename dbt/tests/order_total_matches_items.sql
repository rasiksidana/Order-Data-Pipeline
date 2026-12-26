-- Fails for any order whose items don't add up to its total.
SELECT o.order_id, o.total_inr, sum(i.line_total_inr) AS items_total_inr
FROM {{ ref('fct_orders') }} o
LEFT JOIN {{ ref('fct_order_items') }} i USING (order_id)
GROUP BY o.order_id, o.total_inr
HAVING o.total_inr IS DISTINCT FROM sum(i.line_total_inr)
