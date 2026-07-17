{{ config(materialized='table', schema='gold') }}

SELECT 
  c.customer_id,
  c.customer_name,
  c.customer_type,
  COUNT(o.order_id) AS total_orders,
  SUM(o.order_total) AS total_spent
FROM {{ ref('silver_customers') }} c
LEFT JOIN {{ ref('raw_orders') }} o 
  ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.customer_name, c.customer_type