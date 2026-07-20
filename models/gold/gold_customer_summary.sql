{{ config(materialized='table', schema='gold') }}

SELECT 
  c.customer_id,
  c.customer_name,
  c.customer_type,
  COUNT(o.order_id) AS total_orders,
  COALESCE(SUM(o.order_total), 0) AS total_spent,
  MAX(o.inserted_at) AS latest_order_inserted_at,
  CURRENT_TIMESTAMP AS event_write_ts
FROM {{ ref('silver_customers') }} c
LEFT JOIN {{ ref('silver_orders') }} o 
  ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.customer_name, c.customer_type