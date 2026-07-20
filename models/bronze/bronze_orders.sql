{{ config(materialized='incremental', unique_key='order_id', incremental_strategy='merge') }}

SELECT
  order_id,
  customer_id,
  ordered_at,
  store_id,
  subtotal,
  tax_paid,
  order_total,
  COALESCE(raw_orders.inserted_at, CURRENT_TIMESTAMP) AS inserted_at
FROM {{ ref('raw_orders') }} AS raw_orders
WHERE order_id IS NOT NULL
