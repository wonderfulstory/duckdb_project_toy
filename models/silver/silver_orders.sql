{{ config(materialized='incremental', schema='silver', unique_key='order_id', incremental_strategy='merge') }}

SELECT
  order_id,
  customer_id,
  ordered_at,
  store_id,
  subtotal,
  tax_paid,
  order_total,
  inserted_at
FROM {{ ref('bronze_orders') }}
