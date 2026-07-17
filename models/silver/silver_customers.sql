{{ config(materialized='table', schema='silver') }}

SELECT 
  id AS customer_id,
  name AS customer_name,
  signup_date,
  CASE 
    WHEN signup_date >= '2024-01-01' THEN 'New'
    ELSE 'Existing'
  END AS customer_type
FROM {{ ref('bronze_customers') }}