{{ config(materialized='table') }}

SELECT id, name, signup_date
FROM {{ ref('raw_customers') }}
