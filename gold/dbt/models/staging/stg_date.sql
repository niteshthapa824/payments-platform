-- Source models for the payments data platform
-- These models define the raw source tables

-- Source: Date Dimension
{{ config(materialized='view', schema='staging') }}

WITH source AS (
    SELECT * FROM {{ source('payments_warehouse', 'dim_date') }}
)

SELECT
    date_key,
    full_date,
    year,
    month,
    day,
    quarter,
    day_of_week,
    month_name,
    day_name,
    is_weekend,
    is_holiday,
    fiscal_year,
    fiscal_quarter,
    created_at
FROM source
