-- Date dimension model with business logic

{{ config(materialized='table', schema='analytics') }}

WITH date_dimension AS (
    SELECT * FROM {{ ref('stg_date') }}
),

enhanced_date AS (
    SELECT
        *,
        -- Business day indicator (Monday-Friday, not holiday)
        CASE
            WHEN day_of_week BETWEEN 2 AND 6 AND NOT is_holiday THEN TRUE
            ELSE FALSE
        END as is_business_day,

        -- Weekend indicator
        CASE
            WHEN day_of_week IN (1, 7) OR is_weekend THEN TRUE
            ELSE FALSE
        END as is_weekend_day,

        -- Quarter name
        CASE quarter
            WHEN 1 THEN 'Q1'
            WHEN 2 THEN 'Q2'
            WHEN 3 THEN 'Q3'
            WHEN 4 THEN 'Q4'
        END as quarter_name,

        -- Month quarter
        CASE
            WHEN month IN (1, 2, 3) THEN 'Q1'
            WHEN month IN (4, 5, 6) THEN 'Q2'
            WHEN month IN (7, 8, 9) THEN 'Q3'
            WHEN month IN (10, 11, 12) THEN 'Q4'
        END as month_quarter,

        -- Season
        CASE
            WHEN month IN (12, 1, 2) THEN 'Winter'
            WHEN month IN (3, 4, 5) THEN 'Spring'
            WHEN month IN (6, 7, 8) THEN 'Summer'
            WHEN month IN (9, 10, 11) THEN 'Fall'
        END as season,

        -- Days since epoch (for time series analysis)
        EXTRACT(epoch FROM full_date - '1970-01-01'::date) / 86400 as days_since_epoch

    FROM date_dimension
)

SELECT
    date_key,
    full_date,
    year,
    month,
    day,
    quarter,
    quarter_name,
    day_of_week,
    month_name,
    day_name,
    is_weekend_day,
    is_business_day,
    is_holiday,
    fiscal_year,
    fiscal_quarter,
    month_quarter,
    season,
    days_since_epoch,
    created_at

FROM enhanced_date

ORDER BY full_date
