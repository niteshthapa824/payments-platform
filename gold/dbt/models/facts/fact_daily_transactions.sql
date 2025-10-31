-- Daily transaction aggregations fact model

{{ config(materialized='table', schema='analytics') }}

WITH transactions AS (
    SELECT * FROM {{ ref('stg_transactions') }}
),

daily_agg AS (
    SELECT
        t.date_key,
        dd.year,
        dd.month,
        dd.day,
        dd.month_name,
        dd.day_name,
        dd.is_business_day,
        dd.is_weekend_day,
        dd.quarter,
        dd.season,

        -- Transaction counts
        COUNT(*) as total_transactions,
        COUNT(CASE WHEN t.clean_auth_result = 'APPROVED' THEN 1 END) as approved_transactions,
        COUNT(CASE WHEN t.clean_auth_result = 'DECLINED' THEN 1 END) as declined_transactions,
        COUNT(CASE WHEN t.clean_auth_result = 'PENDING' THEN 1 END) as pending_transactions,

        -- Amount aggregations
        SUM(t.amount_usd) as total_amount_usd,
        AVG(t.amount_usd) as avg_transaction_amount,
        MIN(t.amount_usd) as min_transaction_amount,
        MAX(t.amount_usd) as max_transaction_amount,
        STDDEV(t.amount_usd) as stddev_transaction_amount,

        -- Fraud metrics
        COUNT(CASE WHEN t.is_fraudulent = TRUE THEN 1 END) as fraudulent_transactions,
        SUM(CASE WHEN t.is_fraudulent = TRUE THEN t.amount_usd ELSE 0 END) as fraudulent_amount_usd,
        AVG(CASE WHEN t.is_fraudulent = TRUE THEN t.risk_score END) as avg_fraud_risk_score,

        -- Channel breakdown
        COUNT(CASE WHEN t.clean_channel = 'POS' THEN 1 END) as pos_transactions,
        COUNT(CASE WHEN t.clean_channel = 'ONLINE' THEN 1 END) as online_transactions,
        COUNT(CASE WHEN t.clean_channel = 'MOBILE' THEN 1 END) as mobile_transactions,
        COUNT(CASE WHEN t.clean_channel = 'ATM' THEN 1 END) as atm_transactions,

        -- Success rate
        ROUND(
            (COUNT(CASE WHEN t.clean_auth_result = 'APPROVED' THEN 1 END) * 100.0 / NULLIF(COUNT(*), 0)),
            2
        ) as success_rate_percent,

        -- Fraud rate
        ROUND(
            (COUNT(CASE WHEN t.is_fraudulent = TRUE THEN 1 END) * 100.0 / NULLIF(COUNT(*), 0)),
            2
        ) as fraud_rate_percent,

        -- Average processing time (placeholder for now)
        NULL as avg_processing_seconds,

        -- Transaction velocity (transactions per hour)
        COUNT(*) * 24.0 / 24 as transactions_per_hour, -- Simplified for daily

        -- Data quality indicators
        COUNT(CASE WHEN t.amount_usd IS NULL THEN 1 END) as null_amount_count,
        COUNT(CASE WHEN t.card_key IS NULL THEN 1 END) as null_card_key_count,
        COUNT(CASE WHEN t.merchant_key IS NULL THEN 1 END) as null_merchant_key_count

    FROM transactions t
    JOIN {{ ref('dim_date') }} dd ON t.date_key = dd.date_key
    GROUP BY
        t.date_key, dd.year, dd.month, dd.day, dd.month_name, dd.day_name,
        dd.is_business_day, dd.is_weekend_day, dd.quarter, dd.season
)

SELECT * FROM daily_agg ORDER BY date_key
