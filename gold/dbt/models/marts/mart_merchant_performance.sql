-- Merchant performance mart for business reporting

{{ config(materialized='table', schema='analytics') }}

WITH transaction_facts AS (
    SELECT * FROM {{ ref('stg_transactions') }}
),

merchant_performance AS (
    SELECT
        dm.merchant_key,
        dm.merchant_id,
        dm.merchant_name,
        dm.merchant_category,
        dm.mcc,
        dm.risk_category,
        dm.is_blacklisted,

        -- Transaction metrics
        COUNT(t.transaction_key) as total_transactions,
        SUM(t.amount_usd) as total_volume_usd,
        AVG(t.amount_usd) as avg_transaction_amount,

        -- Success metrics
        COUNT(CASE WHEN t.clean_auth_result = 'APPROVED' THEN 1 END) as approved_transactions,
        ROUND(
            (COUNT(CASE WHEN t.clean_auth_result = 'APPROVED' THEN 1 END) * 100.0 / NULLIF(COUNT(*), 0)),
            2
        ) as approval_rate_percent,

        -- Fraud metrics
        COUNT(CASE WHEN t.is_fraudulent = TRUE THEN 1 END) as fraudulent_transactions,
        SUM(CASE WHEN t.is_fraudulent = TRUE THEN t.amount_usd ELSE 0 END) as fraudulent_volume_usd,
        ROUND(
            (COUNT(CASE WHEN t.is_fraudulent = TRUE THEN 1 END) * 100.0 / NULLIF(COUNT(*), 0)),
            2
        ) as fraud_rate_percent,

        -- Risk metrics
        AVG(t.risk_score) as avg_risk_score,
        MAX(t.risk_score) as max_risk_score,
        MIN(t.risk_score) as min_risk_score,

        -- Channel preferences
        COUNT(CASE WHEN t.clean_channel = 'POS' THEN 1 END) as pos_transactions,
        COUNT(CASE WHEN t.clean_channel = 'ONLINE' THEN 1 END) as online_transactions,
        COUNT(CASE WHEN t.clean_channel = 'MOBILE' THEN 1 END) as mobile_transactions,
        COUNT(CASE WHEN t.clean_channel = 'ATM' THEN 1 END) as atm_transactions,

        -- Time-based metrics (using date from transactions)
        MIN(dd.full_date) as first_transaction_date,
        MAX(dd.full_date) as last_transaction_date,
        COUNT(DISTINCT dd.full_date) as active_days,

        -- Performance categories
        CASE
            WHEN SUM(t.amount_usd) >= 100000 THEN 'HIGH_VOLUME'
            WHEN SUM(t.amount_usd) >= 10000 THEN 'MEDIUM_VOLUME'
            ELSE 'LOW_VOLUME'
        END as volume_category,

        CASE
            WHEN AVG(t.risk_score) >= 70 THEN 'HIGH_RISK'
            WHEN AVG(t.risk_score) >= 40 THEN 'MEDIUM_RISK'
            ELSE 'LOW_RISK'
        END as risk_category_computed,

        -- Data quality
        COUNT(CASE WHEN t.amount_usd IS NULL THEN 1 END) as null_amount_count,
        COUNT(CASE WHEN t.card_key IS NULL THEN 1 END) as null_card_key_count

    FROM transaction_facts t
    JOIN {{ source('payments_warehouse', 'dim_merchant') }} dm ON t.merchant_key = dm.merchant_key
    JOIN {{ ref('dim_date') }} dd ON t.date_key = dd.date_key
    GROUP BY
        dm.merchant_key, dm.merchant_id, dm.merchant_name, dm.merchant_category,
        dm.mcc, dm.risk_category, dm.is_blacklisted
)

SELECT * FROM merchant_performance ORDER BY total_volume_usd DESC
