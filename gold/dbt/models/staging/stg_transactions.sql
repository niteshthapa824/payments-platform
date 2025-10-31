-- Source model for transaction facts

{{ config(materialized='view', schema='staging') }}

WITH source AS (
    SELECT * FROM {{ source('payments_warehouse', 'fact_transactions') }}
),

cleaned AS (
    SELECT
        transaction_key,
        transaction_id,
        date_key,
        card_key,
        merchant_key,
        location_key,
        currency_key,
        amount_original,
        amount_usd,
        channel,
        auth_result,
        processing_timestamp,
        risk_score,
        is_fraudulent,
        fraud_flags,
        batch_id,
        created_at,

        -- Clean and standardize auth_result
        CASE
            WHEN auth_result IS NULL THEN 'UNKNOWN'
            WHEN auth_result NOT IN ('APPROVED', 'DECLINED', 'PENDING') THEN 'UNKNOWN'
            ELSE auth_result
        END as clean_auth_result,

        -- Clean and standardize channel
        CASE
            WHEN channel IS NULL THEN 'UNKNOWN'
            WHEN upper(channel) NOT IN ('POS', 'ONLINE', 'MOBILE', 'ATM') THEN 'UNKNOWN'
            ELSE upper(channel)
        END as clean_channel

    FROM source
)

SELECT * FROM cleaned
