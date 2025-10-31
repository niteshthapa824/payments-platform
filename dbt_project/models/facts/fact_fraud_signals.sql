{{ config(materialized='table', unique_key='transaction_id') }}

select
    ft.transaction_id,
    ft.transaction_key,
    ft.date_key,
    ft.card_key,
    ft.merchant_key,
    ft.currency_key,
    ft.event_ts,
    ft.amount_usd,
    ft.channel,
    ft.auth_result,
    ft.risk_score,
    ft.risk_level,
    ft.is_fraudulent,
    ft.fraud_flags,
    ft.velocity_count,
    ft.decline_rate,
    ft.bronze_batch_id,
    current_timestamp as created_at
from {{ ref('fact_transactions') }} ft
where ft.is_fraudulent = true
