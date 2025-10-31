-- Test: Currency codes should be valid

{{ config(severity='warn') }}

SELECT
    transaction_id,
    currency_key,
    amount_usd
FROM {{ ref('stg_transactions') }} t
LEFT JOIN {{ source('payments_warehouse', 'dim_currency') }} c ON t.currency_key = c.currency_key
WHERE c.currency_key IS NULL OR NOT c.is_active
