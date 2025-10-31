-- Test: Transaction amounts should be non-negative

{{ config(severity='error') }}

SELECT
    transaction_id,
    amount_usd
FROM {{ ref('stg_transactions') }}
WHERE amount_usd < 0
