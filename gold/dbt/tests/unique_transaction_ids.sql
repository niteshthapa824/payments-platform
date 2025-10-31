-- Data quality tests for the payments platform

-- Test: Transaction IDs should be unique
{{ config(severity='error') }}

WITH transaction_counts AS (
    SELECT
        transaction_id,
        COUNT(*) as count
    FROM {{ ref('stg_transactions') }}
    GROUP BY transaction_id
)

SELECT * FROM transaction_counts WHERE count > 1
