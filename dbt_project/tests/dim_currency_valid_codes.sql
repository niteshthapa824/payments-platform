-- Test currency codes are valid (3 characters)
SELECT currency_code, COUNT(*) as invalid_count
FROM {{ ref('dim_currency') }}
WHERE LENGTH(currency_code) != 3 OR currency_code !~ '^[A-Z]{3}$'
GROUP BY currency_code
HAVING COUNT(*) > 0
