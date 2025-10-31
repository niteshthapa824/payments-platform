select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- Test currency codes are valid (3 characters)
SELECT currency_code, COUNT(*) as invalid_count
FROM "payments_warehouse"."public"."dim_currency"
WHERE LENGTH(currency_code) != 3 OR currency_code !~ '^[A-Z]{3}$'
GROUP BY currency_code
HAVING COUNT(*) > 0
      
    ) dbt_internal_test