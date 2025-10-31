select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- Test amounts are non-negative
select transaction_key, amount_usd, amount_original
from "payments_warehouse"."public"."fact_transactions"
where amount_usd < 0 or amount_original < 0
      
    ) dbt_internal_test