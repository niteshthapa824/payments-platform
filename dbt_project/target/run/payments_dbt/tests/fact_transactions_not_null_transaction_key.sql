select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- Ensure transaction_key is populated
select transaction_key
from "payments_warehouse"."public"."fact_transactions"
where transaction_key is null
      
    ) dbt_internal_test