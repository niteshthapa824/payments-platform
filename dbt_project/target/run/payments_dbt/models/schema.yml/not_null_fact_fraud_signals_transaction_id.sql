select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select transaction_id
from "payments_warehouse"."public"."fact_fraud_signals"
where transaction_id is null



      
    ) dbt_internal_test