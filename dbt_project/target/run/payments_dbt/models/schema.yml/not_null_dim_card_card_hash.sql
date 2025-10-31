select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select card_hash
from "payments_warehouse"."public"."dim_card"
where card_hash is null



      
    ) dbt_internal_test