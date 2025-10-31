select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    



select card_key
from "payments_warehouse"."public"."dim_card"
where card_key is null



      
    ) dbt_internal_test