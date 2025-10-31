select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

select
    card_key as unique_field,
    count(*) as n_records

from "payments_warehouse"."public"."dim_card"
where card_key is not null
group by card_key
having count(*) > 1



      
    ) dbt_internal_test