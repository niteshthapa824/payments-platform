select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
    

select
    merchant_key as unique_field,
    count(*) as n_records

from "payments_warehouse"."public"."dim_merchant"
where merchant_key is not null
group by merchant_key
having count(*) > 1



      
    ) dbt_internal_test