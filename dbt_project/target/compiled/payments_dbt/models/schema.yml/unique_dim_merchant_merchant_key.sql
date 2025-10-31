
    
    

select
    merchant_key as unique_field,
    count(*) as n_records

from "payments_warehouse"."public"."dim_merchant"
where merchant_key is not null
group by merchant_key
having count(*) > 1


