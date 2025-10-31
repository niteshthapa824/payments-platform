
    
    

select
    transaction_id as unique_field,
    count(*) as n_records

from "payments_warehouse"."public"."fact_fraud_signals"
where transaction_id is not null
group by transaction_id
having count(*) > 1


