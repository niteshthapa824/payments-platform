-- Ensure transaction_key is populated
select transaction_key
from "payments_warehouse"."public"."fact_transactions"
where transaction_key is null