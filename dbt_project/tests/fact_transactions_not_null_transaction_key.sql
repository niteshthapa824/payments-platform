-- Ensure transaction_key is populated
select transaction_key
from {{ ref('fact_transactions') }}
where transaction_key is null
