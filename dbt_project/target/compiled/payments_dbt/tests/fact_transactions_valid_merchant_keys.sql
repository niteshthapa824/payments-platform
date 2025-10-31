-- Test referential integrity between transactions and merchants
select ft.transaction_key, ft.merchant_key, dm.merchant_id
from "payments_warehouse"."public"."fact_transactions" ft
left join "payments_warehouse"."public"."dim_merchant" dm on ft.merchant_key = dm.merchant_key
where ft.merchant_key is not null and dm.merchant_key is null