select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      -- Custom test for high-value transactions that should be flagged
select ft.transaction_key, ft.amount_usd, dm.merchant_id, ft.risk_score
from "payments_warehouse"."public"."fact_transactions" ft
join "payments_warehouse"."public"."dim_merchant" dm on ft.merchant_key = dm.merchant_key
where ft.amount_usd > 10000
  and ft.risk_score < 50
      
    ) dbt_internal_test