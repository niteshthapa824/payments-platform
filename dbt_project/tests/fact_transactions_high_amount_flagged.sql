-- Custom test for high-value transactions that should be flagged
select ft.transaction_key, ft.amount_usd, dm.merchant_id, ft.risk_score
from {{ ref('fact_transactions') }} ft
join {{ ref('dim_merchant') }} dm on ft.merchant_key = dm.merchant_key
where ft.amount_usd > {{ var('high_amount_threshold', 10000) }}
  and ft.risk_score < 50
