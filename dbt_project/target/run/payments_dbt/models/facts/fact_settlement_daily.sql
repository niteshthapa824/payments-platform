
  
    

  create  table "payments_warehouse"."public"."fact_settlement_daily__dbt_tmp"
  
  
    as
  
  (
    

with transactions as (
    select
        ft.date_key,
        ft.merchant_key,
        ft.currency_key,
        ft.amount_usd,
        ft.auth_result,
        ft.is_fraudulent
    from "payments_warehouse"."public"."fact_transactions" ft
),

aggregated as (
    select
        date_key,
        merchant_key,
        currency_key,
        count(*) as total_transactions,
        sum(amount_usd) as total_amount_usd,
        sum(case when auth_result = 'APPROVED' then 1 else 0 end) as approved_transactions,
        sum(case when auth_result = 'DECLINED' then 1 else 0 end) as declined_transactions,
        sum(case when is_fraudulent then 1 else 0 end) as fraudulent_transactions,
        avg(amount_usd) as avg_transaction_amount
    from transactions
    group by date_key, merchant_key, currency_key
)

select
    aggregated.date_key,
    aggregated.merchant_key,
    aggregated.currency_key,
    aggregated.total_transactions,
    aggregated.total_amount_usd,
    aggregated.total_amount_usd as total_amount,
    round((aggregated.total_amount_usd * 0.025) + (aggregated.total_transactions * 0.30), 2) as total_fees,
    round(
        aggregated.total_amount_usd - ((aggregated.total_amount_usd * 0.025) + (aggregated.total_transactions * 0.30)),
        2
    ) as net_settlement_amount,
    aggregated.approved_transactions,
    aggregated.declined_transactions,
    aggregated.fraudulent_transactions,
    aggregated.avg_transaction_amount,
    round(
        case
            when aggregated.total_transactions > 0
                then aggregated.approved_transactions::numeric / aggregated.total_transactions * 100
            else 0
        end,
        2
    ) as success_rate_percent,
    current_timestamp as created_at
from aggregated
  );
  