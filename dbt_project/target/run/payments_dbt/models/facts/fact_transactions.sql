
  
    

  create  table "payments_warehouse"."public"."fact_transactions__dbt_tmp"
  
  
    as
  
  (
    

with base as (
    select *
    from "payments_warehouse"."public"."stg_payments_clean"
),

joined as (
    select
        base.transaction_id,
        base.event_ts,
        base.transaction_date,
        base.processing_date,
        base.processed_at,
        base.amount,
        base.currency,
        base.mcc,
        base.channel,
        base.auth_result,
        base.location,
        base.merchant_country,
        base.merchant_city,
        base.risk_score,
        base.risk_level,
        base.is_fraudulent,
        base.fraud_flags,
        base.velocity_count,
        base.decline_rate,
        base.bronze_batch_id,
        d.date_key,
        c.card_key,
        m.merchant_key,
        cur.currency_key
    from base
    left join "payments_warehouse"."public"."dim_date" d on base.transaction_date = d.full_date
    left join "payments_warehouse"."public"."dim_card" c on base.card_hash = c.card_hash
    left join "payments_warehouse"."public"."dim_merchant" m on base.merchant_id = m.merchant_id
    left join "payments_warehouse"."public"."dim_currency" cur on upper(base.currency) = cur.currency_code
)

select
    dense_rank() over (order by transaction_id) as transaction_key,
    transaction_id,
    coalesce(date_key, 0) as date_key,
    coalesce(card_key, 0) as card_key,
    coalesce(merchant_key, 0) as merchant_key,
    coalesce(currency_key, 0) as currency_key,
    event_ts,
    transaction_date,
    processing_date,
    processed_at,
    amount as amount_original,
    amount as amount_usd,
    1.0::numeric as exchange_rate,
    channel,
    auth_result,
    mcc,
    location,
    merchant_country,
    merchant_city,
    risk_score,
    risk_level,
    is_fraudulent,
    fraud_flags,
    velocity_count,
    decline_rate,
    bronze_batch_id,
    current_timestamp as created_at,
    current_timestamp as updated_at
from joined
  );
  