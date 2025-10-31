
  create view "payments_warehouse"."public"."stg_payments_clean__dbt_tmp"
    
    
  as (
    

with source as (
    select
        transaction_id,
        event_ts,
        transaction_date,
        processing_date,
        processed_at,
        card_hash,
        merchant_id,
        amount,
        currency,
        mcc,
        channel,
        auth_result,
        location,
        merchant_country,
        merchant_city,
        risk_score,
        risk_level,
        is_fraudulent,
        fraud_flags,
        velocity_count,
        decline_rate,
        bronze_batch_id
    from "payments_warehouse"."public"."stg_payments"
)

select *
from source
  );