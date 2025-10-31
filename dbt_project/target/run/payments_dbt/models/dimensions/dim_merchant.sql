
  
    

  create  table "payments_warehouse"."public"."dim_merchant__dbt_tmp"
  
  
    as
  
  (
    

with source as (
    select
        merchant_id,
        coalesce(merchant_country, 'UNKNOWN') as merchant_country_raw,
        coalesce(merchant_city, 'UNKNOWN') as merchant_city_raw,
        coalesce(mcc, '0000') as mcc_raw,
        coalesce(processed_at, event_ts) as sort_ts,
        coalesce(risk_score, 0) as risk_score,
        coalesce(is_fraudulent, false) as is_fraudulent
    from "payments_warehouse"."public"."stg_payments_clean"
    where merchant_id is not null
),

enriched as (
    select
        merchant_id,
        first_value(merchant_country_raw) over w_complete as merchant_country,
        first_value(merchant_city_raw) over w_complete as merchant_city,
        first_value(mcc_raw) over w_complete as mcc,
        avg(risk_score) over (partition by merchant_id) as avg_risk_score,
        max(case when is_fraudulent then 1 else 0 end) over (partition by merchant_id) as has_fraud_history,
        count(*) over (partition by merchant_id) as total_transactions,
        row_number() over w_rank as rn
    from source
    window
        w_rank as (partition by merchant_id order by sort_ts desc nulls last),
        w_complete as (
            partition by merchant_id
            order by sort_ts desc nulls last
            rows between unbounded preceding and unbounded following
        )
),

mcc_lookup as (
    select *
    from (
        values
            ('5411', 'Grocery Stores'),
            ('5814', 'Fast Food Restaurants'),
            ('5912', 'Drug Stores and Pharmacies'),
            ('4121', 'Taxicabs and Limousines'),
            ('7995', 'Gambling Transactions'),
            ('5541', 'Service Stations'),
            ('4899', 'Streaming Services'),
            ('5311', 'Department Stores')
    ) as l(mcc, mcc_description)
)

select
    dense_rank() over (order by enriched.merchant_id) as merchant_key,
    enriched.merchant_id,
    enriched.merchant_id as merchant_name,
    case
        when enriched.mcc = '5411' then 'Retail'
        when enriched.mcc = '5814' then 'Food & Beverage'
        when enriched.mcc = '5912' then 'Healthcare'
        when enriched.mcc = '4121' then 'Transportation'
        when enriched.mcc = '7995' then 'Entertainment'
        when enriched.mcc = '5541' then 'Fuel'
        when enriched.mcc = '4899' then 'Streaming'
        when enriched.mcc = '5311' then 'Retail'
        else 'OTHER'
    end as merchant_category,
    enriched.mcc,
    coalesce(mcc_lookup.mcc_description, 'Unmapped MCC') as mcc_description,
    enriched.merchant_country,
    enriched.merchant_city,
    case
        when enriched.avg_risk_score >= 80 then 'HIGH'
        when enriched.avg_risk_score >= 50 then 'MEDIUM'
        else 'LOW'
    end as risk_category,
    (enriched.has_fraud_history > 0) as is_blacklisted,
    enriched.total_transactions,
    current_timestamp as created_at,
    current_timestamp as updated_at
from enriched
left join mcc_lookup on enriched.mcc = mcc_lookup.mcc
where rn = 1
  );
  