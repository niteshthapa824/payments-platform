
  
    

  create  table "payments_warehouse"."public"."dim_card__dbt_tmp"
  
  
    as
  
  (
    

with distinct_cards as (
    select distinct card_hash
    from "payments_warehouse"."public"."stg_payments_clean"
    where card_hash is not null
)

select
    dense_rank() over (order by card_hash) as card_key,
    card_hash,
    left(card_hash, 6) as card_bin,
    null::text as card_brand,
    null::text as card_type,
    null::text as issuing_country,
    true as is_active,
    current_timestamp as created_at,
    current_timestamp as updated_at
from distinct_cards
  );
  