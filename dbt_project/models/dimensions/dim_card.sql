{{ config(materialized='table', unique_key='card_key') }}

with distinct_cards as (
    select distinct card_hash
    from {{ ref('stg_payments') }}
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
