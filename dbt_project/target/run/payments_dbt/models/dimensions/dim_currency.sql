
  
    

  create  table "payments_warehouse"."public"."dim_currency__dbt_tmp"
  
  
    as
  
  (
    

with currencies as (
    select distinct upper(currency) as currency_code
    from "payments_warehouse"."public"."stg_payments_clean"
    where currency is not null
)

select
    dense_rank() over (order by currency_code) as currency_key,
    currency_code,
    case currency_code
        when 'USD' then 'US Dollar'
        when 'EUR' then 'Euro'
        when 'GBP' then 'British Pound'
        when 'CAD' then 'Canadian Dollar'
        when 'AUD' then 'Australian Dollar'
        else 'Unknown Currency'
    end as currency_name,
    1.0::numeric as exchange_rate_usd,
    false as is_crypto,
    true as is_active,
    current_timestamp as created_at,
    current_timestamp as updated_at
from currencies
  );
  