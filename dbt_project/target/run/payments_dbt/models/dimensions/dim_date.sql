
  
    

  create  table "payments_warehouse"."public"."dim_date__dbt_tmp"
  
  
    as
  
  (
    

with distinct_dates as (
    select distinct
        transaction_date as full_date
    from "payments_warehouse"."public"."stg_payments_clean"
    where transaction_date is not null
)

select
    cast(to_char(full_date, 'YYYYMMDD') as integer) as date_key,
    full_date,
    extract(year from full_date) as year,
    extract(month from full_date) as month,
    extract(day from full_date) as day,
    extract(quarter from full_date) as quarter,
    extract(isodow from full_date) as day_of_week,
    to_char(full_date, 'Month') as month_name,
    to_char(full_date, 'Day') as day_name,
    case when extract(isodow from full_date) in (6, 7) then true else false end as is_weekend,
    false as is_holiday,
    extract(year from full_date) as fiscal_year,
    extract(quarter from full_date) as fiscal_quarter,
    current_timestamp as created_at,
    current_timestamp as updated_at
from distinct_dates
  );
  