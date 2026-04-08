with date_spine as (
    select distinct price_date as date_day
    from {{ ref('stg_coingecko_ohlcv') }}
)

select
    date_day,
    year(date_day)                                          as year,
    month(date_day)                                         as month,
    day(date_day)                                           as day,
    quarter(date_day)                                       as quarter,
    dayofweek(date_day)                                     as day_of_week,
    dayname(date_day)                                       as day_name,
    monthname(date_day)                                     as month_name,
    case when dayofweek(date_day) in (0, 6)
        then true else false
    end                                                     as is_weekend,
    date_trunc('week',  date_day)                           as week_start,
    date_trunc('month', date_day)                           as month_start,
    date_trunc('quarter', date_day)                         as quarter_start

from date_spine