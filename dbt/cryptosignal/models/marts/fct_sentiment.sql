with sentiment as (
    select * from {{ ref('stg_fear_greed') }}
),

btc_prices as (
    select
        coin_id,
        price_date,
        close_price,
        return_1d_pct,
        return_7d_pct
    from {{ ref('fct_daily_prices') }}
    where coin_id = 'bitcoin'
)

select
    s.score_date,
    s.score,
    s.score_label,
    s.score_category,

    -- next day BTC price change (did fear predict tomorrow's move?)
    lead(b.return_1d_pct) over (
        order by s.score_date
    )                                       as next_day_btc_return_pct,

    -- same day BTC data
    b.close_price                           as btc_close_price,
    b.return_1d_pct                         as btc_return_1d_pct,
    b.return_7d_pct                         as btc_return_7d_pct,

    -- 7-day rolling avg sentiment
    round(avg(s.score) over (
        order by s.score_date
        rows between 6 preceding and current row
    ), 2)                                   as avg_score_7d

from sentiment s
left join btc_prices b
    on s.score_date = b.price_date