with prices as (
    select * from {{ ref('stg_coingecko_ohlcv') }}
),

with_returns as (
    select
        coin_id,
        price_date,
        close_price,
        volume_usd,
        market_cap_usd,

        -- 1-day return
        lag(close_price) over (
            partition by coin_id order by price_date
        )                                                   as prev_close,

        round(
            (close_price - lag(close_price) over (
                partition by coin_id order by price_date
            )) / nullif(lag(close_price) over (
                partition by coin_id order by price_date
            ), 0) * 100,
        4)                                                  as return_1d_pct,

        -- 7-day return
        round(
            (close_price - lag(close_price, 7) over (
                partition by coin_id order by price_date
            )) / nullif(lag(close_price, 7) over (
                partition by coin_id order by price_date
            ), 0) * 100,
        4)                                                  as return_7d_pct,

        -- 30-day return
        round(
            (close_price - lag(close_price, 30) over (
                partition by coin_id order by price_date
            )) / nullif(lag(close_price, 30) over (
                partition by coin_id order by price_date
            ), 0) * 100,
        4)                                                  as return_30d_pct,

        -- 7-day rolling volatility (std dev of daily returns)
        round(
            stddev(close_price) over (
                partition by coin_id
                order by price_date
                rows between 6 preceding and current row
            ),
        4)                                                  as volatility_7d

    from prices
)

select
    coin_id,
    price_date,
    close_price,
    prev_close,
    return_1d_pct,
    return_7d_pct,
    return_30d_pct,
    volatility_7d,
    volume_usd,
    market_cap_usd

from with_returns