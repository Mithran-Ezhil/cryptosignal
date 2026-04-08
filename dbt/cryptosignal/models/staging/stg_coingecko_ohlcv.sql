with source as (
    select * from {{ source('raw', 'coingecko_ohlcv') }}
),

renamed as (
    select
        coin_id,
        price_date::date        as price_date,
        close_price::float      as close_price,
        volume_usd::float       as volume_usd,
        market_cap_usd::float   as market_cap_usd,
        ingested_at

    from source
    where close_price is not null
      and price_date is not null
)

select * from renamed