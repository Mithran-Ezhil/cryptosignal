with coins as (
    select distinct coin_id
    from {{ ref('stg_coingecko_ohlcv') }}
)

select
    coin_id,
    case coin_id
        when 'bitcoin'  then 'BTC'
        when 'ethereum' then 'ETH'
        when 'solana'   then 'SOL'
        else upper(coin_id)
    end                         as symbol,
    case coin_id
        when 'bitcoin'  then 'Bitcoin'
        when 'ethereum' then 'Ethereum'
        when 'solana'   then 'Solana'
        else coin_id
    end                         as coin_name,
    case coin_id
        when 'bitcoin'  then 'Layer 1'
        when 'ethereum' then 'Layer 1'
        when 'solana'   then 'Layer 1'
        else 'Other'
    end                         as category,
    case coin_id
        when 'bitcoin'  then 21000000
        when 'ethereum' then null
        when 'solana'   then null
    end                         as max_supply

from coins