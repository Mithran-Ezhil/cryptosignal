with source as (
    select * from {{ source('raw', 'fear_greed_index') }}
),

renamed as (
    select
        score_date::date    as score_date,
        score::integer      as score,
        score_label,
        case
            when score between 0  and 24  then 'extreme_fear'
            when score between 25 and 44  then 'fear'
            when score between 45 and 55  then 'neutral'
            when score between 56 and 75  then 'greed'
            when score between 76 and 100 then 'extreme_greed'
        end                 as score_category,
        ingested_at

    from source
    where score is not null
      and score_date is not null
)

select * from renamed