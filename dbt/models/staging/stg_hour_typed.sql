{{ config(materialized='ephemeral') }}

-- ЛР № 3: приведение типов исходного CSV и сохранение строки-идентификатора.
with source_rows as (
    select
        row_number() over () as _row_id,
        cast(instant as bigint) as instant,
        cast(dteday as date) as dteday,
        cast(season as integer) as season,
        cast(yr as integer) as yr,
        cast(mnth as integer) as mnth,
        cast(hr as integer) as hr,
        cast(holiday as integer) as holiday,
        cast(weekday as integer) as weekday,
        cast(workingday as integer) as workingday,
        cast(weathersit as integer) as weathersit,
        cast(temp as double) as temp,
        cast(atemp as double) as atemp,
        cast(hum as double) as hum,
        cast(windspeed as double) as windspeed,
        cast(casual as bigint) as casual,
        cast(registered as bigint) as registered,
        cast(cnt as bigint) as cnt
    from {{ source('raw', 'hour_csv') }}
)

select * from source_rows
