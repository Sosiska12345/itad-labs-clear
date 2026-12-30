-- Сингулярный тест: raw = staging + quarantine (баланс строк ЛР № 3).
with raw_rows as (
    select count(*) as raw_cnt from {{ source('raw', 'hour_csv') }}
),
steps as (
    select
        (select count(*) from {{ ref('staging') }}) as staging_cnt,
        (select count(*) from {{ ref('quarantine') }}) as quarantine_cnt
)
select raw_rows.raw_cnt, staging_cnt, quarantine_cnt
from raw_rows
cross join steps
where raw_cnt <> staging_cnt + quarantine_cnt
