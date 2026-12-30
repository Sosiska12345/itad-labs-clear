-- Сингулярный тест: метрики ЛР № 5 согласованы с hourly_values и hourly_rentals.
with hourly as (
    select count(*) as hours_cnt, sum(cnt) as total_rentals
    from {{ ref('hourly_values') }}
),
mart_rows as (
    select count(*) as hours_cnt, sum(cnt) as total_rentals
    from {{ ref('hourly_rentals') }}
),
by_weather as (
    select sum(hours_cnt) as hours_cnt, sum(total_rentals) as total_rentals
    from {{ ref('metrics_by_weather') }}
),
by_daytype as (
    select sum(hours_cnt) as hours_cnt, sum(total_rentals) as total_rentals
    from {{ ref('metrics_by_weather_daytype') }}
),
checks as (
    select 'hourly_rentals_vs_hourly_values' as check_name,
           mart_rows.hours_cnt, mart_rows.total_rentals,
           hourly.hours_cnt as expected_hours, hourly.total_rentals as expected_total
    from mart_rows cross join hourly
    union all
    select 'metrics_by_weather',
           by_weather.hours_cnt, by_weather.total_rentals,
           hourly.hours_cnt, hourly.total_rentals
    from by_weather cross join hourly
    union all
    select 'metrics_by_weather_daytype',
           by_daytype.hours_cnt, by_daytype.total_rentals,
           hourly.hours_cnt, hourly.total_rentals
    from by_daytype cross join hourly
)
select *
from checks
where hours_cnt is distinct from expected_hours
   or total_rentals is distinct from expected_total
