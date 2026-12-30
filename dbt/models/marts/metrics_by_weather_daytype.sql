-- ЛР № 5: показатели по типу погоды внутри типа дня.
with g as (
    select
        weathersit,
        weather_label,
        day_type,
        count(*) as hours_cnt,
        count(registered_share_pct) as registered_share_values_cnt,
        sum(cnt) as total_rentals,
        avg(cnt) as avg_cnt_per_hour,
        avg(registered_share_pct) as avg_registered_share_pct
    from {{ ref('hourly_rentals') }}
    group by weathersit, weather_label, day_type
)
select
    weathersit,
    weather_label,
    day_type,
    hours_cnt,
    registered_share_values_cnt,
    total_rentals,
    round(avg_cnt_per_hour, 1) as avg_cnt_per_hour,
    round(avg_registered_share_pct, 1) as avg_registered_share_pct,
    round(100.0 * total_rentals / nullif(sum(total_rentals) over (), 0), 2) as rentals_share_pct,
    rank() over (partition by day_type order by avg_cnt_per_hour desc) as avg_cnt_rank_in_day_type
from g
order by day_type, weathersit
