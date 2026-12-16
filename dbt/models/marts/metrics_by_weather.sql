-- ЛР № 5: показатели по типам погоды (все строки витрины).
with g as (
    select
        weathersit,
        weather_label,
        count(*) as hours_cnt,
        count(registered_share_pct) as registered_share_values_cnt,
        sum(cnt) as total_rentals,
        avg(cnt) as avg_cnt_per_hour,
        avg(registered_share_pct) as avg_registered_share_pct
    from {{ ref('hourly_rentals') }}
    group by weathersit, weather_label
)
select
    weathersit,
    weather_label,
    hours_cnt,
    registered_share_values_cnt,
    total_rentals,
    round(avg_cnt_per_hour, 1) as avg_cnt_per_hour,
    round(avg_registered_share_pct, 1) as avg_registered_share_pct,
    round(100.0 * total_rentals / nullif(sum(total_rentals) over (), 0), 2) as rentals_share_pct,
    round(100.0 * hours_cnt / nullif(sum(hours_cnt) over (), 0), 2) as hours_share_pct,
    rank() over (order by avg_cnt_per_hour desc) as avg_cnt_rank
from g
order by weathersit
