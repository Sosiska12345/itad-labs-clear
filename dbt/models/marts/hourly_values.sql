-- ЛР № 5/7: почасовые значения для графиков распределения, температуры и доли registered.
select
    observed_at,
    dteday,
    hr,
    weathersit,
    weather_label,
    day_type,
    temp,
    hum,
    windspeed,
    casual,
    registered,
    cnt,
    registered_share_pct
from {{ ref('hourly_rentals') }}
