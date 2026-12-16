-- ЛР № 4: витрина hourly_rentals (без фильтрации строк staging).
select
    dteday,
    hr,
    cast(dteday as timestamp) + to_hours(cast(hr as bigint)) as observed_at,
    season,
    case season
        when 1 then 'Зима'
        when 2 then 'Весна'
        when 3 then 'Лето'
        when 4 then 'Осень'
    end as season_label,
    yr,
    2011 + yr as year_num,
    mnth,
    holiday,
    weekday,
    case weekday
        when 0 then 'Вс' when 1 then 'Пн' when 2 then 'Вт' when 3 then 'Ср'
        when 4 then 'Чт' when 5 then 'Пт' when 6 then 'Сб'
    end as weekday_label,
    workingday,
    case when workingday = 1
         then 'Рабочий день' else 'Выходной или праздник'
    end as day_type,
    weathersit,
    case weathersit
        when 1 then 'Ясно'
        when 2 then 'Туман/облачно'
        when 3 then 'Лёгкий дождь/снег'
        when 4 then 'Сильный дождь/снег/туман'
    end as weather_label,
    temp,
    atemp,
    hum,
    windspeed,
    casual,
    registered,
    cnt,
    round(100.0 * cast(registered as double) / nullif(cast(cnt as bigint), 0), 2) as registered_share_pct,
    quality_status,
    cast(quality_flag as integer) as quality_flag,
    quality_rule_ids
from {{ ref('staging') }}
