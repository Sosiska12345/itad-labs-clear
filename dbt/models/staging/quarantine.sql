-- ЛР № 3: строки с critical-нарушениями (R1, R2, R3, R5) уходят в карантин.
select
    instant,
    dteday,
    season,
    yr,
    mnth,
    hr,
    holiday,
    weekday,
    workingday,
    weathersit,
    temp,
    atemp,
    hum,
    windspeed,
    casual,
    registered,
    cnt,
    quality_rule_ids,
    quarantine_reason
from {{ ref('stg_hour_checks') }}
where is_critical = 1
