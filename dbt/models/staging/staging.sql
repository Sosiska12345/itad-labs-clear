-- ЛР № 3: staging без критических нарушений; R4 остаётся как warning-флаг.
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
    case when is_warning = 0 then 'clean' else 'flagged' end as quality_status,
    is_warning as quality_flag,
    case when is_warning = 0 then '' else warning_rule_ids end as quality_rule_ids
from {{ ref('stg_hour_checks') }}
where is_critical = 0
