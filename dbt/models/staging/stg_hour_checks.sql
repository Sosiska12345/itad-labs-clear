{{ config(materialized='ephemeral') }}

-- ЛР № 3: правила качества R1..R5 и агрегация причин карантина/флагов.
with typed as (
    select * from {{ ref('stg_hour_typed') }}
),
dup_keys as (
    select dteday, hr, 1 as _dup
    from typed
    group by dteday, hr
    having count(*) > 1
),
flags as (
    select
        t._row_id,
        coalesce(d._dup, 0) as r1_dup,
        case when t.cnt is null then 1 else 0 end as r2_cnt_null,
        case when t.hr is null or t.hr < 0 or t.hr > 23 then 1 else 0 end as r3_hr_bad,
        case when t.weathersit is null or t.weathersit not between 1 and 4 then 1 else 0 end as r4_weather_bad,
        case when (t.casual + t.registered) is distinct from t.cnt then 1 else 0 end as r5_consistency_bad
    from typed t
    left join dup_keys d
        on d.dteday is not distinct from t.dteday
       and d.hr is not distinct from t.hr
),
violations as (
    select _row_id, 'R1_UNIQUE_KEY' as quality_rule_id,
           'duplicate business key (dteday+hr)' as quarantine_reason
    from flags where r1_dup = 1
    union all
    select _row_id, 'R2_CNT_NOT_NULL', 'cnt is NULL'
    from flags where r2_cnt_null = 1
    union all
    select _row_id, 'R3_HR_RANGE', 'hr outside 0..23'
    from flags where r3_hr_bad = 1
    union all
    select _row_id, 'R4_WEATHERSIT_RANGE', 'weathersit outside 1..4'
    from flags where r4_weather_bad = 1
    union all
    select _row_id, 'R5_CASUAL_REGISTERED_CNT', 'casual + registered != cnt'
    from flags where r5_consistency_bad = 1
),
critical_agg as (
    select _row_id,
           string_agg(quality_rule_id, ', ' order by quality_rule_id) as critical_rule_ids,
           string_agg(quarantine_reason, '; ' order by quality_rule_id) as critical_reason
    from violations
    where quality_rule_id in (
        'R1_UNIQUE_KEY', 'R2_CNT_NOT_NULL', 'R3_HR_RANGE', 'R5_CASUAL_REGISTERED_CNT'
    )
    group by _row_id
),
warning_agg as (
    select _row_id,
           string_agg(quality_rule_id, ', ' order by quality_rule_id) as warning_rule_ids
    from violations
    where quality_rule_id = 'R4_WEATHERSIT_RANGE'
    group by _row_id
),
violation_agg as (
    select _row_id,
           string_agg(quality_rule_id, ', ' order by quality_rule_id) as quality_rule_ids,
           string_agg(quarantine_reason, '; ' order by quality_rule_id) as quarantine_reason
    from violations
    group by _row_id
)
select
    t.*,
    case when c._row_id is null then 0 else 1 end as is_critical,
    case when w._row_id is null then 0 else 1 end as is_warning,
    coalesce(c.critical_rule_ids, '') as critical_rule_ids,
    coalesce(c.critical_reason, '') as critical_reason,
    coalesce(w.warning_rule_ids, '') as warning_rule_ids,
    coalesce(v.quality_rule_ids, '') as quality_rule_ids,
    coalesce(v.quarantine_reason, '') as quarantine_reason
from typed t
left join critical_agg c on c._row_id = t._row_id
left join warning_agg w on w._row_id = t._row_id
left join violation_agg v on v._row_id = t._row_id
