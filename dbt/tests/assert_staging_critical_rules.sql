-- Сингулярный тест: критические правила R2, R3, R5 не нарушены в staging,
-- а нарушение R4 (warning) помечено quality_flag = 1.
select *
from {{ ref('staging') }}
where cnt is null
   or hr is null
   or hr < 0
   or hr > 23
   or (casual + registered) is distinct from cnt
   or (
       (weathersit is null or weathersit not between 1 and 4)
       and quality_flag = 0
   )
