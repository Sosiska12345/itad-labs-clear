-- Сингулярный тест: в staging нет дублей бизнес-ключа dteday + hr.
select dteday, hr, count(*) as rows_cnt
from {{ ref('staging') }}
group by dteday, hr
having count(*) > 1
