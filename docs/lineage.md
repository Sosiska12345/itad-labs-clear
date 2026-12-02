# Документирование аналитического контура: data lineage

## 1. Контекст анализа

### Вопрос

Основной вопрос Project Brief: как погодные условия (температура, влажность, скорость ветра, тип погоды) и календарные факторы (сезон, месяц, день недели, рабочий день/праздник) влияют на почасовое количество аренд велосипедов Capital Bikeshare?

Для трассировки взят частный срез этого вопроса: **различается ли средняя часовая аренда между типами погоды `weathersit`** — то есть основная группировка ЛР №5 (`metrics_by_weather`).

### Выбранное значение метрики

| Параметр | Значение |
|---|---|
| Метрика | `avg_cnt_per_hour` — средняя часовая аренда, шт./час |
| Формула | `AVG(cnt)` по группе |
| Значение | **204,9 шт./час** (точнее 204,869; в выводе округлено до 0,1) |
| Срез | `weathersit = 1` («Ясно»), `weather_label = 'Ясно'` |
| Единица измерения | аренд в час (шт./час) |
| Период | 2011-01-01 … 2012-12-31 (снимок `ingested_on=2026-09-16`) |
| Сколько значений вошло в расчёт | **11 413** часовых наблюдений (`hours_cnt = 11 413`), столько же ненулевых значений `cnt` |
| Где сохранено | `notebooks/calculate_metrics.ipynb`, ячейка 8, вывод таблицы `metrics_by_weather`, строка `weathersit = 1`, столбец `avg_cnt_per_hour` |

Для сравнения: общее среднее по всем часам — 189,46 шт./час (ячейка 6), а группы `weathersit = 2, 3, 4` дают 175,2; 111,6 и 74,3 шт./час соответственно.

### Исходные данные

| Параметр | Значение |
|---|---|
| Датасет | `hour_data` — UCI Bike Sharing Dataset, почасовые данные Capital Bikeshare |
| Первоисточник | UCI Machine Learning Repository, файл `hour.csv` (17 379 строк данных + заголовок) |
| Способ загрузки | DAG `ingest_raw` (Airflow): `FileSensor` → `PythonOperator` `load_to_raw`, побайтовое копирование без преобразований |
| Локальный файл снимка | `data/source/hour.csv`, 1 156 736 байт, MD5 `d50bd5a6f55131e72a7bedc334e2fce1` |
| Путь в raw | `s3://raw/hour_data/ingested_on=2026-09-16/hour.csv` |
| Логическая дата | `2026-09-16` (параметр `INGESTED_ON`, задаётся в ячейках параметров ноутбуков) |
| Хранилище | SeaweedFS 4.48, S3 API `localhost:8333`, бакеты `raw`, `staging`, `mart` |

Одна строка исходного датасета — один час наблюдения системы велопроката: дата (`dteday`), час (`hr`), календарные и погодные признаки и количество аренд `casual`, `registered`, `cnt = casual + registered`. Данные агрегированы по всей системе, без разбивки по станциям.

## 2. Схема происхождения данных (data lineage)

```mermaid
flowchart LR
    SRC["data/source/hour.csv<br/>UCI Bike Sharing<br/>17 379 строк данных"]
    subgraph RAW_SG["raw — SeaweedFS, бакет raw"]
        RAW["s3://raw/hour_data/ingested_on=2026-09-16/hour.csv<br/>1 156 736 байт, MD5 d50bd5a6…"]
    end
    subgraph STG_SG["staging — SeaweedFS"]
        STG["staging.parquet<br/>17 379 строк × 20 полей<br/>clean / flagged"]
        QUAR["quarantine.parquet<br/>0 строк × 19 полей<br/>critical-нарушения"]
    end
    subgraph MART_SG["mart — SeaweedFS"]
        MART["hourly_rentals.parquet<br/>17 379 строк × 26 полей<br/>ключ dteday + hr"]
    end
    subgraph RES_SG["результаты ЛР №5 — временные таблицы DuckDB"]
        MBW["metrics_by_weather<br/>4 строки"]
        MBD["metrics_by_weather_daytype<br/>8 строк"]
        HV["hourly_values<br/>17 379 строк"]
        CHK["5 проверок согласованности"]
    end

    SRC -->|"ingest_raw: FileSensor ждёт файл, load_to_raw копирует байты в key hour_data/ingested_on=2026-09-16/hour.csv"| RAW
    RAW -->|"profile_quality.ipynb: read_csv_auto, CAST типов, правила R1–R5, флаги качества"| STG
    RAW -.->|"critical-нарушения R1/R2/R3/R5 — вырезаются из staging"| QUAR
    STG -->|"build_mart.ipynb: SQL-проекция, CASE-подписи, observed_at, registered_share_pct; фильтра нет"| MART
    MART -->|"calculate_metrics.ipynb: GROUP BY weathersit"| MBW
    MART -->|"calculate_metrics.ipynb: GROUP BY weathersit, day_type"| MBD
    MART -->|"calculate_metrics.ipynb: SELECT без агрегации"| HV
    MBW --> CHK
    MBD --> CHK
    HV --> CHK
```

Сплошные стрелки — поток данных, пунктир — отдельный выход шага качества. Все промежуточные таблицы (`raw_csv`, `src_rows`, `rule_flags`, `violations`, `critical_agg`, `warning_agg`, `violation_agg`, `staging`, `quarantine`, `mart_hourly_rentals`, `metrics_by_weather`, `metrics_by_weather_daytype`, `hourly_values`) — временные объекты DuckDB, живут только внутри сессии ноутбука; в S3 сохраняются лишь три parquet-объекта.

### Где выполняются преобразования

| Шаг | Файл | Что происходит |
|---|---|---|
| Источник → raw | `airflow/dags/ingest_raw.py`, `src/ingestion/load_raw.py` | `wait_for_primary_source` ждёт `/opt/airflow/project/data/source/hour.csv`; `load_to_raw` берёт `ds` из контекста Airflow, собирает ключ `hour_data/ingested_on={ds}/hour.csv`, проверяет существование объекта и загружает байты (`replace=False` — повторная загрузка не перезаписывает raw) |
| raw → staging / quarantine | `notebooks/profile_quality.ipynb` (ячейки 3, 5, 7, 9–19, 21) | DuckDB `httpfs` читает CSV (`read_csv_auto`, `hive_partitioning=false`), `src_rows` приводит типы (`dteday → DATE`, счётчики → `BIGINT`), правила R1–R5 считают нарушения, `staging` = строки без critical-нарушений, `quarantine` = строки с critical-нарушениями; оба результата пишутся в parquet |
| staging → mart | `notebooks/build_mart.ipynb` (ячейки 3, 5, 10, 12) | `mart_hourly_rentals` — SQL-проекция staging в 26 полей: типы, `observed_at`, `CASE`-подписи сезона/дня/погоды, `registered_share_pct`, перенос флагов качества; `WHERE` не применяется, `COPY` пишет parquet |
| mart → метрики | `notebooks/calculate_metrics.ipynb` (ячейки 3, 4, 6, 8, 10, 12, 14) | `mart` — представление на parquet; ячейка 6 считает общий итог, ячейка 8 — `metrics_by_weather`, ячейка 10 — `metrics_by_weather_daytype`, ячейка 12 — `hourly_values`, ячейка 14 — проверки |

### Где посмотреть результаты проверок

| Проверка | Где результат |
|---|---|
| Правила качества R1–R5 (0 нарушений каждое, 17 379 проверенных строк) | выводы ячеек 9, 11, 13, 15, 17 ноутбука `notebooks/profile_quality.ipynb`; сводка — `docs/data_quality_report.md`, раздел 3 |
| Баланс `raw = staging + quarantine` (17 379 = 17 379 + 0), повторное чтение parquet, критические правила на staging | ячейка 21 `notebooks/profile_quality.ipynb`; `docs/data_quality_report.md`, раздел 4 |
| Витрина: 17 379 строк = staging, ключ без пропусков и дублей, меры без NULL, флаги перенесены | ячейки 14–22 `notebooks/build_mart.ipynb`; `docs/mart.md`, раздел 3 |
| Метрики: суммы групп = общий итог (3 292 679), доли = 100 %, взвешенное среднее = 189,4631, `hourly_values` = 17 379 | ячейка 14 `notebooks/calculate_metrics.ipynb`; `docs/metrics.md`, раздел 4 |

Ключи соединений и фильтры:

- В raw загружается один файл, JOIN с другими источниками не выполняется.
- R1 (`R1_UNIQUE_KEY`) ищет повторы через `GROUP BY dteday, hr HAVING COUNT(*) > 1`; в сборке staging `critical_agg` и `warning_agg` присоединяются к `src_rows` по техническому `_row_id` (`LEFT JOIN … USING (_row_id)`), а не по бизнес-ключу.
- Фильтр staging: `WHERE c._row_id IS NULL` — отбрасываются только строки с критическими нарушениями (R1, R2, R3, R5). R4 (`weathersit` вне 1–4) — предупреждение: строка остаётся в staging с `quality_flag = 1`.
- В витрине и метриках фильтров нет: переносятся все 17 379 строк staging, решения ЛР №3 не пересматриваются.
- JOIN с таблицами измерений не используются (см. `docs/mart.md`, раздел 1): все срезы — атрибуты одной широкой таблицы, поэтому проверки кардинальности не применяются.

## 3. Маршрут данных для выбранного значения метрики

### 3.1. Сохранённый вывод

- Файл: `notebooks/calculate_metrics.ipynb`, ячейка 8 (код), вывод `display(con.execute("SELECT * FROM metrics_by_weather").fetchdf())`.
- Строка отбора: `weathersit = 1` (в таблице первая строка, `weather_label = 'Ясно'`).
- Столбец: `avg_cnt_per_hour` = **204.9**.
- В той же строке: `hours_cnt = 11 413`, `registered_share_values_cnt = 11 413`, `total_rentals = 2 338 173`, `avg_registered_share_pct = 81.7`, `rentals_share_pct = 71.01`, `hours_share_pct = 65.67`, `avg_cnt_rank = 1`.
- Общий итог для сверки — ячейка 6: `hours_cnt = 17 379`, `total_rentals = 3 292 679`, `avg_cnt_per_hour = 189.46`.

### 3.2. SQL, который рассчитывает значение

Ячейка 8 создаёт временную таблицу `metrics_by_weather`:

```sql
CREATE TEMP TABLE metrics_by_weather AS
WITH g AS (
    SELECT weathersit,
           weather_label,
           COUNT(*)                            AS hours_cnt,
           COUNT(registered_share_pct)         AS registered_share_values_cnt,
           SUM(cnt)                            AS total_rentals,
           AVG(cnt)                            AS avg_cnt_per_hour,
           AVG(registered_share_pct)           AS avg_registered_share_pct
    FROM mart
    GROUP BY weathersit, weather_label
)
SELECT weathersit,
       weather_label,
       hours_cnt,
       registered_share_values_cnt,
       total_rentals,
       ROUND(avg_cnt_per_hour, 1)              AS avg_cnt_per_hour,
       ...
FROM g
ORDER BY weathersit;
```

- Формула выбранного значения: `AVG(cnt)` = `SUM(cnt) / COUNT(*)` внутри группы `weathersit = 1`.
- Группировка: `GROUP BY weathersit, weather_label`; фильтра по погоде нет — группа выделяется самим группировочным ключом.
- Правила включения записей: в `mart` входят все 17 379 строк staging; в группу `weathersit = 1` — все строки с этим кодом, то есть 11 413 часов.
- Знаменатель: `COUNT(*) = 11 413` строк; `AVG` игнорирует NULL, но `cnt` не содержит NULL (R2 и проверки витрины: 0 пропусков), поэтому `SUM(cnt) / COUNT(cnt)` совпадает с `SUM(cnt) / COUNT(*)`.
- Округление: `ROUND(avg_cnt_per_hour, 1)` — отсюда 204,9 вместо 204,869.
- Оконные метрики (`rentals_share_pct`, `hours_share_pct`, `avg_cnt_rank`) в выбранное значение не входят, но используют те же группы.

### 3.3. Запрос, формирующий входные данные

- Ячейка 4 ноутбука создаёт представление `mart`: `read_parquet('s3://mart/hour_data/source_ingested_on=2026-09-16/hourly_rentals.parquet', hive_partitioning=false)`.
- Запрос ячейки 8 читает `FROM mart` без `WHERE` и без JOIN: отбираются все строки витрины, затем группируются по `weathersit`.
- То есть вход расчёта — весь объект `hourly_rentals.parquet` (17 379 строк, 26 полей), а не отдельная выборка.

### 3.4. Как поля получены при сборке витрины

Витрина собирается в `notebooks/build_mart.ipynb`, ячейка 10, из представления `staging` (ячейка 5, `read_parquet(staging.parquet, hive_partitioning=false)`):

| Поле витрины | SQL в витрине | Поле staging | Поле raw |
|---|---|---|---|
| `weathersit` | `CAST(weathersit AS INTEGER)` | `weathersit` | `weathersit` (1–4) |
| `weather_label` | `CASE weathersit WHEN 1 THEN 'Ясно' … WHEN 4 THEN 'Сильный дождь/снег/туман' END` | `weathersit` | `weathersit` |
| `cnt` | `CAST(cnt AS BIGINT)` | `cnt` | `cnt` |
| `dteday` | `CAST(dteday AS DATE)` | `dteday` | `dteday` |
| `hr` | `CAST(hr AS INTEGER)` | `hr` | `hr` |
| `registered_share_pct` | `ROUND(100.0 * registered / NULLIF(cnt, 0), 2)` | `registered`, `cnt` | `registered`, `cnt` |
| `quality_flag` | `CAST(quality_flag AS INTEGER)` | `quality_flag` (из `warning_agg`) | — (вычислено правилом R4) |

Два поля витрины (`weathersit` и `weather_label`) происходят из одного исходного поля `weathersit`: код переносится как есть, подпись строится `CASE`-выражением. Аналогично `day_type` и `weekday_label` — производные от `workingday` и `weekday`.

### 3.5. Подготовка staging и raw

- Staging (`notebooks/profile_quality.ipynb`, ячейка 19): `src_rows` — это `SELECT` из `raw_csv` с явными `CAST`; `raw_csv` — представление из ячейки 5: `read_csv_auto('s3://raw/hour_data/ingested_on=2026-09-16/hour.csv', header=true, hive_partitioning=false)`.
- В staging попадают только строки без критических нарушений: `LEFT JOIN critical_agg … WHERE c._row_id IS NULL`. Для выбранного среза это не меняет состав, так как нарушений R1/R2/R3/R5 нет (quarantine = 0 строк).
- Raw — побайтовая копия `data/source/hour.csv`, загруженная DAG `ingest_raw` в ключ `hour_data/ingested_on=2026-09-16/hour.csv` (см. `src/ingestion/load_raw.py`: `key = f"{dataset_slug}/ingested_on={ds}/{source_filename}"`).
- Логическая дата `2026-09-16` хранится в пути объектов raw/staging и в параметрах ноутбуков; это не время события — время события восстанавливается как `observed_at = dteday + hr`.

### Словарь ключевых полей

| Поле | Смысл | Тип | Единица | Источник | Преобразование | Роль в расчёте |
|---|---|---|---|---|---|---|
| `weathersit` | Код типа погоды: 1 ясно, 2 туман/облачно, 3 лёгкий дождь/снег, 4 сильный дождь/снег/туман | INTEGER | код 1–4 | `hour.csv`, колонка `weathersit` | `CAST AS INTEGER` в staging и витрине; `CASE` → `weather_label` | Ключ среза и группировки: `weathersit = 1` выделяет выбранную группу |
| `cnt` | Всего аренд за час, `casual + registered` | BIGINT | шт./час | `hour.csv`, колонка `cnt` | `CAST AS BIGINT`; проверка R5 и правило `cnt = casual + registered` | Числитель `SUM(cnt)` и основа `AVG(cnt)`; в знаменателе участвует через `COUNT(*)` |
| `dteday` | Дата наблюдения | DATE | дата | `hour.csv`, колонка `dteday` | `CAST AS DATE`; в витрине база для `observed_at` | Часть бизнес-ключа `dteday + hr`; задаёт период 2011-01-01 … 2012-12-31 |
| `hr` | Час суток | INTEGER | час, 0–23 | `hour.csv`, колонка `hr` | `CAST AS INTEGER`; в витрине `observed_at = dteday + hr` | Часть бизнес-ключа; одна строка = один час |
| `registered_share_pct` | Доля зарегистрированных пользователей | DOUBLE | % | вычисляется из `registered` и `cnt` | `ROUND(100 * registered / NULLIF(cnt, 0), 2)` в витрине | В выбранное значение не входит; используется в `avg_registered_share_pct` и `hourly_values` |
| `quality_flag` | Флаг предупреждения качества (R4) | INTEGER | 0/1 | вычисляется в ЛР №3 (`rule_flags` → `warning_agg`) | переносится в staging и витрину без изменения | Показывает происхождение строки; в фильтрах витрины и метрик не участвует |

Полный маппинг всех 26 полей витрины на staging и правила преобразования — в `docs/mart.md`, раздел 2 («Сопоставление полей»). Определения остальных метрик (`total_rentals`, `avg_registered_share_pct`) — в `docs/metrics.md`, раздел 2.

**Что означает `COUNT(*)`.** В витрине одна строка — один час наблюдения системы в конкретную дату; уникальность пары `dteday + hr` проверена правилом R1 (0 нарушений), поэтому каждая строка входит в расчёт ровно один раз. `COUNT(*)` в группе `weathersit = 1` даёт 11 413 — число часов, а не число поездок. Поле группировки `weathersit` взято из одноимённой колонки raw и приведено к INTEGER; подпись `weather_label` получена из него же `CASE`-выражением.

## 4. Влияние изменения: новая категория `weathersit = 5` («Гроза») в источнике

Сценарий: в `hour.csv` появляется пятая категория погоды — код `5` («Гроза»); остальные поля не меняются. Это изменение поля-справочника, которое проходит через весь контур.

**Где возникает и как распространяется.**

1. **Источник.** В `data/source/hour.csv` у части строк `weathersit = 5`. Первоисточник и способ загрузки те же, меняется только содержимое файла.
2. **Загрузка в raw.** DAG `ingest_raw` кладёт файл в `hour_data/ingested_on={ds}/hour.csv`. При том же `ds = 2026-09-16` `load_to_raw` увидит существующий объект и **не перезапишет его** (`replace=False`), поэтому изменение попадёт в контур только при новой логической дате (новый `ingested_on`) или после ручной замены объекта. Тогда изменятся пути `s3://raw/…/ingested_on=<new>/` и `s3://staging/…/source_ingested_on=<new>/`, а также параметр `INGESTED_ON` в ноутбуках витрины и метрик.
3. **Staging и quarantine.** Правило R4 (`weathersit NOT BETWEEN 1 AND 4`) пометит такие строки как нарушение, но R4 — предупреждение (`warning / flag`): строки **останутся в staging** с `quality_status = 'flagged'`, `quality_flag = 1`, `quality_rule_ids = 'R4_WEATHERSIT_RANGE'`. В `quarantine` они не попадут, баланс `raw = staging + quarantine` не изменится по составу critical-нарушений (quarantine останется пустым, если нет нарушений R1/R2/R3/R5).
4. **Витрина.** `mart_hourly_rentals` читает staging без фильтра, поэтому строки с `weathersit = 5` попадут в `hourly_rentals` с `quality_flag = 1`. `CASE`-выражение для `weather_label` не содержит ветки `WHEN 5`, поэтому `weather_label` будет `NULL`. Если категория `5` заменяет прежние коды у уже существующих строк, число строк витрины не изменится; если в источнике появились новые часы, оно вырастет на их число.
5. **Метрики.** В `metrics_by_weather` появится пятая строка `(5, NULL)`: `hours_cnt`, `total_rentals`, `avg_cnt_per_hour`, `avg_registered_share_pct` посчитаются по новой группе. Оконные `rentals_share_pct`, `hours_share_pct` пересчитаются с новым знаменателем, `avg_cnt_rank` может сместиться. В `metrics_by_weather_daytype` добавятся до двух строк (рабочий/нерабочий день), в `hourly_values` — новые наблюдения. Общий итог `total_rentals` увеличится на сумму `cnt` новых строк, `avg_cnt_per_hour` пересчитается.
6. **Проверки.** Инварианты останутся верными: сумма `hours_cnt` по группам по-прежнему равна числу часов, сумма `total_rentals` — общему итогу, `rentals_share_pct` дают 100 %, взвешенное среднее равно общему. Но проверка «4 группы» перестанет быть верной, а `weather_label = NULL` нужно явно обработать в документации и на графиках.

**Что затронуто.** `staging.parquet` (флаги и `quality_rule_ids`), `hourly_rentals.parquet` (новая категория и `NULL` в подписи), `metrics_by_weather` (новая строка, доли, ранг), `metrics_by_weather_daytype`, `hourly_values`, `docs/mart.md` (таблица маппинга и подписи), `docs/metrics.md` (описание срезов и число групп), визуализации ЛР №7. Не затронуты правила R1, R2, R3, R5, расчёт `registered_share_pct` и сам факт баланса строк.

**Повлияет ли на выбранное значение 204,9?** Если категория `5` только добавляет новые строки, а строки `weathersit = 1` не переклассифицируются, то группа «Ясно» не меняется: 11 413 часов, 2 338 173 аренды, средняя остаётся 204,9. Если же часть часов переводится из `1` в `5`, то числитель и знаменатель группы уменьшатся: новая средняя = `(2 338 173 − Σcnt_переклассифицированных) / (11 413 − n_переклассифицированных)`, и значение изменится. Именно поэтому изменение категории в источнике нельзя считать «косметическим»: оно напрямую влияет на состав выбранного среза.

## 5. Проверка документа

- [x] В контексте указаны вопрос, выбранное значение метрики (204,9 шт./час, 11 413 часов), первоисточник и точный путь в raw (`s3://raw/hour_data/ingested_on=2026-09-16/hour.csv`).
- [x] Схема ведёт от `data/source/hour.csv` через raw, staging и mart к результатам ЛР №5 (`metrics_by_weather`, `metrics_by_weather_daytype`, `hourly_values`, проверки).
- [x] Значение 204,9 находится в `notebooks/calculate_metrics.ipynb`, ячейка 8; маршрут и словарь объясняют формулу, знаменатель 11 413 и происхождение полей `weathersit`, `cnt`, `dteday`, `hr`.
- [x] Разобрано изменение категории `weathersit = 5`: затронутые данные, метрики и вывод о влиянии (или отсутствии влияния) на выбранное значение.
- [x] Полный маппинг полей — `docs/mart.md`, раздел 2; определения метрик — `docs/metrics.md`, раздел 2.

Связанные документы: `docs/mart.md` (модель и маппинг витрины), `docs/metrics.md` (метрики и проверки ЛР №5), `docs/data_quality_report.md` (правила R1–R5 и качество staging).
