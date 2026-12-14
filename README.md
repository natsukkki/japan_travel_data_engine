# Japan Travel Data Engine

**Хранилище данных для сравнения сезонов в восьми префектурах Японии.**

Когда лучше ехать в Киото — в апреле или ноябре? В [примере SQL](#киото-в-апреле-и-ноябре) сравниваем среднюю температуру и число дней с осадками в городе, а по количеству ночёвок оцениваем туристический спрос во всей префектуре.

Пакетный ETL на Python и PySpark сохраняет исходные файлы в MinIO, проверяет данные и связывает их по регионам. В PostgreSQL можно сопоставить погоду по дням, ночёвки по месяцам и индексы цен по годам.

**В работе** — перенос дат цветения сакуры из MinIO в PostgreSQL. Следующий этап — сезонный рейтинг в dbt.

[Источники](#источники-и-модель-данных) · [Архитектура](#архитектура) · [Инженерные решения](#ключевые-инженерные-решения) · [Запуск](#локальный-запуск) · [Тесты](#тесты-и-границы-проверки) · [Планы](#дальнейшее-развитие)

## Проект в цифрах

| Показатель | Масштаб |
|---|---|
| Источники | 4 загрузчика в MinIO, 3 готовых ETL-процесса до PostgreSQL |
| География | Парсеры JTA и e-Stat проверяют все 47 префектур и отбирают 8 из [справочника](ingestion/batch/config/regions.json) |
| Начало истории | Погода с 1 января 2024 года, публикации JTA и e-Stat с 2024 года |
| Погода | 5 показателей в день. Полный 2024 год — 8 × 366 = 2 928 строк |
| Туризм | 8 строк за месяц, 96 за полный год после отбора регионов |
| Цены | 12 индексов на префектуру за год |
| Проверка ETL | 10 реальных файлов JTA, 256 входных строк через Spark JDBC |

В выборку входят Токио, Киото, Осака, Хоккайдо, Окинава, Хиросима, Нара и Фукуока. Погоду каждого региона представляет одна точка. Для Хоккайдо это Саппоро, для Окинавы — Наха.

## Источники и модель данных

Общий ключ — `region_id` из таблицы `dds_schema.dds_regions`. В слое очищенных данных (DDS) каждый источник сохраняет свою детализацию.

| Источник и формат | Что можно узнать | Одна строка | Таблица в `dds_schema` |
|---|---|---|---|
| [Open-Meteo](ingestion/batch/openmeteo_weather.py) · JSON | Температура, осадки, влажность, ветер, длительность солнечного сияния | Регион × день | [`dds_weather_daily`](processing/spark/weather_etl.py) |
| [Japan Tourism Agency](ingestion/batch/tourism_statistics.py) · XLSX | Всего ночёвок, в том числе у иностранных гостей | Регион × год × месяц | [`dds_tourism_monthly`](processing/spark/tourism_etl.py) |
| [e-Stat](ingestion/batch/region_price_index.py) · XLS | Уровень цен на питание, транспорт и другие категории относительно среднего по стране | Регион × год | [`dds_region_price_yearly`](processing/spark/region_price_etl.py) |
| [Japan Meteorological Agency](ingestion/batch/jma_sakura.py) · CSV | Даты начала и полного цветения сакуры | Станция, сезоны в столбцах | Два CSV в MinIO |

**Как читать показатели.** Если один гость провёл в гостинице три ночи, в статистику попадут три ночёвки. Для e-Stat средний уровень цен по Японии за тот же год равен 100. Например, индекс питания 105 означает, что цены на 5% выше среднего по стране. Годовой индекс не позволяет сравнить стоимость поездки в разные месяцы одного года.

## Архитектура

```mermaid
flowchart LR
    W["Open-Meteo"] --> P["Python"]
    T["JTA"] --> P
    E["e-Stat"] --> P
    J["JMA"] --> P
    P --> M[("MinIO<br/>Файлы и state")]
    M -->|"3 источника"| S["PySpark"]
    R["regions.json"] --> L["load_regions.py"]
    subgraph DB["PostgreSQL"]
        D[("dds_regions")]
        B["Staging"] --> F[("Таблицы DDS")]
        B --> H[("Журналы файлов")]
    end
    L --> D
    D --> S
    S -->|"JDBC"| B
    classDef raw fill:#fff1f2,stroke:#be4059,color:#801e36
    classDef db fill:#e3f5f0,stroke:#23806f,color:#104b41
    classDef job fill:#edf2ff,stroke:#5074b9,color:#21355b
    class M raw
    class D,F,H db
    class P,L,S,B job
    style DB fill:transparent,stroke:#8795a1
```

В MinIO хранятся исходные файлы и небольшие JSON-файлы `state/`. Они фиксируют прогресс скачивания. В PostgreSQL отдельные журналы показывают, какие файлы ETL уже успешно применил. Если загрузка в базу прервалась, исходные файлы остаются в MinIO.

| Технология | Роль в проекте |
|---|---|
| Python, Requests, Beautiful Soup, boto3 | Запросы к API, поиск публикаций на японских сайтах, обмен файлами с MinIO |
| openpyxl, xlrd | Чтение XLSX и XLS в памяти Python-драйвера. В Spark передаются уже разобранные строки |
| Apache Spark 4.0.2, PySpark | Чтение JSON через S3A, преобразование массивов в дневные наблюдения, проверки, присоединение регионов, запись через JDBC |
| PostgreSQL 16.10, Psycopg 3 | Первичные и внешние ключи, выбор приоритетных публикаций, обновление данных и журналов в одной транзакции |
| Docker Compose | MinIO, создание бакета, PostgreSQL и Spark в режиме `local[2]` |

## Киото в апреле и ноябре

В апреле и ноябре по 30 дней. Если сразу соединить месячную статистику с дневной погодой, одно значение ночёвок повторится 30 раз. Запрос сначала собирает погоду по месяцам, затем присоединяет одну строку JTA. В результат попадают только месяцы со всеми 30 наблюдениями и опубликованной статистикой.

```sql
WITH monthly_weather AS (
    SELECT region_id,
           EXTRACT(YEAR FROM weather_date)::int AS year,
           EXTRACT(MONTH FROM weather_date)::int AS month,
           ROUND(AVG(temperature_mean), 1) AS avg_temp_c,
           COUNT(*) FILTER (WHERE precipitation_sum >= 1) AS days_with_1mm
    FROM dds_schema.dds_weather_daily
    WHERE EXTRACT(MONTH FROM weather_date) IN (4, 11)
    GROUP BY 1, 2, 3
    HAVING COUNT(*) = 30
)
SELECT w.year, w.month, w.avg_temp_c, w.days_with_1mm,
       t.total_guest_nights, t.release_type
FROM monthly_weather AS w
JOIN dds_schema.dds_regions AS r USING (region_id)
JOIN dds_schema.dds_tourism_monthly AS t USING (region_id, year, month)
WHERE r.region_code = 'JP-KYOTO'
ORDER BY w.year, w.month;
```

`days_with_1mm` считает дни с осадками от 1 мм. Поле `release_type` показывает, какие данные JTA ещё могут измениться при выходе итогового отчёта. Для сравнения Токио достаточно заменить `JP-KYOTO` на `JP-TOKYO`.

## Ключевые инженерные решения

### Как возобновить загрузку после сбоя

[Загрузчик погоды](ingestion/batch/openmeteo_weather.py) запрашивает данные до вчерашнего дня по времени Токио и делит диапазон по границам месяцев. Прогресс ведётся отдельно для каждого региона в `state/openmeteo_weather.json`.

1. Сначала загрузчик проверяет ответ Open-Meteo и сохраняет JSON в MinIO.
2. После успешной записи подтверждает последнюю дату диапазона в `state`. При сбое на этом шаге повтор использует тот же ключ, например `weather/JP-KYOTO/2024/04/2024-04-01.json`.
3. Spark выбирает ключи, которых ещё нет в `dds_weather_processed_files`. Повторяющиеся даты внутри региона и неизвестные регионы останавливают загрузку.

**Ограничение.** Если содержимое уже обработанного погодного объекта изменилось под тем же ключом, ETL пропустит его. Для исправления таких данных нужна отдельная процедура.

### Что происходит, когда JTA пересматривает отчёт

Предположим, за апрель вышли предварительные данные, затем годовой отчёт и ещё одна редакция предварительного файла.

| Публикация | Что останется в DDS за апрель |
|---|---|
| `second_preliminary:2025-04` | Предварительные показатели |
| `final:2025` | Итоговые показатели из апрельского листа |
| Исправленный `second_preliminary:2025-04` | Итоговые показатели сохранятся. Журнал отметит новую версию как обработанную |

Если оба типа публикации попали в одну партию, `DISTINCT ON` выбирает одну строку на регион, год и месяц. При записи в DDS условие `ON CONFLICT DO UPDATE` защищает итоговые данные и позволяет обновлять показатели при исправлении отчёта того же типа.

### Зачем хранить последнюю версию файла

Ключ Excel-файла в MinIO содержит SHA-256 его содержимого. [Загрузчик JTA](ingestion/batch/tourism_statistics.py) хранит текущую версию каждой публикации в `state/tourism_statistics.json`, [загрузчик e-Stat](ingestion/batch/region_price_index.py) — версию за каждый год в `state/regional_price_index.json`.

Если ведомство опубликовало файл **A**, заменило его на **B**, а затем вернуло **A**, старый файл снова должен попасть в обработку. Поэтому журнал в PostgreSQL хранит последнюю применённую версию по `logical_key` для JTA и по `year` для e-Stat. При возврате к **A** в журнале ещё стоит **B**, и ETL обнаруживает изменение. Если файл e-Stat изменился, а сами индексы остались прежними, обновится только журнал.

### Где проходит граница транзакции

Spark очищает промежуточную таблицу (staging), записывает партию через JDBC и сверяет число строк. Для погоды дополнительно проверяет набор ключей файлов. Затем [Psycopg](storage/postgres.py) выполняет **одну транзакцию** в PostgreSQL — перенос в DDS, обновление журнала и очистку staging.

При ошибке записи журнала PostgreSQL откатит и изменение DDS. Запись через JDBC произошла раньше, поэтому в staging могут остаться строки. Следующий запуск заново подготовит партию. Из-за общей staging-таблицы у каждого источника одновременно допускается только один запуск его ETL.

## Структура репозитория

| Путь | Содержимое |
|---|---|
| [`ingestion/batch/`](ingestion/batch/) | Четыре загрузчика, справочник регионов и настройки источников |
| [`processing/spark/`](processing/spark/) | Загрузка справочника, парсеры Excel, Spark ETL и JDBC |
| [`storage/`](storage/) | Общие операции с объектами MinIO и транзакциями PostgreSQL |
| [`infrastructure/docker/`](infrastructure/docker/) | Docker Compose и сборка образов |
| [`infrastructure/config/postgres/init/`](infrastructure/config/postgres/init/) | Схемы, таблицы, ключи и ограничения |
| [`tests/`](tests/) | Проверки загрузчиков, парсеров, повторных запусков и преобразований Spark |

## Локальный запуск

Нужны Python, Docker с Compose и доступ к источникам данных. Команды выполняются из корня репозитория. Загрузчики работают на хосте, Spark — в контейнере. Для знакомства с проектом без скачивания данных можно сразу перейти к [тестам](#тесты-и-границы-проверки).

### 1. Подготовить окружение

**macOS / Linux** · Bash или Zsh

```bash
python3 -m venv .venv
source .venv/bin/activate
cp -n infrastructure/env/.env.example infrastructure/env/.env
travel_compose() {
  docker compose --env-file infrastructure/env/.env -f infrastructure/docker/docker-compose.yml "$@"
}
```

<details>
<summary>Windows · PowerShell</summary>

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
if (-not (Test-Path infrastructure/env/.env)) {
    Copy-Item infrastructure/env/.env.example infrastructure/env/.env
}
function travel_compose {
    docker compose --env-file infrastructure/env/.env -f infrastructure/docker/docker-compose.yml @args
}
```

</details>

В созданном по [шаблону](infrastructure/env/.env.example) файле `infrastructure/env/.env` замените значения `change_me` для `MINIO_ROOT_USER`, `MINIO_ROOT_PASSWORD`, `POSTGRES_USER` и `POSTGRES_PASSWORD`. При изменении `POSTGRES_DB` обновите и имя базы в `POSTGRES_JDBC_URL`. Файл с паролями оставьте локально.

Дальнейшие команды одинаковы для обеих платформ. Функция `travel_compose` подставляет пути к конфигурации и действует в текущем терминале.

### 2. Запустить сервисы и загрузить справочник

```sh
python -m pip install -r requirements.txt
travel_compose up -d --build
travel_compose ps -a
```

При первой сборке MinIO и клиент `mc` собираются из исходников. Нужен доступ к GitHub и Go-модулям, а при первом старте Spark — к Maven. Дождитесь статуса `healthy` у MinIO и PostgreSQL. Контейнер `minio-init` создаёт приватный бакет `raw-batch` и завершается с кодом 0. [Консоль MinIO](http://localhost:9001) доступна на порту 9001, PostgreSQL — на `localhost:5432`.

<details>
<summary>Если том PostgreSQL уже существовал</summary>

[Скрипты инициализации](infrastructure/config/postgres/init/) выполняются автоматически только при создании базы на пустом томе. Перед ETL проверьте таблицы в `psql`.

```sh
travel_compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

```text
\dt dds_schema.*
\d dds_schema.dds_staging_tourism_monthly
\d dds_schema.dds_tourism_processed_files
```

Для каждого источника нужны таблица данных, staging и журнал. Если **вся тройка** отсутствует, а `dds_regions` уже есть, выполните в `psql` только соответствующую строку.

```text
\i /docker-entrypoint-initdb.d/03-create-weather-tables.sql
\i /docker-entrypoint-initdb.d/04-create-tourism-tables.sql
\i /docker-entrypoint-initdb.d/05-create-region-price-tables.sql
```

Если часть таблиц уже есть, потребуется адресное обновление схемы. Для старых таблиц JTA нужны столбец `logical_key` в staging и первичный ключ по `logical_key` в журнале с сохранением последней обработанной версии публикации. Готовой миграции пока нет. Сохраните существующий том. Для выхода из `psql` введите `\q`.

</details>

```sh
travel_compose exec -T spark spark-submit --master 'local[2]' processing/spark/load_regions.py
```

Ожидаемый результат на пустой базе — `{'source_regions': 8, 'inserted_regions': 8}`. При повторе с тем же справочником `inserted_regions` будет равен 0.

### 3. Загрузить данные

Для [примера с Киото](#киото-в-апреле-и-ноябре) достаточно погоды и туризма. Выполняйте команды по одной. Запускайте Spark только после успешного завершения соответствующего загрузчика.

**Погода**

```sh
python -m ingestion.batch.openmeteo_weather
travel_compose exec -T spark spark-submit --master 'local[2]' processing/spark/weather_etl.py
```

**Ночёвки**

```sh
python -m ingestion.batch.tourism_statistics
travel_compose exec -T spark spark-submit --master 'local[2]' processing/spark/tourism_etl.py
```

**Индексы цен**

```sh
python -m ingestion.batch.region_price_index
travel_compose exec -T spark spark-submit --master 'local[2]' processing/spark/region_price_etl.py
```

**Цветение сакуры** · только загрузка в MinIO

```sh
python -m ingestion.batch.jma_sakura
```

### 4. Проверить результат

Откройте `psql` и выполните [запрос для Киото](#киото-в-апреле-и-ноябре). Для выхода введите `\q`.

```sh
travel_compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

При повторном запуске ETL без новых файлов ожидается `processed_files: 0`. Счётчики `weather_rows`, `tourism_rows` и `region_price_rows` показывают размер партии в staging. Число изменённых строк в DDS может быть меньше, например если предварительная публикация уступила итоговой.

## Тесты и границы проверки

**138 тестов** проверяют загрузчики, разбор файлов, восстановление после сбоев и преобразования Spark. Они выполняются без обращений к внешним источникам данных и без записи в MinIO или PostgreSQL. Для полного прогона активируйте виртуальное окружение и установите Java 17 или новее. Без подходящей Java часть тестов Spark пропускается.

```sh
python -m pip install -r requirements-dev.txt -r processing/spark/requirements.txt
python -m unittest discover -s tests -v
```

<details>
<summary>Запуск тестов в работающем Spark-контейнере</summary>

```sh
travel_compose exec -T spark python3 -m pip install --user -r requirements-dev.txt
travel_compose exec -T spark python3 -m unittest discover -s tests -v
```

</details>

Отдельные интеграционные проверки проходили через Spark JDBC во временной PostgreSQL 18 с имитацией MinIO.

| Сценарий | Данные | Что проверено |
|---|---|---|
| JTA | 10 реальных XLSX, 256 входных строк | Загрузка, повтор без изменений и возврат версии A → B → A |
| e-Stat | Тестовые XLS за 2 года, 16 строк | Повтор, возврат версии, новый файл с теми же индексами, откат при сбое записи журнала и успешный повтор |

Сквозной запуск погодного ETL с PostgreSQL и полный цикл через Docker Compose с настоящим MinIO и PostgreSQL 16 пока не подтверждены.

### Проверка масштабируемости JDBC-чтения

Для погодного ETL проведено нагрузочное тестирование чтения журнала обработанных файлов из PostgreSQL. Цель — оценить влияние размера порции данных (`fetchsize`) и параллельного чтения на время выполнения и потребление памяти.

**Условия эксперимента**

- 10 млн синтетических ключей файлов (340 МБ исходных данных).
- Apache Spark 4.0.2, PostgreSQL 18.
- Ограничение памяти JVM — 1 ГиБ.
- Локальный режим Spark с двумя и четырьмя рабочими потоками.
- Для успешных запусков указана медиана восьми замеров после двух прогревов.

| Партиции | `fetchsize` | `local[2]` | `local[4]` |
|---:|---:|---:|---:|
| 1 | По умолчанию | OOM | OOM |
| 2 | 1 000 | 1,043 с | 1,065 с |
| 2 | 10 000 | **0,919 с** | 0,944 с |
| 4 | 1 000 | 1,179 с | 0,861 с |
| 4 | 10 000 | 1,068 с | **0,759 с** |

При стандартных настройках JDBC чтение завершилось с `OutOfMemoryError` из-за накопления результата запроса в памяти драйвера PostgreSQL.

Чтение порциями с разделением по диапазонам `id` позволило успешно обработать все 10 млн ключей при том же ограничении памяти.

**Результаты эксперимента**

- Увеличение `fetchsize` с 1 000 до 10 000 сократило время выполнения на 9–12%.
- Лучшие результаты получены при совпадении числа партиций и доступных рабочих потоков.
- В режиме `local[2]` увеличение числа партиций с двух до четырёх привело к росту времени выполнения.

Замеры охватывают получение границ партиций, JDBC-чтение и проверку количества строк и контрольной суммы ключей. Остальные этапы ETL в эксперимент не входят.

## Дальнейшее развитие

1. **Сакура и сквозная проверка.** Завершить загрузку дат начала и полного цветения в DDS и проверить весь пакетный цикл в Docker Compose.
2. **Сезонный рейтинг в dbt.** В PostgreSQL уже создана схема `mart_schema`. Будущая витрина `mart_monthly_index` рассчитает оценку каждого месяца конкретного года. Например, для Киото сначала появятся оценки за апрель 2024 и апрель 2025 года, затем их среднее даст оценку апреля. Так получится рейтинг из 12 месяцев с объяснением, какие показатели повлияли на результат. Формулы, веса и правила обработки пропусков ещё предстоит выбрать.
3. **Airflow.** Автоматизировать последовательность загрузок, Spark ETL и пересчёта витрин. Пока все этапы запускаются вручную.
4. **Текущие предложения.** Передавать цены авиабилетов, туры и курсы валют через Kafka и Spark Structured Streaming. Сопоставлять их с историческим рейтингом в витринах и показывать рекомендации в Streamlit.

<details>
<summary>Целевая архитектура после подключения текущих предложений</summary>

```mermaid
flowchart TD
    A["Исторические данные в MinIO"] --> B["Пакетный Spark ETL"]
    B --> C[("PostgreSQL · история")]
    C --> D["dbt · сезонный рейтинг"]
    E["Amadeus · Level.travel · ЦБ РФ"] --> K["Kafka"]
    K --> S["Spark Structured Streaming"]
    S --> F[("PostgreSQL · текущие данные")]
    F --> G["dbt · цены и предложения"]
    D --> R["mart_smart_recommendations"]
    G --> R
    R --> U["Streamlit"]
    classDef db fill:#e3f5f0,stroke:#23806f,color:#104b41
    classDef sources fill:#fff1f2,stroke:#be4059,color:#801e36
    classDef job fill:#edf2ff,stroke:#5074b9,color:#21355b
    class C,F,U db
    class A,E sources
    class B,D,K,S,G,R job
```

Планируется хранить историю опубликованных рейтингов отдельно от пересчитываемых витрин. Для календарных пометок о новогодних праздниках, Golden Week и Обоне подойдёт версионируемый CSV в dbt. После завершения основной архитектуры можно отдельно оценить переход на Apache Iceberg.

</details>
