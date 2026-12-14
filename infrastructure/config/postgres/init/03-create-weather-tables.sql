\set ON_ERROR_STOP on

BEGIN;

CREATE TABLE dds_schema.dds_weather_daily (
    region_id SMALLINT NOT NULL,
    weather_date DATE NOT NULL,
    temperature_mean NUMERIC(5,2) NOT NULL,
    precipitation_sum NUMERIC(7,2) NOT NULL,
    humidity_mean NUMERIC(5,2) NOT NULL,
    wind_speed_mean NUMERIC(6, 2) NOT NULL,
    sunshine_duration_seconds INTEGER NOT NULL,

    CONSTRAINT pk_dds_weather_daily PRIMARY KEY (region_id, weather_date),

    CONSTRAINT fk_dds_weather_daily_dds_regions
        FOREIGN KEY (region_id) REFERENCES dds_schema.dds_regions (region_id)
);

COMMENT ON TABLE dds_schema.dds_weather_daily IS
    'Очищенные ежедневные погодные наблюдения по выбранным регионам Японии';

COMMENT ON COLUMN dds_schema.dds_weather_daily.region_id IS
    'Идентификатор региона из справочника dds_regions';

COMMENT ON COLUMN dds_schema.dds_weather_daily.weather_date IS
    'Календарная дата погодного наблюдения';

COMMENT ON COLUMN dds_schema.dds_weather_daily.temperature_mean IS
    'Средняя суточная температура воздуха в градусах Цельсия';

COMMENT ON COLUMN dds_schema.dds_weather_daily.precipitation_sum IS
    'Суммарное количество осадков за сутки в миллиметрах';

COMMENT ON COLUMN dds_schema.dds_weather_daily.humidity_mean IS
    'Средняя суточная относительная влажность воздуха в процентах';

COMMENT ON COLUMN dds_schema.dds_weather_daily.wind_speed_mean IS
    'Средняя суточная скорость ветра на высоте 10 метров в метрах в секунду';

COMMENT ON COLUMN dds_schema.dds_weather_daily.sunshine_duration_seconds IS
    'Фактическая продолжительность солнечного сияния за сутки в секундах';

CREATE TABLE dds_schema.dds_weather_processed_files (
    id BIGINT GENERATED ALWAYS AS IDENTITY,
    object_key VARCHAR(100) NOT NULL,
    processed_at TIMESTAMP NOT NULL,

    CONSTRAINT pk_weather_processed_files PRIMARY KEY (object_key),

    CONSTRAINT uk_weather_processed_files_id UNIQUE (id)
);

COMMENT ON TABLE dds_schema.dds_weather_processed_files IS
    'Журнал успешно обработанных погодных файлов MinIO; ключи фиксируются в одной транзакции с переносом данных из staging в DDS';

COMMENT ON COLUMN dds_schema.dds_weather_processed_files.object_key IS
    'Уникальный ключ объекта в настроенном raw-бакете MinIO; используется для исключения уже обработанных файлов из следующей загрузки';

COMMENT ON COLUMN dds_schema.dds_weather_processed_files.processed_at IS
    'Время регистрации успешной обработки файла в транзакции загрузки DDS';

CREATE TABLE dds_schema.dds_staging_weather_daily (
    region_id SMALLINT NOT NULL,
    weather_date DATE NOT NULL,
    temperature_mean NUMERIC(5,2) NOT NULL,
    precipitation_sum NUMERIC(7,2) NOT NULL,
    humidity_mean NUMERIC(5,2) NOT NULL,
    wind_speed_mean NUMERIC(6,2) NOT NULL,
    sunshine_duration_seconds INTEGER NOT NULL,
    object_key TEXT NOT NULL,

    CONSTRAINT pk_staging_weather_daily
        PRIMARY KEY (region_id, weather_date)
);

COMMENT ON TABLE dds_schema.dds_staging_weather_daily IS
    'Ежедневные погодные наблюдения из текущей загрузки перед переносом в DDS';

COMMENT ON COLUMN dds_schema.dds_staging_weather_daily.object_key IS
    'Ключ исходного погодного JSON в raw-бакете MinIO';

COMMIT;
