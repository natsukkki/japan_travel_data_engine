\set ON_ERROR_STOP on

BEGIN;

CREATE TABLE dds_schema.dds_tourism_monthly (
    region_id SMALLINT NOT NULL,
    year INT NOT NULL,
    month SMALLINT NOT NULL,
    total_guest_nights INT NOT NULL,
    foreign_guest_nights INT NOT NULL,
    release_type VARCHAR(20) NOT NULL,

    CONSTRAINT pk_dds_tourism_monthly
        PRIMARY KEY (region_id, year, month),

    CONSTRAINT fk_dds_tourism_monthly_dds_regions
        FOREIGN KEY (region_id) REFERENCES dds_schema.dds_regions (region_id)
);

COMMENT ON TABLE dds_schema.dds_tourism_monthly IS
    'Месячная статистика ночёвок JTA по выбранным префектурам Японии';

COMMENT ON COLUMN dds_schema.dds_tourism_monthly.foreign_guest_nights IS
    'Число ночёвок иностранных гостей, входящее в общее число ночёвок';

COMMENT ON COLUMN dds_schema.dds_tourism_monthly.release_type IS
    'Тип публикации, из которой взяты показатели. Возможные значения final и second_preliminary';

CREATE TABLE dds_schema.dds_tourism_processed_files (
    logical_key TEXT NOT NULL,
    object_key TEXT NOT NULL,
    processed_at TIMESTAMP NOT NULL,

    CONSTRAINT pk_dds_tourism_processed_files
        PRIMARY KEY (logical_key)
);

COMMENT ON TABLE dds_schema.dds_tourism_processed_files IS
    'Последняя успешно обработанная версия каждой публикации JTA';

COMMENT ON COLUMN dds_schema.dds_tourism_processed_files.logical_key IS
    'Логический ключ публикации в state MinIO, например final:2024 или second_preliminary:2025-08';

COMMENT ON COLUMN dds_schema.dds_tourism_processed_files.object_key IS
    'Ключ последней обработанной версии файла в raw-бакете MinIO';

COMMENT ON COLUMN dds_schema.dds_tourism_processed_files.processed_at IS
    'Время регистрации последней обработанной версии публикации';

CREATE TABLE dds_schema.dds_staging_tourism_monthly (
    region_id SMALLINT NOT NULL,
    year INT NOT NULL,
    month SMALLINT NOT NULL,
    total_guest_nights INT NOT NULL,
    foreign_guest_nights INT NOT NULL,
    logical_key TEXT NOT NULL,
    release_type VARCHAR(20) NOT NULL,
    object_key TEXT NOT NULL,

    CONSTRAINT pk_dds_staging_tourism_monthly
        PRIMARY KEY (object_key, region_id, year, month)
);

COMMENT ON TABLE dds_schema.dds_staging_tourism_monthly IS
    'Строки публикаций JTA из текущей загрузки перед выбором приоритетных показателей для DDS';

COMMENT ON COLUMN dds_schema.dds_staging_tourism_monthly.object_key IS
    'Ключ версии файла JTA, из которого прочитана строка';

COMMIT;
