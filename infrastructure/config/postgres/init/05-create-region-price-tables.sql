\set ON_ERROR_STOP on

BEGIN;

CREATE TABLE dds_schema.dds_region_price_yearly (
    region_id SMALLINT NOT NULL,
    year INT NOT NULL,
    all_items_index NUMERIC(5,1) NOT NULL,
    all_items_less_rent_index NUMERIC(5,1) NOT NULL,
    food_index NUMERIC(5,1) NOT NULL,
    housing_index NUMERIC(5,1) NOT NULL,
    fuel_light_water_index NUMERIC(5,1) NOT NULL,
    furniture_household_utensils_index NUMERIC(5,1) NOT NULL,
    clothes_footwear_index NUMERIC(5,1) NOT NULL,
    medical_care_index NUMERIC(5,1) NOT NULL,
    transport_communication_index NUMERIC(5,1) NOT NULL,
    education_index NUMERIC(5,1) NOT NULL,
    culture_recreation_index NUMERIC(5,1) NOT NULL,
    miscellaneous_index NUMERIC(5,1) NOT NULL,

    CONSTRAINT pk_dds_region_price_yearly
        PRIMARY KEY (region_id, year),

    CONSTRAINT fk_dds_region_price_yearly_dds_regions
        FOREIGN KEY (region_id) REFERENCES dds_schema.dds_regions (region_id)
);

COMMENT ON TABLE dds_schema.dds_region_price_yearly IS
    'Годовые индексы потребительских цен e-Stat по выбранным префектурам. Уровень цен по всей Японии за тот же год принят за 100';

COMMENT ON COLUMN dds_schema.dds_region_price_yearly.year IS
    'Год наблюдения, указанный в отчёте e-Stat';

COMMENT ON COLUMN dds_schema.dds_region_price_yearly.all_items_index IS
    'Общий индекс уровня потребительских цен';

COMMENT ON COLUMN dds_schema.dds_region_price_yearly.all_items_less_rent_index IS
    'Общий индекс уровня потребительских цен без учёта арендной платы';

CREATE TABLE dds_schema.dds_region_price_processed_files (
    year INT NOT NULL,
    object_key TEXT NOT NULL,
    processed_at TIMESTAMP NOT NULL,

    CONSTRAINT pk_dds_region_price_processed_files
        PRIMARY KEY (year)
);

COMMENT ON TABLE dds_schema.dds_region_price_processed_files IS
    'Последняя успешно применённая версия годового файла e-Stat за каждый год наблюдения';

COMMENT ON COLUMN dds_schema.dds_region_price_processed_files.object_key IS
    'Ключ применённой версии годового XLS в raw-бакете MinIO';

CREATE TABLE dds_schema.dds_staging_region_price_yearly (
    region_id SMALLINT NOT NULL,
    year INT NOT NULL,
    all_items_index NUMERIC(5,1) NOT NULL,
    all_items_less_rent_index NUMERIC(5,1) NOT NULL,
    food_index NUMERIC(5,1) NOT NULL,
    housing_index NUMERIC(5,1) NOT NULL,
    fuel_light_water_index NUMERIC(5,1) NOT NULL,
    furniture_household_utensils_index NUMERIC(5,1) NOT NULL,
    clothes_footwear_index NUMERIC(5,1) NOT NULL,
    medical_care_index NUMERIC(5,1) NOT NULL,
    transport_communication_index NUMERIC(5,1) NOT NULL,
    education_index NUMERIC(5,1) NOT NULL,
    culture_recreation_index NUMERIC(5,1) NOT NULL,
    miscellaneous_index NUMERIC(5,1) NOT NULL,
    object_key TEXT NOT NULL,

    CONSTRAINT pk_dds_staging_region_price_yearly
        PRIMARY KEY (region_id, year)
);

COMMENT ON TABLE dds_schema.dds_staging_region_price_yearly IS
    'Годовые индексы из файлов e-Stat текущей загрузки перед переносом в DDS';

COMMENT ON COLUMN dds_schema.dds_staging_region_price_yearly.object_key IS
    'Ключ версии годового файла e-Stat, из которого прочитана строка';

COMMIT;
