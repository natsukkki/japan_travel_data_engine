"""Select and parse annual regional price index artifacts for Spark ETL."""

from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructType,
    StructField,
)

from ingestion.batch.region_price_index import STATE_KEY, validate_state
from processing.spark.config import load_spark_settings, SparkSettings
from processing.spark.jdbc import read_jdbc, write_jdbc
from processing.spark.region_price_excel_parser import parse_region_price_workbook
from processing.spark.session import create_spark_session
from storage.minio import (
    create_minio_client,
    load_bytes_from_minio,
    load_json_from_minio,
)
from storage.postgres import execute_postgres_transaction, truncate_postgres_table

REGION_PRICE_PROCESSED_TABLE = "dds_schema.dds_region_price_processed_files"
REGIONS_TABLE = "dds_schema.dds_regions"
STAGING_REGION_PRICE_TABLE = "dds_schema.dds_staging_region_price_yearly"
REGION_PRICE_TABLE = "dds_schema.dds_region_price_yearly"


def get_region_price_schema() -> StructType:
    """Return the schema of annual price rows with region and source keys."""

    return StructType(
        [
            StructField(
                name="region_code",
                dataType=StringType(),
                nullable=False,
            ),
            StructField(
                name="year",
                dataType=IntegerType(),
                nullable=False,
            ),
            StructField(
                name="all_items_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="all_items_less_rent_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="food_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="housing_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="fuel_light_water_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="furniture_household_utensils_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="clothes_footwear_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="medical_care_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="transport_communication_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="education_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="culture_recreation_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="miscellaneous_index",
                dataType=DoubleType(),
                nullable=False,
            ),
            StructField(
                name="object_key",
                dataType=StringType(),
                nullable=False,
            ),
        ]
    )


def validate_region_price_etl_state(state: Any) -> None:
    """Validate the price index state, year keys, and artifact object keys."""

    if state is None:
        raise ValueError(
            "State индекса цен не найден в MinIO. "
            "Сначала выполни ingestion индекса цен."
        )

    validate_state(state=state)

    for logical_key, artifact in state["artifacts"].items():
        if not isinstance(logical_key, str) or not logical_key.strip():
            raise ValueError(
                f"Некорректный логический ключ публикации {logical_key!r}: "
                "ожидался год в виде строки формата YYYY"
            )

        if not logical_key.isdigit() or not len(logical_key) == 4:
            raise ValueError(
                f"Некорректный логический ключ публикации {logical_key!r}: "
                "год должен состоять из четырёх цифр"
            )

        if not isinstance(artifact, dict):
            raise ValueError(
                f"Некорректная запись артефакта для публикации {logical_key!r}: "
                "ожидался словарь"
            )

        object_key = artifact.get("object_key")
        if not isinstance(object_key, str) or not object_key.strip():
            raise ValueError(
                f"Отсутствует или некорректен object_key "
                f"для публикации {logical_key!r}: ожидалась непустая строка"
            )


def find_unprocessed_region_price_artifacts(
    state: dict[str, Any],
    processed_files_df: DataFrame,
) -> list[dict[str, str]]:
    """Return current annual artifacts absent from the processed-files log."""

    processed_files = set(
        row["object_key"]
        for row in processed_files_df.select("object_key").collect()
    )

    return [
        {
            "logical_key": logical_key,
            "object_key": artifact["object_key"],
        }
        for logical_key, artifact in state["artifacts"].items()
        if artifact["object_key"] not in processed_files
    ]


def read_region_price_artifacts(
    unprocessed_artifacts: list[dict[str, str]],
    client: Any,
    bucket: str,
) -> list[dict[str, Any]]:
    """Read and parse annual XLS files, adding the source object key to rows."""

    parsed_rows = []

    for artifact in unprocessed_artifacts:
        artifact_bytes = load_bytes_from_minio(
            client=client,
            bucket=bucket,
            object_key=artifact["object_key"],
        )

        result = parse_region_price_workbook(
            content=artifact_bytes,
            year=int(artifact["logical_key"]),
        )

        for row in result:
            row["object_key"] = artifact["object_key"]

        parsed_rows.extend(result)

    return parsed_rows


def validate_unique_region_price_keys(region_price_df: DataFrame) -> None:
    """Reject duplicate region_code and year pairs."""

    total_count = region_price_df.count()

    unique_count = (
        region_price_df
        .select("region_code", "year")
        .distinct()
        .count()
    )

    if total_count != unique_count:
        raise ValueError(
            "Данные индекса цен содержат повторяющиеся пары (region_code, year). "
            f"Всего строк: {total_count}, уникальных пар: {unique_count}."
        )


def attach_regions_ids(
    region_price_df: DataFrame,
    dds_regions_df: DataFrame,
) -> DataFrame:
    """Attach DDS region IDs, reject unmatched rows, and select staging columns."""

    joined_df = region_price_df.join(
        other=dds_regions_df,
        on="region_code",
        how="left",
    )

    unmatched_regiond_df = joined_df.filter(
        F.col("region_id").isNull()
    )

    if unmatched_regiond_df.head(1):
        raise ValueError(
            "Для части данных индекса цен не найден region_id "
            "в справочнике регионов"
        )

    return joined_df.select(
        "region_id",
        "year",
        "all_items_index",
        "all_items_less_rent_index",
        "food_index",
        "housing_index",
        "fuel_light_water_index",
        "furniture_household_utensils_index",
        "clothes_footwear_index",
        "medical_care_index",
        "transport_communication_index",
        "education_index",
        "culture_recreation_index",
        "miscellaneous_index",
        "object_key",
    )


def run_region_price_etl(
    settings: SparkSettings | None = None,
) -> dict[str, int]:
    """Process annual price artifacts and report file and staging row counts."""

    runtime_settings = settings or load_spark_settings()
    spark = create_spark_session(
        app_name="load_region_price",
        settings=runtime_settings,
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        client = create_minio_client(
            endpoint=runtime_settings.minio_endpoint,
            access_key=runtime_settings.minio_access_key,
            secret_key=runtime_settings.minio_secret_key,
        )

        state = load_json_from_minio(
            client=client,
            bucket=runtime_settings.raw_bucket,
            object_key=STATE_KEY,
        )

        validate_region_price_etl_state(state=state)

        processed_files_df = read_jdbc(
            spark=spark,
            settings=runtime_settings,
            dbtable=REGION_PRICE_PROCESSED_TABLE,
        )

        unprocessed_artifacts = find_unprocessed_region_price_artifacts(
            state=state,
            processed_files_df=processed_files_df,
        )

        if not unprocessed_artifacts:
            return {
                "processed_files": 0,
                "region_price_rows": 0,
            }

        region_price_rows = read_region_price_artifacts(
            unprocessed_artifacts=unprocessed_artifacts,
            client=client,
            bucket=runtime_settings.raw_bucket,
        )

        raw_region_price_df = spark.createDataFrame(
            data=region_price_rows,
            schema=get_region_price_schema(),
        )

        validate_unique_region_price_keys(region_price_df=raw_region_price_df)

        dds_regions_df = read_jdbc(
            spark=spark,
            settings=runtime_settings,
            dbtable=REGIONS_TABLE,
        )

        region_price_df = attach_regions_ids(
            region_price_df=raw_region_price_df,
            dds_regions_df=dds_regions_df,
        )

        expected_rows = region_price_df.count()

        truncate_postgres_table(
            settings=runtime_settings,
            table_name=STAGING_REGION_PRICE_TABLE,
        )

        write_jdbc(
            settings=runtime_settings,
            dbtable=STAGING_REGION_PRICE_TABLE,
            df=region_price_df,
        )

        actual_rows = read_jdbc(
            spark=spark,
            settings=runtime_settings,
            dbtable=STAGING_REGION_PRICE_TABLE,
        ).count()

        if expected_rows != actual_rows:
            raise ValueError(
                f"Неполная загрузка staging: ожидалось {expected_rows} строк, "
                f"получено {actual_rows}"
            )

        execute_postgres_transaction(
            settings=runtime_settings,
            statements=(
                f'''
                    INSERT INTO {REGION_PRICE_TABLE} AS r (
                        region_id,
                        year,
                        all_items_index,
                        all_items_less_rent_index,
                        food_index,
                        housing_index,
                        fuel_light_water_index,
                        furniture_household_utensils_index,
                        clothes_footwear_index,
                        medical_care_index,
                        transport_communication_index,
                        education_index,
                        culture_recreation_index,
                        miscellaneous_index
                    )
                    SELECT
                        region_id,
                        year,
                        all_items_index,
                        all_items_less_rent_index,
                        food_index,
                        housing_index,
                        fuel_light_water_index,
                        furniture_household_utensils_index,
                        clothes_footwear_index,
                        medical_care_index,
                        transport_communication_index,
                        education_index,
                        culture_recreation_index,
                        miscellaneous_index
                    FROM {STAGING_REGION_PRICE_TABLE}
                    ORDER BY region_id, year
                    ON CONFLICT (region_id, year)
                    DO UPDATE
                    SET
                        all_items_index = excluded.all_items_index,
                        all_items_less_rent_index = excluded.all_items_less_rent_index,
                        food_index = excluded.food_index,
                        housing_index = excluded.housing_index,
                        fuel_light_water_index = excluded.fuel_light_water_index,
                        furniture_household_utensils_index = excluded.furniture_household_utensils_index,
                        clothes_footwear_index = excluded.clothes_footwear_index,
                        medical_care_index = excluded.medical_care_index,
                        transport_communication_index = excluded.transport_communication_index,
                        education_index = excluded.education_index,
                        culture_recreation_index = excluded.culture_recreation_index,
                        miscellaneous_index = excluded.miscellaneous_index
                    WHERE
                        r.all_items_index != excluded.all_items_index
                        OR r.all_items_less_rent_index != excluded.all_items_less_rent_index
                        OR r.food_index != excluded.food_index
                        OR r.housing_index != excluded.housing_index
                        OR r.fuel_light_water_index != excluded.fuel_light_water_index
                        OR r.furniture_household_utensils_index != excluded.furniture_household_utensils_index
                        OR r.clothes_footwear_index != excluded.clothes_footwear_index
                        OR r.medical_care_index != excluded.medical_care_index
                        OR r.transport_communication_index != excluded.transport_communication_index
                        OR r.education_index != excluded.education_index
                        OR r.culture_recreation_index != excluded.culture_recreation_index
                        OR r.miscellaneous_index != excluded.miscellaneous_index
                ''',
                f'''
                    INSERT INTO {REGION_PRICE_PROCESSED_TABLE} (
                        year,
                        object_key,
                        processed_at
                    )
                    SELECT DISTINCT
                        year,
                        object_key,
                        CURRENT_TIMESTAMP AS processed_at
                    FROM {STAGING_REGION_PRICE_TABLE}
                    ORDER BY year
                    ON CONFLICT (year)
                    DO UPDATE
                    SET
                        object_key = excluded.object_key,
                        processed_at = excluded.processed_at
                ''',
                f'''
                    TRUNCATE TABLE {STAGING_REGION_PRICE_TABLE}
                ''',
            ),
        )

        return {
            "processed_files": len(unprocessed_artifacts),
            "region_price_rows": expected_rows,
        }
    finally:
        spark.stop()


def main() -> None:
    """Run the regional price index ETL as a standalone Spark job."""

    results = run_region_price_etl()
    print(results)


if __name__ == "__main__":
    main()
