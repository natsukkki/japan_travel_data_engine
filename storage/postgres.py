"""Shared PostgreSQL operations using psycopg."""

import psycopg
from psycopg import sql

from processing.spark.config import SparkSettings


def truncate_postgres_table(
    settings: SparkSettings,
    table_name: str,
) -> None:
    """Remove all rows from a PostgreSQL table in one transaction."""

    try:
        schema_name, relation_name = table_name.split(".", maxsplit=1)
    except ValueError as error:
        raise ValueError(
            "Имя таблицы должно иметь формат schema.table"
        ) from error

    postgres_url = settings.postgres_jdbc_url.removeprefix("jdbc:")

    with psycopg.connect(
        postgres_url,
        user=settings.postgres_user,
        password=settings.postgres_password,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                sql.SQL("TRUNCATE TABLE {}").format(
                    sql.Identifier(schema_name, relation_name)
                )
            )


def execute_postgres_transaction(
    settings: SparkSettings,
    statements: tuple[str, ...],
) -> None:
    """Execute SQL statements in order within a single PostgreSQL transaction."""

    postgres_url = settings.postgres_jdbc_url.removeprefix("jdbc:")

    with psycopg.connect(
        postgres_url,
        user=settings.postgres_user,
        password=settings.postgres_password,
    ) as connection:
        with connection.cursor() as cursor:
            for statement in statements:
                cursor.execute(statement)
