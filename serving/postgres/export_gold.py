
import json

from datetime import datetime, timezone

import psycopg

from psycopg import sql

from serving.postgres.config import (
    DB_CONFIG,
    JDBC_URL,
    JDBC_DRIVER,
    TABLES,
    TARGET_SCHEMA,
    STAGING_SCHEMA,
    REPORT_DIR,
    EXPORT_REPORT
)

from serving.postgres.spark_session import (
    create_serving_spark_session
)


def get_connection():

    return psycopg.connect(**DB_CONFIG)


def count_table(cursor, schema, table):

    cursor.execute(
        sql.SQL("SELECT COUNT(*) FROM {}.{}").format(
            sql.Identifier(schema),
            sql.Identifier(table)
        )
    )

    return cursor.fetchone()[0]


def export_table(spark, table_name, path):

    print(f"\nExporting: {table_name}")

    df = (
        spark.read
        .format("delta")
        .load(str(path))
        .cache()
    )

    try:

        source_count = df.count()

        if source_count == 0:

            raise ValueError(
                f"Empty source table: {table_name}"
            )

        (
            df.coalesce(2)

            .write

            .format("jdbc")

            .option("url", JDBC_URL)

            .option(
                "dbtable",
                f"{STAGING_SCHEMA}.{table_name}"
            )

            .option(
                "user",
                DB_CONFIG["user"]
            )

            .option(
                "password",
                DB_CONFIG["password"]
            )

            .option("driver", JDBC_DRIVER)

            .option("batchsize", "5000")

            .mode("overwrite")

            .save()
        )

        with get_connection() as connection:

            with connection.cursor() as cursor:

                target_count = count_table(
                    cursor,
                    STAGING_SCHEMA,
                    table_name
                )

        if source_count != target_count:

            raise ValueError(
                f"Count mismatch: {table_name}"
            )

        print(f"Delta rows   : {source_count}")
        print(f"Staging rows : {target_count}")
        print("EXPORT: SUCCESS")

        return {
            "table": table_name,
            "source_count": source_count,
            "target_count": target_count,
            "status": "SUCCESS"
        }

    finally:

        df.unpersist()


def publish_tables(results):

    with get_connection() as connection:

        with connection.cursor() as cursor:

            for result in results:

                table = result["table"]

                cursor.execute(
                    sql.SQL(
                        "CREATE TABLE IF NOT EXISTS {}.{} "
                        "(LIKE {}.{} INCLUDING ALL)"
                    ).format(
                        sql.Identifier(TARGET_SCHEMA),
                        sql.Identifier(table),
                        sql.Identifier(STAGING_SCHEMA),
                        sql.Identifier(table)
                    )
                )

                # Preserve existing table objects,
                # permissions and indexes.

                cursor.execute(
                    sql.SQL(
                        "TRUNCATE TABLE {}.{}"
                    ).format(
                        sql.Identifier(TARGET_SCHEMA),
                        sql.Identifier(table)
                    )
                )

                cursor.execute(
                    sql.SQL(
                        "INSERT INTO {}.{} "
                        "SELECT * FROM {}.{}"
                    ).format(
                        sql.Identifier(TARGET_SCHEMA),
                        sql.Identifier(table),
                        sql.Identifier(STAGING_SCHEMA),
                        sql.Identifier(table)
                    )
                )

                count = count_table(
                    cursor,
                    TARGET_SCHEMA,
                    table
                )

                if count != result["source_count"]:

                    raise ValueError(
                        f"Publication mismatch: {table}"
                    )

                print(
                    f"Published {table}: {count}"
                )

        connection.commit()


def main():

    spark = create_serving_spark_session()

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    results = []

    try:

        for table_name, path in TABLES.items():

            result = export_table(
                spark,
                table_name,
                path
            )

            results.append(result)

        publish_tables(results)

        total_rows = sum(
            result["source_count"]
            for result in results
        )

        report = {
            "created_at": datetime.now(
                timezone.utc
            ).isoformat(),

            "database": DB_CONFIG["dbname"],

            "schema": TARGET_SCHEMA,

            "tables_exported": len(results),

            "total_rows": total_rows,

            "tables": results
        }

        with open(
            EXPORT_REPORT,
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(report, file, indent=4)

        print("\n" + "=" * 60)
        print("POSTGRESQL SERVING EXPORT REPORT")
        print("=" * 60)

        print(f"Tables exported : {len(results)}")
        print(f"Total rows      : {total_rows}")
        print(f"Database        : {DB_CONFIG['dbname']}")
        print(f"Schema          : {TARGET_SCHEMA}")

        print("\nSERVING EXPORT: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
