from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from processing.silver.schemas import TABLE_SCHEMAS
from processing.silver.transformations import cast_columns


def main():

    spark = create_spark_session(
        "SupplyChain-Casting-Audit"
    )

    try:

        results = []

        for table_name in TABLE_SCHEMAS:

            df = (
                spark.read.format("delta")
                .load(
                    f"data/lakehouse/bronze/{table_name}"
                )
            )

            df = cast_columns(df, table_name)

            invalid = df.filter(
                F.size("_casting_errors") > 0
            )

            total = df.count()
            errors = invalid.count()

            results.append(
                (table_name, total, errors, total - errors)
            )

            if errors > 0:

                print(f"\nCasting errors: {table_name}")

                invalid.select(
                    F.explode("_casting_errors")
                    .alias("error")
                ).groupBy("error").count().show(
                    truncate=False
                )

        report = spark.createDataFrame(
            results,
            [
                "table_name",
                "total_rows",
                "invalid_rows",
                "valid_rows"
            ]
        )

        report.show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()