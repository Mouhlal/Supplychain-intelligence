from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from processing.gold.config import SILVER_DIR
from processing.gold.dimensions import build_dim_date


def main():

    spark = create_spark_session(
        "SupplyChain-Dim-Date-Test"
    )

    spark.conf.set(
        "spark.sql.session.timeZone", "UTC"
    )

    try:

        orders = spark.read.format("delta").load(
            str(SILVER_DIR / "orders")
        )

        order_items = spark.read.format("delta").load(
            str(SILVER_DIR / "order_items")
        )

        dim_date = build_dim_date(
            orders,
            order_items
        ).cache()

        print("\nDIM DATE SCHEMA")
        dim_date.printSchema()

        print("\nDIM DATE SAMPLE")
        dim_date.orderBy("full_date").show(
            10, truncate=False
        )

        stats = dim_date.agg(
            F.count("*").alias("total"),
            F.countDistinct("date_key").alias("unique_keys"),
            F.min("full_date").alias("min_date"),
            F.max("full_date").alias("max_date")
        ).first()

        total = stats["total"]

        expected_days = (
            stats["max_date"] - stats["min_date"]
        ).days + 1

        assert total > 0
        assert total == stats["unique_keys"]
        assert total == expected_days

        print(f"Total dates: {total}")
        print(f"Unique keys: {stats['unique_keys']}")
        print(f"Min date: {stats['min_date']}")
        print(f"Max date: {stats['max_date']}")
        print(f"Expected days: {expected_days}")

        print("\nDimension Date: OK")

        dim_date.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()