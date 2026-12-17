from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.silver.transformations import (
    cast_columns,
    standardize_columns,
    enrich_orders
)


def main():

    spark = create_spark_session(
        "SupplyChain-Business-Transformations"
    )

    try:

        orders = (
            spark.read.format("delta")
            .load("data/lakehouse/bronze/orders")
        )

        df = cast_columns(orders, "orders")

        df = standardize_columns(df, "orders")

        df = enrich_orders(df)

        df.select(
            "order_id",
            "order_status",
            "delivery_days",
            "delay_days",
            "is_late"
        ).show(10, truncate=False)

        print("\nLATE DELIVERY DISTRIBUTION")

        df.groupBy("is_late").count().show()

        analyzable = df.filter(
            F.col("is_late").isNotNull()
        )

        analyzable.agg(
            F.count("*").alias("total_analyzable"),
            F.sum("is_late").alias("late_orders"),
            F.round(
                F.avg("is_late") * 100, 2
            ).alias("late_rate_pct")
        ).show()

        assert df.count() == orders.count()

        assert df.filter(
            F.col("delay_days") < 0
        ).count() == 0

        print("Business transformations: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()