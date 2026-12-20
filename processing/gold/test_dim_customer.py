from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from processing.gold.config import SILVER_DIR
from processing.gold.dimensions import build_dim_customer


def main():

    spark = create_spark_session(
        "SupplyChain-Dim-Customer-Test"
    )

    try:

        customers = spark.read.format("delta").load(
            str(SILVER_DIR / "customers")
        )

        dim_customer = build_dim_customer(
            customers
        ).cache()

        print("\nDIM CUSTOMER SCHEMA")
        dim_customer.printSchema()

        print("\nDIM CUSTOMER SAMPLE")
        dim_customer.show(5, truncate=False)

        stats = dim_customer.agg(
            F.count("*").alias("total"),
            F.countDistinct("customer_key").alias(
                "unique_keys"
            ),
            F.countDistinct("customer_id").alias(
                "unique_customer_ids"
            ),
            F.countDistinct("customer_unique_id").alias(
                "real_customers"
            ),
            F.count(
                F.when(
                    F.col("customer_key").isNull(), 1
                )
            ).alias("null_keys")
        ).first()

        source_count = customers.count()

        assert stats["total"] > 0
        assert stats["total"] == source_count
        assert stats["total"] == stats["unique_keys"]
        assert stats["total"] == stats["unique_customer_ids"]
        assert stats["null_keys"] == 0

        print("\nDIM CUSTOMER VALIDATION")

        print(f"Source rows: {source_count}")
        print(f"Dimension rows: {stats['total']}")
        print(f"Unique keys: {stats['unique_keys']}")
        print(f"Real customers: {stats['real_customers']}")
        print(f"Null keys: {stats['null_keys']}")

        print("\nDimension Customer: OK")

        dim_customer.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()