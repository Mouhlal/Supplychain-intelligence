from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from processing.gold.config import SILVER_DIR
from processing.gold.dimensions import build_dim_seller


def main():

    spark = create_spark_session(
        "SupplyChain-Dim-Seller-Test"
    )

    try:

        sellers = spark.read.format("delta").load(
            str(SILVER_DIR / "sellers")
        )

        dim_seller = build_dim_seller(
            sellers
        ).cache()

        print("\nDIM SELLER SCHEMA")
        dim_seller.printSchema()

        print("\nDIM SELLER SAMPLE")
        dim_seller.show(5, truncate=False)

        stats = dim_seller.agg(
            F.count("*").alias("total"),

            F.countDistinct("seller_key")
            .alias("unique_keys"),

            F.countDistinct("seller_id")
            .alias("unique_sellers"),

            F.count(
                F.when(
                    F.col("seller_key").isNull(), 1
                )
            ).alias("null_keys")

        ).first()

        source_count = sellers.count()

        assert stats["total"] > 0
        assert stats["total"] == source_count
        assert stats["total"] == stats["unique_keys"]
        assert stats["total"] == stats["unique_sellers"]
        assert stats["null_keys"] == 0

        print("\nDIM SELLER VALIDATION")

        print(f"Source rows: {source_count}")
        print(f"Dimension rows: {stats['total']}")
        print(f"Unique keys: {stats['unique_keys']}")
        print(f"Null keys: {stats['null_keys']}")

        print("\nDimension Seller: OK")

        dim_seller.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()