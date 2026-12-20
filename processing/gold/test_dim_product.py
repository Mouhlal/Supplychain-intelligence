from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from processing.gold.config import SILVER_DIR
from processing.gold.dimensions import build_dim_product


def main():

    spark = create_spark_session(
        "SupplyChain-Dim-Product-Test"
    )

    try:

        products = spark.read.format("delta").load(
            str(SILVER_DIR / "products")
        )

        translations = spark.read.format("delta").load(
            str(
                SILVER_DIR
                / "product_category_name_translation"
            )
        )

        dim_product = build_dim_product(
            products,
            translations
        ).cache()

        print("\nDIM PRODUCT SCHEMA")
        dim_product.printSchema()

        print("\nDIM PRODUCT SAMPLE")

        dim_product.select(
            "product_id",
            "product_category_name",
            "product_category_name_english",
            "product_weight_g",
            "product_volume_cm3"
        ).show(10, truncate=False)

        stats = dim_product.agg(
            F.count("*").alias("total"),

            F.countDistinct("product_key")
            .alias("unique_keys"),

            F.countDistinct("product_id")
            .alias("unique_products"),

            F.count(
                F.when(
                    F.col("product_key").isNull(), 1
                )
            ).alias("null_keys"),

            F.count(
                F.when(
                    F.col(
                        "product_category_name_english"
                    ) == "unknown", 1
                )
            ).alias("unknown_categories"),

            F.count(
                F.when(
                    F.col("product_volume_cm3") < 0, 1
                )
            ).alias("invalid_volumes"),

            F.count(
                F.when(
                    F.col("product_volume_cm3").isNull(), 1
                )
            ).alias("null_volumes")

        ).first()

        source_count = products.count()

        assert stats["total"] > 0
        assert stats["total"] == source_count
        assert stats["total"] == stats["unique_keys"]
        assert stats["total"] == stats["unique_products"]
        assert stats["null_keys"] == 0
        assert stats["invalid_volumes"] == 0

        print("\nDIM PRODUCT VALIDATION")

        print(f"Source rows: {source_count}")
        print(f"Dimension rows: {stats['total']}")
        print(f"Unique keys: {stats['unique_keys']}")
        print(f"Null keys: {stats['null_keys']}")

        print(
            f"Unknown categories: "
            f"{stats['unknown_categories']}"
        )

        print(
            f"Invalid volumes: "
            f"{stats['invalid_volumes']}"
        )

        print(
            f"Null volumes: "
            f"{stats['null_volumes']}"
        )

        print("\nDimension Product: OK")

        dim_product.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()