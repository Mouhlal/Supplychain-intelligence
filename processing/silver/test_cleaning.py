from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.silver.transformations import (
    cast_columns,
    handle_missing_values,
    remove_exact_duplicates
)


BRONZE_DIR = "data/lakehouse/bronze"


def main():

    spark = create_spark_session(
        "SupplyChain-Silver-Cleaning"
    )

    try:

        # TEST 1: Geolocation deduplication

        geo = (
            spark.read.format("delta")
            .load(f"{BRONZE_DIR}/geolocation")
        )

        geo_before = geo.count()

        geo_clean = cast_columns(
            geo, "geolocation"
        )

        geo_clean = remove_exact_duplicates(
            geo_clean, "geolocation"
        )

        geo_after = geo_clean.count()

        print("\nGEOLOCATION CLEANING")
        print(f"Before: {geo_before:,}")
        print(f"After: {geo_after:,}")
        print(
            f"Duplicates removed: "
            f"{geo_before - geo_after:,}"
        )

        assert geo_after < geo_before

        # TEST 2: Products missing values

        products = (
            spark.read.format("delta")
            .load(f"{BRONZE_DIR}/products")
        )

        category = F.col("product_category_name")

        missing_before = products.filter(
            category.isNull()
            | (F.trim(category) == "")
        ).count()

        products_clean = cast_columns(
            products, "products"
        )

        products_clean = handle_missing_values(
            products_clean, "products"
        )

        missing_after = products_clean.filter(
            category.isNull()
            | (F.trim(category) == "")
        ).count()

        unknown_count = products_clean.filter(
            category == "unknown"
        ).count()

        print("\nPRODUCTS CLEANING")
        print(f"Missing before: {missing_before:,}")
        print(f"Missing after: {missing_after:,}")
        print(f"Unknown categories: {unknown_count:,}")

        assert missing_after == 0
        assert products.count() == products_clean.count()

        print("\nSilver cleaning: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()