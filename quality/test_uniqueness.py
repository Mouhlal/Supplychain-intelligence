from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from quality.rules.uniqueness import (
    check_key_uniqueness
)

from quality.rules.business_rules import (
    split_valid_invalid
)


def main():

    spark = create_spark_session(
        "SupplyChain-Uniqueness-Test"
    )

    try:

        data = [
            ("CMD001", 1, "P001"),
            ("CMD001", 2, "P002"),
            ("CMD001", 3, "P003"),
            ("CMD002", 1, "P004"),
            ("CMD002", 1, "P005")
        ]

        df = spark.createDataFrame(
            data,
            [
                "order_id",
                "order_item_id",
                "product_id"
            ]
        )

        df = df.withColumn(
            "_quality_errors",
            F.array().cast("array<string>")
        )

        checked = check_key_uniqueness(
            df,
            "order_items"
        )

        valid, invalid = split_valid_invalid(
            checked
        )

        print("\nVALID DATA")
        valid.show(truncate=False)

        print("\nINVALID DATA")
        invalid.show(truncate=False)

        total = df.count()
        valid_count = valid.count()
        invalid_count = invalid.count()

        assert valid_count == 3
        assert invalid_count == 2
        assert total == valid_count + invalid_count

        print(f"Total: {total}")
        print(f"Valid: {valid_count}")
        print(f"Invalid: {invalid_count}")

        print("\nBusiness key uniqueness: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()