from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from quality.rules.referential_integrity import (
    check_referential_integrity
)

from quality.rules.business_rules import (
    split_valid_invalid
)


def main():

    spark = create_spark_session(
        "SupplyChain-Referential-Integrity-Test"
    )

    try:

        orders = spark.createDataFrame(
            [("CMD001",), ("CMD002",), ("CMD003",)],
            ["order_id"]
        )

        products = spark.createDataFrame(
            [("P001",), ("P002",)],
            ["product_id"]
        )

        sellers = spark.createDataFrame(
            [("S001",), ("S002",)],
            ["seller_id"]
        )

        items = spark.createDataFrame(
            [
                ("CMD001", 1, "P001", "S001"),
                ("CMD002", 1, "P999", "S001"),
                ("CMD999", 1, "P002", "S002"),
                ("CMD003", 1, "P002", "S999"),
                ("CMD888", 1, "P888", "S888")
            ],
            [
                "order_id",
                "order_item_id",
                "product_id",
                "seller_id"
            ]
        )

        items = items.withColumn(
            "_quality_errors",
            F.array().cast("array<string>")
        )

        reference_tables = {
            "orders": orders,
            "products": products,
            "sellers": sellers
        }

        checked = check_referential_integrity(
            items,
            "order_items",
            reference_tables
        )

        valid, invalid = split_valid_invalid(checked)

        print("\nVALID DATA")
        valid.show(truncate=False)

        print("\nINVALID DATA")
        invalid.show(truncate=False)

        total = items.count()
        valid_count = valid.count()
        invalid_count = invalid.count()

        assert valid_count == 1
        assert invalid_count == 4
        assert total == valid_count + invalid_count

        assert invalid.filter(
            F.size("_quality_errors") == 3
        ).count() == 1

        print(f"Total: {total}")
        print(f"Valid: {valid_count}")
        print(f"Invalid: {invalid_count}")

        print("\nReferential integrity: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()