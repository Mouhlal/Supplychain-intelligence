from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from quality.rules.business_rules import (
    apply_quality_rules,
    split_valid_invalid
)


def main():

    spark = create_spark_session(
        "SupplyChain-Quality-Test"
    )

    try:

        data = [
            ("CMD001", 1, "P001", "S001", 150.0, 20.0),
            ("CMD002", 1, "P002", "S001", -50.0, 10.0),
            (None, 1, "P003", "S002", 200.0, 15.0),
            ("CMD004", 1, "P004", "S002", 100.0, -5.0)
        ]

        columns = [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "price",
            "freight_value"
        ]

        df = spark.createDataFrame(data, columns)

        df = df.withColumn(
            "_casting_errors",
            F.array().cast("array<string>")
        )

        checked = apply_quality_rules(
            df,
            "order_items"
        )

        valid, invalid = split_valid_invalid(checked)

        print("\nVALID DATA")
        valid.show(truncate=False)

        print("\nINVALID DATA")
        invalid.show(truncate=False)

        total = df.count()
        valid_count = valid.count()
        invalid_count = invalid.count()

        assert valid_count == 1
        assert invalid_count == 3
        assert total == valid_count + invalid_count

        print(f"Total: {total}")
        print(f"Valid: {valid_count}")
        print(f"Invalid: {invalid_count}")

        print("\nBusiness quality rules: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()