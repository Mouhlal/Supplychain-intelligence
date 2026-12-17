from processing.spark_session import create_spark_session
from quality.gx_validator import validate_dataset


def main():

    spark = create_spark_session(
        "SupplyChain-GX-Validation"
    )

    try:

        columns = [
            "order_id",
            "order_item_id",
            "product_id",
            "seller_id",
            "price",
            "freight_value"
        ]

        valid_data = [
            ("CMD001", 1, "P001", "S001", 150.0, 20.0),
            ("CMD001", 2, "P002", "S001", 200.0, 15.0),
            ("CMD002", 1, "P003", "S002", 100.0, 10.0)
        ]

        invalid_data = [
            ("CMD001", 1, "P001", "S001", 150.0, 20.0),
            ("CMD001", 1, "P002", "S001", -50.0, 15.0),
            ("CMD002", 1, "P003", "S002", 100.0, -10.0)
        ]

        valid_df = spark.createDataFrame(
            valid_data, columns
        )

        invalid_df = spark.createDataFrame(
            invalid_data, columns
        )

        print("\nTEST 1: VALID DATASET")

        valid_result = validate_dataset(
            valid_df, "order_items"
        )

        assert valid_result.success

        print("\nTEST 2: INVALID DATASET")

        invalid_result = validate_dataset(
            invalid_df, "order_items"
        )

        assert not invalid_result.success

        print("\nGreat Expectations validation: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()