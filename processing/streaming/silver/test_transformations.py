from pyspark.sql import functions as F

from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.silver.config import (
    BRONZE_CDC_PATH,
    TABLE_PROCESSING_ORDER,
    PRIMARY_KEYS,
    VALID_OPERATIONS
)

from processing.streaming.silver.transformations import (
    transform_cdc_table
)


def test_transformations():

    spark = create_streaming_spark_session(
        "SupplyChainSilverStreamingTest"
    )

    bronze_df = None

    try:

        bronze_df = (
            spark.read
            .format("delta")
            .load(str(BRONZE_CDC_PATH))
            .cache()
        )

        total_events = bronze_df.count()

        print("=" * 60)
        print("SILVER STREAMING TRANSFORMATION TEST")
        print("=" * 60)

        print(f"Bronze events: {total_events}")

        total_processed = 0
        total_casting_errors = 0
        total_invalid_payloads = 0
        total_invalid_keys = 0

        for table_name in TABLE_PROCESSING_ORDER:

            print("\n" + "=" * 50)
            print(f"TABLE: {table_name}")
            print("=" * 50)

            table_df = bronze_df.filter(
                (F.col("table_name") == table_name)
                & F.col("operation").isin(
                    VALID_OPERATIONS
                )
            )

            transformed_df = transform_cdc_table(
                table_df,
                table_name
            ).cache()

            try:

                count = transformed_df.count()

                casting_errors = (
                    transformed_df.filter(
                        F.size("_casting_errors") > 0
                    ).count()
                )

                invalid_payloads = (
                    transformed_df.filter(
                        F.col("_invalid_payload")
                    ).count()
                )

                invalid_key_condition = F.lit(False)

                for key in PRIMARY_KEYS[table_name]:

                    invalid_key_condition = (
                        invalid_key_condition
                        | F.col(key).isNull()
                        | (
                            F.trim(
                                F.col(key).cast("string")
                            ) == ""
                        )
                    )

                invalid_keys = transformed_df.filter(
                    invalid_key_condition
                ).count()

                print(f"Events          : {count}")
                print(f"Casting errors  : {casting_errors}")
                print(f"Invalid payloads: {invalid_payloads}")
                print(f"Invalid keys    : {invalid_keys}")

                total_processed += count
                total_casting_errors += casting_errors
                total_invalid_payloads += invalid_payloads
                total_invalid_keys += invalid_keys

                if table_name == "orders":

                    print("\nORDER TRANSFORMATION SAMPLE")

                    (
                        transformed_df
                        .filter(
                            F.col("order_status")
                            == "delivered"
                        )
                        .select(
                            "order_id",
                            "operation",
                            "order_status",
                            "order_purchase_timestamp",
                            "order_delivered_customer_date",
                            "order_estimated_delivery_date",
                            "delivery_days",
                            "delay_days",
                            "is_late"
                        )
                        .show(5, truncate=False)
                    )

                if table_name == "order_items":

                    print("\nPRICE TRANSFORMATION SAMPLE")

                    transformed_df.select(
                        "order_id",
                        "order_item_id",
                        "price",
                        "freight_value",
                        "shipping_limit_date"
                    ).show(5, truncate=False)

            finally:

                transformed_df.unpersist()

        print("\n" + "=" * 60)
        print("FINAL TRANSFORMATION REPORT")
        print("=" * 60)

        print(f"Processed events : {total_processed}")
        print(f"Casting errors   : {total_casting_errors}")
        print(f"Invalid payloads : {total_invalid_payloads}")
        print(f"Invalid keys     : {total_invalid_keys}")

        assert total_processed > 0
        assert total_casting_errors == 0
        assert total_invalid_payloads == 0
        assert total_invalid_keys == 0

        print("\nSILVER TRANSFORMATIONS: SUCCESS")

    finally:

        if bronze_df is not None:
            bronze_df.unpersist()

        spark.stop()


if __name__ == "__main__":
    test_transformations()