
from pyspark.sql import functions as F

from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.silver.config import (
    SILVER_STREAMING_DIR
)


def main():

    spark = create_streaming_spark_session(
        "SupplyChain-CDC-Delete-Test"
    )

    try:

        customers = (
            spark.read
            .format("delta")
            .load(str(SILVER_STREAMING_DIR / "customers"))
        )

        test_customer = customers.filter(
            F.col("customer_id") == "cdc_delete_test_001"
        )

        print("\n========== SOFT DELETE TEST ==========")

        test_customer.select(
            "customer_id",
            "_cdc_operation",
            "_cdc_offset",
            "_is_deleted",
            "_source_system"
        ).show(truncate=False)

        rows = test_customer.collect()

        assert len(rows) == 1, "Expected exactly one record"

        assert rows[0]["_is_deleted"] is True, (
            "Soft Delete failed"
        )

        assert rows[0]["_cdc_operation"] == "d", (
            "Expected DELETE operation"
        )

        active_count = customers.filter(
            F.col("_is_deleted") == False
        ).count()

        deleted_count = customers.filter(
            F.col("_is_deleted") == True
        ).count()

        print(f"Active customers : {active_count}")
        print(f"Deleted customers: {deleted_count}")
        print(f"Physical records : {customers.count()}")

        print("\nCDC SOFT DELETE: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
