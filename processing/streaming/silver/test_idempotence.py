
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from pyspark.sql import functions as F

from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.silver.config import (
    SILVER_STREAMING_DIR
)

from processing.silver.schemas import TABLE_SCHEMAS

from processing.streaming.silver import merge


TEST_CUSTOMER_ID = "cdc_delete_test_001"


def read_customers(spark, path):

    return (
        spark.read
        .format("delta")
        .load(str(path / "customers"))
    )


def get_test_customer(spark, path):

    rows = (
        read_customers(spark, path)
        .filter(
            F.col("customer_id") == TEST_CUSTOMER_ID
        )
        .collect()
    )

    assert len(rows) == 1, (
        "Expected exactly one test customer"
    )

    return rows[0]


def build_replay_event(
    customers,
    operation,
    offset
):

    business_columns = list(
        TABLE_SCHEMAS["customers"].keys()
    )

    return (
        customers
        .filter(
            F.col("customer_id") == TEST_CUSTOMER_ID
        )
        .select(
            *business_columns,

            F.col("_cdc_event_id").alias("event_id"),

            F.col("_cdc_topic").alias("topic"),

            F.col("_cdc_partition").alias("partition"),

            F.lit(offset)
            .cast("long")
            .alias("offset"),

            F.col("_cdc_lsn").alias("source_lsn"),

            F.lit(operation).alias("operation"),

            F.col("_source_system")
        )
        .withColumn(
            "event_id",
            F.sha2(
                F.concat_ws(
                    ":",
                    F.col("topic"),
                    F.col("partition"),
                    F.col("offset")
                ),
                256
            )
        )
    )


def validate_state(
    spark,
    path,
    expected_customer,
    expected_count
):

    actual = get_test_customer(
        spark,
        path
    )

    assert actual == expected_customer, (
        "Customer state was unexpectedly modified"
    )

    assert actual["_is_deleted"] is True

    assert actual["_cdc_operation"] == "d"

    count = read_customers(
        spark,
        path
    ).count()

    assert count == expected_count, (
        "Physical record count changed"
    )

    print(f"CDC offset     : {actual['_cdc_offset']}")
    print(f"CDC operation  : {actual['_cdc_operation']}")
    print(f"Is deleted     : {actual['_is_deleted']}")
    print(f"Physical rows  : {count}")


def main():

    spark = create_streaming_spark_session(
        "SupplyChain-CDC-Idempotence-Test"
    )

    try:

        original = read_customers(
            spark,
            SILVER_STREAMING_DIR
        )

        initial_customer = get_test_customer(
            spark,
            SILVER_STREAMING_DIR
        )

        initial_count = original.count()

        assert initial_customer["_is_deleted"] is True

        assert initial_customer["_cdc_operation"] == "d"

        delete_offset = initial_customer["_cdc_offset"]

        assert delete_offset > 0

        print("=" * 60)
        print("SUPPLYCHAIN - CDC IDEMPOTENCE TEST")
        print("=" * 60)

        print(f"Initial offset: {delete_offset}")
        print(f"Initial records: {initial_count}")

        # Create an isolated temporary Delta table

        with TemporaryDirectory(
            prefix="supplychain_cdc_test_"
        ) as temp_dir:

            test_path = Path(temp_dir)

            (
                original.write
                .format("delta")
                .mode("errorifexists")
                .save(str(test_path / "customers"))
            )

            # Redirect the real MERGE function
            # to the temporary test directory

            with patch.object(
                merge,
                "SILVER_STREAMING_DIR",
                test_path
            ):

                # =====================================
                # TEST 1: Replay the same DELETE
                # =====================================

                print("\n========== TEST 1 ==========")
                print("REPLAY SAME DELETE EVENT")

                delete_event = build_replay_event(
                    original,
                    operation="d",
                    offset=delete_offset
                )

                merge.merge_cdc_table(
                    spark,
                    delete_event,
                    "customers"
                )

                validate_state(
                    spark,
                    test_path,
                    initial_customer,
                    initial_count
                )

                print("DELETE REPLAY: SUCCESS")

                # =====================================
                # TEST 2: Replay an older INSERT
                # =====================================

                print("\n========== TEST 2 ==========")
                print("REPLAY OLDER INSERT EVENT")

                old_insert_event = build_replay_event(
                    original,
                    operation="c",
                    offset=delete_offset - 1
                )

                merge.merge_cdc_table(
                    spark,
                    old_insert_event,
                    "customers"
                )

                validate_state(
                    spark,
                    test_path,
                    initial_customer,
                    initial_count
                )

                print("STALE INSERT REPLAY: SUCCESS")

            # Final test table statistics

            customers = read_customers(
                spark,
                test_path
            )

            active_count = customers.filter(
                F.col("_is_deleted") == False
            ).count()

            deleted_count = customers.filter(
                F.col("_is_deleted") == True
            ).count()

            print("\n========== FINAL REPORT ==========")

            print(f"Active customers : {active_count}")
            print(f"Deleted customers: {deleted_count}")
            print(f"Physical records : {customers.count()}")

        # Verify original Silver was not modified

        original_after = get_test_customer(
            spark,
            SILVER_STREAMING_DIR
        )

        assert original_after == initial_customer

        assert read_customers(
            spark,
            SILVER_STREAMING_DIR
        ).count() == initial_count

        print("\nOriginal Silver: UNCHANGED")

        print("\nCDC IDEMPOTENCE TEST: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
