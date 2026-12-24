from pyspark.sql import functions as F

from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.silver.config import (
    BRONZE_CDC_PATH,
    TABLE_PROCESSING_ORDER,
    PRIMARY_KEYS
)

from processing.streaming.silver.transformations import (
    transform_cdc_table
)

from processing.streaming.silver.quality import (
    validate_cdc_events,
    split_valid_invalid
)

from processing.streaming.silver.deduplication import (
    deduplicate_events,
    keep_latest_event
)


def test_quality():

    spark = create_streaming_spark_session(
        "SupplyChainSilverQualityTest"
    )

    bronze_df = None

    try:

        bronze_df = (
            spark.read
            .format("delta")
            .load(str(BRONZE_CDC_PATH))
            .cache()
        )

        total_bronze = bronze_df.count()

        total_valid = 0
        total_invalid = 0
        total_duplicates = 0
        total_latest = 0
        total_active = 0

        print("=" * 60)
        print("SILVER STREAMING QUALITY TEST")
        print("=" * 60)

        unexpected = bronze_df.filter(
            F.col("table_name").isNull()
            | ~F.col("table_name").isin(
                TABLE_PROCESSING_ORDER
            )
            | F.col("operation_type").isin(
                "INVALID", "UNKNOWN"
            )
            | F.col("event_id").isNull()
        ).count()

        assert unexpected == 0, (
            f"Unexpected Bronze events: {unexpected}"
        )

        tombstones = bronze_df.filter(
            F.col("operation_type") == "TOMBSTONE"
        ).count()

        for table_name in TABLE_PROCESSING_ORDER:

            print("\n" + "=" * 50)
            print(f"TABLE: {table_name}")
            print("=" * 50)

            table_df = bronze_df.filter(
                (F.col("table_name") == table_name)
                & (
                    F.col("operation_type")
                    != "TOMBSTONE"
                )
            )

            transformed_df = transform_cdc_table(
                table_df,
                table_name
            )

            quality_df = validate_cdc_events(
                transformed_df,
                table_name
            ).cache()

            try:

                valid_df, invalid_df = (
                    split_valid_invalid(quality_df)
                )

                valid_count = valid_df.count()
                invalid_count = invalid_df.count()

                unique_df = deduplicate_events(
                    valid_df
                )

                unique_count = unique_df.count()

                duplicates = (
                    valid_count - unique_count
                )

                latest_df = keep_latest_event(
                    unique_df,
                    table_name
                ).cache()

                try:

                    latest_count = latest_df.count()

                    active_df = latest_df.filter(
                        F.col("operation") != "d"
                    )

                    active_count = active_df.count()

                    unique_keys = (
                        latest_df
                        .select(*PRIMARY_KEYS[table_name])
                        .distinct()
                        .count()
                    )

                    assert latest_count == unique_keys

                    print(f"Valid events    : {valid_count}")
                    print(f"Invalid events  : {invalid_count}")
                    print(f"Duplicate events: {duplicates}")
                    print(f"Latest states   : {latest_count}")
                    print(f"Active records  : {active_count}")

                    total_valid += valid_count
                    total_invalid += invalid_count
                    total_duplicates += duplicates
                    total_latest += latest_count
                    total_active += active_count

                    if invalid_count > 0:

                        invalid_df.select(
                            "event_id",
                            "operation",
                            "_quality_errors"
                        ).show(20, truncate=False)

                    if table_name == "orders":

                        print("\nCURRENT ORDER STATUS")

                        (
                            active_df
                            .groupBy("order_status")
                            .count()
                            .show()
                        )

                finally:

                    latest_df.unpersist()

            finally:

                quality_df.unpersist()

        print("\n" + "=" * 60)
        print("FINAL SILVER QUALITY REPORT")
        print("=" * 60)

        print(f"Bronze events      : {total_bronze}")
        print(f"Valid events       : {total_valid}")
        print(f"Invalid events     : {total_invalid}")
        print(f"Tombstones         : {tombstones}")
        print(f"Duplicate events   : {total_duplicates}")
        print(f"Latest states      : {total_latest}")
        print(f"Active records     : {total_active}")

        assert total_bronze == (
            total_valid + total_invalid + tombstones
        )

        assert total_invalid == 0
        assert total_duplicates == 0
        assert total_active > 0

        print("\nSILVER QUALITY TEST: SUCCESS")

    finally:

        if bronze_df is not None:
            bronze_df.unpersist()

        spark.stop()


if __name__ == "__main__":
    test_quality()