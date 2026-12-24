from delta.tables import DeltaTable

from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.config import (
    BRONZE_CDC_PATH,
    BRONZE_CHECKPOINT_PATH
)


def validate_bronze_streaming():

    spark = create_streaming_spark_session(
        "SupplyChainBronzeStreamingValidation"
    )

    df = None

    try:

        print("=" * 60)
        print("BRONZE STREAMING VALIDATION")
        print("=" * 60)

        assert DeltaTable.isDeltaTable(
            spark,
            str(BRONZE_CDC_PATH)
        ), "Invalid Delta table"

        df = (
            spark.read
            .format("delta")
            .load(str(BRONZE_CDC_PATH))
            .cache()
        )

        print("\nEVENTS BY TABLE AND OPERATION")

        (
            df.groupBy(
                "table_name",
                "operation_type"
            )
            .count()
            .orderBy(
                "table_name",
                "operation_type"
            )
            .show(50, truncate=False)
        )

        total = df.count()

        unique_events = (
            df.select("event_id")
            .distinct()
            .count()
        )

        duplicates = total - unique_events

        invalid = df.filter(
            "operation_type IN ('INVALID', 'UNKNOWN')"
        ).count()

        checkpoint_exists = (
            BRONZE_CHECKPOINT_PATH.exists()
        )

        print("\nVALIDATION REPORT")

        print(f"Total events      : {total}")
        print(f"Unique events     : {unique_events}")
        print(f"Duplicate events  : {duplicates}")
        print(f"Invalid events    : {invalid}")
        print(f"Checkpoint exists : {checkpoint_exists}")

        assert total > 0
        assert duplicates == 0
        assert invalid == 0
        assert checkpoint_exists

        print("\nDELTA TABLE HISTORY")

        delta_table = DeltaTable.forPath(
            spark,
            str(BRONZE_CDC_PATH)
        )

        (
            delta_table.history(5)
            .select(
                "version",
                "timestamp",
                "operation"
            )
            .show(truncate=False)
        )

        print("\nBRONZE STREAMING VALIDATION: SUCCESS")

    finally:

        if df is not None:
            df.unpersist()

        spark.stop()


if __name__ == "__main__":
    validate_bronze_streaming()