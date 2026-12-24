from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.silver.config import (
    BRONZE_CDC_PATH,
    SILVER_STREAMING_DIR,
    SILVER_CHECKPOINT_PATH,
    TABLE_PROCESSING_ORDER,
    PRIMARY_KEYS,
    VALID_OPERATIONS,
    TRIGGER_INTERVAL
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

from processing.streaming.silver.merge import (
    merge_cdc_table
)

from processing.streaming.silver.quarantine import (
    write_quarantine
)


def process_micro_batch(
    batch_df: DataFrame,
    batch_id: int
):

    spark = batch_df.sparkSession

    batch_df = batch_df.cache()

    try:

        total_events = batch_df.count()

        if total_events == 0:
            return

        print("\n" + "=" * 60)
        print(f"SILVER MICRO-BATCH: {batch_id}")
        print("=" * 60)

        print(f"Bronze events: {total_events}")

        # Vérification des métadonnées CDC
        unexpected_df = batch_df.filter(
            F.col("event_id").isNull()
            | F.col("topic").isNull()
            | F.col("partition").isNull()
            | F.col("offset").isNull()
            | ~F.coalesce(
                F.col("table_name").isin(
                    TABLE_PROCESSING_ORDER
                ),
                F.lit(False)
            )
            | ~F.coalesce(
                (
                    F.col("operation").isin(
                        VALID_OPERATIONS
                    )
                )
                | (
                    F.col("operation_type")
                    == "TOMBSTONE"
                ),
                F.lit(False)
            )
            | F.col("operation_type").isin(
                "INVALID", "UNKNOWN"
            )
        )

        if not unexpected_df.isEmpty():

            unexpected_df.show(
                10,
                truncate=False
            )

            raise ValueError(
                "Unexpected Bronze CDC events"
            )

        tombstones = batch_df.filter(
            F.col("operation_type") == "TOMBSTONE"
        ).count()

        total_valid = 0
        total_invalid = 0
        total_latest = 0
        total_duplicates = 0

        for table_name in TABLE_PROCESSING_ORDER:

            table_df = batch_df.filter(
                (F.col("table_name") == table_name)
                & F.col("operation").isin(
                    VALID_OPERATIONS
                )
            )

            if table_df.isEmpty():
                continue

            print("\n" + "-" * 50)
            print(f"TABLE: {table_name}")
            print("-" * 50)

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

                if invalid_count > 0:

                    write_quarantine(
                        spark,
                        invalid_df,
                        batch_id
                    )

                    raise ValueError(
                        f"{table_name}: "
                        f"{invalid_count} invalid CDC events"
                    )

                unique_df = deduplicate_events(
                    valid_df
                )

                unique_count = unique_df.count()

                duplicate_count = (
                    valid_count - unique_count
                )

                # Une clé métier doit rester
                # dans une seule partition Kafka
                partition_conflicts = (
                    unique_df
                    .groupBy(*PRIMARY_KEYS[table_name])
                    .agg(
                        F.countDistinct(
                            "topic",
                            "partition"
                        ).alias("partition_count")
                    )
                    .filter(
                        F.col("partition_count") > 1
                    )
                    .limit(1)
                    .count()
                )

                if partition_conflicts > 0:

                    raise ValueError(
                        f"{table_name}: "
                        "multiple partitions for same key"
                    )

                latest_df = keep_latest_event(
                    unique_df,
                    table_name
                ).cache()

                try:

                    latest_count = latest_df.count()

                    merge_cdc_table(
                        spark,
                        latest_df,
                        table_name
                    )

                    print(
                        f"Valid events    : {valid_count}"
                    )
                    print(
                        f"Invalid events  : {invalid_count}"
                    )
                    print(
                        f"Duplicate events: {duplicate_count}"
                    )
                    print(
                        f"Latest states   : {latest_count}"
                    )

                    total_valid += valid_count
                    total_invalid += invalid_count
                    total_latest += latest_count
                    total_duplicates += duplicate_count

                finally:

                    latest_df.unpersist()

            finally:

                quality_df.unpersist()

        assert total_events == (
            total_valid
            + total_invalid
            + tombstones
        )

        print("\n" + "=" * 60)
        print("MICRO-BATCH REPORT")
        print("=" * 60)

        print(f"Batch ID        : {batch_id}")
        print(f"Bronze events   : {total_events}")
        print(f"Valid events    : {total_valid}")
        print(f"Invalid events  : {total_invalid}")
        print(f"Tombstones      : {tombstones}")
        print(f"Duplicates      : {total_duplicates}")
        print(f"Latest states   : {total_latest}")
        print("Status          : SUCCESS")

    finally:

        batch_df.unpersist()


def ingest_silver_streaming():

    spark = create_streaming_spark_session(
        "SupplyChainSilverStreaming"
    )

    query = None

    try:

        print("=" * 60)
        print("SUPPLYCHAIN - SILVER STREAMING")
        print("=" * 60)

        print(f"Bronze path: {BRONZE_CDC_PATH}")
        print(f"Silver path: {SILVER_STREAMING_DIR}")
        print(f"Checkpoint : {SILVER_CHECKPOINT_PATH}")

        bronze_stream = (
            spark.readStream
            .format("delta")
            .load(str(BRONZE_CDC_PATH))
        )

        query = (
            bronze_stream.writeStream
            .foreachBatch(process_micro_batch)
            .outputMode("append")
            .option(
                "checkpointLocation",
                str(SILVER_CHECKPOINT_PATH)
            )
            .queryName("silver_cdc_processing")
            .trigger(
                processingTime=TRIGGER_INTERVAL
            )
            .start()
        )

        print("\nSILVER STREAMING PIPELINE STARTED")

        query.awaitTermination()

    except KeyboardInterrupt:

        print("\nStopping Silver Streaming...")

    finally:

        if query is not None and query.isActive:

            query.stop()

        spark.stop()


if __name__ == "__main__":

    ingest_silver_streaming()