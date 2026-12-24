from delta.tables import DeltaTable

from pyspark.sql import functions as F

from processing.spark_session import (
    create_spark_session
)

from processing.integration.config import (
    SILVER_BATCH_DIR,
    SILVER_STREAMING_DIR,
    SILVER_UNIFIED_DIR,
    UNIFIED_TABLES,
    STREAMING_TABLES,
    PRIMARY_KEYS,
    BATCH_SOURCE,
    STREAMING_SOURCE
)

from processing.integration.transformations import (
    integrate_tables
)


def ingest_unified_silver():

    spark = create_spark_session(
        "SupplyChainUnifiedSilver"
    )

    try:

        print("=" * 60)
        print("SUPPLYCHAIN - UNIFIED SILVER")
        print("=" * 60)

        total_batch = 0
        total_streaming = 0
        total_unified = 0

        for table_name in UNIFIED_TABLES:

            print("\n" + "-" * 50)
            print(f"TABLE: {table_name}")
            print("-" * 50)

            batch_path = str(
                SILVER_BATCH_DIR / table_name
            )

            streaming_path = str(
                SILVER_STREAMING_DIR / table_name
            )

            target_path = str(
                SILVER_UNIFIED_DIR / table_name
            )

            assert DeltaTable.isDeltaTable(
                spark,
                batch_path
            ), f"Missing batch table: {table_name}"

            batch_df = (
                spark.read
                .format("delta")
                .load(batch_path)
            )

            batch_count = batch_df.count()

            streaming_df = None
            streaming_count = 0

            if table_name in STREAMING_TABLES:

                assert DeltaTable.isDeltaTable(
                    spark,
                    streaming_path
                ), (
                    f"Missing streaming table: "
                    f"{table_name}"
                )

                streaming_df = (
                    spark.read
                    .format("delta")
                    .load(streaming_path)
                )

                streaming_count = (
                    streaming_df.filter(
                        F.col("_is_deleted") == False
                    ).count()
                )

            unified_df = integrate_tables(
                batch_df,
                streaming_df,
                table_name
            ).cache()

            try:

                unified_count = unified_df.count()

                assert unified_count == (
                    batch_count + streaming_count
                )

                if table_name in PRIMARY_KEYS:

                    keys = PRIMARY_KEYS[table_name]

                    unique_count = (
                        unified_df
                        .select(*keys)
                        .distinct()
                        .count()
                    )

                    assert unified_count == unique_count, (
                        f"{table_name}: Duplicate keys"
                    )

                (
                    unified_df.write
                    .format("delta")
                    .mode("overwrite")
                    .option("overwriteSchema", "true")
                    .save(target_path)
                )

                persisted_count = (
                    spark.read
                    .format("delta")
                    .load(target_path)
                    .count()
                )

                assert persisted_count == unified_count

                print(f"Batch records    : {batch_count}")
                print(f"Streaming records: {streaming_count}")
                print(f"Unified records  : {unified_count}")
                print("Status           : SUCCESS")

                total_batch += batch_count
                total_streaming += streaming_count
                total_unified += unified_count

            finally:

                unified_df.unpersist()

        print("\n" + "=" * 60)
        print("FINAL UNIFIED SILVER REPORT")
        print("=" * 60)

        print(f"Batch records    : {total_batch}")
        print(f"Streaming records: {total_streaming}")
        print(f"Unified records  : {total_unified}")
        print(f"Tables created   : {len(UNIFIED_TABLES)}")

        assert total_unified == (
            total_batch + total_streaming
        )

        print("\nUNIFIED SILVER INGESTION: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":

    ingest_unified_silver()