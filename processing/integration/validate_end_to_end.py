
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.streaming.silver.config import (
    SILVER_STREAMING_DIR
)

from processing.integration.config import (
    SILVER_UNIFIED_DIR
)

from processing.integration.gold_config import (
    DIMENSIONS_DIR,
    ML_DIR
)


TEST_CUSTOMER_ID = "cdc_delete_test_001"


def read_delta(spark, path):

    return (
        spark.read
        .format("delta")
        .load(str(path))
    )


def main():

    spark = create_spark_session(
        "SupplyChain-End-To-End-Validation"
    )

    try:

        print("=" * 60)
        print("SUPPLYCHAIN - END-TO-END VALIDATION")
        print("=" * 60)

        # 1. Silver Streaming

        streaming = read_delta(
            spark,
            SILVER_STREAMING_DIR / "customers"
        )

        deleted_customer = streaming.filter(
            F.col("customer_id") == TEST_CUSTOMER_ID
        ).collect()

        assert len(deleted_customer) == 1

        assert deleted_customer[0]["_is_deleted"] is True

        print("Silver Streaming Soft Delete: SUCCESS")

        # 2. Silver Unified

        unified = read_delta(
            spark,
            SILVER_UNIFIED_DIR / "customers"
        )

        unified_deleted = unified.filter(
            F.col("_original_customer_id")
            == TEST_CUSTOMER_ID
        ).count()

        assert unified_deleted == 0

        print("Silver Unified exclusion: SUCCESS")

        # 3. Gold Unified

        gold = read_delta(
            spark,
            DIMENSIONS_DIR / "dim_customer"
        )

        gold_deleted = gold.filter(
            F.col("customer_id").isin(
                TEST_CUSTOMER_ID,
                f"postgresql_cdc:{TEST_CUSTOMER_ID}"
            )
        ).count()

        assert gold_deleted == 0

        print("Gold Unified exclusion: SUCCESS")

        # 4. Machine Learning dataset

        ml = read_delta(
            spark,
            ML_DIR / "delivery_delay_features"
        )

        invalid_source = ml.filter(
            ~F.col("_source_system").eqNullSafe(
                F.lit("olist_historical")
            )
            |
            ~F.col("_is_synthetic").eqNullSafe(
                F.lit(False)
            )
        ).count()

        assert invalid_source == 0

        ml_count = ml.count()

        assert ml_count == 96470

        print("ML source isolation: SUCCESS")

        # Final report

        print("\n" + "=" * 60)
        print("FINAL END-TO-END REPORT")
        print("=" * 60)

        print(f"Silver Streaming customers: {streaming.count()}")
        print(f"Silver Unified customers  : {unified.count()}")
        print(f"Gold Unified customers    : {gold.count()}")
        print(f"Deleted customer in Silver: {unified_deleted}")
        print(f"Deleted customer in Gold  : {gold_deleted}")
        print(f"ML records                : {ml_count}")
        print(f"Invalid ML sources        : {invalid_source}")

        print("\nEND-TO-END VALIDATION: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
