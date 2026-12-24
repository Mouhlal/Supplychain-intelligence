from delta.tables import DeltaTable
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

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


FOREIGN_KEYS = [
    ("orders", "customer_id", "customers"),
    ("order_items", "order_id", "orders"),
    ("order_items", "product_id", "products"),
    ("order_items", "seller_id", "sellers"),
    ("order_payments", "order_id", "orders"),
    ("order_reviews", "order_id", "orders")
]


def validate_unified_silver():

    spark = create_spark_session(
        "ValidateUnifiedSilver"
    )

    tables = {}

    total_batch = 0
    total_streaming = 0
    total_unified = 0
    total_orphans = 0

    try:

        print("=" * 60)
        print("UNIFIED SILVER VALIDATION")
        print("=" * 60)

        # 1. Table validation

        for table_name in UNIFIED_TABLES:

            print("\n" + "-" * 50)
            print(f"TABLE: {table_name}")
            print("-" * 50)

            target_path = str(
                SILVER_UNIFIED_DIR / table_name
            )

            assert DeltaTable.isDeltaTable(
                spark,
                target_path
            ), f"Missing table: {table_name}"

            df = (
                spark.read
                .format("delta")
                .load(target_path)
            )

            tables[table_name] = df

            unified_count = df.count()

            # 2. Source reconciliation

            expected_batch = (
                spark.read
                .format("delta")
                .load(
                    str(SILVER_BATCH_DIR / table_name)
                )
                .count()
            )

            expected_streaming = 0

            if table_name in STREAMING_TABLES:

                expected_streaming = (
                    spark.read
                    .format("delta")
                    .load(
                        str(
                            SILVER_STREAMING_DIR
                            / table_name
                        )
                    )
                    .filter(
                        F.col("_is_deleted") == False
                    )
                    .count()
                )

            batch_count = df.filter(
                F.col("_source_system") == BATCH_SOURCE
            ).count()

            streaming_count = df.filter(
                F.col("_source_system") == STREAMING_SOURCE
            ).count()

            assert batch_count == expected_batch, (
                f"{table_name}: Batch count mismatch"
            )

            assert streaming_count == expected_streaming, (
                f"{table_name}: Streaming count mismatch"
            )

            assert unified_count == (
                batch_count + streaming_count
            ), f"{table_name}: Source reconciliation failed"

            # 3. Synthetic data validation

            valid_source = (
                (
                    (F.col("_source_system") == BATCH_SOURCE)
                    & (F.col("_is_synthetic") == False)
                )
                |
                (
                    (F.col("_source_system") == STREAMING_SOURCE)
                    & (F.col("_is_synthetic") == True)
                )
            )

            invalid_sources = df.filter(
                ~F.coalesce(valid_source, F.lit(False))
            ).count()

            assert invalid_sources == 0, (
                f"{table_name}: Invalid source metadata"
            )

            # 4. Primary key validation

            if table_name in PRIMARY_KEYS:

                keys = PRIMARY_KEYS[table_name]

                distinct_count = (
                    df.select(*keys)
                    .distinct()
                    .count()
                )

                assert unified_count == distinct_count, (
                    f"{table_name}: Duplicate keys"
                )

                for key in keys:

                    null_keys = df.filter(
                        F.col(key).isNull()
                    ).count()

                    assert null_keys == 0, (
                        f"{table_name}: Null key {key}"
                    )

            # 5. Identifier namespace validation

            for column in df.columns:

                if column.startswith("_original_"):

                    identifier = column.removeprefix(
                        "_original_"
                    )

                    expected_identifier = F.concat(
                        F.col("_source_system"),
                        F.lit(":"),
                        F.col(column)
                    )

                    invalid_identifiers = df.filter(
                        ~F.col(identifier).eqNullSafe(
                            expected_identifier
                        )
                    ).count()

                    assert invalid_identifiers == 0, (
                        f"{table_name}: Invalid namespace"
                    )

            print(f"Batch records    : {batch_count}")
            print(f"Streaming records: {streaming_count}")
            print(f"Unified records  : {unified_count}")
            print("Status           : SUCCESS")

            total_batch += batch_count
            total_streaming += streaming_count
            total_unified += unified_count

        # 6. Referential integrity

        print("\n" + "=" * 60)
        print("REFERENTIAL INTEGRITY")
        print("=" * 60)

        for child, key, parent in FOREIGN_KEYS:

            parent_keys = (
                tables[parent]
                .select(key, "_source_system")
                .distinct()
            )

            orphan_count = (
                tables[child]
                .join(
                    parent_keys,
                    on=[key, "_source_system"],
                    how="left_anti"
                )
                .count()
            )

            total_orphans += orphan_count

            print(
                f"{child}.{key} -> "
                f"{parent}: {orphan_count} orphans"
            )

            assert orphan_count == 0, (
                f"Referential integrity failed: {child}"
            )

        # 7. Delivery performance by source

        print("\n" + "=" * 60)
        print("DELIVERY PERFORMANCE BY SOURCE")
        print("=" * 60)

        orders = tables["orders"]

        performance = (
            orders
            .groupBy("_source_system")
            .agg(
                F.count("*").alias("total_orders"),

                F.count("is_late").alias(
                    "analyzable_orders"
                ),

                F.sum(
                    F.when(
                        F.col("is_late") == 1, 1
                    ).otherwise(0)
                ).alias("late_orders"),

                F.sum(
                    F.when(
                        F.col("is_late") == 0, 1
                    ).otherwise(0)
                ).alias("on_time_orders")
            )
            .withColumn(
                "late_rate_pct",
                F.when(
                    F.col("analyzable_orders") > 0,
                    F.round(
                        F.col("late_orders")
                        * 100
                        / F.col("analyzable_orders"),
                        2
                    )
                )
            )
        )

        performance.show(truncate=False)

        # 8. Machine Learning source isolation

        print("\n" + "=" * 60)
        print("ML SOURCE ISOLATION")
        print("=" * 60)

        ml_eligible_orders = orders.filter(
            (F.col("_source_system") == BATCH_SOURCE)
            & (F.col("_is_synthetic") == False)
            & F.col("is_late").isNotNull()
        )

        ml_count = ml_eligible_orders.count()

        synthetic_in_ml = ml_eligible_orders.filter(
            F.col("_is_synthetic") == True
        ).count()

        assert synthetic_in_ml == 0

        print(f"ML eligible orders : {ml_count}")
        print(f"Synthetic orders   : {synthetic_in_ml}")

        # 9. Final reconciliation

        assert total_unified == (
            total_batch + total_streaming
        )

        assert total_orphans == 0

        print("\n" + "=" * 60)
        print("FINAL UNIFIED SILVER VALIDATION REPORT")
        print("=" * 60)

        print(f"Batch records     : {total_batch}")
        print(f"Streaming records : {total_streaming}")
        print(f"Unified records   : {total_unified}")
        print(f"Orphan records    : {total_orphans}")
        print(f"Tables validated  : {len(tables)}")
        print(f"ML eligible orders: {ml_count}")

        print("\nUNIFIED SILVER VALIDATION: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":

    validate_unified_silver()