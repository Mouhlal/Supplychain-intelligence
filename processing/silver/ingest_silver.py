from pyspark.sql import functions as F

from processing.spark_session import create_spark_session
from pyspark import StorageLevel
from processing.silver.config import (
    BRONZE_DIR,
    SILVER_DIR,
    QUARANTINE_DIR,
    PROCESSING_ORDER
)

from processing.silver.transformations import (
    cast_columns,
    handle_missing_values,
    remove_exact_duplicates,
    standardize_columns,
    enrich_orders
)

from quality.rules.business_rules import (
    apply_quality_rules,
    split_valid_invalid
)

from quality.rules.uniqueness import (
    check_key_uniqueness
)

from quality.rules.referential_integrity import (
    check_referential_integrity
)

from quality.gx_validator import validate_dataset


def process_table(spark, table_name, reference_tables):

    print("\n" + "=" * 60)
    print(f"PROCESSING TABLE: {table_name}")
    print("=" * 60)

    # 1. Read Bronze

    df = spark.read.format("delta").load(
        str(BRONZE_DIR / table_name)
    )

    source_count = df.count()

    print(f"Bronze rows: {source_count}")

    # 2. Schema Casting

    df = df.withColumn(
        "_raw_payload",
        F.to_json(F.struct(*df.columns))
    )

    df = cast_columns(df, table_name)

    # Preserve rows with casting errors

    casting_invalid = df.filter(
        F.size("_casting_errors") > 0
    ).withColumn(
        "_quality_errors",
        F.col("_casting_errors")
    )

    df = df.filter(
        F.size("_casting_errors") == 0
    )

    casting_invalid_count = casting_invalid.count()

    # 3. Data Cleaning

    df = handle_missing_values(df, table_name)

    df = standardize_columns(df, table_name)

    df = remove_exact_duplicates(df, table_name)

    cleaned_count = df.count()

    duplicates_removed = (
        source_count
        - casting_invalid_count
        - cleaned_count
    )

    # 4. Business Transformations

    if table_name == "orders":
        df = enrich_orders(df)

    # 5. Data Quality Rules

    df = apply_quality_rules(df, table_name)

    df = check_key_uniqueness(df, table_name)

    df = check_referential_integrity(
        df,
        table_name,
        reference_tables
    )

    # 6. Split valid and invalid records

    valid_df, invalid_df = split_valid_invalid(df)

    invalid_df = invalid_df.unionByName(
        casting_invalid,
        allowMissingColumns=True
    )

    valid_df = valid_df.persist(StorageLevel.DISK_ONLY)
    invalid_df = invalid_df.persist(StorageLevel.DISK_ONLY)

    try:

        valid_count = valid_df.count()
        invalid_count = invalid_df.count()

        print(f"Duplicates removed: {duplicates_removed}")
        print(f"Valid rows: {valid_count}")
        print(f"Invalid rows: {invalid_count}")

        # 7. Row reconciliation

        assert source_count == (
            duplicates_removed
            + valid_count
            + invalid_count
        ), f"Row reconciliation failed: {table_name}"

        # 8. Save Quarantine

        quarantine_df = invalid_df.withColumn(
            "_quarantine_timestamp",
            F.current_timestamp()
        )

        quarantine_df.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .save(str(QUARANTINE_DIR / table_name))

        # 9. Great Expectations validation

        if valid_count == 0:
            raise RuntimeError(
                f"No valid records: {table_name}"
            )

        result = validate_dataset(
            valid_df,
            table_name
        )

        if not result.success:
            raise RuntimeError(
                f"GX validation failed: {table_name}"
            )

        # 10. Prepare Silver dataset

        silver_df = valid_df.drop(
            "_casting_errors",
            "_quality_errors",
            "_raw_payload"
        ).withColumn(
            "_silver_timestamp",
            F.current_timestamp()
        )

        # 11. Save Silver

        silver_df.write.format("delta") \
            .mode("overwrite") \
            .option("overwriteSchema", "true") \
            .save(str(SILVER_DIR / table_name))

        # 12. Register validated parent table

        reference_tables[table_name] = (
            spark.read.format("delta").load(
                str(SILVER_DIR / table_name)
            )
        )

        print(f"Silver table saved: {table_name}")
        print("Row reconciliation: OK")
        print(f"TABLE {table_name}: SUCCESS")

        return {
            "table": table_name,
            "bronze": source_count,
            "duplicates": duplicates_removed,
            "silver": valid_count,
            "quarantine": invalid_count
        }

    finally:
        valid_df.unpersist()
        invalid_df.unpersist()


def main():

    spark = create_spark_session(
        "SupplyChain-Silver-Pipeline"
    )

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    reference_tables = {}
    results = []

    try:

        for table_name in PROCESSING_ORDER:

            result = process_table(
                spark,
                table_name,
                reference_tables
            )

            results.append(result)

        print("\n" + "=" * 60)
        print("SILVER PIPELINE SUMMARY")
        print("=" * 60)

        summary_df = spark.createDataFrame(results)

        summary_df.select(
            "table",
            "bronze",
            "duplicates",
            "silver",
            "quarantine"
        ).show(20, truncate=False)

        total_bronze = sum(r["bronze"] for r in results)
        total_duplicates = sum(r["duplicates"] for r in results)
        total_silver = sum(r["silver"] for r in results)
        total_quarantine = sum(r["quarantine"] for r in results)

        print(f"Total Bronze: {total_bronze}")
        print(f"Total Duplicates: {total_duplicates}")
        print(f"Total Silver: {total_silver}")
        print(f"Total Quarantine: {total_quarantine}")

        assert total_bronze == (
            total_duplicates
            + total_silver
            + total_quarantine
        )

        print("\nSilver Pipeline: SUCCESS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()