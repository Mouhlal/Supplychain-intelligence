from delta.tables import DeltaTable
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.silver.config import (
    BRONZE_DIR,
    SILVER_DIR,
    QUARANTINE_DIR,
    PROCESSING_ORDER
)

from quality.rules.uniqueness import BUSINESS_KEYS


def main():

    spark = create_spark_session(
        "SupplyChain-Silver-Validation"
    )

    spark.conf.set("spark.sql.session.timeZone", "UTC")

    total_bronze = 0
    total_silver = 0
    total_quarantine = 0

    try:

        for table_name in PROCESSING_ORDER:

            silver_path = str(SILVER_DIR / table_name)
            quarantine_path = str(
                QUARANTINE_DIR / table_name
            )

            # Verify Delta tables

            assert DeltaTable.isDeltaTable(
                spark, silver_path
            )

            assert DeltaTable.isDeltaTable(
                spark, quarantine_path
            )

            bronze = spark.read.format("delta").load(
                str(BRONZE_DIR / table_name)
            )

            silver = spark.read.format("delta").load(
                silver_path
            )

            quarantine = spark.read.format("delta").load(
                quarantine_path
            )

            bronze_count = bronze.count()
            silver_count = silver.count()
            quarantine_count = quarantine.count()

            assert silver_count > 0

            # Verify technical columns

            assert "_silver_timestamp" in silver.columns

            assert "_quality_errors" not in silver.columns

            assert "_casting_errors" not in silver.columns

            assert "_raw_payload" not in silver.columns

            assert "_quality_errors" in quarantine.columns

            # Verify business key uniqueness

            keys = BUSINESS_KEYS.get(table_name)

            if keys:

                duplicate_keys = (
                    silver.groupBy(*keys)
                    .count()
                    .filter(F.col("count") > 1)
                    .count()
                )

                assert duplicate_keys == 0, (
                    f"Duplicate keys: {table_name}"
                )

            total_bronze += bronze_count
            total_silver += silver_count
            total_quarantine += quarantine_count

            print(
                f"{table_name}: "
                f"Bronze={bronze_count}, "
                f"Silver={silver_count}, "
                f"Quarantine={quarantine_count} — OK"
            )

        # Global validation

        assert total_bronze == 1_550_922
        assert total_silver == 1_289_091
        assert total_quarantine == 0

        # Business KPI validation

        orders = spark.read.format("delta").load(
            str(SILVER_DIR / "orders")
        )

        print("\nORDERS SILVER SCHEMA")
        orders.printSchema()

        print("\nDELIVERY DISTRIBUTION")

        orders.groupBy("is_late").count().show()

        analyzable = orders.filter(
            F.col("is_late").isNotNull()
        )

        late = analyzable.filter(
            F.col("is_late") == 1
        )

        analyzable_count = analyzable.count()
        late_count = late.count()

        late_rate = (
            late_count / analyzable_count
        ) * 100

        assert analyzable_count == 96_470
        assert late_count == 6_534

        print("\nFINAL SILVER SUMMARY")

        print(f"Bronze: {total_bronze}")
        print(f"Silver: {total_silver}")
        print(f"Quarantine: {total_quarantine}")

        print(f"Analyzable orders: {analyzable_count}")
        print(f"Late orders: {late_count}")
        print(f"Late rate: {late_rate:.2f}%")

        print("\nSilver Validation: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()