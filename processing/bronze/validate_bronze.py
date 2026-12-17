from pathlib import Path

from delta.tables import DeltaTable
from processing.spark_session import create_spark_session


BRONZE_DIR = Path("data/lakehouse/bronze")


def validate_bronze():

    spark = create_spark_session("SupplyChain-Bronze-Validation")

    try:
        total_rows = 0
        total_tables = 0

        for path in sorted(BRONZE_DIR.iterdir()):

            if not path.is_dir() or path.name.startswith("_"):
                continue

            assert DeltaTable.isDeltaTable(spark, str(path))

            df = spark.read.format("delta").load(str(path))

            count = df.count()

            assert count > 0

            metadata = {
                "_ingestion_timestamp",
                "_source_file",
                "_source_system"
            }

            assert metadata.issubset(df.columns)

            total_rows += count
            total_tables += 1

            print(f"{path.name}: {count:,} rows - OK")

        assert total_tables == 9
        assert total_rows == 1_550_922

        print(f"\nTotal tables: {total_tables}")
        print(f"Total rows: {total_rows:,}")
        print("Bronze validation: OK")

        orders = (
            spark.read.format("delta")
            .load(str(BRONZE_DIR / "orders"))
        )

        orders.printSchema()
        orders.show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    validate_bronze()