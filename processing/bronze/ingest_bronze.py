from pathlib import Path

from pyspark.sql.functions import (
    current_timestamp,
    lit
)

from processing.spark_session import create_spark_session


ROOT_DIR = Path(__file__).resolve().parents[2]

LANDING_DIR = ROOT_DIR / "data/landing"
BRONZE_DIR = ROOT_DIR / "data/lakehouse/bronze"


def ingest_bronze():

    spark = create_spark_session(
        "SupplyChain-Bronze-Ingestion"
    )

    try:
        files = sorted(LANDING_DIR.glob("*.csv"))

        if len(files) != 9:
            raise ValueError(
                f"Expected 9 CSV files, found {len(files)}"
            )

        total_rows = 0

        for file in files:

            table_name = (
                file.stem
                .removeprefix("olist_")
                .removesuffix("_dataset")
            )

            print(f"\nProcessing: {file.name}")

            # 1. Extract
            df = (
                spark.read
                .option("header", True)
                .option("inferSchema", False)
                .option("multiLine", True)
                .option("escape", '"')
                .option("mode", "FAILFAST")
                .csv(str(file))
            )

            source_count = df.count()

            # 2. Add ingestion metadata
            df = (
                df.withColumn(
                    "_ingestion_timestamp",
                    current_timestamp()
                )
                .withColumn(
                    "_source_file",
                    lit(file.name)
                )
                .withColumn(
                    "_source_system",
                    lit("olist")
                )
            )

            # 3. Load into Delta Lake
            output_path = BRONZE_DIR / table_name

            (
                df.write
                .format("delta")
                .mode("overwrite")
                .save(str(output_path))
            )

            # 4. Validate
            bronze_count = (
                spark.read
                .format("delta")
                .load(str(output_path))
                .count()
            )

            if source_count != bronze_count:
                raise ValueError(
                    f"Row count mismatch: {table_name}"
                )

            total_rows += bronze_count

            print(f"Table: {table_name}")
            print(f"Source rows: {source_count:,}")
            print(f"Bronze rows: {bronze_count:,}")
            print("Validation: OK")

        print("\n" + "=" * 50)
        print("BRONZE INGESTION COMPLETED")
        print(f"Tables: {len(files)}")
        print(f"Total rows: {total_rows:,}")
        print("=" * 50)

    finally:
        spark.stop()


if __name__ == "__main__":
    ingest_bronze()