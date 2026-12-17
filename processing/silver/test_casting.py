from processing.spark_session import create_spark_session
from processing.silver.transformations import cast_columns

from pyspark.sql import functions as F


def main():

    spark = create_spark_session("SupplyChain-Silver-Casting")

    try:

        bronze_df = (
            spark.read.format("delta")
            .load("data/lakehouse/bronze/orders")
        )

        silver_df = cast_columns(bronze_df, "orders")

        print("\nBRONZE SCHEMA")
        bronze_df.printSchema()

        print("\nSILVER SCHEMA")
        silver_df.printSchema()

        invalid_count = silver_df.filter(
            F.size("_casting_errors") > 0
        ).count()

        bronze_count = bronze_df.count()
        silver_count = silver_df.count()

        print(f"Bronze rows: {bronze_count:,}")
        print(f"Silver rows: {silver_count:,}")
        print(f"Casting errors: {invalid_count:,}")

        assert bronze_count == silver_count

        assert (
            silver_df.schema["order_purchase_timestamp"]
            .dataType.simpleString() == "timestamp"
        )

        print("Schema casting: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()