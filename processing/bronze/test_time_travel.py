from delta.tables import DeltaTable
from processing.spark_session import create_spark_session


def main():

    spark = create_spark_session("SupplyChain-TimeTravel")

    path = "data/lakehouse/bronze/_test_time_travel"

    try:
        # Première transaction
        df = spark.createDataFrame(
            [(1, "delivered"), (2, "shipped"), (3, "processing")],
            ["order_id", "status"]
        )

        df.write.format("delta").mode("overwrite").save(path)

        table = DeltaTable.forPath(spark, path)

        initial_version = table.history(1).first()["version"]

        # Deuxième transaction
        new_data = spark.createDataFrame(
            [(4, "delivered")],
            ["order_id", "status"]
        )

        new_data.write.format("delta").mode("append").save(path)

        # Historique des transactions
        table.history().select(
            "version", "timestamp", "operation"
        ).show(truncate=False)

        # Lecture de la version initiale
        old_df = (
            spark.read.format("delta")
            .option("versionAsOf", initial_version)
            .load(path)
        )

        # Lecture de la version actuelle
        current_df = spark.read.format("delta").load(path)

        print("Initial version:", old_df.count())
        print("Current version:", current_df.count())

        assert old_df.count() == 3
        assert current_df.count() == 4

        print("Time Travel: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()