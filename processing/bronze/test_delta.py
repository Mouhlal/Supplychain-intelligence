from processing.spark_session import create_spark_session


def main():

    spark = create_spark_session("SupplyChain-Bronze-Test")

    try:
        data = [
            (1, "delivered", 250.0),
            (2, "shipped", 400.0),
            (3, "processing", 150.0)
        ]

        columns = ["order_id", "status", "amount"]

        df = spark.createDataFrame(data, columns)

        path = "data/lakehouse/bronze/_test_orders"

        # Écriture Delta Lake
        df.write.format("delta").mode("overwrite").save(path)

        # Lecture Delta Lake
        result = spark.read.format("delta").load(path)

        result.show()
        result.printSchema()

        assert result.count() == 3

        print("Spark and Delta Lake: OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()