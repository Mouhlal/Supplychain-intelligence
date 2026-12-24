from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPICS
)


def test_kafka_connection():

    spark = create_streaming_spark_session(
        "SupplyChainKafkaConnectionTest"
    )

    try:

        df = (
            spark.read
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                KAFKA_BOOTSTRAP_SERVERS
            )
            .option("subscribe", ",".join(KAFKA_TOPICS))
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .option("failOnDataLoss", "true")
            .load()
        )

        print("\nKAFKA DATAFRAME SCHEMA")

        df.printSchema()

        print("\nEVENTS PER TOPIC")

        df.groupBy("topic").count().orderBy("topic").show(
            truncate=False
        )

        total_events = df.count()

        print(f"\nTotal events: {total_events}")

        assert total_events > 0, "No Kafka events found"

        print("SPARK-KAFKA CONNECTION: SUCCESS")

    finally:
        spark.stop()


if __name__ == "__main__":
    test_kafka_connection()

