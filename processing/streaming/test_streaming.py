from pyspark.sql import functions as F

from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.kafka_source import (
    read_kafka_stream
)


def test_streaming():

    spark = create_streaming_spark_session(
        "SupplyChainStreamingTest"
    )

    query = None

    try:

        kafka_df = read_kafka_stream(spark)

        events_df = kafka_df.select(
            F.col("key").cast("string").alias("key"),
            F.col("value").cast("string").alias("value"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp")
        )

        print("\nSTREAMING DATAFRAME SCHEMA")

        events_df.printSchema()

        print(f"\nIs streaming: {events_df.isStreaming}")

        query = (
            events_df.writeStream
            .format("console")
            .outputMode("append")
            .option("truncate", "false")
            .option("numRows", 5)
            .trigger(processingTime="10 seconds")
            .start()
        )

        print("\nSTREAMING PIPELINE STARTED")

        query.awaitTermination()

    except KeyboardInterrupt:

        print("\nStopping streaming pipeline...")

    finally:

        if query is not None and query.isActive:
            query.stop()

        spark.stop()


if __name__ == "__main__":
    test_streaming()
    