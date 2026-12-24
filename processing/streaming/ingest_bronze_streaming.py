from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.kafka_source import (
    read_kafka_stream
)

from processing.streaming.cdc_parser import (
    parse_cdc_events
)

from processing.streaming.config import (
    BRONZE_CDC_PATH,
    BRONZE_CHECKPOINT_PATH,
    TRIGGER_INTERVAL
)


def ingest_bronze_streaming():

    spark = create_streaming_spark_session(
        "SupplyChainBronzeStreaming"
    )

    query = None

    try:

        print("=" * 60)
        print("SUPPLYCHAIN - BRONZE STREAMING INGESTION")
        print("=" * 60)

        print(f"Delta path : {BRONZE_CDC_PATH}")
        print(f"Checkpoint : {BRONZE_CHECKPOINT_PATH}")
        print(f"Trigger    : {TRIGGER_INTERVAL}")

        kafka_df = read_kafka_stream(spark)

        parsed_df = parse_cdc_events(kafka_df)

        query = (
            parsed_df.writeStream
            .format("delta")
            .outputMode("append")
            .option(
                "checkpointLocation",
                str(BRONZE_CHECKPOINT_PATH)
            )
            .queryName("bronze_cdc_ingestion")
            .trigger(processingTime=TRIGGER_INTERVAL)
            .start(str(BRONZE_CDC_PATH))
        )

        print("\nBRONZE STREAMING PIPELINE STARTED")
        print("Waiting for Kafka events...")

        last_batch_id = -1

        while query.isActive:

            query.awaitTermination(5)

            progress = query.lastProgress

            if progress:

                batch_id = progress["batchId"]

                if batch_id != last_batch_id:

                    print("\n" + "=" * 50)
                    print(f"Batch ID       : {batch_id}")
                    print(
                        f"Events received: "
                        f"{progress['numInputRows']}"
                    )
                    print(
                        f"Duration (ms)  : "
                        f"{progress['batchDuration']}"
                    )
                    print("Status         : SUCCESS")
                    print("=" * 50)

                    last_batch_id = batch_id

    except KeyboardInterrupt:

        print("\nStopping Bronze Streaming...")

    finally:

        if query is not None and query.isActive:
            query.stop()

        spark.stop()

        print("\nBRONZE STREAMING STOPPED")


if __name__ == "__main__":
    ingest_bronze_streaming()