from processing.streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPICS,
    STARTING_OFFSETS,
    MAX_OFFSETS_PER_TRIGGER
)


def read_kafka_stream(spark):

    return (
        spark.readStream
        .format("kafka")
        .option(
            "kafka.bootstrap.servers",
            KAFKA_BOOTSTRAP_SERVERS
        )
        .option("subscribe", ",".join(KAFKA_TOPICS))
        .option("startingOffsets", STARTING_OFFSETS)
        .option(
            "maxOffsetsPerTrigger",
            MAX_OFFSETS_PER_TRIGGER
        )
        .option("failOnDataLoss", "true")
        .load()
    )