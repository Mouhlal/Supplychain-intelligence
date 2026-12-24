from pyspark.sql import functions as F

from processing.streaming.spark_session import (
    create_streaming_spark_session
)

from processing.streaming.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPICS
)

from processing.streaming.cdc_parser import (
    parse_cdc_events
)


def test_cdc_parser():

    spark = create_streaming_spark_session(
        "SupplyChainCDCParserTest"
    )

    parsed_df = None

    try:

        kafka_df = (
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

        parsed_df = parse_cdc_events(kafka_df).cache()

        print("\nPARSED CDC SCHEMA")
        parsed_df.printSchema()

        print("\nEVENTS BY TABLE AND OPERATION")

        (
            parsed_df
            .groupBy("table_name", "operation_type")
            .count()
            .orderBy("table_name", "operation_type")
            .show(50, truncate=False)
        )

        print("\nORDER STATUS CHANGES")

        (
            parsed_df
            .filter(
                (F.col("table_name") == "orders")
                & (F.col("operation") == "u")
            )
            .select(
                F.get_json_object(
                    "after_json", "$.order_id"
                ).alias("order_id"),

                F.get_json_object(
                    "before_json", "$.order_status"
                ).alias("old_status"),

                F.get_json_object(
                    "after_json", "$.order_status"
                ).alias("new_status"),

                "partition",
                "offset",
                "source_lsn"
            )
            .orderBy("partition", "offset")
            .show(10, truncate=False)
        )

        total = parsed_df.count()

        invalid = parsed_df.filter(
            F.col("operation_type").isin(
                "INVALID", "UNKNOWN"
            )
        ).count()

        duplicates = (
            total
            - parsed_df.select("event_id").distinct().count()
        )

        print("\nCDC PARSER VALIDATION")
        print(f"Total events      : {total}")
        print(f"Invalid events    : {invalid}")
        print(f"Duplicate IDs     : {duplicates}")

        assert total > 0
        assert invalid == 0
        assert duplicates == 0

        print("\nCDC PARSER: SUCCESS")

    finally:

        if parsed_df is not None:
            parsed_df.unpersist()

        spark.stop()


if __name__ == "__main__":
    test_cdc_parser()