from pyspark.sql import functions as F

from processing.streaming.schemas import CDC_SCHEMA


def parse_cdc_events(kafka_df):

    df = kafka_df.select(
        F.col("key").cast("string").alias("message_key"),
        F.col("value").cast("string").alias("raw_value"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp")
    )

    df = df.withColumn(
        "event",
        F.from_json(
            F.col("raw_value"),
            CDC_SCHEMA,
            {
                "mode": "PERMISSIVE",
                "columnNameOfCorruptRecord": "_corrupt_record"
            }
        )
    )

    df = (
        df
        .withColumn(
            "table_name",
            F.element_at(F.split(F.col("topic"), r"\."), -1)
        )
        .withColumn("operation", F.col("event.op"))
        .withColumn(
            "before_json",
            F.get_json_object("raw_value", "$.before")
        )
        .withColumn(
            "after_json",
            F.get_json_object("raw_value", "$.after")
        )
        .withColumn("source_database", F.col("event.source.db"))
        .withColumn("source_schema", F.col("event.source.schema"))
        .withColumn("source_table", F.col("event.source.table"))
        .withColumn("source_lsn", F.col("event.source.lsn"))
        .withColumn("transaction_id", F.col("event.source.txId"))
        .withColumn("snapshot", F.col("event.source.snapshot"))
        .withColumn(
            "source_timestamp",
            F.timestamp_millis(F.col("event.source.ts_ms"))
        )
        .withColumn(
            "debezium_timestamp",
            F.timestamp_millis(F.col("event.ts_ms"))
        )
    )

    df = df.withColumn(
        "operation_type",
        F.when(F.col("raw_value").isNull(), "TOMBSTONE")
        .when(F.col("event._corrupt_record").isNotNull(), "INVALID")
        .when(F.col("operation") == "c", "INSERT")
        .when(F.col("operation") == "u", "UPDATE")
        .when(F.col("operation") == "d", "DELETE")
        .when(F.col("operation") == "r", "SNAPSHOT")
        .otherwise("UNKNOWN")
    )

    df = df.withColumn(
        "event_id",
        F.sha2(
            F.concat_ws(
                ":",
                F.col("topic"),
                F.col("partition").cast("string"),
                F.col("offset").cast("string")
            ),
            256
        )
    )

    return (
        df
        .withColumn(
            "_ingestion_timestamp",
            F.current_timestamp()
        )
        .drop("event")
    )