from delta.tables import DeltaTable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.streaming.silver.config import (
    SILVER_QUARANTINE_DIR
)


def write_quarantine(
    spark: SparkSession,
    df: DataFrame,
    batch_id: int
):

    if df.isEmpty():
        return

    quarantine_df = (
        df.select(
            "event_id",
            "table_name",
            "topic",
            "partition",
            "offset",
            "operation",
            "raw_value",
            "_quality_errors"
        )
        .withColumn(
            "_batch_id",
            F.lit(batch_id)
        )
        .withColumn(
            "_quarantine_timestamp",
            F.current_timestamp()
        )
        .dropDuplicates(["event_id"])
    )

    target_path = str(
        SILVER_QUARANTINE_DIR / "cdc_events"
    )

    if not DeltaTable.isDeltaTable(
        spark,
        target_path
    ):

        (
            quarantine_df.write
            .format("delta")
            .mode("errorifexists")
            .save(target_path)
        )

        return

    target = DeltaTable.forPath(
        spark,
        target_path
    )

    (
        target.alias("target")
        .merge(
            quarantine_df.alias("source"),
            "target.event_id = source.event_id"
        )
        .whenNotMatchedInsertAll()
        .execute()
    )