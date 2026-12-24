from delta.tables import DeltaTable

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from processing.silver.schemas import TABLE_SCHEMAS

from processing.streaming.silver.config import (
    PRIMARY_KEYS,
    SILVER_STREAMING_DIR
)


def prepare_merge_data(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    business_columns = list(
        TABLE_SCHEMAS[table_name].keys()
    )

    if table_name == "orders":

        business_columns += [
            "delivery_days",
            "delay_days",
            "is_late"
        ]

    return df.select(
        *business_columns,

        F.col("event_id").alias("_cdc_event_id"),
        F.col("topic").alias("_cdc_topic"),
        F.col("partition").alias("_cdc_partition"),
        F.col("offset").alias("_cdc_offset"),
        F.col("source_lsn").alias("_cdc_lsn"),
        F.col("operation").alias("_cdc_operation"),

        (F.col("operation") == "d").alias(
            "_is_deleted"
        ),

        F.col("_source_system"),

        F.current_timestamp().alias(
            "_silver_timestamp"
        )
    )


def merge_cdc_table(
    spark: SparkSession,
    df: DataFrame,
    table_name: str
):

    target_path = str(
        SILVER_STREAMING_DIR / table_name
    )

    primary_keys = PRIMARY_KEYS[table_name]

    source_df = prepare_merge_data(
        df,
        table_name
    )

    if source_df.isEmpty():
        return

    if not DeltaTable.isDeltaTable(
        spark,
        target_path
    ):

        (
            source_df.write
            .format("delta")
            .mode("errorifexists")
            .save(target_path)
        )

        print(f"{table_name}: DELTA TABLE CREATED")

        return

    target = DeltaTable.forPath(
        spark,
        target_path
    )

    merge_condition = " AND ".join(
        f"target.{key} = source.{key}"
        for key in primary_keys
    )

    # Vérifier la stabilité de la partition Kafka
    partition_conflicts = (
        target.toDF().alias("target")
        .join(
            source_df.alias("source"),
            F.expr(merge_condition),
            "inner"
        )
        .filter(
            (
                F.col("target._cdc_partition")
                != F.col("source._cdc_partition")
            )
            | (
                F.col("target._cdc_topic")
                != F.col("source._cdc_topic")
            )
        )
        .limit(1)
        .count()
    )

    if partition_conflicts > 0:

        raise ValueError(
            f"{table_name}: CDC partition conflict"
        )

    # Seuls les événements plus récents
    # peuvent modifier l'état Silver
    newer_event_condition = """
        source._cdc_offset > target._cdc_offset
    """

    (
        target.alias("target")
        .merge(
            source_df.alias("source"),
            merge_condition
        )
        .whenMatchedUpdateAll(
            condition=newer_event_condition
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    print(f"{table_name}: DELTA MERGE SUCCESS")