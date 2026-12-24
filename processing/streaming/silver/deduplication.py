from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from processing.streaming.silver.config import (
    PRIMARY_KEYS
)


def deduplicate_events(df: DataFrame) -> DataFrame:

    return df.dropDuplicates(["event_id"])


def keep_latest_event(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    primary_keys = PRIMARY_KEYS[table_name]

    window = (
        Window
        .partitionBy(*primary_keys)
        .orderBy(F.col("offset").desc())
    )

    return (
        df
        .withColumn(
            "_row_number",
            F.row_number().over(window)
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )