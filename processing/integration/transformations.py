from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.silver.schemas import TABLE_SCHEMAS

from processing.integration.config import (
    BATCH_SOURCE,
    STREAMING_SOURCE
)


IDENTIFIER_COLUMNS = [
    "order_id",
    "customer_id",
    "customer_unique_id",
    "product_id",
    "seller_id",
    "review_id"
]


def normalize_source(
    df: DataFrame,
    table_name: str,
    source_system: str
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

    missing_columns = (
        set(business_columns) - set(df.columns)
    )

    if missing_columns:

        raise ValueError(
            f"{table_name}: "
            f"Missing columns {missing_columns}"
        )

    df = df.select(*business_columns)

    # Conservation des identifiants originaux
    for column in IDENTIFIER_COLUMNS:

        if column in df.columns:

            df = df.withColumn(
                f"_original_{column}",
                F.col(column)
            )

            df = df.withColumn(
                column,
                F.concat(
                    F.lit(f"{source_system}:"),
                    F.col(column)
                )
            )

    df = df.withColumn(
        "_source_system",
        F.lit(source_system)
    )

    df = df.withColumn(
        "_is_synthetic",
        F.lit(
            source_system == STREAMING_SOURCE
        )
    )

    df = df.withColumn(
        "_unified_timestamp",
        F.current_timestamp()
    )

    return df


def integrate_tables(
    batch_df: DataFrame,
    streaming_df: DataFrame | None,
    table_name: str
) -> DataFrame:

    normalized_batch = normalize_source(
        batch_df,
        table_name,
        BATCH_SOURCE
    )

    if streaming_df is None:

        return normalized_batch

    active_streaming = streaming_df.filter(
        F.col("_is_deleted") == False
    )

    normalized_streaming = normalize_source(
        active_streaming,
        table_name,
        STREAMING_SOURCE
    )

    return normalized_batch.unionByName(
        normalized_streaming
    )