from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.silver.schemas import TABLE_SCHEMAS

from processing.silver.transformations import (
    handle_missing_values,
    standardize_columns,
    enrich_orders
)

from processing.streaming.silver.schemas import (
    CDC_TABLE_SCHEMAS
)

from processing.streaming.silver.config import (
    PRIMARY_KEYS
)


def extract_business_data(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    schema = CDC_TABLE_SCHEMAS[table_name]

    df = df.withColumn(
        "_business_json",
        F.when(
            F.col("operation") == "d",
            F.col("before_json")
        ).otherwise(F.col("after_json"))
    )

    df = df.withColumn(
        "_business_data",
        F.from_json(
            F.col("_business_json"),
            schema
        )
    )

    df = df.withColumn(
        "_invalid_payload",
        F.col("_business_data").isNull()
    )

    return df.select(
        "*",
        "_business_data.*"
    ).drop("_business_data")


def cast_cdc_columns(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    schema = TABLE_SCHEMAS[table_name]

    errors = []
    converted_columns = {}

    for column_name, data_type in schema.items():

        original = F.col(column_name)

        if data_type == "timestamp":

            converted = F.timestamp_micros(
                original.try_cast("long")
            )

        else:

            converted = original.try_cast(
                data_type
            )

        errors.append(
            F.when(
                original.isNotNull()
                & converted.isNull(),
                F.lit(
                    f"INVALID_CAST:{column_name}"
                )
            )
        )

        converted_columns[column_name] = converted

    df = df.withColumn(
        "_casting_errors",
        F.filter(
            F.array(*errors),
            lambda error: error.isNotNull()
        )
    )

    for column_name, converted in converted_columns.items():

        df = df.withColumn(
            column_name,
            converted
        )

    return df


def transform_cdc_table(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    df = extract_business_data(
        df,
        table_name
    )

    df = cast_cdc_columns(
        df,
        table_name
    )

    df = handle_missing_values(
        df,
        table_name
    )

    df = standardize_columns(
        df,
        table_name
    )

    if table_name == "orders":

        df = enrich_orders(df)

    df = df.withColumn(
        "_source_system",
        F.lit("postgresql_cdc")
    )

    return df