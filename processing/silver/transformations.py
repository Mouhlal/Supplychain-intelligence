from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.silver.schemas import TABLE_SCHEMAS


def cast_columns(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    schema = TABLE_SCHEMAS[table_name]

    missing_columns = set(schema) - set(df.columns)

    if missing_columns:
        raise ValueError(
            f"{table_name}: Missing columns {missing_columns}"
        )

    errors = []

    for column, data_type in schema.items():

        original = F.col(column)
        converted = original.try_cast(data_type)

        errors.append(
            F.when(
                original.isNotNull() & converted.isNull(),
                F.lit(f"INVALID_CAST:{column}")
            )
        )

    df = df.withColumn(
        "_casting_errors",
        F.filter(
            F.array(*errors),
            lambda error: error.isNotNull()
        )
    )

    for column, data_type in schema.items():

        df = df.withColumn(
            column,
            F.col(column).try_cast(data_type)
        )

    return df

def handle_missing_values(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    if table_name == "products":

        df = df.withColumn(
            "product_category_name",
            F.when(
                F.col("product_category_name").isNull()
                | (F.trim(F.col("product_category_name")) == ""),
                F.lit("unknown")
            ).otherwise(F.col("product_category_name"))
        )

    return df

def remove_exact_duplicates(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    business_columns = list(
        TABLE_SCHEMAS[table_name].keys()
    )

    return df.dropDuplicates(
        business_columns + ["_casting_errors"]
    )

def standardize_columns(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    lowercase_columns = {
        "orders": ["order_status"],
        "customers": ["customer_city"],
        "sellers": ["seller_city"],
        "geolocation": ["geolocation_city"],
        "products": ["product_category_name"],
        "order_payments": ["payment_type"],
        "product_category_name_translation": [
            "product_category_name",
            "product_category_name_english"
        ]
    }

    uppercase_columns = {
        "customers": ["customer_state"],
        "sellers": ["seller_state"],
        "geolocation": ["geolocation_state"]
    }

    for column in lowercase_columns.get(table_name, []):

        df = df.withColumn(
            column,
            F.lower(F.trim(F.col(column)))
        )

    for column in uppercase_columns.get(table_name, []):

        df = df.withColumn(
            column,
            F.upper(F.trim(F.col(column)))
        )

    return df

def enrich_orders(df: DataFrame) -> DataFrame:

    actual = F.col("order_delivered_customer_date")
    estimated = F.col("order_estimated_delivery_date")
    purchase = F.col("order_purchase_timestamp")

    valid_delivery = (
        (F.col("order_status") == "delivered")
        & actual.isNotNull()
        & estimated.isNotNull()
        & purchase.isNotNull()
        & (actual >= purchase)
    )

    delivery_days = F.datediff(actual, purchase)
    delay_days = F.datediff(actual, estimated)

    df = df.withColumn(
        "delivery_days",
        F.when(valid_delivery, delivery_days)
    )

    df = df.withColumn(
        "delay_days",
        F.when(
            valid_delivery,
            F.greatest(delay_days, F.lit(0))
        )
    )

    df = df.withColumn(
        "is_late",
        F.when(
            valid_delivery,
            F.when(delay_days > 0, 1).otherwise(0)
        )
    )

    return df