from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.streaming.silver.config import (
    PRIMARY_KEYS,
    VALID_OPERATIONS
)


def validate_cdc_events(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    errors = []

    def add_error(condition, message):

        errors.append(
            F.when(condition, F.lit(message))
        )

    add_error(
        F.col("_invalid_payload"),
        "INVALID_PAYLOAD"
    )

    add_error(
        ~F.coalesce(
            F.col("operation").isin(VALID_OPERATIONS),
            F.lit(False)
        ),
        "INVALID_OPERATION"
    )

    add_error(
        F.col("source_lsn").isNull(),
        "MISSING_SOURCE_LSN"
    )

    for key in PRIMARY_KEYS[table_name]:

        add_error(
            F.col(key).isNull()
            | (F.trim(F.col(key).cast("string")) == ""),
            f"INVALID_PRIMARY_KEY:{key}"
        )

    is_upsert = F.col("operation").isin("r", "c", "u")

    def required(column):

        add_error(
            is_upsert & (
                F.col(column).isNull()
                | (F.trim(F.col(column).cast("string")) == "")
            ),
            f"MISSING_REQUIRED:{column}"
        )

    def non_negative(column):

        add_error(
            is_upsert & (F.col(column) < 0),
            f"NEGATIVE_VALUE:{column}"
        )

    if table_name == "customers":

        required("customer_unique_id")

    elif table_name == "orders":

        required("customer_id")
        required("order_status")
        required("order_purchase_timestamp")
        required("order_estimated_delivery_date")

        valid_statuses = [
            "created",
            "approved",
            "invoiced",
            "processing",
            "shipped",
            "delivered",
            "unavailable",
            "canceled"
        ]

        add_error(
            is_upsert
            & ~F.col("order_status").isin(valid_statuses),
            "INVALID_ORDER_STATUS"
        )

        purchase = F.col("order_purchase_timestamp")
        carrier = F.col("order_delivered_carrier_date")
        actual = F.col("order_delivered_customer_date")
        estimated = F.col("order_estimated_delivery_date")

        add_error(
            is_upsert & (estimated < purchase),
            "INVALID_ESTIMATED_DATE"
        )

        add_error(
            is_upsert & (carrier < purchase),
            "INVALID_CARRIER_DATE"
        )

        add_error(
            is_upsert & (actual < purchase),
            "INVALID_DELIVERY_DATE"
        )

        add_error(
            is_upsert & (actual < carrier),
            "DELIVERY_BEFORE_SHIPPING"
        )

        add_error(
            is_upsert
            & (F.col("order_status") == "delivered")
            & (actual.isNull() | carrier.isNull()),
            "MISSING_DELIVERY_DATE"
        )

    elif table_name == "order_items":

        required("product_id")
        required("seller_id")
        required("price")
        required("freight_value")

        non_negative("price")
        non_negative("freight_value")

        add_error(
            is_upsert & (F.col("order_item_id") <= 0),
            "INVALID_ORDER_ITEM_ID"
        )

    elif table_name == "order_payments":

        required("payment_value")
        required("payment_installments")

        non_negative("payment_value")
        non_negative("payment_installments")

        add_error(
            is_upsert & (F.col("payment_sequential") <= 0),
            "INVALID_PAYMENT_SEQUENCE"
        )

    elif table_name == "order_reviews":

        required("review_score")

        add_error(
            is_upsert
            & ~F.col("review_score").between(1, 5),
            "INVALID_REVIEW_SCORE"
        )

    elif table_name == "products":

        numeric_columns = [
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm"
        ]

        for column in numeric_columns:

            non_negative(column)

    df = df.withColumn(
        "_business_errors",
        F.filter(
            F.array(*errors),
            lambda error: error.isNotNull()
        )
    )

    return df.withColumn(
        "_quality_errors",
        F.concat(
            F.col("_casting_errors"),
            F.col("_business_errors")
        )
    )


def split_valid_invalid(df: DataFrame):

    valid_df = df.filter(
        F.size("_quality_errors") == 0
    )

    invalid_df = df.filter(
        F.size("_quality_errors") > 0
    )

    return valid_df, invalid_df