from pyspark.sql import DataFrame
from pyspark.sql import functions as F


REQUIRED_COLUMNS = {
    "orders": [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_estimated_delivery_date"
    ],
    "customers": [
        "customer_id",
        "customer_unique_id"
    ],
    "geolocation": [
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng"
    ],
    "order_items": [
        "order_id",
        "order_item_id",
        "product_id",
        "seller_id",
        "price",
        "freight_value"
    ],
    "order_payments": [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_value",
        "payment_installments"
    ],
    "order_reviews": [
        "review_id",
        "order_id",
        "review_score"
    ],
    "products": [
        "product_id"
    ],
    "sellers": [
        "seller_id"
    ],
    "product_category_name_translation": [
        "product_category_name",
        "product_category_name_english"
    ]
}


def apply_quality_rules(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    errors = []

    # Required columns

    for column in REQUIRED_COLUMNS[table_name]:

        value = F.col(column)

        missing = value.isNull()

        if df.schema[column].dataType.simpleString() == "string":
            missing = missing | (F.trim(value) == "")

        errors.append(
            F.when(
                missing,
                F.lit(f"MISSING_{column.upper()}")
            )
        )

    # Orders rules

    if table_name == "orders":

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

        errors.append(
            F.when(
                ~F.col("order_status").isin(valid_statuses),
                F.lit("INVALID_ORDER_STATUS")
            )
        )

        errors.append(
            F.when(
                F.col("order_delivered_customer_date")
                < F.col("order_purchase_timestamp"),
                F.lit("INVALID_DELIVERY_DATE")
            )
        )

    # Order items rules

    elif table_name == "order_items":

        errors.append(
            F.when(
                F.col("price") < 0,
                F.lit("INVALID_PRICE")
            )
        )

        errors.append(
            F.when(
                F.col("freight_value") < 0,
                F.lit("INVALID_FREIGHT_VALUE")
            )
        )

    # Payments rules

    elif table_name == "order_payments":

        errors.append(
            F.when(
                F.col("payment_value") < 0,
                F.lit("INVALID_PAYMENT_VALUE")
            )
        )

        errors.append(
            F.when(
                F.col("payment_installments") < 0,
                F.lit("INVALID_PAYMENT_INSTALLMENTS")
            )
        )

        errors.append(
            F.when(
                ~F.col("payment_type").isin(
                    "credit_card",
                    "debit_card",
                    "voucher",
                    "boleto",
                    "not_defined"
                ),
                F.lit("INVALID_PAYMENT_TYPE")
            )
        )

    # Reviews rules

    elif table_name == "order_reviews":

        errors.append(
            F.when(
                ~F.col("review_score").between(1, 5),
                F.lit("INVALID_REVIEW_SCORE")
            )
        )

    # Geolocation rules

    elif table_name == "geolocation":

        errors.append(
            F.when(
                ~F.col("geolocation_lat").between(-90, 90),
                F.lit("INVALID_LATITUDE")
            )
        )

        errors.append(
            F.when(
                ~F.col("geolocation_lng").between(-180, 180),
                F.lit("INVALID_LONGITUDE")
            )
        )

    # Products rules

    elif table_name == "products":

        numeric_columns = [
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty"
        ]

        for column in numeric_columns:

            errors.append(
                F.when(
                    F.col(column) < 0,
                    F.lit(f"INVALID_{column.upper()}")
                )
            )

    business_errors = F.filter(
        F.array(*errors),
        lambda error: error.isNotNull()
    )

    return df.withColumn(
        "_quality_errors",
        F.concat(
            F.col("_casting_errors"),
            business_errors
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