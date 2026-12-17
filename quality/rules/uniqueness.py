from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


BUSINESS_KEYS = {
    "orders": ["order_id"],
    "customers": ["customer_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "order_items": [
        "order_id",
        "order_item_id"
    ],
    "order_payments": [
        "order_id",
        "payment_sequential"
    ],
    "product_category_name_translation": [
        "product_category_name"
    ]
}


def check_key_uniqueness(
    df: DataFrame,
    table_name: str
) -> DataFrame:

    keys = BUSINESS_KEYS.get(table_name)

    if not keys:
        return df

    window = Window.partitionBy(*keys)

    df = df.withColumn(
        "_key_count",
        F.count("*").over(window)
    )

    complete_key = F.lit(True)

    for key in keys:

        complete_key = (
            complete_key
            & F.col(key).isNotNull()
        )

        if df.schema[key].dataType.simpleString() == "string":
            complete_key = (
                complete_key
                & (F.trim(F.col(key)) != "")
            )

    df = df.withColumn(
        "_quality_errors",
        F.when(
            complete_key & (F.col("_key_count") > 1),
            F.concat(
                F.col("_quality_errors"),
                F.array(
                    F.lit("DUPLICATE_BUSINESS_KEY")
                )
            )
        ).otherwise(F.col("_quality_errors"))
    )

    return df.drop("_key_count")