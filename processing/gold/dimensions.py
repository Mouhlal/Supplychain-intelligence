from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def build_dim_date(
    orders: DataFrame,
    order_items: DataFrame
) -> DataFrame:

    date_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ]

    # Collect all business dates

    order_dates = orders.select(
        F.explode(
            F.array(*[
                F.to_date(F.col(column))
                for column in date_columns
            ])
        ).alias("business_date")
    )

    shipping_dates = order_items.select(
        F.to_date("shipping_limit_date")
        .alias("business_date")
    )

    all_dates = (
        order_dates
        .unionByName(shipping_dates)
        .filter(F.col("business_date").isNotNull())
    )

    # Determine calendar boundaries

    boundaries = all_dates.agg(
        F.min("business_date").alias("min_date"),
        F.max("business_date").alias("max_date")
    )

    # Generate a continuous calendar

    dim_date = boundaries.select(
        F.explode(
            F.sequence(
                F.col("min_date"),
                F.col("max_date"),
                F.expr("INTERVAL 1 DAY")
            )
        ).alias("full_date")
    )

    # Generate date attributes

    dim_date = (
        dim_date
        .withColumn(
            "date_key",
            F.date_format(
                "full_date", "yyyyMMdd"
            ).cast("int")
        )
        .withColumn(
            "year",
            F.year("full_date")
        )
        .withColumn(
            "quarter",
            F.quarter("full_date")
        )
        .withColumn(
            "month",
            F.month("full_date")
        )
        .withColumn(
            "month_name",
            F.date_format("full_date", "MMMM")
        )
        .withColumn(
            "week_of_year",
            F.weekofyear("full_date")
        )
        .withColumn(
            "day",
            F.dayofmonth("full_date")
        )
        .withColumn(
            "day_of_week",
            F.dayofweek("full_date")
        )
        .withColumn(
            "day_name",
            F.date_format("full_date", "EEEE")
        )
        .withColumn(
            "is_weekend",
            F.col("day_of_week").isin(1, 7)
        )
    )

    return dim_date.select(
        "date_key",
        "full_date",
        "year",
        "quarter",
        "month",
        "month_name",
        "week_of_year",
        "day",
        "day_of_week",
        "day_name",
        "is_weekend"
    )
def build_dim_customer(
    customers: DataFrame
) -> DataFrame:

    dim_customer = (
        customers
        .withColumn(
            "customer_key",
            F.sha2(F.col("customer_id"), 256)
        )
        .select(
            "customer_key",
            "customer_id",
            "customer_unique_id",
            "customer_zip_code_prefix",
            "customer_city",
            "customer_state"
        )
    )

    return dim_customer

def build_dim_product(
    products: DataFrame,
    translations: DataFrame
) -> DataFrame:

    dim_product = (
        products
        .join(
            translations.select(
                "product_category_name",
                "product_category_name_english"
            ),
            on="product_category_name",
            how="left"
        )
        .withColumn(
            "product_key",
            F.sha2(F.col("product_id"), 256)
        )
        .withColumn(
            "product_category_name_english",
            F.coalesce(
                F.col("product_category_name_english"),
                F.lit("unknown")
            )
        )
        .withColumn(
            "product_volume_cm3",
            F.col("product_length_cm")
            * F.col("product_height_cm")
            * F.col("product_width_cm")
        )
        .select(
            "product_key",
            "product_id",
            "product_category_name",
            "product_category_name_english",
            "product_name_lenght",
            "product_description_lenght",
            "product_photos_qty",
            "product_weight_g",
            "product_length_cm",
            "product_height_cm",
            "product_width_cm",
            "product_volume_cm3"
        )
    )

    return dim_product

def build_dim_seller(
    sellers: DataFrame
) -> DataFrame:

    dim_seller = (
        sellers
        .withColumn(
            "seller_key",
            F.sha2(F.col("seller_id"), 256)
        )
        .select(
            "seller_key",
            "seller_id",
            "seller_zip_code_prefix",
            "seller_city",
            "seller_state"
        )
    )

    return dim_seller