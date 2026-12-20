from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def generate_date_key(column_name: str):

    return F.date_format(
        F.col(column_name),
        "yyyyMMdd"
    ).cast("int")


def build_fact_orders(
    orders: DataFrame,
    order_items: DataFrame,
    order_payments: DataFrame,
    order_reviews: DataFrame,
    dim_customer: DataFrame
) -> DataFrame:

    # 1. Aggregate order items

    items_agg = (
        order_items
        .groupBy("order_id")
        .agg(
            F.count("*").alias("item_count"),

            F.sum("price")
            .alias("total_price"),

            F.sum("freight_value")
            .alias("total_freight")
        )
    )

    # 2. Aggregate payments

    payments_agg = (
        order_payments
        .groupBy("order_id")
        .agg(
            F.sum("payment_value")
            .alias("total_payment"),

            F.count("*")
            .alias("payment_count")
        )
    )

    # 3. Aggregate reviews

    reviews_agg = (
        order_reviews
        .groupBy("order_id")
        .agg(
            F.avg("review_score")
            .alias("avg_review_score"),

            F.count("*")
            .alias("review_count")
        )
    )

    # 4. Join orders with aggregated data

    fact_orders = (
        orders
        .join(
            dim_customer.select(
                "customer_id",
                "customer_key"
            ),
            on="customer_id",
            how="left"
        )
        .join(
            items_agg,
            on="order_id",
            how="left"
        )
        .join(
            payments_agg,
            on="order_id",
            how="left"
        )
        .join(
            reviews_agg,
            on="order_id",
            how="left"
        )
    )

    # 5. Generate date foreign keys

    date_mapping = {
        "purchase_date_key":
            "order_purchase_timestamp",

        "approved_date_key":
            "order_approved_at",

        "carrier_date_key":
            "order_delivered_carrier_date",

        "delivery_date_key":
            "order_delivered_customer_date",

        "estimated_date_key":
            "order_estimated_delivery_date"
    }

    for key, source_column in date_mapping.items():

        fact_orders = fact_orders.withColumn(
            key,
            generate_date_key(source_column)
        )

    # 6. Handle missing aggregated values

    fact_orders = fact_orders.fillna({
        "item_count": 0,
        "total_price": 0,
        "total_freight": 0,
        "total_payment": 0,
        "payment_count": 0,
        "review_count": 0
    })

    # 7. Select final columns

    return fact_orders.select(
        "order_id",
        "customer_key",
        "purchase_date_key",
        "approved_date_key",
        "carrier_date_key",
        "delivery_date_key",
        "estimated_date_key",
        "order_status",
        "delivery_days",
        "delay_days",
        "is_late",
        "item_count",
        "total_price",
        "total_freight",
        "total_payment",
        "payment_count",
        "avg_review_score",
        "review_count"
    )

def build_fact_order_items(
    order_items: DataFrame,
    orders: DataFrame,
    dim_customer: DataFrame,
    dim_product: DataFrame,
    dim_seller: DataFrame
) -> DataFrame:

    # 1. Select order-level information

    orders_info = orders.select(
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp",
        "order_delivered_customer_date",
        "delivery_days",
        "delay_days",
        "is_late"
    )

    # 2. Join items with orders and dimensions

    fact_order_items = (
        order_items

        .join(
            orders_info,
            on="order_id",
            how="left"
        )

        .join(
            dim_customer.select(
                "customer_id",
                "customer_key"
            ),
            on="customer_id",
            how="left"
        )

        .join(
            dim_product.select(
                "product_id",
                "product_key"
            ),
            on="product_id",
            how="left"
        )

        .join(
            dim_seller.select(
                "seller_id",
                "seller_key"
            ),
            on="seller_id",
            how="left"
        )
    )

    # 3. Generate date foreign keys

    date_mapping = {
        "purchase_date_key":
            "order_purchase_timestamp",

        "shipping_limit_date_key":
            "shipping_limit_date",

        "delivery_date_key":
            "order_delivered_customer_date"
    }

    for key, source_column in date_mapping.items():

        fact_order_items = (
            fact_order_items.withColumn(
                key,
                generate_date_key(source_column)
            )
        )

    # 4. Calculate total item value

    fact_order_items = (
        fact_order_items.withColumn(
            "total_item_value",
            F.col("price") + F.col("freight_value")
        )
    )

    # 5. Select final columns

    return fact_order_items.select(
        "order_id",
        "order_item_id",
        "customer_key",
        "product_key",
        "seller_key",
        "purchase_date_key",
        "shipping_limit_date_key",
        "delivery_date_key",
        "order_status",
        "price",
        "freight_value",
        "total_item_value",
        "delivery_days",
        "delay_days",
        "is_late"
    )