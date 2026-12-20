from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.gold.config import SILVER_DIR

from processing.gold.dimensions import (
    build_dim_customer,
    build_dim_product,
    build_dim_seller
)

from processing.gold.facts import build_fact_order_items


def main():

    spark = create_spark_session(
        "SupplyChain-Fact-Order-Items-Test"
    )

    spark.conf.set(
        "spark.sql.session.timeZone", "UTC"
    )

    try:

        def read_silver(table_name):

            return spark.read.format("delta").load(
                str(SILVER_DIR / table_name)
            )

        # Read Silver tables

        orders = read_silver("orders")

        order_items = read_silver("order_items")

        customers = read_silver("customers")

        products = read_silver("products")

        sellers = read_silver("sellers")

        translations = read_silver(
            "product_category_name_translation"
        )

        # Build dimensions

        dim_customer = build_dim_customer(customers)

        dim_product = build_dim_product(
            products,
            translations
        )

        dim_seller = build_dim_seller(sellers)

        # Build fact table

        fact_order_items = build_fact_order_items(
            order_items,
            orders,
            dim_customer,
            dim_product,
            dim_seller
        ).cache()

        print("\nFACT ORDER ITEMS SCHEMA")

        fact_order_items.printSchema()

        print("\nFACT ORDER ITEMS SAMPLE")

        fact_order_items.select(
            "order_id",
            "order_item_id",
            "price",
            "freight_value",
            "total_item_value",
            "delivery_days",
            "is_late"
        ).show(10, truncate=False)

        # Calculate validation statistics

        stats = fact_order_items.agg(

            F.count("*")
            .alias("total"),

            F.countDistinct(
                "order_id",
                "order_item_id"
            ).alias("unique_items"),

            F.countDistinct("order_id")
            .alias("unique_orders"),

            F.count(
                F.when(
                    F.col("customer_key").isNull(), 1
                )
            ).alias("null_customer_keys"),

            F.count(
                F.when(
                    F.col("product_key").isNull(), 1
                )
            ).alias("null_product_keys"),

            F.count(
                F.when(
                    F.col("seller_key").isNull(), 1
                )
            ).alias("null_seller_keys"),

            F.count(
                F.when(
                    F.col("purchase_date_key").isNull(), 1
                )
            ).alias("null_purchase_date_keys"),

            F.sum("price")
            .alias("total_price"),

            F.sum("freight_value")
            .alias("total_freight"),

            F.sum("total_item_value")
            .alias("total_item_value")

        ).first()

        # Source reconciliation

        source_stats = order_items.agg(

            F.count("*")
            .alias("total"),

            F.countDistinct("order_id")
            .alias("unique_orders"),

            F.sum("price")
            .alias("total_price"),

            F.sum("freight_value")
            .alias("total_freight")

        ).first()

        # Validation assertions

        assert stats["total"] > 0

        assert stats["total"] == source_stats["total"]

        assert stats["total"] == stats["unique_items"]

        assert stats["unique_orders"] == source_stats["unique_orders"]

        assert stats["null_customer_keys"] == 0

        assert stats["null_product_keys"] == 0

        assert stats["null_seller_keys"] == 0

        assert stats["null_purchase_date_keys"] == 0

        assert stats["total_price"] == source_stats["total_price"]

        assert stats["total_freight"] == source_stats["total_freight"]

        assert stats["total_item_value"] == (
            source_stats["total_price"]
            + source_stats["total_freight"]
        )

        print("\nFACT ORDER ITEMS VALIDATION")

        print(f"Source items: {source_stats['total']}")

        print(f"Fact rows: {stats['total']}")

        print(f"Unique items: {stats['unique_items']}")

        print(f"Unique orders: {stats['unique_orders']}")

        print(f"Null customer keys: {stats['null_customer_keys']}")

        print(f"Null product keys: {stats['null_product_keys']}")

        print(f"Null seller keys: {stats['null_seller_keys']}")

        print(f"Null purchase date keys: {stats['null_purchase_date_keys']}")

        print(f"Total price: {stats['total_price']}")

        print(f"Total freight: {stats['total_freight']}")

        print(f"Total item value: {stats['total_item_value']}")

        print("\nFact Order Items: OK")

        fact_order_items.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()