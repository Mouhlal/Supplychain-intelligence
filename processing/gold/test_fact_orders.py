from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.gold.config import SILVER_DIR

from processing.gold.dimensions import build_dim_customer

from processing.gold.facts import build_fact_orders


def main():

    spark = create_spark_session(
        "SupplyChain-Fact-Orders-Test"
    )

    spark.conf.set(
        "spark.sql.session.timeZone", "UTC"
    )

    try:

        def read_silver(table_name):

            return spark.read.format("delta").load(
                str(SILVER_DIR / table_name)
            )

        orders = read_silver("orders")

        customers = read_silver("customers")

        order_items = read_silver("order_items")

        order_payments = read_silver("order_payments")

        order_reviews = read_silver("order_reviews")

        dim_customer = build_dim_customer(customers)

        fact_orders = build_fact_orders(
            orders,
            order_items,
            order_payments,
            order_reviews,
            dim_customer
        ).cache()

        print("\nFACT ORDERS SCHEMA")

        fact_orders.printSchema()

        print("\nFACT ORDERS SAMPLE")

        fact_orders.select(
            "order_id",
            "order_status",
            "delivery_days",
            "is_late",
            "item_count",
            "total_price",
            "total_payment",
            "avg_review_score"
        ).show(10, truncate=False)

        # Cardinality and uniqueness

        stats = fact_orders.agg(

            F.count("*")
            .alias("total"),

            F.countDistinct("order_id")
            .alias("unique_orders"),

            F.count(
                F.when(
                    F.col("customer_key").isNull(),
                    1
                )
            ).alias("null_customer_keys"),

            F.count("is_late")
            .alias("analyzable_orders"),

            F.sum("is_late")
            .alias("late_orders"),

            F.sum("item_count")
            .alias("total_items"),

            F.sum("total_price")
            .alias("total_price"),

            F.sum("total_freight")
            .alias("total_freight"),

            F.sum("total_payment")
            .alias("total_payment"),

            F.sum("payment_count")
            .alias("payment_count"),

            F.sum("review_count")
            .alias("review_count")

        ).first()

        # Source reconciliation

        source_orders = orders.count()

        source_items = order_items.agg(
            F.count("*").alias("total_items"),
            F.sum("price").alias("total_price"),
            F.sum("freight_value").alias("total_freight")
        ).first()

        source_payments = order_payments.agg(
            F.count("*").alias("payment_count"),
            F.sum("payment_value").alias("total_payment")
        ).first()

        source_reviews = order_reviews.count()

        assert stats["total"] == source_orders

        assert stats["total"] == stats["unique_orders"]

        assert stats["null_customer_keys"] == 0

        assert stats["total_items"] == source_items["total_items"]

        assert stats["total_price"] == source_items["total_price"]

        assert stats["total_freight"] == source_items["total_freight"]

        assert stats["total_payment"] == source_payments["total_payment"]

        assert stats["payment_count"] == source_payments["payment_count"]

        assert stats["review_count"] == source_reviews

        # Historical KPI validation

        assert stats["analyzable_orders"] == 96470

        assert stats["late_orders"] == 6534

        late_rate = (
            stats["late_orders"]
            / stats["analyzable_orders"]
            * 100
        )

        print("\nFACT ORDERS VALIDATION")

        print(f"Source orders: {source_orders}")

        print(f"Fact rows: {stats['total']}")

        print(f"Unique orders: {stats['unique_orders']}")

        print(f"Null customer keys: {stats['null_customer_keys']}")

        print(f"Total items: {stats['total_items']}")

        print(f"Total price: {stats['total_price']}")

        print(f"Total freight: {stats['total_freight']}")

        print(f"Total payment: {stats['total_payment']}")

        print(f"Payment count: {stats['payment_count']}")

        print(f"Review count: {stats['review_count']}")

        print(f"Analyzable orders: {stats['analyzable_orders']}")

        print(f"Late orders: {stats['late_orders']}")

        print(f"Late rate: {late_rate:.2f}%")

        print("\nFact Orders: OK")

        fact_orders.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
