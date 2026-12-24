from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.spark_session import (
    create_spark_session
)

from processing.gold.ingest_gold import (
    write_gold_table
)

from processing.gold.dimensions import (
    build_dim_date,
    build_dim_customer,
    build_dim_product,
    build_dim_seller
)

from processing.gold.facts import (
    build_fact_orders,
    build_fact_order_items
)

from processing.integration.gold_config import (
    SILVER_UNIFIED_DIR,
    DIMENSIONS_DIR,
    FACTS_DIR
)


def add_source_metadata(
    gold_df: DataFrame,
    silver_df: DataFrame,
    keys: list[str]
) -> DataFrame:

    metadata = silver_df.select(
        *keys,
        "_source_system",
        "_is_synthetic"
    ).distinct()

    return gold_df.join(
        metadata,
        on=keys,
        how="left"
    )


def validate_source_metadata(
    df: DataFrame,
    table_name: str
):

    invalid_count = df.filter(
        F.col("_source_system").isNull()
        | F.col("_is_synthetic").isNull()
    ).count()

    if invalid_count > 0:

        raise ValueError(
            f"{table_name}: "
            f"{invalid_count} missing source metadata"
        )


def main():

    spark = create_spark_session(
        "SupplyChain-Unified-Gold"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:

        print("=" * 60)
        print("SUPPLYCHAIN - UNIFIED GOLD PIPELINE")
        print("=" * 60)

        # 1. Read Unified Silver

        def read_silver(table_name):

            return (
                spark.read
                .format("delta")
                .load(
                    str(
                        SILVER_UNIFIED_DIR
                        / table_name
                    )
                )
            )

        orders = read_silver("orders")

        customers = read_silver("customers")

        products = read_silver("products")

        sellers = read_silver("sellers")

        order_items = read_silver("order_items")

        order_payments = read_silver(
            "order_payments"
        )

        order_reviews = read_silver(
            "order_reviews"
        )

        translations = read_silver(
            "product_category_name_translation"
        )

        results = {}

        # 2. Build dimensions

        print("\n========== BUILD DIMENSIONS ==========")

        dimensions = {

            "dim_date": build_dim_date(
                orders,
                order_items
            ),

            "dim_customer": add_source_metadata(
                build_dim_customer(customers),
                customers,
                ["customer_id"]
            ),

            "dim_product": add_source_metadata(
                build_dim_product(
                    products,
                    translations
                ),
                products,
                ["product_id"]
            ),

            "dim_seller": add_source_metadata(
                build_dim_seller(sellers),
                sellers,
                ["seller_id"]
            )
        }

        # 3. Write dimensions

        for table_name, df in dimensions.items():

            if table_name != "dim_date":

                validate_source_metadata(
                    df,
                    table_name
                )

            results[table_name] = write_gold_table(
                df,
                table_name,
                DIMENSIONS_DIR
            )

        # 4. Read persisted dimensions

        def read_dimension(table_name):

            return (
                spark.read
                .format("delta")
                .load(
                    str(
                        DIMENSIONS_DIR / table_name
                    )
                )
            )

        # Remove metadata before existing fact builders
        # to avoid ambiguous columns during joins.

        dim_customer = read_dimension(
            "dim_customer"
        ).drop(
            "_source_system",
            "_is_synthetic"
        )

        dim_product = read_dimension(
            "dim_product"
        ).drop(
            "_source_system",
            "_is_synthetic"
        )

        dim_seller = read_dimension(
            "dim_seller"
        ).drop(
            "_source_system",
            "_is_synthetic"
        )

        # 5. Build fact tables

        print("\n========== BUILD FACTS ==========")

        fact_orders = build_fact_orders(
            orders,
            order_items,
            order_payments,
            order_reviews,
            dim_customer
        )

        fact_orders = add_source_metadata(
            fact_orders,
            orders,
            ["order_id"]
        )

        fact_order_items = build_fact_order_items(
            order_items,
            orders,
            dim_customer,
            dim_product,
            dim_seller
        )

        fact_order_items = add_source_metadata(
            fact_order_items,
            order_items,
            ["order_id", "order_item_id"]
        )

        facts = {

            "fact_orders": fact_orders,

            "fact_order_items": fact_order_items
        }

        # 6. Write fact tables

        for table_name, df in facts.items():

            validate_source_metadata(
                df,
                table_name
            )

            results[table_name] = write_gold_table(
                df,
                table_name,
                FACTS_DIR
            )

        # 7. Final reconciliation

        expected_counts = {

            "dim_customer": customers.count(),

            "dim_product": products.count(),

            "dim_seller": sellers.count(),

            "fact_orders": orders.count(),

            "fact_order_items": order_items.count()
        }

        for table_name, expected in expected_counts.items():

            actual = results[table_name]

            if actual != expected:

                raise ValueError(
                    f"{table_name}: "
                    f"Expected {expected}, got {actual}"
                )

        # 8. Pipeline summary

        print("\n" + "=" * 60)
        print("FINAL UNIFIED GOLD REPORT")
        print("=" * 60)

        for table_name, count in results.items():

            print(f"{table_name:20}: {count:,}")

        print(f"\nTotal tables: {len(results)}")

        print(
            f"Total rows  : "
            f"{sum(results.values()):,}"
        )

        print(
            "\nUNIFIED GOLD DIMENSIONAL PIPELINE: SUCCESS"
        )

    finally:

        spark.stop()


if __name__ == "__main__":

    main()
    