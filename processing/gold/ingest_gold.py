from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.gold.config import (
    SILVER_DIR,
    DIMENSIONS_DIR,
    FACTS_DIR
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


def write_gold_table(
    df: DataFrame,
    table_name: str,
    target_dir: Path
) -> int:

    target_path = target_dir / table_name

    print(f"\nWriting Gold table: {table_name}")

    df = df.withColumn(
        "_gold_timestamp",
        F.current_timestamp()
    ).persist()

    try:

        source_count = df.count()

        if source_count == 0:

            raise ValueError(
                f"{table_name}: Empty DataFrame"
            )

        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(target_path))
        )

        saved_count = (
            df.sparkSession.read
            .format("delta")
            .load(str(target_path))
            .count()
        )

        if source_count != saved_count:

            raise ValueError(
                f"{table_name}: Row count mismatch"
            )

        print(f"Source rows: {source_count}")

        print(f"Saved rows: {saved_count}")

        print(f"Path: {target_path}")

        print(f"{table_name}: OK")

        return saved_count

    finally:

        df.unpersist()


def main():

    spark = create_spark_session(
        "SupplyChain-Gold-Pipeline"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:

        # 1. Read Silver tables

        def read_silver(table_name):

            return spark.read.format("delta").load(
                str(SILVER_DIR / table_name)
            )

        orders = read_silver("orders")

        customers = read_silver("customers")

        products = read_silver("products")

        sellers = read_silver("sellers")

        order_items = read_silver("order_items")

        order_payments = read_silver("order_payments")

        order_reviews = read_silver("order_reviews")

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

            "dim_customer": build_dim_customer(
                customers
            ),

            "dim_product": build_dim_product(
                products,
                translations
            ),

            "dim_seller": build_dim_seller(
                sellers
            )
        }

        # 3. Write dimensions to Delta Lake

        for table_name, df in dimensions.items():

            results[table_name] = write_gold_table(
                df,
                table_name,
                DIMENSIONS_DIR
            )

        # 4. Read persisted Gold dimensions

        def read_dimension(table_name):

            return spark.read.format("delta").load(
                str(DIMENSIONS_DIR / table_name)
            )

        dim_customer = read_dimension("dim_customer")

        dim_product = read_dimension("dim_product")

        dim_seller = read_dimension("dim_seller")

        # 5. Build fact tables

        print("\n========== BUILD FACTS ==========")

        fact_orders = build_fact_orders(
            orders,
            order_items,
            order_payments,
            order_reviews,
            dim_customer
        )

        fact_order_items = build_fact_order_items(
            order_items,
            orders,
            dim_customer,
            dim_product,
            dim_seller
        )

        facts = {
            "fact_orders": fact_orders,
            "fact_order_items": fact_order_items
        }

        # 6. Write fact tables

        for table_name, df in facts.items():

            results[table_name] = write_gold_table(
                df,
                table_name,
                FACTS_DIR
            )

        # 7. Pipeline summary

        print("\n========== GOLD SUMMARY ==========")

        for table_name, count in results.items():

            print(f"{table_name}: {count:,} rows")

        print(f"\nTotal tables: {len(results)}")

        print(f"Total rows: {sum(results.values()):,}")

        print("\nGold Dimensional Pipeline: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()