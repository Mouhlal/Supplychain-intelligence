from decimal import Decimal

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.gold.config import MARTS_DIR

from processing.gold.ingest_gold import write_gold_table

from processing.gold.analytics import (
    register_gold_views,
    calculate_global_kpis,
    calculate_regional_kpis,
    calculate_monthly_kpis
)

from processing.gold.olap_cube import (
    build_delivery_cube,
    build_time_rollup,
    build_custom_aggregations,
    validate_aggregations
)

def build_seller_mart(
    spark: SparkSession
) -> DataFrame:

    return spark.sql("""
        SELECT

            s.seller_key,

            s.seller_id,

            s.seller_city,

            s.seller_state,

            COUNT(*) AS total_items,

            COUNT(DISTINCT f.order_id)
                AS total_orders,

            COUNT(DISTINCT CASE
                WHEN f.is_late IS NOT NULL
                THEN f.order_id
            END) AS analyzable_orders,

            COUNT(DISTINCT CASE
                WHEN f.is_late = 1
                THEN f.order_id
            END) AS late_orders,

            ROUND(
                100.0 *
                COUNT(DISTINCT CASE
                    WHEN f.is_late = 1
                    THEN f.order_id
                END)
                /
                NULLIF(
                    COUNT(DISTINCT CASE
                        WHEN f.is_late IS NOT NULL
                        THEN f.order_id
                    END),
                    0
                ),
                2
            ) AS late_rate,

            SUM(f.price) AS total_price,

            SUM(f.freight_value) AS total_freight,

            SUM(f.total_item_value) AS total_item_value

        FROM fact_order_items f

        JOIN dim_seller s

            ON f.seller_key = s.seller_key

        GROUP BY
            s.seller_key,
            s.seller_id,
            s.seller_city,
            s.seller_state
    """)

def build_category_mart(
    spark: SparkSession
) -> DataFrame:

    return spark.sql("""
        SELECT

            p.product_category_name AS category,

            p.product_category_name_english
                AS category_english,

            COUNT(*) AS total_items,

            COUNT(DISTINCT f.product_key)
                AS total_products,

            COUNT(DISTINCT f.order_id)
                AS total_orders,

            COUNT(DISTINCT CASE
                WHEN f.is_late IS NOT NULL
                THEN f.order_id
            END) AS analyzable_orders,

            COUNT(DISTINCT CASE
                WHEN f.is_late = 1
                THEN f.order_id
            END) AS late_orders,

            ROUND(
                100.0 *
                COUNT(DISTINCT CASE
                    WHEN f.is_late = 1
                    THEN f.order_id
                END)
                /
                NULLIF(
                    COUNT(DISTINCT CASE
                        WHEN f.is_late IS NOT NULL
                        THEN f.order_id
                    END),
                    0
                ),
                2
            ) AS late_rate,

            SUM(f.price) AS total_price,

            SUM(f.freight_value) AS total_freight,

            SUM(f.total_item_value) AS total_item_value

        FROM fact_order_items f

        JOIN dim_product p

            ON f.product_key = p.product_key

        GROUP BY
            p.product_category_name,
            p.product_category_name_english
    """)

def validate_item_mart(
    df: DataFrame,
    name: str
) -> None:

    stats = df.agg(

        F.sum("total_items")
        .alias("total_items"),

        F.sum("total_price")
        .alias("total_price"),

        F.sum("total_freight")
        .alias("total_freight"),

        F.sum("total_item_value")
        .alias("total_item_value")

    ).first()

    assert stats["total_items"] == 112650

    assert stats["total_price"] == Decimal(
        "13591643.70"
    )

    assert stats["total_freight"] == Decimal(
        "2251909.54"
    )

    assert stats["total_item_value"] == Decimal(
        "15843553.24"
    )

    invalid_rows = df.filter(

        (F.col("late_orders") > F.col("analyzable_orders"))

        | (F.col("analyzable_orders") > F.col("total_orders"))

        | (F.col("late_rate") < 0)

        | (F.col("late_rate") > 100)

    ).count()

    assert invalid_rows == 0

    print(f"{name} reconciliation: OK")

def validate_order_mart(
    df: DataFrame,
    name: str
) -> None:

    stats = df.agg(

        F.sum("total_orders")
        .alias("total_orders"),

        F.sum("analyzable_orders")
        .alias("analyzable_orders"),

        F.sum("late_orders")
        .alias("late_orders"),

        F.sum("total_price")
        .alias("total_price")

    ).first()

    assert stats["total_orders"] == 99441

    assert stats["analyzable_orders"] == 96470

    assert stats["late_orders"] == 6534

    assert stats["total_price"] == Decimal(
        "13591643.70"
    )

    print(f"{name} reconciliation: OK")

def main():

    spark = create_spark_session(
        "SupplyChain-Business-Data-Marts"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:

        register_gold_views(spark)

        marts = {

            "mart_delivery_performance":
                calculate_global_kpis(spark),

            "mart_regional_performance":
                calculate_regional_kpis(spark),

            "mart_monthly_performance":
                calculate_monthly_kpis(spark),

            "mart_seller_performance":
                build_seller_mart(spark),

            "mart_category_performance":
                build_category_mart(spark),

            "mart_delivery_cube":
                build_delivery_cube(spark),

            "mart_time_rollup":
                build_time_rollup(spark),

            "mart_custom_aggregations":
                build_custom_aggregations(spark)
        }

        item_marts = {
            "mart_seller_performance",
            "mart_category_performance"
        }

        olap_marts = {
            "mart_delivery_cube": set(range(8)),
            "mart_time_rollup": {0, 1, 3, 7},
            "mart_custom_aggregations": {0, 2, 3}
        }

        results = {}

        for name, df in marts.items():

            print(f"\n========== {name} ==========")

            df = df.persist()

            try:

                # Validate before publication

                if name in item_marts:

                    validate_item_mart(df, name)

                elif name in olap_marts:

                    validate_aggregations(
                        df,
                        name,
                        olap_marts[name]
                    )

                else:

                    validate_order_mart(df, name)

                # Save validated Data Mart

                results[name] = write_gold_table(
                    df,
                    name,
                    MARTS_DIR
                )

            finally:

                df.unpersist()

        # Display seller performance

        print("\n========== TOP LATE SELLERS ==========")

        seller_mart = (
            spark.read.format("delta")
            .load(
                str(
                    MARTS_DIR
                    / "mart_seller_performance"
                )
            )
        )

        (
            seller_mart
            .filter(F.col("analyzable_orders") >= 50)
            .orderBy(F.desc("late_rate"))
            .select(
                "seller_id",
                "seller_state",
                "analyzable_orders",
                "late_orders",
                "late_rate"
            )
            .show(10, truncate=False)
        )

        # Display category performance

        print("\n========== TOP LATE CATEGORIES ==========")

        category_mart = (
            spark.read.format("delta")
            .load(
                str(
                    MARTS_DIR
                    / "mart_category_performance"
                )
            )
        )

        (
            category_mart
            .filter(F.col("analyzable_orders") >= 100)
            .orderBy(F.desc("late_rate"))
            .select(
                "category_english",
                "analyzable_orders",
                "late_orders",
                "late_rate"
            )
            .show(10, truncate=False)
        )

        print("\n========== DATA MARTS SUMMARY ==========")

        for name, count in results.items():

            print(f"{name}: {count:,} rows")

        print(f"\nTotal Data Marts: {len(results)}")

        print(f"Total rows: {sum(results.values()):,}")

        print("\nBusiness Data Marts: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()