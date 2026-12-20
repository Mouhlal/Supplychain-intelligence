from pyspark.sql import SparkSession, DataFrame

from processing.spark_session import create_spark_session

from processing.gold.analytics import register_gold_views

def build_delivery_cube(
    spark: SparkSession
) -> DataFrame:

    return spark.sql("""
        SELECT

            d.year,

            c.customer_state AS state,

            f.order_status,

            GROUPING(d.year) AS is_all_years,

            GROUPING(c.customer_state) AS is_all_states,

            GROUPING(f.order_status) AS is_all_statuses,

            GROUPING_ID(
                d.year,
                c.customer_state,
                f.order_status
            ) AS aggregation_level,

            COUNT(*) AS total_orders,

            COUNT(f.is_late) AS analyzable_orders,

            SUM(
                CASE
                    WHEN f.is_late = 1 THEN 1
                    ELSE 0
                END
            ) AS late_orders,

            ROUND(
                100.0 * SUM(f.is_late)
                / NULLIF(COUNT(f.is_late), 0),
                2
            ) AS late_rate,

            ROUND(
                AVG(f.delivery_days), 2
            ) AS avg_delivery_days,

            SUM(f.total_price) AS total_price,

            SUM(f.total_payment) AS total_payment

        FROM fact_orders f

        JOIN dim_date d

            ON f.purchase_date_key = d.date_key

        JOIN dim_customer c

            ON f.customer_key = c.customer_key

        GROUP BY CUBE(
            d.year,
            c.customer_state,
            f.order_status
        )
    """)

def build_time_rollup(
    spark: SparkSession
) -> DataFrame:

    return spark.sql("""
        SELECT

            d.year,

            d.quarter,

            d.month,

            GROUPING_ID(
                d.year,
                d.quarter,
                d.month
            ) AS aggregation_level,

            COUNT(*) AS total_orders,

            COUNT(f.is_late) AS analyzable_orders,

            SUM(
                CASE
                    WHEN f.is_late = 1 THEN 1
                    ELSE 0
                END
            ) AS late_orders,

            ROUND(
                100.0 * SUM(f.is_late)
                / NULLIF(COUNT(f.is_late), 0),
                2
            ) AS late_rate,

            SUM(f.total_price) AS total_price

        FROM fact_orders f

        JOIN dim_date d

            ON f.purchase_date_key = d.date_key

        GROUP BY ROLLUP(
            d.year,
            d.quarter,
            d.month
        )
    """)

def build_custom_aggregations(
    spark: SparkSession
) -> DataFrame:

    return spark.sql("""
        SELECT

            d.year,

            c.customer_state AS state,

            GROUPING_ID(
                d.year,
                c.customer_state
            ) AS aggregation_level,

            COUNT(*) AS total_orders,

            COUNT(f.is_late) AS analyzable_orders,

            SUM(
                CASE
                    WHEN f.is_late = 1 THEN 1
                    ELSE 0
                END
            ) AS late_orders,

            ROUND(
                100.0 * SUM(f.is_late)
                / NULLIF(COUNT(f.is_late), 0),
                2
            ) AS late_rate,

            SUM(f.total_price) AS total_price

        FROM fact_orders f

        JOIN dim_date d

            ON f.purchase_date_key = d.date_key

        JOIN dim_customer c

            ON f.customer_key = c.customer_key

        GROUP BY GROUPING SETS(
            (d.year, c.customer_state),
            (c.customer_state),
            ()
        )
    """)

def validate_aggregations(
    df: DataFrame,
    name: str,
    expected_levels: set
) -> None:

    from pyspark.sql import functions as F

    stats = (
        df.groupBy("aggregation_level")
        .agg(
            F.count("*").alias("groups"),

            F.sum("total_orders")
            .alias("total_orders"),

            F.sum("analyzable_orders")
            .alias("analyzable_orders"),

            F.sum("late_orders")
            .alias("late_orders"),

            F.sum("total_price")
            .alias("total_price")
        )
        .orderBy("aggregation_level")
    )

    print(f"\n========== {name} VALIDATION ==========")

    stats.show(truncate=False)

    rows = stats.collect()

    actual_levels = {
        row["aggregation_level"]
        for row in rows
    }

    assert actual_levels == expected_levels

    for row in rows:

        assert row["total_orders"] == 99441

        assert row["analyzable_orders"] == 96470

        assert row["late_orders"] == 6534

        from decimal import Decimal

        assert row["total_price"] == Decimal(
            "13591643.70"
        )

    print(f"{name} levels: {len(actual_levels)}")

    print(f"{name} reconciliation: OK")

def main():

    spark = create_spark_session(
        "SupplyChain-OLAP-Cube"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:

        register_gold_views(spark)

        aggregations = [

            (
                "CUBE",
                build_delivery_cube(spark),
                set(range(8))
            ),

            (
                "ROLLUP",
                build_time_rollup(spark),
                {0, 1, 3, 7}
            ),

            (
                "GROUPING SETS",
                build_custom_aggregations(spark),
                {0, 2, 3}
            )
        ]

        for name, df, expected_levels in aggregations:

            df = df.persist()

            try:

                print(f"\n========== {name} ==========")

                df.orderBy(
                    "aggregation_level"
                ).show(20, truncate=False)

                print(f"Total rows: {df.count()}")

                validate_aggregations(
                    df,
                    name,
                    expected_levels
                )

            finally:

                df.unpersist()

        print("\nOLAP Analytics: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()