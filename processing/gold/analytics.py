from pyspark.sql import SparkSession, DataFrame

from processing.spark_session import create_spark_session

from processing.gold.config import (
    DIMENSIONS_DIR,
    FACTS_DIR,
    DIMENSION_TABLES,
    FACT_TABLES
)


def register_gold_views(
    spark: SparkSession
) -> None:

    # Register dimension tables

    for table_name in DIMENSION_TABLES:

        df = spark.read.format("delta").load(
            str(DIMENSIONS_DIR / table_name)
        )

        df.createOrReplaceTempView(table_name)

        print(f"SQL View registered: {table_name}")

    # Register fact tables

    for table_name in FACT_TABLES:

        df = spark.read.format("delta").load(
            str(FACTS_DIR / table_name)
        )

        df.createOrReplaceTempView(table_name)

        print(f"SQL View registered: {table_name}")

def calculate_global_kpis(
    spark: SparkSession
) -> DataFrame:

    return spark.sql("""
        SELECT

            COUNT(*) AS total_orders,

            COUNT(is_late) AS analyzable_orders,

            SUM(
                CASE
                    WHEN is_late = 1 THEN 1
                    ELSE 0
                END
            ) AS late_orders,

            SUM(
                CASE
                    WHEN is_late = 0 THEN 1
                    ELSE 0
                END
            ) AS on_time_orders,

            ROUND(
                100.0 * SUM(is_late)
                / NULLIF(COUNT(is_late), 0),
                2
            ) AS late_rate,

            ROUND(
                100.0 * SUM(
                    CASE
                        WHEN is_late = 0 THEN 1
                        ELSE 0
                    END
                ) / NULLIF(COUNT(is_late), 0),
                2
            ) AS on_time_rate,

            ROUND(
                AVG(delivery_days), 2
            ) AS avg_delivery_days,

            ROUND(
                AVG(
                    CASE
                        WHEN is_late = 1
                        THEN delay_days
                    END
                ), 2
            ) AS avg_delay_days,

            SUM(total_price) AS total_price,

            SUM(total_freight) AS total_freight,

            SUM(total_payment) AS total_payment

        FROM fact_orders
    """)

def calculate_regional_kpis(
    spark: SparkSession
) -> DataFrame:

    return spark.sql("""
        SELECT

            c.customer_state AS state,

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

            ROUND(
                AVG(
                    CASE
                        WHEN f.is_late = 1
                        THEN f.delay_days
                    END
                ), 2
            ) AS avg_delay_days,

            SUM(f.total_price) AS total_price

        FROM fact_orders f

        JOIN dim_customer c

            ON f.customer_key = c.customer_key

        GROUP BY c.customer_state

        ORDER BY late_rate DESC NULLS LAST
    """)

def calculate_monthly_kpis(
    spark: SparkSession
) -> DataFrame:

    return spark.sql("""
        SELECT

            d.year,

            d.month,

            d.month_name,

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

            SUM(f.total_price) AS total_price

        FROM fact_orders f

        JOIN dim_date d

            ON f.purchase_date_key = d.date_key

        GROUP BY
            d.year,
            d.month,
            d.month_name

        ORDER BY
            d.year,
            d.month
    """)

def main():

    spark = create_spark_session(
        "SupplyChain-SQL-Analytics"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:

        print("\n========== REGISTER SQL VIEWS ==========")

        register_gold_views(spark)

        print("\n========== GLOBAL KPIs ==========")

        global_kpis = calculate_global_kpis(spark)

        global_kpis.show(
            truncate=False,
            vertical=True
        )

        print("\n========== REGIONAL KPIs ==========")

        regional_kpis = calculate_regional_kpis(spark)

        regional_kpis.show(30, truncate=False)

        print("\n========== MONTHLY KPIs ==========")

        monthly_kpis = calculate_monthly_kpis(spark)

        monthly_kpis.show(40, truncate=False)

        # Global KPI validation

        stats = global_kpis.first()

        assert stats["total_orders"] == 99441

        assert stats["analyzable_orders"] == 96470

        assert stats["late_orders"] == 6534

        assert stats["on_time_orders"] == 89936

        assert float(stats["late_rate"]) == 6.77

        assert float(stats["on_time_rate"]) == 93.23

        # Regional and monthly reconciliation

        for name, df in [
            ("Regional", regional_kpis),
            ("Monthly", monthly_kpis)
        ]:

            totals = df.agg({
                "total_orders": "sum",
                "analyzable_orders": "sum",
                "late_orders": "sum"
            }).first()

            assert totals["sum(total_orders)"] == stats["total_orders"]

            assert totals["sum(analyzable_orders)"] == stats["analyzable_orders"]

            assert totals["sum(late_orders)"] == stats["late_orders"]

            print(f"{name} reconciliation: OK")

        print("\nSpark SQL Analytics: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()