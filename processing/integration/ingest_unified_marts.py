from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from processing.spark_session import (
    create_spark_session
)

from processing.gold.ingest_gold import (
    write_gold_table
)

from processing.gold.analytics import (
    calculate_global_kpis,
    calculate_regional_kpis,
    calculate_monthly_kpis
)

from processing.gold.data_marts import (
    build_seller_mart,
    build_category_mart
)

from processing.gold.olap_cube import (
    build_delivery_cube,
    build_time_rollup,
    build_custom_aggregations
)

from processing.integration.gold_config import (
    DIMENSIONS_DIR,
    FACTS_DIR,
    MARTS_DIR,
    DIMENSION_TABLES,
    FACT_TABLES,
    BATCH_SOURCE,
    STREAMING_SOURCE
)


SOURCES = [
    BATCH_SOURCE,
    STREAMING_SOURCE
]


MART_BUILDERS = {

    "mart_delivery_performance":
        calculate_global_kpis,

    "mart_regional_performance":
        calculate_regional_kpis,

    "mart_monthly_performance":
        calculate_monthly_kpis,

    "mart_seller_performance":
        build_seller_mart,

    "mart_category_performance":
        build_category_mart,

    "mart_delivery_cube":
        build_delivery_cube,

    "mart_time_rollup":
        build_time_rollup,

    "mart_custom_aggregations":
        build_custom_aggregations
}


ITEM_MARTS = {
    "mart_seller_performance",
    "mart_category_performance"
}


OLAP_LEVELS = {

    "mart_delivery_cube":
        set(range(8)),

    "mart_time_rollup":
        {0, 1, 3, 7},

    "mart_custom_aggregations":
        {0, 2, 3}
}


# 1. Register Gold views by source

def register_source_views(
    spark: SparkSession,
    source: str
):

    for table_name in DIMENSION_TABLES:

        df = (
            spark.read
            .format("delta")
            .load(
                str(DIMENSIONS_DIR / table_name)
            )
        )

        # Shared calendar dimension

        if table_name != "dim_date":

            df = df.filter(
                F.col("_source_system") == source
            )

        df.createOrReplaceTempView(table_name)

    for table_name in FACT_TABLES:

        df = (
            spark.read
            .format("delta")
            .load(
                str(FACTS_DIR / table_name)
            )
            .filter(
                F.col("_source_system") == source
            )
        )

        df.createOrReplaceTempView(table_name)


# 2. Calculate expected order metrics

def get_order_metrics(
    spark: SparkSession
) -> dict:

    row = spark.table("fact_orders").agg(

        F.count("*")
        .alias("total_orders"),

        F.count("is_late")
        .alias("analyzable_orders"),

        F.sum(
            F.when(
                F.col("is_late") == 1, 1
            ).otherwise(0)
        ).alias("late_orders"),

        F.sum("total_price")
        .alias("total_price"),

        F.sum("total_freight")
        .alias("total_freight"),

        F.sum("total_payment")
        .alias("total_payment")

    ).first()

    return row.asDict()


# 3. Calculate expected item metrics

def get_item_metrics(
    spark: SparkSession
) -> dict:

    row = spark.table("fact_order_items").agg(

        F.count("*")
        .alias("total_items"),

        F.sum("price")
        .alias("total_price"),

        F.sum("freight_value")
        .alias("total_freight"),

        F.sum("total_item_value")
        .alias("total_item_value")

    ).first()

    return row.asDict()


# 4. Validate aggregated metrics

def validate_totals(
    df: DataFrame,
    expected: dict,
    name: str
):

    metrics = [
        column
        for column in expected
        if column in df.columns
    ]

    actual = df.agg(
        *[
            F.sum(column).alias(column)
            for column in metrics
        ]
    ).first().asDict()

    for column in metrics:

        if actual[column] != expected[column]:

            raise ValueError(
                f"{name}: {column} mismatch. "
                f"Expected={expected[column]}, "
                f"Actual={actual[column]}"
            )


# 5. Validate OLAP aggregations

def validate_olap(
    df: DataFrame,
    name: str,
    expected: dict
):

    metrics = [
        column
        for column in expected
        if column in df.columns
    ]

    stats = (
        df.groupBy("aggregation_level")
        .agg(
            *[
                F.sum(column).alias(column)
                for column in metrics
            ]
        )
        .collect()
    )

    actual_levels = {
        row["aggregation_level"]
        for row in stats
    }

    expected_levels = OLAP_LEVELS[name]

    if actual_levels != expected_levels:

        raise ValueError(
            f"{name}: Invalid aggregation levels"
        )

    for row in stats:

        for column in metrics:

            if row[column] != expected[column]:

                raise ValueError(
                    f"{name}: "
                    f"Level={row['aggregation_level']}, "
                    f"Metric={column}, "
                    f"Expected={expected[column]}, "
                    f"Actual={row[column]}"
                )

    print(
        f"OLAP levels validated: "
        f"{len(actual_levels)}"
    )


# 6. Validate business rules

def validate_business_rules(
    df: DataFrame,
    name: str
):

    invalid_rows = df.filter(

        (F.col("late_orders") < 0)

        | (
            F.col("late_orders")
            > F.col("analyzable_orders")
        )

        | (
            F.col("analyzable_orders")
            > F.col("total_orders")
        )

        | (F.col("late_rate") < 0)

        | (F.col("late_rate") > 100)

        | (
            (F.col("analyzable_orders") == 0)
            & F.col("late_rate").isNotNull()
        )

        | (
            (F.col("analyzable_orders") > 0)
            & (
                F.col("late_rate").isNull()

                | (
                    F.col("late_rate")
                    != F.round(
                        F.col("late_orders") * 100.0
                        / F.col("analyzable_orders"),
                        2
                    )
                )
            )
        )

    ).count()

    if invalid_rows != 0:

        raise ValueError(
            f"{name}: "
            f"{invalid_rows} invalid KPI rows"
        )


# 7. Main pipeline

def main():

    spark = create_spark_session(
        "SupplyChain-Unified-Marts"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    results = {}

    try:

        print("=" * 60)
        print("SUPPLYCHAIN - UNIFIED DATA MARTS")
        print("=" * 60)

        for name, builder in MART_BUILDERS.items():

            print("\n" + "=" * 60)
            print(f"DATA MART: {name}")
            print("=" * 60)

            source_frames = []

            try:

                for source in SOURCES:

                    print(f"\nSource: {source}")

                    register_source_views(
                        spark,
                        source
                    )

                    if name in ITEM_MARTS:

                        expected = get_item_metrics(
                            spark
                        )

                    else:

                        expected = get_order_metrics(
                            spark
                        )

                    df = (
                        builder(spark)

                        .withColumn(
                            "_source_system",
                            F.lit(source)
                        )

                        .withColumn(
                            "_is_synthetic",
                            F.lit(
                                source == STREAMING_SOURCE
                            )
                        )

                        .persist()
                    )

                    source_frames.append(df)

                    source_count = df.count()

                    if source_count == 0:

                        raise ValueError(
                            f"{name}: Empty source {source}"
                        )

                    validate_business_rules(
                        df,
                        name
                    )

                    if name in OLAP_LEVELS:

                        validate_olap(
                            df,
                            name,
                            expected
                        )

                    else:

                        validate_totals(
                            df,
                            expected,
                            name
                        )

                    print(
                        f"Source rows: {source_count}"
                    )

                    print(
                        "Reconciliation: SUCCESS"
                    )

                # Union validated source DataFrames

                unified_df = source_frames[0]

                for df in source_frames[1:]:

                    unified_df = (
                        unified_df.unionByName(df)
                    )

                expected_count = sum(
                    df.count()
                    for df in source_frames
                )

                actual_count = unified_df.count()

                if actual_count != expected_count:

                    raise ValueError(
                        f"{name}: Union count mismatch"
                    )

                results[name] = write_gold_table(
                    unified_df,
                    name,
                    MARTS_DIR
                )

            finally:

                for df in source_frames:

                    df.unpersist()

        # 8. Display global delivery KPIs

        print("\n" + "=" * 60)
        print("GLOBAL DELIVERY PERFORMANCE BY SOURCE")
        print("=" * 60)

        global_mart = (
            spark.read
            .format("delta")
            .load(
                str(
                    MARTS_DIR
                    / "mart_delivery_performance"
                )
            )
        )

        global_mart.select(

            "_source_system",

            "_is_synthetic",

            "total_orders",

            "analyzable_orders",

            "late_orders",

            "on_time_orders",

            "late_rate"

        ).show(truncate=False)

        # 9. Final report

        print("\n" + "=" * 60)
        print("FINAL UNIFIED DATA MARTS REPORT")
        print("=" * 60)

        for name, count in results.items():

            print(f"{name:35}: {count:,}")

        print(
            f"\nTotal Data Marts: {len(results)}"
        )

        print(
            f"Total rows      : "
            f"{sum(results.values()):,}"
        )

        print(
            "\nUNIFIED DATA MARTS: SUCCESS"
        )

    finally:

        spark.stop()


if __name__ == "__main__":

    main()