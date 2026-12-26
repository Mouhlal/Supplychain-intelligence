from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.gold.config import (
    SILVER_DIR,
    ML_DIR
)
from pathlib import Path
from processing.gold.analytics import register_gold_views

from processing.gold.ingest_gold import write_gold_table

from processing.gold.ml_config import (
    ID_COLUMN,
    TIME_COLUMN,
    LABEL_COLUMN,
    FEATURE_COLUMNS,
    FORBIDDEN_FEATURES
)

def build_item_features(
    spark: SparkSession
) -> DataFrame:

    return spark.sql("""
        SELECT

            f.order_id,

            COUNT(*) AS item_count,

            COUNT(DISTINCT f.product_key)
                AS distinct_products,

            COUNT(DISTINCT f.seller_key)
                AS distinct_sellers,

            COUNT(DISTINCT p.product_category_name)
                AS distinct_categories,

            SUM(f.price) AS total_price,

            SUM(f.freight_value) AS total_freight,

            AVG(f.price) AS avg_item_price,

            SUM(p.product_weight_g)
                AS total_weight_g,

            SUM(p.product_volume_cm3)
                AS total_volume_cm3,

            SUM(
                CASE
                    WHEN p.product_weight_g IS NULL
                    THEN 1
                    ELSE 0
                END
            ) AS missing_weight_items,

            SUM(
                CASE
                    WHEN p.product_volume_cm3 IS NULL
                    THEN 1
                    ELSE 0
                END
            ) AS missing_volume_items,

            AVG(
                CASE
                    WHEN s.seller_state IS NULL
                      OR c.customer_state IS NULL
                    THEN NULL

                    WHEN s.seller_state != c.customer_state
                    THEN 1.0

                    ELSE 0.0
                END
            ) AS cross_state_ratio

        FROM fact_order_items f

        JOIN dim_product p

            ON f.product_key = p.product_key

        JOIN dim_seller s

            ON f.seller_key = s.seller_key

        JOIN dim_customer c

            ON f.customer_key = c.customer_key

        GROUP BY f.order_id
    """)

def build_ml_features(
    spark: SparkSession,
    silver_dir: Path = SILVER_DIR,
    source: str | None = None
) -> DataFrame:

    orders = (
        spark.read.format("delta")
        .load(str(silver_dir / "orders"))
    )

    if source is not None:

        orders = orders.filter(

            (F.col("_source_system") == source)

            & (F.col("_is_synthetic") == False)
        )

    orders = orders.select(

        "order_id",

        "order_purchase_timestamp",

        "order_estimated_delivery_date"
    )

    # 2. Read Gold fact table

    fact_orders = spark.table("fact_orders").select(
        "order_id",
        "customer_key",
        "is_late"
    )

    # 3. Read customer information

    customers = spark.table("dim_customer").select(
        "customer_key",
        "customer_state"
    )

    # 4. Build aggregated item features

    item_features = build_item_features(spark)

    # 5. Join datasets at order grain

    features = (
        fact_orders

        .filter(F.col("is_late").isNotNull())

        .join(
            orders,
            on="order_id",
            how="inner"
        )

        .join(
            customers,
            on="customer_key",
            how="left"
        )

        .join(
            item_features,
            on="order_id",
            how="left"
        )
    )

    # 6. Temporal features

    features = (

        features

        .withColumn(
            "purchase_timestamp",
            F.col("order_purchase_timestamp")
        )

        .withColumn(
            "purchase_month",
            F.month("purchase_timestamp")
        )

        .withColumn(
            "purchase_day_of_week",
            F.dayofweek("purchase_timestamp")
        )

        .withColumn(
            "purchase_hour",
            F.hour("purchase_timestamp")
        )

        .withColumn(
            "purchase_is_weekend",
            F.when(
                F.dayofweek("purchase_timestamp")
                .isin(1, 7),
                1
            ).otherwise(0)
        )

        .withColumn(
            "estimated_delivery_days",
            F.datediff(
                "order_estimated_delivery_date",
                "purchase_timestamp"
            )
        )
    )

    # 7. Handle orders without item records

    features = features.fillna({

        "item_count": 0,

        "distinct_products": 0,

        "distinct_sellers": 0,

        "distinct_categories": 0,

        "total_price": 0,

        "total_freight": 0,

        "missing_weight_items": 0,

        "missing_volume_items": 0,

        "customer_state": "unknown"
    })

    # 8. Calculate freight ratio

    features = features.withColumn(

        "freight_ratio",

        F.when(

            (
                F.col("total_price")
                + F.col("total_freight")
            ) > 0,

            F.col("total_freight")
            /
            (
                F.col("total_price")
                + F.col("total_freight")
            )
        ).otherwise(
            F.lit(None).cast("double")
        )
    )

    # 9. Explicit feature selection

    return features.select(

        ID_COLUMN,

        TIME_COLUMN,

        *FEATURE_COLUMNS,

        F.col(LABEL_COLUMN).cast("int")
    )

def validate_ml_features(
    df: DataFrame
) -> None:

    # 1. Validate feature configuration

    leakage_columns = (
        set(FEATURE_COLUMNS)
        & FORBIDDEN_FEATURES
    )

    assert not leakage_columns, (
        f"Data leakage columns: {leakage_columns}"
    )

    expected_columns = {

        ID_COLUMN,

        TIME_COLUMN,

        LABEL_COLUMN,

        *FEATURE_COLUMNS
    }

    assert set(df.columns) == expected_columns

    # 2. Calculate dataset statistics

    stats = df.agg(

        F.count("*")
        .alias("total"),

        F.countDistinct(ID_COLUMN)
        .alias("unique_orders"),

        F.count(
            F.when(F.col(LABEL_COLUMN) == 0, 1)
        ).alias("on_time"),

        F.count(
            F.when(F.col(LABEL_COLUMN) == 1, 1)
        ).alias("late"),

        F.count(
            F.when(
                F.col(LABEL_COLUMN).isNull()
                |
                (~F.col(LABEL_COLUMN).isin(0, 1)),
                1
            )
        ).alias("invalid_labels"),

        F.count(
            F.when(
                F.col(TIME_COLUMN).isNull(),
                1
            )
        ).alias("null_timestamps"),

        F.min(TIME_COLUMN)
        .alias("min_timestamp"),

        F.max(TIME_COLUMN)
        .alias("max_timestamp")

    ).first()

    # 3. Validate grain and target

    assert stats["total"] == 96470

    assert stats["unique_orders"] == stats["total"]

    assert stats["on_time"] == 89936

    assert stats["late"] == 6534

    assert stats["invalid_labels"] == 0

    assert stats["null_timestamps"] == 0

    # 4. Validate business features

    invalid_features = df.filter(

        (F.col("estimated_delivery_days") < 0)

        | (F.col("total_price") < 0)

        | (F.col("total_freight") < 0)

        | (F.col("freight_ratio") < 0)

        | (F.col("freight_ratio") > 1)

        | (F.col("cross_state_ratio") < 0)

        | (F.col("cross_state_ratio") > 1)

        | (
            F.col("missing_weight_items")
            > F.col("item_count")
        )

        | (
            F.col("missing_volume_items")
            > F.col("item_count")
        )

    ).count()

    assert invalid_features == 0

    # 5. Print validation summary

    print("\n========== ML DATASET VALIDATION ==========")

    print(f"Total rows: {stats['total']}")

    print(f"Unique orders: {stats['unique_orders']}")

    print(f"Number of features: {len(FEATURE_COLUMNS)}")

    print(f"On-time orders: {stats['on_time']}")

    print(f"Late orders: {stats['late']}")

    print(f"Invalid labels: {stats['invalid_labels']}")

    print(f"Invalid features: {invalid_features}")

    print(f"Null timestamps: {stats['null_timestamps']}")

    print(f"Forbidden features: {len(leakage_columns)}")

    print(f"Min timestamp: {stats['min_timestamp']}")

    print(f"Max timestamp: {stats['max_timestamp']}")

    print(
        f"Late rate: "
        f"{100 * stats['late'] / stats['total']:.2f}%"
    )

    print("\nML Dataset Validation: OK")

def audit_missing_features(
    df: DataFrame
) -> None:

    expressions = [

        F.count(
            F.when(F.col(column).isNull(), 1)
        ).alias(column)

        for column in FEATURE_COLUMNS
    ]

    stats = df.agg(*expressions).first()

    print("\n========== MISSING FEATURES AUDIT ==========")

    for column in FEATURE_COLUMNS:

        print(f"{column}: {stats[column]} missing")

def main():

    spark = create_spark_session(
        "SupplyChain-ML-Feature-Engineering"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:

        # Register Gold tables

        register_gold_views(spark)

        # Build ML dataset

        features = build_ml_features(spark).persist()

        try:

            print("\n========== ML FEATURES SCHEMA ==========")

            features.printSchema()

            print("\n========== ML FEATURES SAMPLE ==========")

            features.select(

                "order_id",

                "estimated_delivery_days",

                "item_count",

                "total_price",

                "total_freight",

                "customer_state",

                "is_late"

            ).show(10, truncate=False)

            # Validate dataset

            validate_ml_features(features)

            # Audit missing values

            audit_missing_features(features)

            # Target distribution

            print("\n========== TARGET DISTRIBUTION ==========")

            (
                features.groupBy("is_late")
                .count()
                .orderBy("is_late")
                .show()
            )

            # Save to Delta Lake

            write_gold_table(

                features,

                "delivery_delay_features",

                ML_DIR
            )

            print("\nML Feature Engineering: SUCCESS")

        finally:

            features.unpersist()

    finally:

        spark.stop()


if __name__ == "__main__":
    main()