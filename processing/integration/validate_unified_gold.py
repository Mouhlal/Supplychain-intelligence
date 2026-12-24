
from pathlib import Path
from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.integration.gold_config import (
    DIMENSIONS_DIR,
    FACTS_DIR,
    MARTS_DIR,
    ML_DIR,
    DIMENSION_TABLES,
    FACT_TABLES,
    BATCH_SOURCE,
    STREAMING_SOURCE
)

from processing.gold.ml_config import (
    ID_COLUMN,
    LABEL_COLUMN,
    TIME_COLUMN,
    FEATURE_COLUMNS,
    FORBIDDEN_FEATURES
)


# ============================================================
# CONFIGURATION
# ============================================================

ML_DATASET_DIR = ML_DIR / "delivery_delay_features"

OLAP_LEVELS = {
    "mart_delivery_cube": set(range(8)),
    "mart_time_rollup": {0, 1, 3, 7},
    "mart_custom_aggregations": {0, 2, 3}
}

DIMENSION_KEYS = {
    "dim_customer": ["customer_key"],
    "dim_product": ["product_key"],
    "dim_seller": ["seller_key"],
    "dim_date": ["date_key"]
}

FACT_KEYS = {
    "fact_orders": ["_source_system", "order_id"],
    "fact_order_items": [
        "_source_system", "order_id", "order_item_id"
    ]
}

DATE_FOREIGN_KEYS = {
    "fact_orders": [
        "purchase_date_key",
        "approved_date_key",
        "carrier_date_key",
        "delivery_date_key",
        "estimated_date_key"
    ],
    "fact_order_items": [
        "purchase_date_key",
        "shipping_limit_date_key",
        "delivery_date_key"
    ]
}

MART_TABLES = [
    "mart_delivery_performance",
    "mart_regional_performance",
    "mart_monthly_performance",
    "mart_seller_performance",
    "mart_category_performance",
    "mart_delivery_cube",
    "mart_time_rollup",
    "mart_custom_aggregations"
]

EXPECTED_HISTORICAL_COUNTS = {
    "dim_customer": 99441,
    "dim_product": 32951,
    "dim_seller": 3095,
    "fact_orders": 99441,
    "fact_order_items": 112650
}


# ============================================================
# GENERAL HELPERS
# ============================================================

def read_delta(spark, path: Path) -> DataFrame:

    if not path.exists():
        raise FileNotFoundError(
            f"Delta table not found: {path}"
        )

    return (
        spark.read
        .format("delta")
        .load(str(path))
    )


def check_columns(
    df: DataFrame,
    required: list,
    name: str
):

    missing = set(required) - set(df.columns)

    if missing:
        raise ValueError(
            f"{name}: Missing columns: {sorted(missing)}"
        )


def check_non_empty(
    df: DataFrame,
    name: str
):

    count = df.count()

    if count == 0:
        raise ValueError(f"{name}: Empty table")

    print(f"{name}: {count:,} records")
    return count


def check_unique(
    df: DataFrame,
    keys: list,
    name: str
):

    check_columns(df, keys, name)

    null_condition = None

    for key in keys:
        condition = F.col(key).isNull()

        null_condition = (
            condition if null_condition is None
            else null_condition | condition
        )

    null_count = df.filter(null_condition).count()

    duplicate_count = (
        df.groupBy(*keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if null_count or duplicate_count:

        raise ValueError(
            f"{name}: Null keys={null_count}, "
            f"Duplicate keys={duplicate_count}"
        )

    print(f"{name}: Key uniqueness OK")


def check_metadata(
    df: DataFrame,
    name: str
):

    check_columns(
        df,
        ["_source_system", "_is_synthetic"],
        name
    )

    invalid = df.filter(
        F.col("_source_system").isNull()
        | F.col("_is_synthetic").isNull()
        | ~F.col("_source_system").isin(
            BATCH_SOURCE,
            STREAMING_SOURCE
        )
        | (
            (F.col("_source_system") == BATCH_SOURCE)
            & (F.col("_is_synthetic") != F.lit(False))
        )
        | (
            (F.col("_source_system") == STREAMING_SOURCE)
            & (F.col("_is_synthetic") != F.lit(True))
        )
    ).count()

    if invalid:
        raise ValueError(
            f"{name}: {invalid} invalid source metadata records"
        )

    print(f"{name}: Source metadata OK")


def compare_values(
    actual,
    expected,
    name: str,
    tolerance: float = 0.0001
):

    if actual is None and expected is None:
        return

    if actual is None or expected is None:
        raise ValueError(
            f"{name}: Expected {expected}, got {actual}"
        )

    if isinstance(actual, (float, Decimal)) or isinstance(
        expected, (float, Decimal)
    ):
        if abs(float(actual) - float(expected)) > tolerance:
            raise ValueError(
                f"{name}: Expected {expected}, got {actual}"
            )
    elif actual != expected:
        raise ValueError(
            f"{name}: Expected {expected}, got {actual}"
        )


# ============================================================
# 1. DIMENSION VALIDATION
# ============================================================

def validate_dimensions(spark):

    print("\n" + "=" * 60)
    print("1. DIMENSION VALIDATION")
    print("=" * 60)

    dimensions = {}

    for table_name in DIMENSION_TABLES:

        df = read_delta(
            spark,
            DIMENSIONS_DIR / table_name
        )

        dimensions[table_name] = df

        check_non_empty(df, table_name)

        check_unique(
            df,
            DIMENSION_KEYS[table_name],
            table_name
        )

        if table_name != "dim_date":
            check_metadata(df, table_name)

    # Validate historical dimension counts

    for table_name in [
        "dim_customer",
        "dim_product",
        "dim_seller"
    ]:

        actual = (
            dimensions[table_name]
            .filter(
                F.col("_source_system") == BATCH_SOURCE
            )
            .count()
        )

        expected = EXPECTED_HISTORICAL_COUNTS[
            table_name
        ]

        compare_values(
            actual,
            expected,
            f"{table_name} historical count"
        )

    # Validate date key

    date_dimension = dimensions["dim_date"]

    invalid_date_keys = date_dimension.filter(
        F.col("date_key")
        != F.date_format(
            "full_date", "yyyyMMdd"
        ).cast("int")
    ).count()

    if invalid_date_keys:
        raise ValueError(
            f"dim_date: {invalid_date_keys} invalid date keys"
        )

    print("DIMENSIONS: SUCCESS")

    return dimensions


# ============================================================
# 2. FOREIGN KEY VALIDATION
# ============================================================

def validate_foreign_key(
    fact: DataFrame,
    dimension: DataFrame,
    fact_key: str,
    dimension_key: str,
    name: str
):

    fact_keys = (
        fact
        .filter(F.col(fact_key).isNotNull())
        .select(F.col(fact_key).alias("_fk"))
        .distinct()
    )

    dimension_keys = (
        dimension
        .select(F.col(dimension_key).alias("_fk"))
        .distinct()
    )

    orphan_count = (
        fact_keys
        .join(dimension_keys, "_fk", "left_anti")
        .count()
    )

    if orphan_count:
        raise ValueError(
            f"{name}: {orphan_count} orphan foreign keys"
        )

    print(f"{name}: Referential integrity OK")


def validate_facts(facts, dimensions):

    print("\n" + "=" * 60)
    print("2. FACT TABLE VALIDATION")
    print("=" * 60)

    fact_orders = facts["fact_orders"]
    fact_items = facts["fact_order_items"]

    for name, df in facts.items():

        check_non_empty(df, name)
        check_metadata(df, name)

        check_unique(
            df,
            FACT_KEYS[name],
            name
        )

    # Historical record reconciliation

    for name, df in facts.items():

        actual = (
            df.filter(
                F.col("_source_system") == BATCH_SOURCE
            )
            .count()
        )

        expected = EXPECTED_HISTORICAL_COUNTS[name]

        compare_values(
            actual,
            expected,
            f"{name} historical count"
        )

    # Customer foreign keys

    validate_foreign_key(
        fact_orders,
        dimensions["dim_customer"],
        "customer_key",
        "customer_key",
        "fact_orders -> dim_customer"
    )

    validate_foreign_key(
        fact_items,
        dimensions["dim_customer"],
        "customer_key",
        "customer_key",
        "fact_order_items -> dim_customer"
    )

    # Product and seller foreign keys

    validate_foreign_key(
        fact_items,
        dimensions["dim_product"],
        "product_key",
        "product_key",
        "fact_order_items -> dim_product"
    )

    validate_foreign_key(
        fact_items,
        dimensions["dim_seller"],
        "seller_key",
        "seller_key",
        "fact_order_items -> dim_seller"
    )

    # Date foreign keys

    for table_name, columns in DATE_FOREIGN_KEYS.items():

        fact = facts[table_name]

        for column in columns:

            validate_foreign_key(
                fact,
                dimensions["dim_date"],
                column,
                "date_key",
                f"{table_name} -> dim_date ({column})"
            )

    # Fact business rules

    invalid_items = fact_items.filter(
        (F.col("price") < 0)
        | (F.col("freight_value") < 0)
        | (
            F.abs(
                F.col("total_item_value")
                - F.col("price")
                - F.col("freight_value")
            ) > F.lit(0.01)
        )
    ).count()

    if invalid_items:
        raise ValueError(
            f"fact_order_items: {invalid_items} invalid financial records"
        )

    invalid_orders = fact_orders.filter(
        (F.col("is_late").isNotNull())
        & ~F.col("is_late").isin(0, 1)
    ).count()

    if invalid_orders:
        raise ValueError(
            f"fact_orders: {invalid_orders} invalid late labels"
        )

    print("FACT TABLES: SUCCESS")


# ============================================================
# 3. BUSINESS KPI VALIDATION
# ============================================================

def validate_kpi_rules(df, name):

    required = [
        "total_orders",
        "analyzable_orders",
        "late_orders",
        "late_rate"
    ]

    check_columns(df, required, name)

    invalid = df.filter(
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
                    F.abs(
                        F.col("late_rate")
                        - F.round(
                            F.col("late_orders") * 100.0
                            / F.col("analyzable_orders"),
                            2
                        )
                    ) > 0.001
                )
            )
        )
    ).count()

    if invalid:
        raise ValueError(
            f"{name}: {invalid} invalid KPI rows"
        )



def validate_order_reconciliation(
    mart,
    fact_orders,
    name
):

    metrics = [
        column
        for column in [
            "total_orders",
            "analyzable_orders",
            "late_orders",
            "total_price"
        ]
        if column in mart.columns
    ]

    expected = (
        fact_orders
        .groupBy("_source_system")
        .agg(
            F.count("*").alias("total_orders"),
            F.count("is_late").alias("analyzable_orders"),
            F.sum(
                F.when(F.col("is_late") == 1, 1)
                .otherwise(0)
            ).alias("late_orders"),
            F.sum("total_price").alias("total_price")
        )
        .select(
            "_source_system",
            *[
                F.col(c).alias(f"expected_{c}")
                for c in metrics
            ]
        )
    )

    actual = (
        mart
        .groupBy("_source_system")
        .agg(
            *[
                F.sum(c).alias(f"actual_{c}")
                for c in metrics
            ]
        )
    )

    rows = expected.join(
        actual,
        "_source_system",
        "full"
    ).collect()

    for row in rows:
        for column in metrics:
            compare_values(
                row[f"expected_{column}"],
                row[f"actual_{column}"],
                f"{name}/{row['_source_system']}/{column}"
            )

    print(f"{name}: Reconciliation OK")


def validate_item_reconciliation(
    mart,
    fact_items,
    name
):

    metrics = [
        "total_items",
        "total_price",
        "total_freight",
        "total_item_value"
    ]

    expected = (
        fact_items
        .groupBy("_source_system")
        .agg(
            F.count("*").alias("total_items"),
            F.sum("price").alias("total_price"),
            F.sum("freight_value").alias("total_freight"),
            F.sum("total_item_value").alias("total_item_value")
        )
        .select(
            "_source_system",
            *[
                F.col(c).alias(f"expected_{c}")
                for c in metrics
            ]
        )
    )

    actual = (
        mart
        .groupBy("_source_system")
        .agg(
            *[
                F.sum(c).alias(f"actual_{c}")
                for c in metrics
            ]
        )
    )

    rows = expected.join(
        actual,
        "_source_system",
        "full"
    ).collect()

    for row in rows:
        for column in metrics:
            compare_values(
                row[f"expected_{column}"],
                row[f"actual_{column}"],
                f"{name}/{row['_source_system']}/{column}"
            )

    print(f"{name}: Reconciliation OK")

# ============================================================
# 4. DATA MART VALIDATION
# ============================================================

def validate_marts(spark, facts):

    print("\n" + "=" * 60)
    print("3. DATA MART VALIDATION")
    print("=" * 60)

    fact_orders = facts["fact_orders"]
    fact_items = facts["fact_order_items"]

    results = {}

    for name in MART_TABLES:

        df = read_delta(
            spark,
            MARTS_DIR / name
        )

        results[name] = df

        check_non_empty(df, name)
        check_metadata(df, name)

        if name in {
            "mart_seller_performance",
            "mart_category_performance"
        }:

            validate_kpi_rules(df, name)

            validate_item_reconciliation(
                df,
                fact_items,
                name
            )

        elif name in OLAP_LEVELS:

            check_columns(
                df,
                ["aggregation_level"],
                name
            )

            validate_kpi_rules(df, name)

            for source in [
                BATCH_SOURCE,
                STREAMING_SOURCE
            ]:

                source_df = df.filter(
                    F.col("_source_system") == source
                )

                levels = {
                    row["aggregation_level"]
                    for row in (
                        source_df
                        .select("aggregation_level")
                        .distinct()
                        .collect()
                    )
                }

                if levels != OLAP_LEVELS[name]:
                    raise ValueError(
                        f"{name}/{source}: "
                        f"Invalid OLAP levels {levels}"
                    )

                for level in OLAP_LEVELS[name]:

                    level_df = source_df.filter(
                        F.col("aggregation_level") == level
                    )

                    if level_df.count() == 0:
                        raise ValueError(
                            f"{name}: Empty level {level}"
                        )

                    totals = level_df.agg(
                        F.sum("total_orders").alias("orders"),
                        F.sum("analyzable_orders").alias("analyzable"),
                        F.sum("late_orders").alias("late")
                    ).first()

                    expected = (
                        fact_orders
                        .filter(F.col("_source_system") == source)
                        .agg(
                            F.count("*").alias("orders"),
                            F.count("is_late").alias("analyzable"),
                            F.sum(
                                F.when(F.col("is_late") == 1, 1)
                                .otherwise(0)
                            ).alias("late")
                        )
                        .first()
                    )

                    compare_values(
                        totals["orders"],
                        expected["orders"],
                        f"{name}/{source}/level{level}/orders"
                    )

                    compare_values(
                        totals["analyzable"],
                        expected["analyzable"],
                        f"{name}/{source}/level{level}/analyzable"
                    )

                    compare_values(
                        totals["late"],
                        expected["late"],
                        f"{name}/{source}/level{level}/late"
                    )

        else:

            validate_kpi_rules(df, name)

            if name in {
                "mart_delivery_performance",
                "mart_regional_performance",
                "mart_monthly_performance"
            }:

                validate_order_reconciliation(
                    df,
                    fact_orders,
                    name
                )

        print(f"{name}: SUCCESS")

    print("\nALL 8 DATA MARTS: SUCCESS")

    return results


# ============================================================
# 5. ML FEATURE VALIDATION
# ============================================================

def validate_ml_dataset(spark):

    print("\n" + "=" * 60)
    print("4. ML DATASET VALIDATION")
    print("=" * 60)

    df = read_delta(
        spark,
        ML_DATASET_DIR
    )

    required = (
        [ID_COLUMN, LABEL_COLUMN, TIME_COLUMN]
        + FEATURE_COLUMNS
    )

    check_columns(
        df,
        required,
        "delivery_delay_features"
    )

    count = check_non_empty(
        df,
        "delivery_delay_features"
    )

    # Exactly 19 business features

    if len(FEATURE_COLUMNS) != 19:
        raise ValueError(
            f"Expected 19 features, got {len(FEATURE_COLUMNS)}"
        )

    forbidden_present = (
        set(FEATURE_COLUMNS) & FORBIDDEN_FEATURES
    )

    if forbidden_present:
        raise ValueError(
            f"Data leakage: {forbidden_present}"
        )

    check_unique(
        df,
        [ID_COLUMN],
        "ML dataset"
    )

    invalid_labels = df.filter(
        F.col(LABEL_COLUMN).isNull()
        | ~F.col(LABEL_COLUMN).isin(0, 1)
    ).count()

    if invalid_labels:
        raise ValueError(
            f"ML dataset: {invalid_labels} invalid labels"
        )

    invalid_timestamps = df.filter(
        F.col(TIME_COLUMN).isNull()
    ).count()

    if invalid_timestamps:
        raise ValueError(
            f"ML dataset: {invalid_timestamps} missing timestamps"
        )

    if "_source_system" in df.columns:

        invalid_source = df.filter(
            F.col("_source_system") != BATCH_SOURCE
        ).count()

        if invalid_source:
            raise ValueError(
                "ML dataset contains non-historical records"
            )

    if "_is_synthetic" in df.columns:

        synthetic_count = df.filter(
            F.col("_is_synthetic") == True
        ).count()

        if synthetic_count:
            raise ValueError(
                f"ML dataset contains {synthetic_count} synthetic records"
            )

    expected_count = 96470

    compare_values(
        count,
        expected_count,
        "ML eligible historical orders"
    )

    print(f"Features: {len(FEATURE_COLUMNS)}")
    print(f"Eligible orders: {count:,}")
    print("Data leakage: NONE")
    print("Synthetic records: NONE")
    print("ML DATASET: SUCCESS")


# ============================================================
# 6. MAIN
# ============================================================

def main():

    spark = create_spark_session(
        "SupplyChain-Unified-Gold-Validation"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:

        print("\n" + "=" * 60)
        print("SUPPLYCHAIN - UNIFIED GOLD VALIDATION")
        print("=" * 60)

        # 1. Dimensions

        dimensions = validate_dimensions(spark)

        # 2. Facts

        facts = {
            name: read_delta(
                spark,
                FACTS_DIR / name
            )
            for name in FACT_TABLES
        }

        validate_facts(
            facts,
            dimensions
        )

        # 3. Data Marts

        marts = validate_marts(
            spark,
            facts
        )

        # 4. ML

        validate_ml_dataset(spark)

        # Final summary

        print("\n" + "=" * 60)
        print("FINAL UNIFIED GOLD VALIDATION REPORT")
        print("=" * 60)

        print(f"Dimensions validated : {len(dimensions)}")
        print(f"Facts validated      : {len(facts)}")
        print(f"Data Marts validated : {len(marts)}")
        print(f"ML features          : {len(FEATURE_COLUMNS)}")

        print("\nTotal Gold tables: 14")
        print("ML datasets      : 1")

        print("\nUNIFIED GOLD VALIDATION: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
