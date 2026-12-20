from decimal import Decimal
from pathlib import Path

from delta.tables import DeltaTable

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.gold.config import (
    DIMENSIONS_DIR,
    FACTS_DIR,
    MARTS_DIR,
    ML_DIR,
    DIMENSION_TABLES,
    FACT_TABLES,
    MART_TABLES,
    ML_TABLES
)

from processing.gold.data_marts import (
    validate_order_mart,
    validate_item_mart
)

from processing.gold.olap_cube import (
    validate_aggregations
)

from processing.gold.ml_features import (
    validate_ml_features
)

def validate_delta_table(
    spark: SparkSession,
    table_name: str,
    directory: Path,
    expected_count: int
) -> DataFrame:

    path = directory / table_name

    assert DeltaTable.isDeltaTable(
        spark,
        str(path)
    ), f"{table_name}: Invalid Delta table"

    df = spark.read.format("delta").load(
        str(path)
    )

    count = df.count()

    assert count == expected_count, (
        f"{table_name}: "
        f"Expected {expected_count}, found {count}"
    )

    assert "_gold_timestamp" in df.columns

    assert df.filter(
        F.col("_gold_timestamp").isNull()
    ).count() == 0

    print(f"{table_name}: {count:,} rows — OK")

    return df

def validate_primary_key(
    df: DataFrame,
    table_name: str,
    keys: list[str]
) -> None:

    null_condition = F.lit(False)

    for key in keys:

        null_condition = (
            null_condition
            | F.col(key).isNull()
        )

    null_keys = df.filter(
        null_condition
    ).count()

    duplicate_keys = (

        df.groupBy(*keys)

        .count()

        .filter(F.col("count") > 1)

        .count()
    )

    assert null_keys == 0, (
        f"{table_name}: Null primary keys"
    )

    assert duplicate_keys == 0, (
        f"{table_name}: Duplicate primary keys"
    )

    print(f"{table_name} primary key: OK")

def validate_foreign_key(
    fact: DataFrame,
    dimension: DataFrame,
    fact_name: str,
    foreign_key: str,
    dimension_key: str,
    nullable: bool = False
) -> None:

    if not nullable:

        assert fact.filter(
            F.col(foreign_key).isNull()
        ).count() == 0, (
            f"{fact_name}: Null {foreign_key}"
        )

    fact_keys = (

        fact.select(
            F.col(foreign_key).alias("fk")
        )

        .filter(F.col("fk").isNotNull())

        .distinct()
    )

    dimension_keys = (

        dimension.select(
            F.col(dimension_key).alias("fk")
        )

        .distinct()
    )

    orphan_keys = (

        fact_keys.join(

            dimension_keys,

            on="fk",

            how="left_anti"
        )

        .count()
    )

    assert orphan_keys == 0, (
        f"{fact_name}: "
        f"{orphan_keys} orphan keys in {foreign_key}"
    )

    print(
        f"{fact_name}.{foreign_key}: "
        f"Referential integrity OK"
    )


def validate_fact_metrics(
    fact_orders: DataFrame,
    fact_order_items: DataFrame
) -> None:

    orders_stats = fact_orders.agg(

        F.count("*").alias("total_orders"),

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
        .alias("total_payment")

    ).first()

    items_stats = fact_order_items.agg(

        F.count("*")
        .alias("total_items"),

        F.sum("price")
        .alias("total_price"),

        F.sum("freight_value")
        .alias("total_freight"),

        F.sum("total_item_value")
        .alias("total_item_value")

    ).first()

    assert orders_stats["total_orders"] == 99441

    assert orders_stats["analyzable_orders"] == 96470

    assert orders_stats["late_orders"] == 6534

    assert orders_stats["total_items"] == 112650

    assert orders_stats["total_items"] == (
        items_stats["total_items"]
    )

    assert orders_stats["total_price"] == (
        items_stats["total_price"]
    )

    assert orders_stats["total_freight"] == (
        items_stats["total_freight"]
    )

    assert items_stats["total_price"] == Decimal(
        "13591643.70"
    )

    assert items_stats["total_freight"] == Decimal(
        "2251909.54"
    )

    assert orders_stats["total_payment"] == Decimal(
        "16008872.12"
    )

    assert items_stats["total_item_value"] == Decimal(
        "15843553.24"
    )

    print("Fact metrics reconciliation: OK")

def main():

    spark = create_spark_session(
        "SupplyChain-Gold-Final-Validation"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    try:

        expected_counts = {

            "dim_date": 1314,

            "dim_customer": 99441,

            "dim_product": 32951,

            "dim_seller": 3095,

            "fact_orders": 99441,

            "fact_order_items": 112650,

            "mart_delivery_performance": 1,

            "mart_regional_performance": 27,

            "mart_monthly_performance": 25,

            "mart_seller_performance": 3095,

            "mart_category_performance": 74,

            "mart_delivery_cube": 587,

            "mart_time_rollup": 39,

            "mart_custom_aggregations": 103,

            "delivery_delay_features": 96470
        }

        tables = {}

        groups = [

            (DIMENSIONS_DIR, DIMENSION_TABLES),

            (FACTS_DIR, FACT_TABLES),

            (MARTS_DIR, MART_TABLES),

            (ML_DIR, ML_TABLES)
        ]

        # 1. Validate Delta tables

        print("\n========== DELTA TABLE VALIDATION ==========")

        for directory, table_names in groups:

            for name in table_names:

                tables[name] = validate_delta_table(

                    spark,

                    name,

                    directory,

                    expected_counts[name]
                )

        # 2. Validate primary keys

        print("\n========== PRIMARY KEY VALIDATION ==========")

        primary_keys = {

            "dim_date": ["date_key"],

            "dim_customer": ["customer_key"],

            "dim_product": ["product_key"],

            "dim_seller": ["seller_key"],

            "fact_orders": ["order_id"],

            "fact_order_items": [
                "order_id",
                "order_item_id"
            ],

            "delivery_delay_features": [
                "order_id"
            ]
        }

        for name, keys in primary_keys.items():

            validate_primary_key(
                tables[name],
                name,
                keys
            )

        # 3. Validate foreign keys

        print("\n========== FOREIGN KEY VALIDATION ==========")

        foreign_keys = [

            (
                "fact_orders",
                "customer_key",
                "dim_customer",
                "customer_key",
                False
            ),

            (
                "fact_order_items",
                "customer_key",
                "dim_customer",
                "customer_key",
                False
            ),

            (
                "fact_order_items",
                "product_key",
                "dim_product",
                "product_key",
                False
            ),

            (
                "fact_order_items",
                "seller_key",
                "dim_seller",
                "seller_key",
                False
            ),

            (
                "fact_order_items",
                "order_id",
                "fact_orders",
                "order_id",
                False
            )
        ]

        for fact_name, fk, dim_name, pk, nullable in foreign_keys:

            validate_foreign_key(

                tables[fact_name],

                tables[dim_name],

                fact_name,

                fk,

                pk,

                nullable
            )

        # 4. Validate date foreign keys

        print("\n========== DATE KEY VALIDATION ==========")

        date_keys = {

            "fact_orders": [

                ("purchase_date_key", False),

                ("approved_date_key", True),

                ("carrier_date_key", True),

                ("delivery_date_key", True),

                ("estimated_date_key", False)
            ],

            "fact_order_items": [

                ("purchase_date_key", False),

                ("shipping_limit_date_key", True),

                ("delivery_date_key", True)
            ]
        }

        for fact_name, keys in date_keys.items():

            for key, nullable in keys:

                validate_foreign_key(

                    tables[fact_name],

                    tables["dim_date"],

                    fact_name,

                    key,

                    "date_key",

                    nullable
                )

        # 5. Validate fact metrics

        print("\n========== FACT METRICS VALIDATION ==========")

        validate_fact_metrics(

            tables["fact_orders"],

            tables["fact_order_items"]
        )

        # 6. Validate business marts

        print("\n========== DATA MARTS VALIDATION ==========")

        for name in [

            "mart_delivery_performance",

            "mart_regional_performance",

            "mart_monthly_performance"
        ]:

            validate_order_mart(
                tables[name],
                name
            )

        for name in [

            "mart_seller_performance",

            "mart_category_performance"
        ]:

            validate_item_mart(
                tables[name],
                name
            )

        # 7. Validate OLAP marts

        print("\n========== OLAP VALIDATION ==========")

        olap_levels = {

            "mart_delivery_cube": set(range(8)),

            "mart_time_rollup": {0, 1, 3, 7},

            "mart_custom_aggregations": {0, 2, 3}
        }

        for name, levels in olap_levels.items():

            validate_aggregations(

                tables[name],

                name,

                levels
            )

        # 8. Validate persisted ML dataset

        print("\n========== ML VALIDATION ==========")

        ml_dataset = tables[
            "delivery_delay_features"
        ].drop("_gold_timestamp")

        validate_ml_features(ml_dataset)

        # 9. Validate ML labels against fact_orders

        expected_labels = (

            tables["fact_orders"]

            .filter(F.col("is_late").isNotNull())

            .select("order_id", "is_late")
        )

        actual_labels = ml_dataset.select(
            "order_id",
            "is_late"
        )

        assert expected_labels.exceptAll(
            actual_labels
        ).count() == 0

        assert actual_labels.exceptAll(
            expected_labels
        ).count() == 0

        print("ML label reconciliation: OK")

        # 10. Final summary

        print("\n========== FINAL GOLD SUMMARY ==========")

        print(
            f"Dimension tables: "
            f"{len(DIMENSION_TABLES)}"
        )

        print(
            f"Fact tables: "
            f"{len(FACT_TABLES)}"
        )

        print(
            f"Data Marts: "
            f"{len(MART_TABLES)}"
        )

        print(
            f"ML tables: "
            f"{len(ML_TABLES)}"
        )

        print(f"Total tables: {len(tables)}")

        print(
            f"Total rows: "
            f"{sum(expected_counts.values()):,}"
        )

        print("Primary keys: OK")

        print("Foreign keys: OK")

        print("Financial reconciliation: OK")

        print("Business KPIs: OK")

        print("OLAP aggregations: OK")

        print("ML dataset: OK")

        print("\nGold Layer Validation: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()