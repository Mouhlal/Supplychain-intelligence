
import json
from pathlib import Path

from pyspark.sql import SparkSession

BASE_DIR = Path("data/lakehouse/gold_unified")

TABLES = [
    "dimensions/dim_date",
    "dimensions/dim_customer",
    "dimensions/dim_product",
    "dimensions/dim_seller",
    "facts/fact_orders",
    "facts/fact_order_items",
    "marts/mart_delivery_performance",
    "marts/mart_regional_performance",
    "marts/mart_monthly_performance",
    "marts/mart_seller_performance",
    "marts/mart_category_performance",
    "marts/mart_delivery_cube",
    "marts/mart_time_rollup",
    "marts/mart_custom_aggregations",
    "ml/delivery_delay_features",
    "ml/delivery_delay_predictions",
]

spark = (
    SparkSession.builder
    .appName("SupplyChain-Data-Catalog")
    .master("local[2]")
    .config("spark.driver.memory", "2g")
    .config(
        "spark.jars.packages",
        "io.delta:delta-spark_2.13:4.0.0"
    )
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()
)

results = {}

try:
    for table in TABLES:
        path = BASE_DIR / table

        print(f"\n{'=' * 60}")
        print(table)

        if not path.exists() or not (path / "_delta_log").exists():
            print("NOT FOUND / NOT DELTA")
            continue

        df = spark.read.format("delta").load(str(path))

        schema = []

        for field in df.schema.fields:
            print(f"{field.name}: {field.dataType.simpleString()}")

            schema.append({
                "column": field.name,
                "type": field.dataType.simpleString(),
                "nullable": field.nullable
            })

        results[table] = schema

    output = Path("reports/governance")
    output.mkdir(parents=True, exist_ok=True)

    with open(
        output / "data_dictionary.json",
        "w",
        encoding="utf-8"
    ) as f:
        json.dump(results, f, indent=2, ensure_ascii=False)

    print("\nDATA DICTIONARY EXTRACTION: SUCCESS")

finally:
    spark.stop()
