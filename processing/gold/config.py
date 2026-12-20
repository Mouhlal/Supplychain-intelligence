from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[2]

LAKEHOUSE_DIR = ROOT_DIR / "data" / "lakehouse"

SILVER_DIR = LAKEHOUSE_DIR / "silver"

GOLD_DIR = LAKEHOUSE_DIR / "gold"

DIMENSIONS_DIR = GOLD_DIR / "dimensions"

FACTS_DIR = GOLD_DIR / "facts"

MARTS_DIR = GOLD_DIR / "marts"

ML_DIR = GOLD_DIR / "ml"


DIMENSION_TABLES = [
    "dim_date",
    "dim_customer",
    "dim_product",
    "dim_seller"
]


FACT_TABLES = [
    "fact_orders",
    "fact_order_items"
]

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


ML_TABLES = [
    "delivery_delay_features"
]