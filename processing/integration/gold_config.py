from processing.integration.config import (
    LAKEHOUSE_DIR,
    SILVER_UNIFIED_DIR,
    BATCH_SOURCE,
    STREAMING_SOURCE
)


GOLD_UNIFIED_DIR = (
    LAKEHOUSE_DIR / "gold_unified"
)

DIMENSIONS_DIR = GOLD_UNIFIED_DIR / "dimensions"

FACTS_DIR = GOLD_UNIFIED_DIR / "facts"

MARTS_DIR = GOLD_UNIFIED_DIR / "marts"

ML_DIR = GOLD_UNIFIED_DIR / "ml"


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


SOURCE_COLUMN = "_source_system"

SYNTHETIC_COLUMN = "_is_synthetic"

ML_ALLOWED_SOURCE = BATCH_SOURCE