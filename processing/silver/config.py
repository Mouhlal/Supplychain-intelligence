from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[2]

LAKEHOUSE_DIR = ROOT_DIR / "data" / "lakehouse"

BRONZE_DIR = LAKEHOUSE_DIR / "bronze"

SILVER_DIR = LAKEHOUSE_DIR / "silver"

QUARANTINE_DIR = LAKEHOUSE_DIR / "quarantine"


PROCESSING_ORDER = [
    "customers",
    "products",
    "sellers",
    "geolocation",
    "product_category_name_translation",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews"
]