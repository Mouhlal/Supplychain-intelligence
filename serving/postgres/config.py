
import os

from pathlib import Path

from dotenv import load_dotenv

from processing.integration.gold_config import (
    DIMENSIONS_DIR,
    FACTS_DIR,
    MARTS_DIR,
    ML_DIR
)


ROOT_DIR = Path(__file__).resolve().parents[2]

load_dotenv(ROOT_DIR / ".env")


DB_CONFIG = {
    "host": os.getenv(
        "SERVING_DB_HOST", "127.0.0.1"
    ),
    "port": int(os.getenv(
        "SERVING_DB_PORT", "5435"
    )),
    "dbname": os.getenv(
        "SERVING_DB_NAME", "supplychain_serving"
    ),
    "user": os.getenv(
        "SERVING_DB_USER", "supplychain_admin"
    ),
    "password": os.environ["SERVING_DB_PASSWORD"]
}


JDBC_URL = (
    f"jdbc:postgresql://"
    f"{DB_CONFIG['host']}:"
    f"{DB_CONFIG['port']}/"
    f"{DB_CONFIG['dbname']}"
)


JDBC_PACKAGE = "org.postgresql:postgresql:42.7.5"

JDBC_DRIVER = "org.postgresql.Driver"

TARGET_SCHEMA = "analytics"

STAGING_SCHEMA = "staging"


TABLES = {

    # Dimensions
    "dim_date": DIMENSIONS_DIR / "dim_date",

    "dim_customer": DIMENSIONS_DIR / "dim_customer",

    "dim_product": DIMENSIONS_DIR / "dim_product",

    "dim_seller": DIMENSIONS_DIR / "dim_seller",

    # Facts
    "fact_orders": FACTS_DIR / "fact_orders",

    "fact_order_items": FACTS_DIR / "fact_order_items",

    # Data marts
    "mart_delivery_performance":
        MARTS_DIR / "mart_delivery_performance",

    "mart_regional_performance":
        MARTS_DIR / "mart_regional_performance",

    "mart_monthly_performance":
        MARTS_DIR / "mart_monthly_performance",

    "mart_seller_performance":
        MARTS_DIR / "mart_seller_performance",

    "mart_category_performance":
        MARTS_DIR / "mart_category_performance",

    "mart_delivery_cube":
        MARTS_DIR / "mart_delivery_cube",

    "mart_time_rollup":
        MARTS_DIR / "mart_time_rollup",

    "mart_custom_aggregations":
        MARTS_DIR / "mart_custom_aggregations",

    # Machine Learning
    "delivery_delay_predictions":
        ML_DIR / "delivery_delay_predictions"
}


REPORT_DIR = ROOT_DIR / "reports" / "serving"

EXPORT_REPORT = REPORT_DIR / "export_report.json"
