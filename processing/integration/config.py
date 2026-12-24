from pathlib import Path

from processing.silver.schemas import TABLE_SCHEMAS

from processing.streaming.silver.config import (
    PRIMARY_KEYS as STREAMING_PRIMARY_KEYS
)


ROOT_DIR = Path(__file__).resolve().parents[2]

LAKEHOUSE_DIR = ROOT_DIR / "data" / "lakehouse"

SILVER_BATCH_DIR = LAKEHOUSE_DIR / "silver"

SILVER_STREAMING_DIR = (
    LAKEHOUSE_DIR / "silver_streaming"
)

SILVER_UNIFIED_DIR = (
    LAKEHOUSE_DIR / "silver_unified"
)


UNIFIED_TABLES = list(TABLE_SCHEMAS.keys())

STREAMING_TABLES = list(
    STREAMING_PRIMARY_KEYS.keys()
)

BATCH_ONLY_TABLES = [
    "geolocation",
    "product_category_name_translation"
]


BATCH_SOURCE = "olist_historical"

STREAMING_SOURCE = "postgresql_cdc"


PRIMARY_KEYS = {
    **STREAMING_PRIMARY_KEYS,

    "product_category_name_translation": [
        "product_category_name"
    ]
}


SYNTHETIC_SOURCE = STREAMING_SOURCE