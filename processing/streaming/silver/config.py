from processing.streaming.config import (
    LAKEHOUSE_DIR,
    CHECKPOINT_DIR,
    BRONZE_CDC_PATH
)


SILVER_STREAMING_DIR = (
    LAKEHOUSE_DIR / "silver_streaming"
)

SILVER_QUARANTINE_DIR = (
    LAKEHOUSE_DIR / "quarantine_streaming"
)

SILVER_CHECKPOINT_PATH = (
    CHECKPOINT_DIR / "silver_cdc"
)


TABLE_PROCESSING_ORDER = [
    "customers",
    "products",
    "sellers",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews"
]


PRIMARY_KEYS = {
    "customers": ["customer_id"],
    "products": ["product_id"],
    "sellers": ["seller_id"],
    "orders": ["order_id"],
    "order_items": [
        "order_id",
        "order_item_id"
    ],
    "order_payments": [
        "order_id",
        "payment_sequential"
    ],
    "order_reviews": [
        "review_id",
        "order_id"
    ]
}


VALID_OPERATIONS = ["r", "c", "u", "d"]

UPSERT_OPERATIONS = ["r", "c", "u"]

DELETE_OPERATION = "d"

TRIGGER_INTERVAL = "30 seconds"