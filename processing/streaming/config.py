from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[2]

LAKEHOUSE_DIR = ROOT_DIR / "data" / "lakehouse"

BRONZE_STREAMING_DIR = LAKEHOUSE_DIR / "bronze_streaming"

CHECKPOINT_DIR = ROOT_DIR / "data" / "checkpoints" / "streaming"


KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"

KAFKA_PACKAGE = (
    "org.apache.spark:"
    "spark-sql-kafka-0-10_2.13:4.0.0"
)

KAFKA_TOPIC_PREFIX = "supplychain.transactional"

STREAMING_TABLES = [
    "customers",
    "products",
    "sellers",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews"
]

KAFKA_TOPICS = [
    f"{KAFKA_TOPIC_PREFIX}.{table}"
    for table in STREAMING_TABLES
]

STARTING_OFFSETS = "earliest"

MAX_OFFSETS_PER_TRIGGER = 1000

BRONZE_CDC_PATH = BRONZE_STREAMING_DIR / "cdc_events"

BRONZE_CHECKPOINT_PATH = CHECKPOINT_DIR / "bronze_cdc"

TRIGGER_INTERVAL = "15 seconds"