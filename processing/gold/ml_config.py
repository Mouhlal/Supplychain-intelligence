LABEL_COLUMN = "is_late"

ID_COLUMN = "order_id"

TIME_COLUMN = "purchase_timestamp"


NUMERIC_FEATURES = [

    "purchase_month",
    "purchase_day_of_week",
    "purchase_hour",
    "purchase_is_weekend",

    "estimated_delivery_days",

    "item_count",
    "distinct_products",
    "distinct_sellers",
    "distinct_categories",

    "total_price",
    "total_freight",
    "avg_item_price",
    "freight_ratio",

    "total_weight_g",
    "total_volume_cm3",

    "missing_weight_items",
    "missing_volume_items",

    "cross_state_ratio"
]


CATEGORICAL_FEATURES = [

    "customer_state"
]


FEATURE_COLUMNS = (
    NUMERIC_FEATURES
    + CATEGORICAL_FEATURES
)


FORBIDDEN_FEATURES = {

    "delivery_days",
    "delay_days",
    "delivery_date_key",
    "order_delivered_customer_date",
    "order_delivered_carrier_date",
    "order_status",
    "avg_review_score",
    "review_count",
    "is_late"
}