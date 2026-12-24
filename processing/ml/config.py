
from pathlib import Path

from processing.integration.gold_config import ML_DIR

from processing.gold.ml_config import (
    LABEL_COLUMN,
    ID_COLUMN,
    TIME_COLUMN,
    NUMERIC_FEATURES,
    CATEGORICAL_FEATURES
)


ROOT_DIR = Path(__file__).resolve().parents[2]

DATASET_PATH = ML_DIR / "delivery_delay_features"

MODELS_DIR = ROOT_DIR / "models" / "delivery_delay"

REPORTS_DIR = ROOT_DIR / "reports" / "ml"

BEST_MODEL_PATH = MODELS_DIR / "best_model"

TRAIN_RATIO = 0.70
VALIDATION_RATIO = 0.15
TEST_RATIO = 0.15

RANDOM_SEED = 42

FEATURES_COLUMN = "features"

WEIGHT_COLUMN = "class_weight"

ALLOWED_SOURCE = "olist_historical"

MODEL_NAMES = [
    "logistic_regression",
    "random_forest",
    "gradient_boosted_trees"
]


PREDICTIONS_PATH = ML_DIR / "delivery_delay_predictions"

THRESHOLD_REPORT_PATH = (
    REPORTS_DIR / "threshold_report.json"
)

FINAL_REPORT_PATH = (
    REPORTS_DIR / "final_evaluation.json"
)

THRESHOLDS = [
    round(i / 100, 2)
    for i in range(5, 100, 5)
]
