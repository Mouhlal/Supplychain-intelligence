
import os

from processing.ml.config import (
    MODELS_DIR,
    REPORTS_DIR,
    BEST_MODEL_PATH
)

TRACKING_URI = os.getenv(
    "MLFLOW_TRACKING_URI",
    "http://127.0.0.1:5001"
)

EXPERIMENT_NAME = "SupplyChain-Delivery-Delay"

REGISTERED_MODEL_NAME = "SupplyChainDeliveryDelay"

TRAINING_REPORT = REPORTS_DIR / "training_report.json"

THRESHOLD_REPORT = REPORTS_DIR / "threshold_report.json"

FINAL_REPORT = REPORTS_DIR / "final_evaluation.json"

TRACKING_REPORT = REPORTS_DIR / "mlflow_tracking.json"
