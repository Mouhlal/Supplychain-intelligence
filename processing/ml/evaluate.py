
from pyspark.sql import functions as F

from pyspark.ml.evaluation import (
    BinaryClassificationEvaluator
)

from processing.ml.config import LABEL_COLUMN


def safe_divide(numerator, denominator):

    return (
        numerator / denominator
        if denominator > 0
        else 0.0
    )


def evaluate_predictions(predictions):

    roc_evaluator = BinaryClassificationEvaluator(
        labelCol=LABEL_COLUMN,
        rawPredictionCol="rawPrediction",
        metricName="areaUnderROC"
    )

    pr_evaluator = BinaryClassificationEvaluator(
        labelCol=LABEL_COLUMN,
        rawPredictionCol="rawPrediction",
        metricName="areaUnderPR"
    )

    roc_auc = roc_evaluator.evaluate(
        predictions
    )

    pr_auc = pr_evaluator.evaluate(
        predictions
    )

    counts = predictions.agg(

        F.sum(
            F.when(
                (F.col(LABEL_COLUMN) == 1)
                & (F.col("prediction") == 1),
                1
            ).otherwise(0)
        ).alias("tp"),

        F.sum(
            F.when(
                (F.col(LABEL_COLUMN) == 0)
                & (F.col("prediction") == 0),
                1
            ).otherwise(0)
        ).alias("tn"),

        F.sum(
            F.when(
                (F.col(LABEL_COLUMN) == 0)
                & (F.col("prediction") == 1),
                1
            ).otherwise(0)
        ).alias("fp"),

        F.sum(
            F.when(
                (F.col(LABEL_COLUMN) == 1)
                & (F.col("prediction") == 0),
                1
            ).otherwise(0)
        ).alias("fn")

    ).first()

    tp = counts["tp"]
    tn = counts["tn"]
    fp = counts["fp"]
    fn = counts["fn"]

    accuracy = safe_divide(
        tp + tn,
        tp + tn + fp + fn
    )

    precision = safe_divide(
        tp,
        tp + fp
    )

    recall = safe_divide(
        tp,
        tp + fn
    )

    f1 = safe_divide(
        2 * precision * recall,
        precision + recall
    )

    return {
        "accuracy": float(accuracy),
        "precision": float(precision),
        "recall": float(recall),
        "f1": float(f1),
        "roc_auc": float(roc_auc),
        "pr_auc": float(pr_auc),
        "tp": int(tp),
        "tn": int(tn),
        "fp": int(fp),
        "fn": int(fn)
    }


def print_metrics(name, metrics):

    print(f"\n========== {name.upper()} ==========")

    for metric in [
        "accuracy",
        "precision",
        "recall",
        "f1",
        "roc_auc",
        "pr_auc"
    ]:

        print(
            f"{metric:12s}: "
            f"{metrics[metric]:.4f}"
        )

    print("\nConfusion Matrix:")

    print(
        f"TN: {metrics['tn']} | "
        f"FP: {metrics['fp']}"
    )

    print(
        f"FN: {metrics['fn']} | "
        f"TP: {metrics['tp']}"
    )
