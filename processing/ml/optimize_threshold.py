
import json

from pyspark.sql import functions as F

from pyspark.ml import PipelineModel

from pyspark.ml.functions import vector_to_array

from processing.spark_session import (
    create_spark_session
)

from processing.ml.config import (
    BEST_MODEL_PATH,
    THRESHOLDS,
    THRESHOLD_REPORT_PATH,
    LABEL_COLUMN
)

from processing.ml.prepare_data import (
    load_dataset,
    temporal_split
)

from processing.ml.evaluate import (
    safe_divide
)


def optimize_threshold(predictions):

    expressions = []

    for i, threshold in enumerate(THRESHOLDS):

        positive = (
            F.col("late_probability") >= threshold
        )

        actual_positive = (
            F.col(LABEL_COLUMN) == 1
        )

        expressions.extend([

            F.sum(
                F.when(
                    positive & actual_positive,
                    1
                ).otherwise(0)
            ).alias(f"tp_{i}"),

            F.sum(
                F.when(
                    positive & ~actual_positive,
                    1
                ).otherwise(0)
            ).alias(f"fp_{i}"),

            F.sum(
                F.when(
                    ~positive & actual_positive,
                    1
                ).otherwise(0)
            ).alias(f"fn_{i}")

        ])

    counts = predictions.agg(
        *expressions
    ).first()

    results = []

    for i, threshold in enumerate(THRESHOLDS):

        tp = counts[f"tp_{i}"]
        fp = counts[f"fp_{i}"]
        fn = counts[f"fn_{i}"]

        precision = safe_divide(tp, tp + fp)

        recall = safe_divide(tp, tp + fn)

        f1 = safe_divide(
            2 * precision * recall,
            precision + recall
        )

        results.append({
            "threshold": threshold,
            "precision": precision,
            "recall": recall,
            "f1": f1
        })

    return sorted(
        results,
        key=lambda row: (
            row["f1"],
            row["recall"]
        ),
        reverse=True
    )


def main():

    spark = create_spark_session(
        "SupplyChain-Threshold-Optimization"
    )

    try:

        df = load_dataset(spark)

        _, validation, _ = temporal_split(df)

        model = PipelineModel.load(
            str(BEST_MODEL_PATH)
        )

        predictions = (
            model.transform(validation)
            .select(
                LABEL_COLUMN,
                vector_to_array(
                    "probability"
                )[1].alias("late_probability")
            )
            .cache()
        )

        results = optimize_threshold(
            predictions
        )

        best = results[0]

        print("\n========== THRESHOLD COMPARISON ==========")

        spark.createDataFrame(
            results
        ).select(
            "threshold",
            "precision",
            "recall",
            "f1"
        ).orderBy(
            F.desc("f1")
        ).show(20, truncate=False)

        report = {
            "selection_dataset": "validation",
            "selection_metric": "f1",
            "best_threshold": best["threshold"],
            "best_metrics": best,
            "threshold_results": results
        }

        with open(
            THRESHOLD_REPORT_PATH,
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(report, file, indent=4)

        print("\n========== BEST THRESHOLD ==========")

        print(f"Threshold : {best['threshold']:.2f}")
        print(f"Precision : {best['precision']:.4f}")
        print(f"Recall    : {best['recall']:.4f}")
        print(f"F1-score  : {best['f1']:.4f}")

        predictions.unpersist()

        print("\nTHRESHOLD OPTIMIZATION: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
