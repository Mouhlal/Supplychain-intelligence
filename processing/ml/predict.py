
import json

from datetime import datetime, timezone

from pyspark.sql import functions as F

from pyspark.ml import PipelineModel

from pyspark.ml.functions import vector_to_array

from processing.spark_session import (
    create_spark_session
)

from processing.ml.config import (
    BEST_MODEL_PATH,
    THRESHOLD_REPORT_PATH,
    FINAL_REPORT_PATH,
    PREDICTIONS_PATH,
    REPORTS_DIR,
    ID_COLUMN,
    TIME_COLUMN,
    LABEL_COLUMN
)

from processing.ml.prepare_data import (
    load_dataset,
    temporal_split
)

from processing.ml.evaluate import (
    evaluate_predictions,
    print_metrics
)


def apply_threshold(predictions, threshold):

    return (
        predictions

        .withColumn(
            "late_probability",
            vector_to_array("probability")[1]
        )

        .withColumn(
            "prediction",
            (
                F.col("late_probability") >= threshold
            ).cast("double")
        )
    )


def main():

    spark = create_spark_session(
        "SupplyChain-ML-Final-Predictions"
    )

    try:

        with open(
            THRESHOLD_REPORT_PATH,
            encoding="utf-8"
        ) as file:

            threshold_report = json.load(file)

        threshold = threshold_report[
            "best_threshold"
        ]

        with open(
            REPORTS_DIR / "training_report.json",
            encoding="utf-8"
        ) as file:

            training_report = json.load(file)

        model_name = training_report["best_model"]

        model = PipelineModel.load(
            str(BEST_MODEL_PATH)
        )

        df = load_dataset(spark)

        _, _, test = temporal_split(df)

        predictions = apply_threshold(
            model.transform(test),
            threshold
        ).cache()

        metrics = evaluate_predictions(
            predictions
        )

        print_metrics(
            "FINAL TEST EVALUATION",
            metrics
        )

        output = (
            predictions

            .withColumn(
                "risk_score",
                F.round(
                    F.col("late_probability") * 100,
                    2
                )
            )

            .withColumn(
                "risk_level",

                F.when(
                    F.col("late_probability")
                    >= min(1.0, threshold + 0.20),
                    "CRITICAL"
                )

                .when(
                    F.col("late_probability")
                    >= threshold,
                    "HIGH"
                )

                .when(
                    F.col("late_probability")
                    >= threshold / 2,
                    "MEDIUM"
                )

                .otherwise("LOW")
            )

            .withColumn(
                "model_name",
                F.lit(model_name)
            )

            .withColumn(
                "decision_threshold",
                F.lit(threshold)
            )

            .withColumn(
                "prediction_timestamp",
                F.current_timestamp()
            )

            .withColumn(
                "_source_system",
                F.lit("olist_historical")
            )

            .withColumn(
                "_is_synthetic",
                F.lit(False)
            )

            .select(
                ID_COLUMN,
                TIME_COLUMN,
                LABEL_COLUMN,
                "prediction",
                "late_probability",
                "risk_score",
                "risk_level",
                "model_name",
                "decision_threshold",
                "prediction_timestamp",
                "_source_system",
                "_is_synthetic"
            )
        )

        (
            output.write
            .format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(str(PREDICTIONS_PATH))
        )

        saved = (
            spark.read
            .format("delta")
            .load(str(PREDICTIONS_PATH))
        )

        assert saved.count() == test.count()

        print("\n========== RISK DISTRIBUTION ==========")

        saved.groupBy(
            "risk_level"
        ).count().show()

        saved.select(
            ID_COLUMN,
            LABEL_COLUMN,
            "prediction",
            "risk_score",
            "risk_level"
        ).orderBy(
            F.desc("risk_score")
        ).show(10, truncate=False)

        report = {
            "created_at": datetime.now(
                timezone.utc
            ).isoformat(),

            "evaluation_dataset": "test",

            "model": model_name,

            "threshold": threshold,

            "test_records": saved.count(),

            "metrics": metrics
        }

        with open(
            FINAL_REPORT_PATH,
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(report, file, indent=4)

        print("\n========== FINAL PREDICTION REPORT ==========")

        print(f"Model       : {model_name}")
        print(f"Threshold   : {threshold}")
        print(f"Predictions : {saved.count()}")
        print(f"Delta path  : {PREDICTIONS_PATH}")

        predictions.unpersist()

        print("\nML PREDICTIONS: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
