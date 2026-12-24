
import json
import time

from datetime import datetime, timezone

from processing.spark_session import (
    create_spark_session
)

from processing.ml.config import (
    MODELS_DIR,
    REPORTS_DIR,
    BEST_MODEL_PATH,
    MODEL_NAMES,
    LABEL_COLUMN
)

from processing.ml.prepare_data import (
    load_dataset,
    temporal_split,
    add_class_weights
)

from processing.ml.pipeline import (
    build_pipeline
)

from processing.ml.evaluate import (
    evaluate_predictions,
    print_metrics
)


def main():

    spark = create_spark_session(
        "SupplyChain-ML-Training"
    )

    try:

        MODELS_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        REPORTS_DIR.mkdir(
            parents=True,
            exist_ok=True
        )

        print("=" * 60)
        print("SUPPLYCHAIN - SPARK MLLIB TRAINING")
        print("=" * 60)

        df = load_dataset(spark)

        train, validation, test = (
            temporal_split(df)
        )

        train = add_class_weights(train).cache()

        validation = validation.cache()

        train_count = train.count()
        validation_count = validation.count()
        test_count = test.count()

        print(f"Train records : {train_count}")
        print(f"Validation    : {validation_count}")
        print(f"Test records  : {test_count}")

        results = []

        best_model_name = None
        best_pr_auc = -1.0

        for model_name in MODEL_NAMES:

            print("\n" + "=" * 60)
            print(f"TRAINING: {model_name.upper()}")
            print("=" * 60)

            start = time.perf_counter()

            pipeline = build_pipeline(
                model_name
            )

            model = pipeline.fit(train)

            training_time = (
                time.perf_counter() - start
            )

            predictions = (
                model.transform(validation)
                .select(
                    LABEL_COLUMN,
                    "prediction",
                    "rawPrediction",
                    "probability"
                )
                .cache()
            )

            try:

                metrics = evaluate_predictions(
                    predictions
                )

                print_metrics(
                    model_name,
                    metrics
                )

                metrics["model"] = model_name

                metrics["training_seconds"] = round(
                    training_time,
                    2
                )

                results.append(metrics)

                model_path = (
                    MODELS_DIR / model_name
                )

                model.write().overwrite().save(
                    str(model_path)
                )

                if metrics["pr_auc"] > best_pr_auc:

                    best_pr_auc = metrics["pr_auc"]

                    best_model_name = model_name

                    model.write().overwrite().save(
                        str(BEST_MODEL_PATH)
                    )

                print(
                    f"Training time: "
                    f"{training_time:.2f}s"
                )

                print(f"Model saved: {model_path}")

            finally:

                predictions.unpersist()

        results.sort(
            key=lambda item: item["pr_auc"],
            reverse=True
        )

        report = {
            "created_at": datetime.now(
                timezone.utc
            ).isoformat(),

            "selection_metric": "pr_auc",

            "train_records": train_count,

            "validation_records": validation_count,

            "test_records": test_count,

            "best_model": best_model_name,

            "best_pr_auc": best_pr_auc,

            "models": results
        }

        report_path = (
            REPORTS_DIR / "training_report.json"
        )

        with open(
            report_path,
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(
                report,
                file,
                indent=4
            )

        print("\n" + "=" * 60)
        print("MODEL COMPARISON")
        print("=" * 60)

        print(
            f"{'Model':26s}"
            f"{'ROC-AUC':>10s}"
            f"{'PR-AUC':>10s}"
            f"{'F1':>10s}"
            f"{'Recall':>10s}"
        )

        for result in results:

            print(
                f"{result['model']:26s}"
                f"{result['roc_auc']:10.4f}"
                f"{result['pr_auc']:10.4f}"
                f"{result['f1']:10.4f}"
                f"{result['recall']:10.4f}"
            )

        print("\n" + "=" * 60)
        print("FINAL TRAINING REPORT")
        print("=" * 60)

        print(f"Models trained : {len(results)}")
        print(f"Best model     : {best_model_name}")
        print(f"Best PR-AUC    : {best_pr_auc:.4f}")
        print(f"Model path     : {BEST_MODEL_PATH}")
        print(f"Report path    : {report_path}")

        print("\nML TRAINING: SUCCESS")

        train.unpersist()
        validation.unpersist()

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
