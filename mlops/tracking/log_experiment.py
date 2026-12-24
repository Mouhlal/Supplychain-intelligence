
import json
import mlflow
import mlflow.spark

from pyspark.ml import PipelineModel

from processing.spark_session import (
    create_spark_session
)

from mlops.config import (
    TRACKING_URI,
    EXPERIMENT_NAME,
    MODELS_DIR,
    TRAINING_REPORT,
    THRESHOLD_REPORT,
    FINAL_REPORT,
    TRACKING_REPORT
)


def read_json(path):

    with open(path, encoding="utf-8") as file:
        return json.load(file)


def main():

    mlflow.set_tracking_uri(TRACKING_URI)

    mlflow.set_experiment(EXPERIMENT_NAME)

    training = read_json(TRAINING_REPORT)

    threshold = read_json(THRESHOLD_REPORT)

    final = read_json(FINAL_REPORT)

    best_model = training["best_model"]

    assert final["model"] == best_model

    spark = create_spark_session(
        "SupplyChain-MLflow-Tracking"
    )

    runs = []

    try:

        for result in training["models"]:

            model_name = result["model"]

            print(f"\nTracking: {model_name}")

            with mlflow.start_run(
                run_name=model_name
            ) as run:

                mlflow.log_params({
                    "algorithm": model_name,
                    "framework": "Spark MLlib",
                    "features": 19,
                    "train_records": training["train_records"],
                    "validation_records": training["validation_records"],
                    "test_records": training["test_records"],
                    "selection_metric": "pr_auc"
                })

                for key, value in result.items():

                    if isinstance(value, (int, float)):

                        mlflow.log_metric(
                            f"validation_{key}",
                            value
                        )

                is_best = model_name == best_model

                mlflow.set_tags({
                    "project": "SupplyChain",
                    "task": "delivery_delay_prediction",
                    "dataset": "Olist",
                    "selected_model": str(is_best).lower()
                })

                mlflow.log_artifact(
                    str(TRAINING_REPORT)
                )

                if is_best:

                    mlflow.log_param(
                        "decision_threshold",
                        threshold["best_threshold"]
                    )

                    for key, value in final["metrics"].items():

                        if isinstance(value, (int, float)):

                            mlflow.log_metric(
                                f"test_{key}",
                                value
                            )

                    mlflow.log_artifact(
                        str(THRESHOLD_REPORT)
                    )

                    mlflow.log_artifact(
                        str(FINAL_REPORT)
                    )

                model = PipelineModel.load(
                    str(MODELS_DIR / model_name)
                )

                model_info = mlflow.spark.log_model(
                    spark_model=model,
                    artifact_path="model"
                )

                runs.append({
                    "model": model_name,
                    "run_id": run.info.run_id,
                    "model_uri": model_info.model_uri,
                    "selected": is_best
                })

                print(f"Run ID: {run.info.run_id}")

                print("TRACKING: SUCCESS")

        report = {
            "experiment": EXPERIMENT_NAME,
            "best_model": best_model,
            "runs": runs
        }

        with open(
            TRACKING_REPORT,
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(report, file, indent=4)

        print("\n" + "=" * 60)
        print("MLFLOW TRACKING REPORT")
        print("=" * 60)

        print(f"Experiment     : {EXPERIMENT_NAME}")
        print(f"Models tracked : {len(runs)}")
        print(f"Best model     : {best_model}")

        print("\nMLFLOW TRACKING: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
