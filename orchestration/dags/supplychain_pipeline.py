
from datetime import timedelta

import pendulum

from airflow.sdk import DAG

from airflow.providers.standard.operators.bash import (
    BashOperator
)


PROJECT_DIR = "/opt/supplychain"


default_args = {
    "owner": "supplychain",
    "retries": 0,
    "execution_timeout": timedelta(hours=2)
}


with DAG(

    dag_id="supplychain_decision_pipeline",

    description=(
        "SupplyChain Lakehouse and Machine Learning Pipeline"
    ),

    default_args=default_args,

    start_date=pendulum.datetime(
        2026, 1, 1, tz="UTC"
    ),

    schedule=None,

    catchup=False,

    max_active_runs=1,

    max_active_tasks=1,

    tags=[
        "supplychain",
        "spark",
        "delta-lake",
        "mlops"
    ]

) as dag:

    def create_task(task_id, modules):

        command = " && ".join(
            f"python -m {module}"
            for module in modules
        )

        return BashOperator(
            task_id=task_id,
            bash_command=command,
            cwd=PROJECT_DIR,
            append_env=True
        )


    bronze = create_task(
        "bronze_ingestion",
        [
            "processing.bronze.ingest_bronze",
            "processing.bronze.validate_bronze"
        ]
    )

    silver = create_task(
        "silver_transformation",
        [
            "processing.silver.ingest_silver",
            "processing.silver.validate_silver"
        ]
    )

    unified_silver = create_task(
        "unified_silver",
        [
            "processing.integration.ingest_unified_silver",
            "processing.integration.validate_unified_silver"
        ]
    )

    unified_gold = create_task(
        "unified_gold",
        [
            "processing.integration.ingest_unified_gold"
        ]
    )

    data_marts = create_task(
        "analytical_data_marts",
        [
            "processing.integration.ingest_unified_marts"
        ]
    )

    ml_features = create_task(
        "ml_feature_engineering",
        [
            "processing.integration.ingest_unified_ml",
            "processing.integration.validate_unified_gold"
        ]
    )

    model_training = create_task(
        "model_training",
        [
            "processing.ml.train"
        ]
    )

    threshold_optimization = create_task(
        "threshold_optimization",
        [
            "processing.ml.optimize_threshold"
        ]
    )

    model_prediction = create_task(
        "model_prediction",
        [
            "processing.ml.predict",
            "processing.ml.validate_ml"
        ]
    )

    mlflow_tracking = create_task(
        "mlflow_tracking",
        [
            "mlops.tracking.log_experiment"
        ]
    )

    model_registry = create_task(
        "model_registry",
        [
            "mlops.registry.register_model"
        ]
    )

    (
        bronze
        >> silver
        >> unified_silver
        >> unified_gold
        >> data_marts
        >> ml_features
        >> model_training
        >> threshold_optimization
        >> model_prediction
        >> mlflow_tracking
        >> model_registry
    )
