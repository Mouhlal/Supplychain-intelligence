
import json
import mlflow

from mlflow import MlflowClient

from mlops.config import (
    TRACKING_URI,
    REGISTERED_MODEL_NAME,
    TRACKING_REPORT,
    REPORTS_DIR,
    THRESHOLD_REPORT
)


def main():

    mlflow.set_tracking_uri(TRACKING_URI)

    client = MlflowClient()

    with open(
        TRACKING_REPORT,
        encoding="utf-8"
    ) as file:

        report = json.load(file)

    with open(
        THRESHOLD_REPORT,
        encoding="utf-8"
    ) as file:

        threshold = json.load(file)

    selected = [
        run for run in report["runs"]
        if run["selected"]
    ]

    assert len(selected) == 1

    best = selected[0]

    version = mlflow.register_model(
        model_uri=best["model_uri"],
        name=REGISTERED_MODEL_NAME,
        await_registration_for=120
    )

    client.set_model_version_tag(
        name=REGISTERED_MODEL_NAME,
        version=version.version,
        key="algorithm",
        value=best["model"]
    )

    client.set_model_version_tag(
        name=REGISTERED_MODEL_NAME,
        version=version.version,
        key="decision_threshold",
        value=str(threshold["best_threshold"])
    )

    client.set_registered_model_alias(
        name=REGISTERED_MODEL_NAME,
        alias="candidate",
        version=version.version
    )

    registered = client.get_model_version_by_alias(
        REGISTERED_MODEL_NAME,
        "candidate"
    )

    assert registered.version == version.version

    output = {
        "registered_model": REGISTERED_MODEL_NAME,
        "algorithm": best["model"],
        "version": version.version,
        "alias": "candidate",
        "run_id": best["run_id"],
        "decision_threshold": threshold["best_threshold"]
    }

    with open(
        REPORTS_DIR / "model_registry.json",
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(output, file, indent=4)

    print("\n" + "=" * 60)
    print("MODEL REGISTRY REPORT")
    print("=" * 60)

    print(f"Model name : {REGISTERED_MODEL_NAME}")
    print(f"Algorithm  : {best['model']}")
    print(f"Version    : {version.version}")
    print("Alias      : candidate")

    print("\nMODEL REGISTRY: SUCCESS")


if __name__ == "__main__":
    main()
