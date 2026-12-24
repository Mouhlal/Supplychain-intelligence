
import json

from pyspark.sql import functions as F

from processing.spark_session import (
    create_spark_session
)

from processing.ml.config import (
    PREDICTIONS_PATH,
    BEST_MODEL_PATH,
    FINAL_REPORT_PATH,
    ID_COLUMN,
    LABEL_COLUMN
)

from processing.ml.prepare_data import (
    load_dataset,
    temporal_split
)


def main():

    spark = create_spark_session(
        "SupplyChain-ML-Validation"
    )

    try:

        assert BEST_MODEL_PATH.exists()

        assert FINAL_REPORT_PATH.exists()

        with open(
            FINAL_REPORT_PATH,
            encoding="utf-8"
        ) as file:

            report = json.load(file)

        predictions = (
            spark.read
            .format("delta")
            .load(str(PREDICTIONS_PATH))
        ).cache()

        total = predictions.count()

        assert total > 0

        assert total == report["test_records"]

        assert total == predictions.select(
            ID_COLUMN
        ).distinct().count()

        invalid = predictions.filter(

            F.col(ID_COLUMN).isNull()

            | F.col("late_probability").isNull()

            | F.isnan("late_probability")

            | ~F.col("late_probability").between(
                0, 1
            )

            | F.col("risk_score").isNull()

            | ~F.col("risk_score").between(
                0, 100
            )

            | ~F.col("risk_score").eqNullSafe(
                F.round(
                    F.col("late_probability") * 100,
                    2
                )
            )

            | F.col("risk_level").isNull()

            | ~F.col("risk_level").isin(
                "LOW",
                "MEDIUM",
                "HIGH",
                "CRITICAL"
            )

            | ~F.col("decision_threshold").eqNullSafe(
                F.lit(report["threshold"])
            )

            | ~F.col("prediction").eqNullSafe(
                (
                    F.col("late_probability")
                    >= F.lit(report["threshold"])
                ).cast("double")
            )

            | ~F.col("model_name").eqNullSafe(
                F.lit(report["model"])
            )

            | ~F.col("_source_system").eqNullSafe(
                F.lit("olist_historical")
            )

            | ~F.col("_is_synthetic").eqNullSafe(
                F.lit(False)
            )

        ).count()

        assert invalid == 0

        df = load_dataset(spark)

        _, _, test = temporal_split(df)

        expected = test.select(
            ID_COLUMN,
            LABEL_COLUMN
        )

        actual = predictions.select(
            ID_COLUMN,
            LABEL_COLUMN
        )

        missing = expected.exceptAll(
            actual
        ).count()

        unexpected = actual.exceptAll(
            expected
        ).count()

        assert missing == 0

        assert unexpected == 0

        print("\n" + "=" * 60)
        print("FINAL ML VALIDATION REPORT")
        print("=" * 60)

        print(f"Predictions       : {total}")
        print(f"Invalid records   : {invalid}")
        print(f"Missing records   : {missing}")
        print(f"Unexpected records: {unexpected}")
        print(f"Model available   : True")
        print(f"Evaluation report : True")

        print("\nML VALIDATION: SUCCESS")

        predictions.unpersist()

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
