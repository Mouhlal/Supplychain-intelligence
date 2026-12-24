from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.spark_session import (
    create_spark_session
)

from processing.gold.ingest_gold import (
    write_gold_table
)

from processing.gold.ml_features import (
    build_ml_features,
    validate_ml_features,
    audit_missing_features
)

from processing.gold.ml_config import (
    ID_COLUMN,
    TIME_COLUMN,
    LABEL_COLUMN,
    FEATURE_COLUMNS
)

from processing.integration.ingest_unified_marts import (
    register_source_views
)

from processing.integration.gold_config import (
    SILVER_UNIFIED_DIR,
    ML_DIR,
    ML_ALLOWED_SOURCE
)


ML_TABLE_NAME = "delivery_delay_features"


# 1. Validate historical source isolation

def validate_ml_source(
    features: DataFrame,
    historical_orders: DataFrame
):

    expected = (
        historical_orders

        .filter(
            F.col(LABEL_COLUMN).isNotNull()
        )

        .select(
            ID_COLUMN,
            F.col(LABEL_COLUMN).cast("int")
        )
    )

    actual = features.select(

        ID_COLUMN,

        LABEL_COLUMN
    )

    missing_orders = (
        expected.exceptAll(actual).count()
    )

    unexpected_orders = (
        actual.exceptAll(expected).count()
    )

    invalid_ids = features.filter(

        F.col(ID_COLUMN).isNull()

        | (
            ~F.col(ID_COLUMN).startswith(
                f"{ML_ALLOWED_SOURCE}:"
            )
        )

    ).count()

    if missing_orders != 0:

        raise ValueError(
            f"Missing historical orders: "
            f"{missing_orders}"
        )

    if unexpected_orders != 0:

        raise ValueError(
            f"Unexpected orders or labels: "
            f"{unexpected_orders}"
        )

    if invalid_ids != 0:

        raise ValueError(
            f"Invalid historical IDs: "
            f"{invalid_ids}"
        )

    print("\n========== SOURCE VALIDATION ==========")

    print(f"Allowed source: {ML_ALLOWED_SOURCE}")

    print(f"Missing orders: {missing_orders}")

    print(f"Unexpected orders: {unexpected_orders}")

    print(f"Invalid IDs: {invalid_ids}")

    print("Historical source validation: OK")


# 2. Main pipeline

def main():

    spark = create_spark_session(
        "SupplyChain-Unified-ML-Features"
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC"
    )

    features = None

    try:

        print("=" * 60)
        print("SUPPLYCHAIN - UNIFIED ML FEATURES")
        print("=" * 60)

        # 3. Read Unified Silver orders

        orders = (
            spark.read
            .format("delta")
            .load(
                str(
                    SILVER_UNIFIED_DIR
                    / "orders"
                )
            )
        )

        historical_orders = orders.filter(

            (
                F.col("_source_system")
                == ML_ALLOWED_SOURCE
            )

            & (
                F.col("_is_synthetic") == False
            )
        )

        synthetic_orders = orders.filter(
            F.col("_is_synthetic") == True
        )

        historical_count = historical_orders.count()

        synthetic_count = synthetic_orders.count()

        print("\n========== SOURCE SELECTION ==========")

        print(
            f"Historical orders: "
            f"{historical_count}"
        )

        print(
            f"Excluded synthetic orders: "
            f"{synthetic_count}"
        )

        # 4. Register historical Gold Unified views

        register_source_views(
            spark,
            ML_ALLOWED_SOURCE
        )

        # 5. Build historical ML features

        features = build_ml_features(

            spark,

            silver_dir=SILVER_UNIFIED_DIR,

            source=ML_ALLOWED_SOURCE

        ).persist()

        # 6. Validate ML features

        validate_ml_features(features)

        validate_ml_source(
            features,
            historical_orders
        )

        # 7. Audit missing features

        audit_missing_features(features)

        # 8. Display target distribution

        print("\n========== TARGET DISTRIBUTION ==========")

        (
            features
            .groupBy(LABEL_COLUMN)
            .count()
            .orderBy(LABEL_COLUMN)
            .show()
        )

        # 9. Add source metadata

        output = (

            features

            .withColumn(
                "_source_system",
                F.lit(ML_ALLOWED_SOURCE)
            )

            .withColumn(
                "_is_synthetic",
                F.lit(False)
            )
        )

        # 10. Save ML features

        saved_count = write_gold_table(

            output,

            ML_TABLE_NAME,

            ML_DIR
        )

        # 11. Validate persisted dataset

        saved = (
            spark.read
            .format("delta")
            .load(
                str(ML_DIR / ML_TABLE_NAME)
            )
        )

        invalid_sources = saved.filter(

            F.col("_source_system").isNull()

            | (
                F.col("_source_system")
                != ML_ALLOWED_SOURCE
            )

            | F.col("_is_synthetic").isNull()

            | (
                F.col("_is_synthetic") != False
            )

        ).count()

        if invalid_sources != 0:

            raise ValueError(
                f"Invalid persisted sources: "
                f"{invalid_sources}"
            )

        saved_features = saved.select(

            ID_COLUMN,

            TIME_COLUMN,

            *FEATURE_COLUMNS,

            LABEL_COLUMN
        )

        validate_ml_features(saved_features)

        validate_ml_source(
            saved_features,
            historical_orders
        )

        # 12. Final report

        print("\n" + "=" * 60)
        print("FINAL UNIFIED ML FEATURES REPORT")
        print("=" * 60)

        print(
            f"Historical orders         : "
            f"{historical_count}"
        )

        print(
            f"Excluded synthetic orders : "
            f"{synthetic_count}"
        )

        print(
            f"ML eligible orders        : "
            f"{saved_count}"
        )

        print(
            f"Number of features        : "
            f"{len(FEATURE_COLUMNS)}"
        )

        print(
            f"Invalid source records    : "
            f"{invalid_sources}"
        )

        print(
            f"ML dataset path           : "
            f"{ML_DIR / ML_TABLE_NAME}"
        )

        print(
            "\nUNIFIED ML FEATURES: SUCCESS"
        )

    finally:

        if features is not None:

            features.unpersist()

        spark.stop()


if __name__ == "__main__":

    main()