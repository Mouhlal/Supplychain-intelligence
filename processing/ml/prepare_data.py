
from pyspark.sql import functions as F

from processing.spark_session import create_spark_session

from processing.ml.config import (
    DATASET_PATH,
    LABEL_COLUMN,
    ID_COLUMN,
    TIME_COLUMN,
    NUMERIC_FEATURES,
    CATEGORICAL_FEATURES,
    TRAIN_RATIO,
    VALIDATION_RATIO,
    WEIGHT_COLUMN,
    ALLOWED_SOURCE
)


def load_dataset(spark):

    df = (
        spark.read
        .format("delta")
        .load(str(DATASET_PATH))
    )

    invalid = df.filter(
        ~F.col("_source_system").eqNullSafe(
            F.lit(ALLOWED_SOURCE)
        )
        |
        ~F.col("_is_synthetic").eqNullSafe(
            F.lit(False)
        )
    ).count()

    assert invalid == 0, "Invalid ML sources"

    df = df.select(
        ID_COLUMN,
        TIME_COLUMN,
        LABEL_COLUMN,
        *NUMERIC_FEATURES,
        *CATEGORICAL_FEATURES
    )

    df = df.withColumn(
        LABEL_COLUMN,
        F.col(LABEL_COLUMN).cast("double")
    )

    for column in NUMERIC_FEATURES:

        df = df.withColumn(
            column,
            F.col(column).cast("double")
        )

    assert df.filter(
        F.col(TIME_COLUMN).isNull()
    ).count() == 0

    assert df.filter(
        F.col(LABEL_COLUMN).isNull()
        | ~F.col(LABEL_COLUMN).isin(0.0, 1.0)
    ).count() == 0

    assert df.filter(
        F.col(ID_COLUMN).isNull()
    ).count() == 0

    assert df.count() == df.select(
        ID_COLUMN
    ).distinct().count()

    return df


def temporal_split(df):

    timestamps = df.select(
        F.unix_timestamp(
            TIME_COLUMN
        ).alias("_split_timestamp")
    )

    train_cutoff, validation_cutoff = (
        timestamps.approxQuantile(
            "_split_timestamp",
            [
                TRAIN_RATIO,
                TRAIN_RATIO + VALIDATION_RATIO
            ],
            0.001
        )
    )

    timestamp = F.unix_timestamp(TIME_COLUMN)

    train = df.filter(
        timestamp < train_cutoff
    )

    validation = df.filter(
        (timestamp >= train_cutoff)
        & (timestamp < validation_cutoff)
    )

    test = df.filter(
        timestamp >= validation_cutoff
    )

    return train, validation, test


def add_class_weights(train):

    distribution = {
        row[LABEL_COLUMN]: row["count"]
        for row in train.groupBy(
            LABEL_COLUMN
        ).count().collect()
    }

    assert set(distribution) == {0.0, 1.0}

    total = sum(distribution.values())

    weight_0 = total / (
        2 * distribution[0.0]
    )

    weight_1 = total / (
        2 * distribution[1.0]
    )

    print(f"Class 0 weight: {weight_0:.4f}")
    print(f"Class 1 weight: {weight_1:.4f}")

    return train.withColumn(
        WEIGHT_COLUMN,
        F.when(
            F.col(LABEL_COLUMN) == 1.0,
            F.lit(weight_1)
        ).otherwise(
            F.lit(weight_0)
        )
    )


def describe_split(df, name):

    print(f"\n========== {name} ==========")

    df.agg(
        F.count("*").alias("records"),
        F.min(TIME_COLUMN).alias("start_date"),
        F.max(TIME_COLUMN).alias("end_date"),
        F.round(
            F.avg(LABEL_COLUMN) * 100,
            2
        ).alias("late_rate")
    ).show(truncate=False)

    df.groupBy(
        LABEL_COLUMN
    ).count().orderBy(
        LABEL_COLUMN
    ).show()

    assert df.select(
        LABEL_COLUMN
    ).distinct().count() == 2


def main():

    spark = create_spark_session(
        "SupplyChain-ML-Preparation"
    )

    try:

        df = load_dataset(spark).cache()

        total = df.count()

        train, validation, test = temporal_split(df)

        train = train.cache()
        validation = validation.cache()
        test = test.cache()

        train_count = train.count()
        validation_count = validation.count()
        test_count = test.count()

        assert total == (
            train_count
            + validation_count
            + test_count
        )

        describe_split(train, "TRAIN")
        describe_split(validation, "VALIDATION")
        describe_split(test, "TEST")

        weighted_train = add_class_weights(train)

        weighted_train.groupBy(
            LABEL_COLUMN,
            WEIGHT_COLUMN
        ).count().show()

        print("\n========== FINAL REPORT ==========")

        print(f"Total records : {total}")
        print(f"Train records : {train_count}")
        print(f"Validation    : {validation_count}")
        print(f"Test records  : {test_count}")

        print(
            f"Features      : "
            f"{len(NUMERIC_FEATURES) + len(CATEGORICAL_FEATURES)}"
        )

        print("\nML DATA PREPARATION: SUCCESS")

    finally:

        spark.stop()


if __name__ == "__main__":
    main()
