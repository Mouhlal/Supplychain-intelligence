
from pyspark.ml import Pipeline

from pyspark.ml.feature import (
    Imputer,
    StringIndexer,
    OneHotEncoder,
    VectorAssembler,
    StandardScaler
)

from pyspark.ml.classification import (
    LogisticRegression,
    RandomForestClassifier,
    GBTClassifier
)

from processing.ml.config import (
    NUMERIC_FEATURES,
    CATEGORICAL_FEATURES,
    LABEL_COLUMN,
    WEIGHT_COLUMN,
    RANDOM_SEED
)


def build_pipeline(model_name):

    imputed_columns = [
        f"{column}_imputed"
        for column in NUMERIC_FEATURES
    ]

    indexed_columns = [
        f"{column}_indexed"
        for column in CATEGORICAL_FEATURES
    ]

    encoded_columns = [
        f"{column}_encoded"
        for column in CATEGORICAL_FEATURES
    ]

    imputer = Imputer(
        inputCols=NUMERIC_FEATURES,
        outputCols=imputed_columns,
        strategy="median"
    )

    indexers = [
        StringIndexer(
            inputCol=column,
            outputCol=indexed,
            handleInvalid="keep"
        )
        for column, indexed in zip(
            CATEGORICAL_FEATURES,
            indexed_columns
        )
    ]

    encoder = OneHotEncoder(
        inputCols=indexed_columns,
        outputCols=encoded_columns,
        handleInvalid="keep",
        dropLast=False
    )

    assembler = VectorAssembler(
        inputCols=(
            imputed_columns + encoded_columns
        ),
        outputCol="features",
        handleInvalid="error"
    )

    stages = [
        imputer,
        *indexers,
        encoder,
        assembler
    ]

    common_params = {
        "labelCol": LABEL_COLUMN,
        "weightCol": WEIGHT_COLUMN,
        "featuresCol": "features"
    }

    if model_name == "logistic_regression":

        scaler = StandardScaler(
            inputCol="features",
            outputCol="scaled_features",
            withMean=False,
            withStd=True
        )

        stages.append(scaler)

        classifier = LogisticRegression(
            labelCol=LABEL_COLUMN,
            weightCol=WEIGHT_COLUMN,
            featuresCol="scaled_features",
            maxIter=50,
            regParam=0.01,
            elasticNetParam=0.0,
            standardization=False
        )

    elif model_name == "random_forest":

        classifier = RandomForestClassifier(
            **common_params,
            numTrees=50,
            maxDepth=6,
            maxBins=32,
            seed=RANDOM_SEED
        )

    elif model_name == "gradient_boosted_trees":

        classifier = GBTClassifier(
            **common_params,
            maxIter=30,
            maxDepth=4,
            maxBins=32,
            stepSize=0.1,
            seed=RANDOM_SEED
        )

    else:

        raise ValueError(
            f"Unknown model: {model_name}"
        )

    stages.append(classifier)

    return Pipeline(stages=stages)
