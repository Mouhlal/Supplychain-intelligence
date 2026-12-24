from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip

from processing.streaming.config import KAFKA_PACKAGE


def create_streaming_spark_session(
    app_name="SupplyChainStreaming"
):

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
    )

    spark = configure_spark_with_delta_pip(
        builder,
        extra_packages=[KAFKA_PACKAGE]
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark