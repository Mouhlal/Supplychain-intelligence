
from pyspark.sql import SparkSession

from delta import configure_spark_with_delta_pip

from serving.postgres.config import JDBC_PACKAGE


def create_serving_spark_session():

    builder = (
        SparkSession.builder

        .appName("SupplyChain-PostgreSQL-Serving")

        .master("local[2]")

        .config(
            "spark.driver.memory", "2g"
        )

        .config(
            "spark.sql.shuffle.partitions", "4"
        )

        .config(
            "spark.sql.session.timeZone", "UTC"
        )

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
        extra_packages=[JDBC_PACKAGE]
    ).getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    return spark
