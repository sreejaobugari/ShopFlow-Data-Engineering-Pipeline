from pyspark.sql import SparkSession
from delta import configure_spark_with_delta_pip


def create_spark_session(app_name):

    builder = (
        SparkSession.builder
        .master("local[2]")
        .appName(app_name)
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
        extra_packages=[
            "org.postgresql:postgresql:42.7.4"
        ]
    ).getOrCreate()

    return spark