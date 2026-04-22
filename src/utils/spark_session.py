from pyspark.sql import SparkSession


def get_spark_session(app_name: str, delta_enabled: bool = True) -> SparkSession:
    builder = SparkSession.builder.appName(app_name)

    if delta_enabled:
        builder = (
            builder
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        )

    return builder.getOrCreate()
