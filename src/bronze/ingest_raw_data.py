"""
Bronze Layer — Raw ingestion.
Reads CSV/JSON from source, appends metadata columns, writes to Delta without transformations.
Schema evolution is enabled so new source fields are captured automatically.
"""
import logging
from pyspark.sql.functions import current_timestamp, input_file_name, lit
from src.utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)

BRONZE_PATH = "data/bronze"

SOURCES = [
    {"name": "customers", "path": "data/raw/customers/*.csv", "format": "csv"},
    {"name": "orders",    "path": "data/raw/orders/*.csv",    "format": "csv"},
    {"name": "events",    "path": "data/raw/events/*.json",   "format": "json"},
]


def ingest(spark, source: dict) -> int:
    name = source["name"]
    logger.info(f"Ingesting {name} → Bronze")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .option("multiLine", "true")
        .format(source["format"])
        .load(source["path"])
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", input_file_name())
        .withColumn("_source_name", lit(name))
    )

    (
        df.write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(f"{BRONZE_PATH}/{name}")
    )

    count = spark.read.format("delta").load(f"{BRONZE_PATH}/{name}").count()
    logger.info(f"Bronze {name}: {count:,} total records")
    return count


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    spark = get_spark_session("bronze-ingestion")
    for source in SOURCES:
        ingest(spark, source)
    spark.stop()
