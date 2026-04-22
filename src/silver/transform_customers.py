"""
Silver Layer — Customer cleansing and standardisation.
Applies PII normalisation, type casting, deduplication, and CDC upsert into Delta.
"""
import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, trim, lower, upper, regexp_replace,
    current_timestamp, coalesce, lit,
)
from pyspark.sql.types import LongType
from src.utils.spark_session import get_spark_session
from src.utils.delta_helpers import upsert_delta

logger = logging.getLogger(__name__)

BRONZE_PATH = "data/bronze/customers"
SILVER_PATH = "data/silver/customers"


def clean(df: DataFrame) -> DataFrame:
    return (
        df
        .filter(col("customer_id").isNotNull() & col("email").isNotNull())
        .withColumn("customer_id",  col("customer_id").cast(LongType()))
        .withColumn("email",        lower(trim(col("email"))))
        .withColumn("first_name",   trim(col("first_name")))
        .withColumn("last_name",    trim(col("last_name")))
        .withColumn("country_code", upper(trim(col("country_code"))))
        .withColumn("phone",        regexp_replace(col("phone"), r"[^\d]", ""))
        .withColumn("is_active",    coalesce(col("is_active"), lit(True)))
        .dropDuplicates(["customer_id"])
        .withColumn("_silver_processed_at", current_timestamp())
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    spark = get_spark_session("silver-customers")

    bronze_df = spark.read.format("delta").load(BRONZE_PATH)
    silver_df = clean(bronze_df)

    upsert_delta(spark, silver_df, SILVER_PATH, merge_key="customer_id")
    logger.info(f"Silver customers written: {silver_df.count():,} records")
    spark.stop()
