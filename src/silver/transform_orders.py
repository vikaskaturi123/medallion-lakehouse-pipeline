"""
Silver Layer — Orders cleansing and validation.
Casts types, filters invalid records, enforces business rules, and upserts into Delta.
"""
import logging
from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    col, trim, upper, to_timestamp, current_timestamp,
)
from pyspark.sql.types import LongType, DoubleType
from src.utils.spark_session import get_spark_session
from src.utils.delta_helpers import upsert_delta

logger = logging.getLogger(__name__)

BRONZE_PATH = "data/bronze/orders"
SILVER_PATH = "data/silver/orders"

VALID_STATUSES = {"COMPLETED", "PENDING", "CANCELLED", "REFUNDED"}


def clean(df: DataFrame) -> DataFrame:
    return (
        df
        .filter(col("order_id").isNotNull() & col("customer_id").isNotNull())
        .withColumn("order_id",      col("order_id").cast(LongType()))
        .withColumn("customer_id",   col("customer_id").cast(LongType()))
        .withColumn("order_amount",  col("order_amount").cast(DoubleType()))
        .withColumn("order_date",    to_timestamp(col("order_date"), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("status",        upper(trim(col("status"))))
        .withColumn("payment_method", upper(trim(col("payment_method"))))
        # Drop records with negative/zero amounts or unknown statuses
        .filter(col("order_amount") > 0)
        .filter(col("status").isin(VALID_STATUSES))
        .dropDuplicates(["order_id"])
        .withColumn("_silver_processed_at", current_timestamp())
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    spark = get_spark_session("silver-orders")

    bronze_df = spark.read.format("delta").load(BRONZE_PATH)
    silver_df = clean(bronze_df)

    upsert_delta(spark, silver_df, SILVER_PATH, merge_key="order_id")
    logger.info(f"Silver orders written: {silver_df.count():,} records")
    spark.stop()
