"""
Gold Layer — Daily revenue metrics.
Aggregates completed orders into daily revenue, order count, and unique customer metrics.
Consumed by Power BI / Tableau dashboards and finance reporting.
"""
import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, count, sum as _sum, avg, countDistinct,
    round as _round, to_date, current_timestamp,
)
from src.utils.spark_session import get_spark_session

logger = logging.getLogger(__name__)

SILVER_ORDERS = "data/silver/orders"
GOLD_PATH     = "data/gold/daily_revenue"


def build(spark: SparkSession) -> DataFrame:
    orders = spark.read.format("delta").load(SILVER_ORDERS)

    return (
        orders
        .filter(col("status") == "COMPLETED")
        .withColumn("order_date_day", to_date(col("order_date")))
        .groupBy("order_date_day")
        .agg(
            count("order_id")                    .alias("total_orders"),
            _round(_sum("order_amount"), 2)      .alias("total_revenue"),
            _round(avg("order_amount"), 2)       .alias("avg_order_value"),
            countDistinct("customer_id")         .alias("unique_customers"),
        )
        .orderBy("order_date_day")
        .withColumn("_gold_processed_at", current_timestamp())
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    spark = get_spark_session("gold-revenue-metrics")

    df = build(spark)
    df.write.format("delta").mode("overwrite").save(GOLD_PATH)
    logger.info(f"Gold daily_revenue: {df.count():,} records written")
    spark.stop()
