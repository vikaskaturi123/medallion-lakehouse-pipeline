"""
Gold Layer — Customer 360 view.
Joins customers with their order history and derives a customer segment
(Platinum / Gold / Silver / Bronze) based on lifetime value.
Consumed by BI dashboards, ML churn models, and personalisation engines.
"""
import logging
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import (
    col, count, sum as _sum, avg, max as _max, min as _min,
    round as _round, when, current_timestamp,
)
from src.utils.spark_session import get_spark_session
from src.utils.delta_helpers import optimize_delta

logger = logging.getLogger(__name__)

SILVER_CUSTOMERS = "data/silver/customers"
SILVER_ORDERS    = "data/silver/orders"
GOLD_PATH        = "data/gold/customer_360"


def build(spark: SparkSession) -> DataFrame:
    customers = spark.read.format("delta").load(SILVER_CUSTOMERS)
    orders    = spark.read.format("delta").load(SILVER_ORDERS)

    order_metrics = (
        orders
        .filter(col("status") == "COMPLETED")
        .groupBy("customer_id")
        .agg(
            count("order_id")               .alias("total_orders"),
            _round(_sum("order_amount"), 2) .alias("lifetime_value"),
            _round(avg("order_amount"), 2)  .alias("avg_order_value"),
            _max("order_date")              .alias("last_order_date"),
            _min("order_date")              .alias("first_order_date"),
        )
    )

    return (
        customers
        .join(order_metrics, "customer_id", "left")
        .withColumn(
            "customer_segment",
            when(col("lifetime_value") >= 10_000, "Platinum")
            .when(col("lifetime_value") >= 5_000,  "Gold")
            .when(col("lifetime_value") >= 1_000,  "Silver")
            .otherwise("Bronze"),
        )
        .withColumn("_gold_processed_at", current_timestamp())
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    spark = get_spark_session("gold-customer-360")

    df = build(spark)
    df.write.format("delta").mode("overwrite").save(GOLD_PATH)

    optimize_delta(spark, GOLD_PATH, zorder_col="customer_id")
    logger.info(f"Gold customer_360: {df.count():,} records written")
    spark.stop()
