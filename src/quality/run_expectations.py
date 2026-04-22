"""
Data Quality — Great Expectations checks on Silver layer tables.
Raises RuntimeError if any expectation fails, halting downstream Gold writes.
"""
import logging
from pyspark.sql import SparkSession
import great_expectations as gx
from great_expectations.dataset import SparkDFDataset

logger = logging.getLogger(__name__)


def validate_customers(spark: SparkSession, silver_path: str) -> None:
    df = spark.read.format("delta").load(f"{silver_path}/customers")
    dataset = SparkDFDataset(df)

    results = {
        "customer_id not null":      dataset.expect_column_values_to_not_be_null("customer_id"),
        "email not null":            dataset.expect_column_values_to_not_be_null("email"),
        "email format":              dataset.expect_column_values_to_match_regex("email", r"[^@]+@[^@]+\.[^@]+"),
        "country_code length":       dataset.expect_column_value_lengths_to_be_between("country_code", min_value=2, max_value=3),
        "no duplicate customer_id":  dataset.expect_column_values_to_be_unique("customer_id"),
    }

    _assert_all_pass(results, "customers")


def validate_orders(spark: SparkSession, silver_path: str) -> None:
    df = spark.read.format("delta").load(f"{silver_path}/orders")
    dataset = SparkDFDataset(df)

    results = {
        "order_id not null":       dataset.expect_column_values_to_not_be_null("order_id"),
        "customer_id not null":    dataset.expect_column_values_to_not_be_null("customer_id"),
        "order_amount positive":   dataset.expect_column_values_to_be_between("order_amount", min_value=0.01),
        "valid status":            dataset.expect_column_values_to_be_in_set(
                                       "status", ["COMPLETED", "PENDING", "CANCELLED", "REFUNDED"]
                                   ),
        "no duplicate order_id":   dataset.expect_column_values_to_be_unique("order_id"),
    }

    _assert_all_pass(results, "orders")


def _assert_all_pass(results: dict, table: str) -> None:
    failures = [name for name, r in results.items() if not r["success"]]
    if failures:
        raise RuntimeError(f"Data quality FAILED for {table}: {failures}")
    logger.info(f"All quality checks PASSED for {table}")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    from src.utils.spark_session import get_spark_session

    spark = get_spark_session("data-quality")
    validate_customers(spark, "data/silver")
    validate_orders(spark, "data/silver")
    spark.stop()
