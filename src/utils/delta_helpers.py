from pyspark.sql import SparkSession, DataFrame
from delta.tables import DeltaTable
import logging

logger = logging.getLogger(__name__)


def upsert_delta(
    spark: SparkSession,
    source_df: DataFrame,
    target_path: str,
    merge_key: str,
) -> None:
    """Merge source dataframe into a Delta table, inserting or updating on merge_key."""
    if DeltaTable.isDeltaTable(spark, target_path):
        (
            DeltaTable.forPath(spark, target_path)
            .alias("target")
            .merge(source_df.alias("source"), f"target.{merge_key} = source.{merge_key}")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
        logger.info(f"Upserted into existing Delta table at {target_path}")
    else:
        source_df.write.format("delta").mode("overwrite").save(target_path)
        logger.info(f"Created new Delta table at {target_path}")


def optimize_delta(spark: SparkSession, table_path: str, zorder_col: str = None) -> None:
    """Run OPTIMIZE and optional Z-ORDER on a Delta table to improve query performance."""
    sql = f"OPTIMIZE delta.`{table_path}`"
    if zorder_col:
        sql += f" ZORDER BY ({zorder_col})"
    spark.sql(sql)
    logger.info(f"Optimized {table_path}" + (f" Z-ORDER BY {zorder_col}" if zorder_col else ""))


def vacuum_delta(spark: SparkSession, table_path: str, retain_hours: int = 168) -> None:
    spark.sql(f"VACUUM delta.`{table_path}` RETAIN {retain_hours} HOURS")
    logger.info(f"Vacuumed {table_path}, retaining {retain_hours}h of history")
