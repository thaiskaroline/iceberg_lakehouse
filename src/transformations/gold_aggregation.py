"""
Gold Layer Aggregation — Silver → Business-Level Aggregates.

The Gold layer produces analytics-ready, aggregated views
consumed directly by dashboards and reports.

Iceberg features demonstrated:
  - Dynamic overwrite partitions (replace only changed partitions)
  - Table properties for performance tuning

Usage:
    python src/transformations/gold_aggregation.py
"""

from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from loguru import logger

import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from src.utils.spark_session import get_spark_session, ensure_databases


CREATE_GOLD_TABLE = """
CREATE TABLE IF NOT EXISTS lakehouse.gold.energy_daily_summary (
    report_date      DATE      NOT NULL COMMENT 'Summary date',
    location         STRING    NOT NULL COMMENT 'City or region',
    device_count     BIGINT    NOT NULL COMMENT 'Number of distinct devices reporting',
    reading_count    BIGINT    NOT NULL COMMENT 'Total readings on this date',
    total_kwh        DOUBLE    NOT NULL COMMENT 'Total energy consumed (kWh)',
    avg_kwh          DOUBLE    NOT NULL COMMENT 'Average energy per reading (kWh)',
    peak_kwh         DOUBLE    NOT NULL COMMENT 'Maximum single reading (kWh)',
    avg_voltage      DOUBLE             COMMENT 'Average voltage reading',
    avg_power_factor DOUBLE             COMMENT 'Average power factor',
    anomaly_count    BIGINT    NOT NULL COMMENT 'Number of anomalous readings',
    anomaly_rate_pct DOUBLE    NOT NULL COMMENT 'Anomaly rate as percentage',
    _updated_at      TIMESTAMP NOT NULL COMMENT 'Last time this partition was updated'
)
USING iceberg
COMMENT 'Gold layer: daily energy consumption summary by location.'
PARTITIONED BY (report_date)
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'zstd',
    'write.distribution-mode'         = 'hash',
    'history.expire.min-snapshots-to-keep' = '3'
)
"""


def aggregate_to_gold(spark: SparkSession) -> DataFrame:
    """
    Aggregate Silver records into daily summaries by location.

    Note: After schema evolution in Silver, 'quality_flag' replaced 'is_anomaly'.
    The aggregation adapts seamlessly — no code changes needed for Iceberg itself.
    """
    logger.info("Aggregating Silver → Gold...")

    silver_df = spark.table("lakehouse.silver.energy_readings")

    gold_df = silver_df.groupBy(
        F.to_date("event_timestamp").alias("report_date"),
        "location",
    ).agg(
        F.countDistinct("device_id").alias("device_count"),
        F.count("*").alias("reading_count"),
        F.round(F.sum("energy_kwh"), 4).alias("total_kwh"),
        F.round(F.avg("energy_kwh"), 4).alias("avg_kwh"),
        F.round(F.max("energy_kwh"), 4).alias("peak_kwh"),
        F.round(F.avg("voltage"), 2).alias("avg_voltage"),
        F.round(F.avg("power_factor"), 4).alias("avg_power_factor"),
        # quality_flag was renamed from is_anomaly via Schema Evolution
        F.sum(F.when(F.col("quality_flag"), 1).otherwise(0)).alias("anomaly_count"),
        F.round(
            F.sum(F.when(F.col("quality_flag"), 1).otherwise(0)) * 100.0 / F.count("*"),
            2
        ).alias("anomaly_rate_pct"),
        F.current_timestamp().alias("_updated_at"),
    )

    logger.info(f"Gold rows generated: {gold_df.count():,}")
    return gold_df


def write_gold(spark: SparkSession, gold_df: DataFrame) -> None:
    """
    Write Gold aggregates using Iceberg's dynamic overwrite.

    Dynamic overwrite replaces only the partitions present in the new data,
    leaving other partitions untouched. This makes incremental Gold refreshes
    efficient and safe — no risk of wiping historical data.
    """
    logger.info("Writing Gold table with dynamic partition overwrite...")

    gold_df.writeTo("lakehouse.gold.energy_daily_summary") \
           .option("write.wap.enabled", "false") \
           .overwritePartitions()

    count = spark.table("lakehouse.gold.energy_daily_summary").count()
    logger.success(f"Gold table refreshed. Total rows: {count:,}")


def preview_gold(spark: SparkSession) -> None:
    """Display a sample of the Gold output."""
    logger.info("\n── Gold Layer Preview ────────────────────────────────────")
    spark.sql("""
        SELECT
            report_date,
            location,
            device_count,
            reading_count,
            ROUND(total_kwh, 2)        AS total_kwh,
            ROUND(avg_kwh, 4)          AS avg_kwh,
            anomaly_count,
            anomaly_rate_pct
        FROM lakehouse.gold.energy_daily_summary
        ORDER BY report_date DESC, total_kwh DESC
        LIMIT 10
    """).show(truncate=False)


def run() -> None:
    spark = get_spark_session("Gold-Aggregation")
    ensure_databases(spark)

    spark.sql(CREATE_GOLD_TABLE)
    logger.success("Gold table ready: lakehouse.gold.energy_daily_summary")

    gold_df = aggregate_to_gold(spark)
    write_gold(spark, gold_df)
    preview_gold(spark)

    spark.stop()


if __name__ == "__main__":
    run()
