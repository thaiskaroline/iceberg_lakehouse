"""
Silver Layer Transformation — Bronze → Cleaned & Enriched Iceberg Table.

The Silver layer cleans, deduplicates, and enriches raw Bronze data.

Key Iceberg features demonstrated:
  - Schema Evolution: adding and renaming columns after table creation
  - MERGE INTO: upsert semantics for idempotent pipeline runs
  - Partition Evolution: migrating from day to day+location partitioning

Usage:
    python src/transformations/silver_transform.py
"""

from pathlib import Path

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from loguru import logger

import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from src.utils.spark_session import get_spark_session, ensure_databases


# ── Table DDL ────────────────────────────────────────────────────────────────

CREATE_SILVER_TABLE = """
CREATE TABLE IF NOT EXISTS lakehouse.silver.energy_readings (
    reading_id      STRING    NOT NULL COMMENT 'Deduplication key',
    device_id       STRING    NOT NULL,
    location        STRING    NOT NULL,
    energy_kwh      DOUBLE    NOT NULL,
    voltage         DOUBLE,
    power_factor    DOUBLE,
    is_anomaly      BOOLEAN   NOT NULL COMMENT 'True if reading is a statistical outlier',
    event_timestamp TIMESTAMP NOT NULL,
    ingestion_date  DATE      NOT NULL,
    _processed_at   TIMESTAMP NOT NULL COMMENT 'Silver processing timestamp'
)
USING iceberg
COMMENT 'Silver layer: cleaned and deduplicated energy readings.'
PARTITIONED BY (
    days(event_timestamp),
    location
)
TBLPROPERTIES (
    'write.format.default'            = 'parquet',
    'write.parquet.compression-codec' = 'snappy',
    'write.merge.mode'                = 'merge-on-read',
    'write.update.mode'               = 'merge-on-read',
    'write.delete.mode'               = 'merge-on-read',
    'history.expire.min-snapshots-to-keep' = '5'
)
"""


# ── Transformations ───────────────────────────────────────────────────────────

def clean_bronze(df: DataFrame) -> DataFrame:
    """
    Apply data quality rules to Bronze data.

    Rules:
    - Remove records with null reading_id or device_id
    - Remove records with non-positive energy_kwh
    - Remove records with voltage outside [100V, 150V] (Brazilian spec)
    - Flag anomalies: energy_kwh > 3 standard deviations from mean
    """
    logger.info("Cleaning Bronze data...")

    # Basic null and range filters
    cleaned = df.filter(
        F.col("reading_id").isNotNull() &
        F.col("device_id").isNotNull() &
        (F.col("energy_kwh") > 0) &
        F.col("voltage").between(100, 150)
    )

    # Compute per-device energy stats for anomaly detection
    device_stats = cleaned.groupBy("device_id").agg(
        F.mean("energy_kwh").alias("mean_kwh"),
        F.stddev("energy_kwh").alias("stddev_kwh"),
    )

    # Join stats back and flag anomalies (> 3σ)
    with_stats = cleaned.join(device_stats, on="device_id", how="left")
    with_anomaly = with_stats.withColumn(
        "is_anomaly",
        F.when(
            F.col("energy_kwh") > (F.col("mean_kwh") + 3 * F.col("stddev_kwh")),
            F.lit(True),
        ).otherwise(F.lit(False)),
    )

    result = with_anomaly.drop("mean_kwh", "stddev_kwh", "_source_file", "_ingested_at")
    result = result.withColumn("_processed_at", F.current_timestamp())

    removed = df.count() - cleaned.count()
    logger.info(f"Records after cleaning: {result.count():,} (removed {removed:,} invalid)")
    return result


def deduplicate(df: DataFrame) -> DataFrame:
    """
    Remove duplicate readings by keeping the latest ingestion per reading_id.

    In production pipelines, the same reading_id can arrive multiple times
    due to at-least-once delivery from IoT brokers.
    """
    from pyspark.sql.window import Window

    window = Window.partitionBy("reading_id").orderBy(F.col("_processed_at").desc())
    deduped = df.withColumn("_rank", F.row_number().over(window)) \
                .filter(F.col("_rank") == 1) \
                .drop("_rank")

    logger.info(f"After deduplication: {deduped.count():,} records")
    return deduped


# ── Schema Evolution ──────────────────────────────────────────────────────────

def demonstrate_schema_evolution(spark: SparkSession) -> None:
    """
    Demonstrate Iceberg's non-breaking schema evolution.

    Scenario: After initial deployment, the business requests:
    1. A new column: `renewable_pct` (% of energy from renewable sources)
    2. Rename `is_anomaly` → `quality_flag` for clarity

    In traditional Parquet/Hive, this would require rewriting all files.
    With Iceberg, it's metadata-only operations — instant and backward-compatible.
    """
    logger.info("\n── Schema Evolution Demo ─────────────────────────────────")

    # Step 1: Show current schema
    logger.info("Schema BEFORE evolution:")
    spark.sql("DESCRIBE TABLE lakehouse.silver.energy_readings").show(truncate=False)

    # Step 2: Add a new nullable column (no data rewrite needed)
    logger.info("Adding column: renewable_pct ...")
    spark.sql("""
        ALTER TABLE lakehouse.silver.energy_readings
        ADD COLUMN renewable_pct DOUBLE
        COMMENT 'Estimated percentage of energy from renewable sources (0.0-1.0)'
        AFTER power_factor
    """)

    # Step 3: Rename a column (backward-compatible; old readers still work)
    logger.info("Renaming column: is_anomaly → quality_flag ...")
    spark.sql("""
        ALTER TABLE lakehouse.silver.energy_readings
        RENAME COLUMN is_anomaly TO quality_flag
    """)

    logger.info("Schema AFTER evolution:")
    spark.sql("DESCRIBE TABLE lakehouse.silver.energy_readings").show(truncate=False)

    logger.success(
        "Schema evolution complete. Existing Parquet files were NOT rewritten.\n"
        "Old readers see NULL for 'renewable_pct' and still know 'is_anomaly'."
    )


# ── Partition Evolution ───────────────────────────────────────────────────────

def demonstrate_partition_evolution(spark: SparkSession) -> None:
    """
    Demonstrate Iceberg's non-destructive partition evolution.

    Scenario: The Silver table was originally partitioned only by day.
    After 30 days we realize queries always filter by location too.

    With Delta Lake: you'd need to rewrite the entire table.
    With Iceberg: one DDL statement, no data movement.

    Note: For this demo we add 'hour' partitioning to existing 'days + location'.
    Old partitions remain intact; new writes use the new strategy.
    """
    logger.info("\n── Partition Evolution Demo ──────────────────────────────")

    logger.info("Partitions BEFORE evolution:")
    spark.sql("""
        SELECT partition, record_count, file_count
        FROM lakehouse.silver.energy_readings.partitions
        ORDER BY partition DESC
        LIMIT 5
    """).show(truncate=False)

    # Add hour-level partitioning alongside existing day+location
    # Old data retains its old partition strategy (no rewrite!)
    logger.info("Adding hour(event_timestamp) partition field ...")
    spark.sql("""
        ALTER TABLE lakehouse.silver.energy_readings
        ADD PARTITION FIELD hours(event_timestamp)
    """)

    logger.success(
        "Partition evolution complete.\n"
        "New writes will be partitioned by (day, location, hour).\n"
        "Existing files keep their original (day, location) partition layout."
    )


# ── MERGE INTO (Upsert) ───────────────────────────────────────────────────────

def upsert_to_silver(spark: SparkSession, new_df: DataFrame) -> None:
    """
    Upsert new/updated records into Silver using Iceberg's MERGE INTO.

    MERGE INTO enables idempotent pipeline runs:
    - If reading_id already exists → UPDATE the row
    - If reading_id is new → INSERT the row

    This is far more efficient than DELETE+INSERT or full overwrites.
    """
    new_df.createOrReplaceTempView("silver_staging")

    spark.sql("""
        MERGE INTO lakehouse.silver.energy_readings AS target
        USING silver_staging AS source
        ON target.reading_id = source.reading_id
        WHEN MATCHED THEN
            UPDATE SET
                target.energy_kwh      = source.energy_kwh,
                target.voltage         = source.voltage,
                target.power_factor    = source.power_factor,
                target.quality_flag    = source.quality_flag,
                target._processed_at   = source._processed_at
        WHEN NOT MATCHED THEN
            INSERT (
                reading_id, device_id, location, energy_kwh, voltage,
                power_factor, quality_flag, event_timestamp,
                ingestion_date, _processed_at
            )
            VALUES (
                source.reading_id, source.device_id, source.location,
                source.energy_kwh, source.voltage, source.power_factor,
                source.quality_flag, source.event_timestamp,
                source.ingestion_date, source._processed_at
            )
    """)

    count = spark.table("lakehouse.silver.energy_readings").count()
    logger.success(f"Silver MERGE complete. Total records: {count:,}")


# ── Entry Point ───────────────────────────────────────────────────────────────

def run() -> None:
    spark = get_spark_session("Silver-Transform")
    ensure_databases(spark)

    # 1. Create Silver table
    spark.sql(CREATE_SILVER_TABLE)
    logger.success("Silver table ready: lakehouse.silver.energy_readings")

    # 2. Read Bronze
    bronze_df = spark.table("lakehouse.bronze.energy_raw")
    logger.info(f"Bronze records available: {bronze_df.count():,}")

    # 3. Clean + deduplicate
    cleaned_df = clean_bronze(bronze_df)
    silver_df = deduplicate(cleaned_df)

    # 4. Upsert into Silver (idempotent)
    upsert_to_silver(spark, silver_df)

    # 5. Demonstrate Schema Evolution
    demonstrate_schema_evolution(spark)

    # 6. Demonstrate Partition Evolution
    demonstrate_partition_evolution(spark)

    spark.stop()


if __name__ == "__main__":
    run()
