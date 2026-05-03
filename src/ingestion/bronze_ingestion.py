"""
Bronze Layer Ingestion — Raw Data → Apache Iceberg Table.

The Bronze layer stores data in its raw form with minimal transformation.
Key Iceberg features demonstrated here:
  - Table creation with hidden partitioning
  - Append writes with snapshot isolation
  - Schema definition with proper Iceberg types
  - Reading snapshot history

Usage:
    python src/ingestion/bronze_ingestion.py
"""

from pathlib import Path
from datetime import datetime

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField,
    StringType, DoubleType, TimestampType, DateType,
)
from loguru import logger

import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from src.utils.spark_session import get_spark_session, ensure_databases


# ── Schema ──────────────────────────────────────────────────────────────────

BRONZE_SCHEMA = StructType([
    StructField("reading_id",       StringType(),    nullable=False),
    StructField("device_id",        StringType(),    nullable=False),
    StructField("location",         StringType(),    nullable=True),
    StructField("energy_kwh",       DoubleType(),    nullable=True),
    StructField("voltage",          DoubleType(),    nullable=True),
    StructField("power_factor",     DoubleType(),    nullable=True),
    StructField("event_timestamp",  TimestampType(), nullable=False),
    StructField("ingestion_date",   DateType(),      nullable=False),
    # Bronze-specific audit columns
    StructField("_source_file",     StringType(),    nullable=True),
    StructField("_ingested_at",     TimestampType(), nullable=False),
])


# ── Table DDL ────────────────────────────────────────────────────────────────

CREATE_BRONZE_TABLE = """
CREATE TABLE IF NOT EXISTS lakehouse.bronze.energy_raw (
    reading_id      STRING  NOT NULL COMMENT 'Unique reading identifier (UUID)',
    device_id       STRING  NOT NULL COMMENT 'IoT device identifier',
    location        STRING           COMMENT 'City or region of the device',
    energy_kwh      DOUBLE           COMMENT 'Energy consumed in kWh',
    voltage         DOUBLE           COMMENT 'Voltage reading in Volts',
    power_factor    DOUBLE           COMMENT 'Power factor between 0 and 1',
    event_timestamp TIMESTAMP NOT NULL COMMENT 'When the reading was taken by the device',
    ingestion_date  DATE      NOT NULL COMMENT 'Partition key — date portion of event_timestamp',
    _source_file    STRING           COMMENT 'Source file path for lineage',
    _ingested_at    TIMESTAMP NOT NULL COMMENT 'When the record was ingested into the lakehouse'
)
USING iceberg
COMMENT 'Bronze layer: raw EnergyWatch IoT readings. Append-only, no transformations.'
PARTITIONED BY (
    days(event_timestamp)
)
TBLPROPERTIES (
    'write.format.default' = 'parquet',
    'write.parquet.compression-codec' = 'snappy',
    'write.metadata.metrics.default' = 'truncate(16)',
    'history.expire.min-snapshots-to-keep' = '10'
)
"""


# ── Ingestion Functions ───────────────────────────────────────────────────────

def read_source_parquet(spark: SparkSession, source_path: Path) -> DataFrame:
    """Read raw Parquet file from the landing zone."""
    logger.info(f"Reading source file: {source_path}")
    df = spark.read.parquet(str(source_path))
    logger.info(f"Source records: {df.count():,} | Partitions: {df.rdd.getNumPartitions()}")
    return df


def add_bronze_metadata(df: DataFrame, source_file: str) -> DataFrame:
    """
    Enrich raw records with Bronze-layer audit columns.

    _source_file: enables lineage tracing back to the raw file
    _ingested_at: enables time-based debugging of ingestion runs
    """
    return df.withColumn("_source_file", F.lit(source_file)) \
             .withColumn("_ingested_at", F.current_timestamp())


def create_bronze_table(spark: SparkSession) -> None:
    """Create the Iceberg Bronze table if it doesn't exist."""
    spark.sql(CREATE_BRONZE_TABLE)
    logger.success("Bronze table ready: lakehouse.bronze.energy_raw")


def ingest_to_bronze(spark: SparkSession, df: DataFrame) -> None:
    """
    Append enriched records to the Bronze Iceberg table.

    Iceberg guarantees:
    - Atomic commit: either all records land or none do
    - A new snapshot is created, enabling time travel to this exact point
    - Hidden partitioning routes records to the correct partition files
      without requiring 'ingestion_date' to be specified in the write
    """
    logger.info("Writing to Bronze Iceberg table...")

    df.writeTo("lakehouse.bronze.energy_raw") \
      .option("write-audit-publish", "true") \
      .append()

    logger.success("Bronze ingestion complete.")


def print_snapshot_history(spark: SparkSession) -> None:
    """
    Display the Iceberg snapshot history for the Bronze table.

    Each successful write creates a new snapshot. This is the foundation
    of time travel — you can query any snapshot by its ID or timestamp.
    """
    logger.info("\n── Snapshot History (Bronze) ──────────────────────────────")
    spark.sql("""
        SELECT
            snapshot_id,
            committed_at,
            operation,
            summary['added-records']    AS added_records,
            summary['total-records']    AS total_records,
            summary['added-files-size'] AS added_bytes
        FROM lakehouse.bronze.energy_raw.snapshots
        ORDER BY committed_at DESC
        LIMIT 10
    """).show(truncate=False)


def print_partition_stats(spark: SparkSession) -> None:
    """Show partition distribution — proves hidden partitioning is working."""
    logger.info("\n── Partition Stats (Bronze) ───────────────────────────────")
    spark.sql("""
        SELECT
            partition,
            record_count,
            file_count,
            ROUND(total_size / 1048576.0, 2) AS size_mb
        FROM lakehouse.bronze.energy_raw.partitions
        ORDER BY partition DESC
        LIMIT 10
    """).show(truncate=False)


# ── Entry Point ───────────────────────────────────────────────────────────────

def run() -> None:
    spark = get_spark_session("Bronze-Ingestion")
    ensure_databases(spark)

    source_path = Path(__file__).parent.parent.parent / "data" / "raw" / "energy_readings.parquet"

    if not source_path.exists():
        logger.warning(
            f"Source file not found: {source_path}\n"
            "Run 'python scripts/generate_data.py' first."
        )
        return

    # 1. Create table
    create_bronze_table(spark)

    # 2. Read raw data
    raw_df = read_source_parquet(spark, source_path)

    # 3. Add audit columns
    enriched_df = add_bronze_metadata(raw_df, source_file=str(source_path))

    # 4. Ingest (append)
    ingest_to_bronze(spark, enriched_df)

    # 5. Verify
    count = spark.table("lakehouse.bronze.energy_raw").count()
    logger.success(f"Total records in Bronze: {count:,}")

    # 6. Metadata inspection
    print_snapshot_history(spark)
    print_partition_stats(spark)

    spark.stop()


if __name__ == "__main__":
    run()
