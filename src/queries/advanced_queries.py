"""
Advanced Apache Iceberg Queries.

This module is the centrepiece of the portfolio project.
It demonstrates the features that differentiate Iceberg from
traditional table formats — features that Netflix, Apple, and
LinkedIn rely on at petabyte scale.

Features demonstrated:
  1. Time Travel by timestamp
  2. Time Travel by snapshot ID
  3. Snapshot diff (what changed between two points in time)
  4. Row-level DELETE (GDPR compliance)
  5. Table metadata inspection (files, manifests, history)
  6. Incremental read (only new records since last snapshot)

Usage:
    python src/queries/advanced_queries.py
"""

from pathlib import Path
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from loguru import logger

import sys
sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from src.utils.spark_session import get_spark_session


# ── 1. Time Travel ────────────────────────────────────────────────────────────

def time_travel_by_timestamp(spark: SparkSession) -> None:
    """
    Query the Silver table as it existed 7 days ago.

    Use cases:
    - Reproduce a dashboard as it looked last week
    - Debug a pipeline regression
    - Audit data for a specific reporting period

    Iceberg stores immutable snapshots; reading old data is instantaneous
    — no backup restoration required.
    """
    logger.info("\n━━ 1. Time Travel by Timestamp ━━━━━━━━━━━━━━━━━━━━━━━━━━━")

    seven_days_ago = int(
        (datetime.now() - timedelta(days=7)).timestamp() * 1000
    )

    try:
        df_past = spark.read \
            .option("as-of-timestamp", seven_days_ago) \
            .table("lakehouse.silver.energy_readings")

        count = df_past.count()
        logger.info(f"Records as of 7 days ago: {count:,}")

        df_past.select("reading_id", "device_id", "location", "energy_kwh", "event_timestamp") \
               .orderBy("event_timestamp") \
               .limit(5) \
               .show(truncate=False)

    except Exception as e:
        logger.warning(f"Time travel result: {e}")
        logger.info("(Expected if table has fewer than 7 days of snapshots in this demo)")


def time_travel_by_snapshot(spark: SparkSession) -> None:
    """
    Query a specific snapshot by its ID.

    Snapshot IDs are stable, deterministic identifiers.
    You can store them in your pipeline metadata for
    perfect reproducibility of any historical computation.
    """
    logger.info("\n━━ 2. Time Travel by Snapshot ID ━━━━━━━━━━━━━━━━━━━━━━━━")

    # Get the oldest available snapshot
    snapshots = spark.sql("""
        SELECT snapshot_id, committed_at, operation
        FROM lakehouse.silver.energy_readings.snapshots
        ORDER BY committed_at ASC
        LIMIT 1
    """).collect()

    if not snapshots:
        logger.warning("No snapshots found — run the ingestion pipeline first.")
        return

    oldest_snapshot_id = snapshots[0]["snapshot_id"]
    committed_at = snapshots[0]["committed_at"]

    logger.info(f"Reading snapshot: {oldest_snapshot_id} (committed at {committed_at})")

    df_snapshot = spark.read \
        .option("snapshot-id", str(oldest_snapshot_id)) \
        .table("lakehouse.silver.energy_readings")

    count = df_snapshot.count()
    logger.info(f"Records in oldest snapshot: {count:,}")

    df_snapshot.select("reading_id", "energy_kwh", "event_timestamp") \
               .limit(3) \
               .show(truncate=False)


# ── 2. Snapshot Diff ──────────────────────────────────────────────────────────

def snapshot_diff(spark: SparkSession) -> None:
    """
    Show what changed between the first and latest snapshot.

    Iceberg's incremental read capability returns only the records
    added or removed between two snapshots — without scanning all data.

    This is the foundation for:
    - Change Data Capture (CDC)
    - Incremental downstream pipelines
    - Audit logs
    """
    logger.info("\n━━ 3. Snapshot Diff (Incremental Read) ━━━━━━━━━━━━━━━━━━")

    snapshots = spark.sql("""
        SELECT snapshot_id, committed_at
        FROM lakehouse.silver.energy_readings.snapshots
        ORDER BY committed_at ASC
    """).collect()

    if len(snapshots) < 2:
        logger.warning("Need at least 2 snapshots for a diff. Run the pipeline again.")
        return

    first_id = snapshots[0]["snapshot_id"]
    last_id = snapshots[-1]["snapshot_id"]

    logger.info(f"Diff between snapshot {first_id} → {last_id}")

    # Incremental scan: only files added between the two snapshots
    incremental_df = spark.read \
        .format("iceberg") \
        .option("start-snapshot-id", str(first_id)) \
        .option("end-snapshot-id", str(last_id)) \
        .load("lakehouse.silver.energy_readings")

    added = incremental_df.count()
    logger.info(f"Records added between snapshots: {added:,}")

    incremental_df.groupBy("location").count().orderBy("count", ascending=False).show()


# ── 3. Row-level Delete (GDPR) ────────────────────────────────────────────────

def row_level_delete(spark: SparkSession, device_id: str = "DEV-TESTONLY") -> None:
    """
    Demonstrate GDPR-compliant row-level deletion.

    Scenario: A user requests erasure of all data from device DEV-TESTONLY.

    Traditional Parquet: requires full partition rewrite.
    Iceberg (Merge-on-Read): writes a delete file — sub-second, no data rewrite.
    Iceberg (Copy-on-Write): rewrites affected files — cleaner reads later.

    Both strategies produce correct query results immediately.
    """
    logger.info(f"\n━━ 4. Row-level DELETE — Device: {device_id} ━━━━━━━━━━━━")

    # Check how many records exist for this device
    before = spark.sql(f"""
        SELECT COUNT(*) AS cnt
        FROM lakehouse.silver.energy_readings
        WHERE device_id = '{device_id}'
    """).collect()[0]["cnt"]

    logger.info(f"Records before DELETE: {before}")

    if before > 0:
        spark.sql(f"""
            DELETE FROM lakehouse.silver.energy_readings
            WHERE device_id = '{device_id}'
        """)
        after = spark.sql(f"""
            SELECT COUNT(*) AS cnt
            FROM lakehouse.silver.energy_readings
            WHERE device_id = '{device_id}'
        """).collect()[0]["cnt"]
        logger.success(f"Records after DELETE: {after} (deleted {before - after})")
    else:
        logger.info("No records found for this device_id in the Silver table.")

    # A new snapshot was created — the deletion is tracked
    spark.sql("""
        SELECT snapshot_id, operation, committed_at,
               summary['deleted-records'] AS deleted_records
        FROM lakehouse.silver.energy_readings.snapshots
        ORDER BY committed_at DESC
        LIMIT 3
    """).show(truncate=False)


# ── 4. Metadata Inspection ────────────────────────────────────────────────────

def inspect_metadata(spark: SparkSession) -> None:
    """
    Inspect Iceberg's internal metadata tables.

    Every Iceberg table exposes metadata through virtual tables:
    - .snapshots  → all committed snapshots
    - .files      → data files and their statistics
    - .manifests  → manifest files (group data files)
    - .history    → complete lineage
    - .partitions → partition-level row counts and sizes
    """
    logger.info("\n━━ 5. Metadata Inspection ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━")

    logger.info("── Snapshot History ──")
    spark.sql("""
        SELECT
            snapshot_id,
            operation,
            committed_at,
            summary['added-records']   AS added,
            summary['deleted-records'] AS deleted,
            summary['total-records']   AS total
        FROM lakehouse.silver.energy_readings.snapshots
        ORDER BY committed_at DESC
    """).show(truncate=False)

    logger.info("── Data Files ──")
    spark.sql("""
        SELECT
            file_path,
            file_format,
            record_count,
            ROUND(file_size_in_bytes / 1048576.0, 2) AS size_mb,
            column_sizes
        FROM lakehouse.silver.energy_readings.files
        LIMIT 5
    """).show(truncate=False)

    logger.info("── Manifests ──")
    spark.sql("""
        SELECT
            path,
            length,
            partition_spec_id,
            added_files_count,
            deleted_files_count
        FROM lakehouse.silver.energy_readings.manifests
    """).show(truncate=False)


# ── 5. Schema History ─────────────────────────────────────────────────────────

def inspect_schema_history(spark: SparkSession) -> None:
    """
    Verify that schema evolution preserved the full history.

    Iceberg tracks every schema change. Old Parquet files use the old schema;
    new files use the new schema. Reads transparently reconcile both.
    """
    logger.info("\n━━ 6. Current Schema (post-evolution) ━━━━━━━━━━━━━━━━━━━")

    spark.sql("DESCRIBE TABLE EXTENDED lakehouse.silver.energy_readings") \
         .filter(~F.col("col_name").startswith("#")) \
         .show(truncate=False)


# ── Entry Point ───────────────────────────────────────────────────────────────

def run() -> None:
    spark = get_spark_session("Advanced-Iceberg-Queries")

    logger.info("=" * 60)
    logger.info("  Apache Iceberg Advanced Features Demo")
    logger.info("  EnergyWatch Data Lakehouse")
    logger.info("=" * 60)

    time_travel_by_timestamp(spark)
    time_travel_by_snapshot(spark)
    snapshot_diff(spark)
    row_level_delete(spark)
    inspect_metadata(spark)
    inspect_schema_history(spark)

    spark.stop()
    logger.success("\nAll demos complete.")


if __name__ == "__main__":
    run()
