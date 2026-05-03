"""
Spark Session Factory with Apache Iceberg Configuration.

Centralizes all Iceberg-specific Spark configs so every job
uses the same, correctly configured session.
"""

from pyspark.sql import SparkSession
import yaml
from pathlib import Path
from loguru import logger


def load_config() -> dict:
    config_path = Path(__file__).parent.parent.parent / "config" / "lakehouse_config.yaml"
    with open(config_path) as f:
        return yaml.safe_load(f)


def get_spark_session(app_name: str | None = None) -> SparkSession:
    """
    Create or retrieve a SparkSession pre-configured for Apache Iceberg.

    The session is configured with:
    - Iceberg Spark extensions for DDL (ALTER TABLE, time travel syntax)
    - Hadoop catalog pointing to the local warehouse
    - Optimized settings for development (small shuffle partitions)

    For production, swap the catalog type to 'glue' (AWS) or 'hive' (on-prem)
    and update the warehouse path to s3://your-bucket/warehouse.
    """
    config = load_config()
    spark_cfg = config["spark"]
    catalog_cfg = config["lakehouse"]["catalog"]

    effective_app_name = app_name or spark_cfg["app_name"]

    logger.info(f"Initializing SparkSession: {effective_app_name}")

    # Iceberg runtime JAR — version must match Spark version
    iceberg_jar = (
        "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.2"
    )

    builder = (
        SparkSession.builder.appName(effective_app_name)
        .master(spark_cfg["master"])
        # Load Iceberg runtime via Maven coordinates
        .config("spark.jars.packages", iceberg_jar)
        # Register Iceberg SQL extensions (time travel, ALTER TABLE, etc.)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        # Catalog: named 'lakehouse', using local Hadoop catalog
        .config(
            "spark.sql.catalog.lakehouse",
            "org.apache.iceberg.spark.SparkCatalog",
        )
        .config("spark.sql.catalog.lakehouse.type", catalog_cfg["type"])
        .config(
            "spark.sql.catalog.lakehouse.warehouse",
            catalog_cfg["warehouse"],
        )
        .config("spark.sql.defaultCatalog", catalog_cfg["name"])
        # Dev optimizations
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.adaptive.enabled", "true")
        # Reduce verbosity in local mode
        .config("spark.ui.showConsoleProgress", "false")
    )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    logger.success(f"SparkSession ready. Iceberg catalog: '{catalog_cfg['name']}'")
    return spark


def ensure_databases(spark: SparkSession) -> None:
    """Create the Bronze / Silver / Gold databases if they don't exist."""
    for db in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE DATABASE IF NOT EXISTS lakehouse.{db}")
        logger.info(f"Database ensured: lakehouse.{db}")
