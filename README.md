# ⚡ Modern Data Lakehouse with Apache Iceberg

> A production-grade Data Lakehouse implementation showcasing Apache Iceberg's advanced capabilities: time travel, partition evolution, schema evolution, and ACID transactions — built on top of a simulated EnergyWatch pipeline.

---

## 🏗️ Architecture Overview

```
                        ┌─────────────────────────────────────────┐
                        │           Data Lakehouse                │
                        │                                         │
  Raw Data Sources      │  ┌──────────┐    ┌──────────────────┐  │
  ┌──────────────┐      │  │  Bronze  │    │     Silver       │  │
  │ Energy APIs  │─────▶│  │  Layer   │───▶│     Layer        │  │
  │ IoT Sensors  │      │  │(Iceberg) │    │   (Iceberg)      │  │
  │ CSV/Parquet  │      │  └──────────┘    └────────┬─────────┘  │
  └──────────────┘      │                           │            │
                        │                  ┌────────▼─────────┐  │
                        │                  │      Gold        │  │
                        │                  │      Layer       │  │
                        │                  │   (Iceberg)      │  │
                        │                  └──────────────────┘  │
                        └─────────────────────────────────────────┘
                                        │
                         ┌──────────────▼──────────────┐
                         │     Query Engines           │
                         │  Spark │ Trino │ DuckDB     │
                         └─────────────────────────────┘
```

## ✨ Key Features Demonstrated

| Feature | Description | Iceberg Capability |
|---|---|---|
| **Time Travel** | Query energy data at any historical snapshot | `FOR SYSTEM_TIME AS OF` |
| **Schema Evolution** | Add/rename/drop columns without breaking reads | `ALTER TABLE ADD COLUMN` |
| **Partition Evolution** | Change partitioning strategy without rewriting data | `ALTER TABLE ADD PARTITION FIELD` |
| **ACID Transactions** | Concurrent writes with full isolation | Optimistic Concurrency Control |
| **Hidden Partitioning** | No partition columns leaking into queries | `PARTITIONED BY (hours(timestamp))` |
| **Row-level Deletes** | GDPR-compliant individual row deletions | Merge-on-Read / Copy-on-Write |

---

## 🚀 Quick Start

### Prerequisites

- Python 3.10+
- Java 11+ (for PySpark)
- Docker (optional, for full stack)

### Installation

```bash
git clone https://github.com/yourname/iceberg-lakehouse
cd iceberg-lakehouse

# Create virtual environment
python -m venv .venv
source .venv/bin/activate  # Linux/Mac
# .venv\Scripts\activate   # Windows

# Install dependencies
pip install -r requirements.txt
```

### Run the Full Pipeline

```bash
# 1. Generate synthetic energy data
python scripts/generate_data.py

# 2. Ingest into Bronze (Iceberg table)
python src/ingestion/bronze_ingestion.py

# 3. Transform Bronze → Silver
python src/transformations/silver_transform.py

# 4. Aggregate Silver → Gold
python src/transformations/gold_aggregation.py

# 5. Run advanced queries (time travel, etc.)
python src/queries/advanced_queries.py
```

---

## 📁 Project Structure

```
iceberg-lakehouse/
├── src/
│   ├── ingestion/
│   │   ├── bronze_ingestion.py      # Raw data → Bronze Iceberg table
│   │   └── streaming_ingestion.py   # Simulated streaming ingest
│   ├── transformations/
│   │   ├── silver_transform.py      # Bronze → Silver (cleaning, dedup)
│   │   └── gold_aggregation.py      # Silver → Gold (business aggregates)
│   ├── queries/
│   │   └── advanced_queries.py      # Time travel, schema/partition evolution
│   └── utils/
│       ├── spark_session.py         # SparkSession factory with Iceberg config
│       └── catalog.py               # Iceberg catalog helpers
├── config/
│   └── lakehouse_config.yaml        # Environment configuration
├── tests/
│   ├── test_ingestion.py
│   ├── test_transformations.py
│   └── test_time_travel.py
├── scripts/
│   └── generate_data.py             # Synthetic EnergyWatch data generator
├── docs/
│   └── iceberg_concepts.md          # Deep-dive on Iceberg internals
├── docker-compose.yml               # Full stack: Spark + MinIO + Hive Metastore
├── requirements.txt
└── README.md
```

---

## 🧊 Apache Iceberg vs Delta Lake

| Capability | Apache Iceberg | Delta Lake |
|---|---|---|
| **Open Standard** | ✅ Apache Foundation | ⚠️ Databricks-led |
| **Engine Support** | Spark, Trino, Flink, Hive, Dremio | Spark, limited others |
| **Hidden Partitioning** | ✅ Native | ❌ Manual |
| **Partition Evolution** | ✅ Non-destructive | ❌ Requires rewrite |
| **Multiple Catalogs** | ✅ Hive, Glue, REST, Nessie | ⚠️ Limited |
| **Row-level Ops** | ✅ MoR + CoW | ✅ CoW |
| **Used by** | Netflix, Apple, LinkedIn | Databricks ecosystem |

---

## 🔍 Deep-Dive: Advanced Features

### 1. Time Travel

```python
# Query data as it was 7 days ago
df = spark.read \
    .option("as-of-timestamp", seven_days_ago_ms) \
    .table("lakehouse.silver.energy_readings")

# Or by snapshot ID
df = spark.read \
    .option("snapshot-id", "3051729675574597004") \
    .table("lakehouse.silver.energy_readings")
```

### 2. Schema Evolution

```python
# Add a new column — existing data unaffected
spark.sql("""
    ALTER TABLE lakehouse.silver.energy_readings
    ADD COLUMN renewable_source STRING AFTER energy_kwh
""")

# Rename a column — backward compatible
spark.sql("""
    ALTER TABLE lakehouse.silver.energy_readings
    RENAME COLUMN sensor_id TO device_id
""")
```

### 3. Partition Evolution

```python
# Originally partitioned by day
# Now evolve to partition by hour — NO DATA REWRITE NEEDED
spark.sql("""
    ALTER TABLE lakehouse.bronze.energy_raw
    ADD PARTITION FIELD hours(event_timestamp)
""")
```

---

## 📊 EnergyWatch Dataset

Simulated IoT energy consumption data:

| Column | Type | Description |
|---|---|---|
| `reading_id` | STRING | Unique reading UUID |
| `device_id` | STRING | IoT device identifier |
| `location` | STRING | City/region |
| `energy_kwh` | DOUBLE | Energy consumed (kWh) |
| `voltage` | DOUBLE | Voltage reading |
| `power_factor` | DOUBLE | Power factor (0-1) |
| `event_timestamp` | TIMESTAMP | Reading timestamp |
| `ingestion_date` | DATE | Partition key (date) |

---

## 🐳 Docker Full Stack

```bash
# Start MinIO (S3-compatible) + Spark + Hive Metastore
docker-compose up -d

# Access MinIO console
open http://localhost:9001  # admin / password

# Submit Spark job
docker exec spark-master spark-submit \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0 \
  /app/src/ingestion/bronze_ingestion.py
```

---

## 📚 References

- [Apache Iceberg Official Docs](https://iceberg.apache.org/docs/latest/)
- [Iceberg Spec](https://iceberg.apache.org/spec/)
- [Netflix Tech Blog: Iceberg](https://netflixtechblog.com/iceberg-at-netflix-at-petabyte-scale-c0dc3c09c81a)
- [Apple's Use of Iceberg](https://apple.github.io/iceberg/)
