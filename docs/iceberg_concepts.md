# Apache Iceberg — Deep Dive for Interview & Portfolio

> This document explains the "why" behind every Iceberg feature used in this project.
> Use it to back up your portfolio when talking to senior engineers or interviewers.

---

## Why Iceberg? The Problems It Solves

Traditional table formats (plain Parquet + Hive Metastore) suffer from:

| Problem | Impact |
|---|---|
| No ACID on S3 | Concurrent writes corrupt data |
| Partition drift | Readers must know partition scheme |
| Schema rigidity | Adding a column requires rewriting all files |
| No time travel | Debugging requires backup restoration |
| Slow planning | Listing all files on every query |

Apache Iceberg solves all of these through a **metadata layer** that sits above the data files.

---

## The Iceberg File Layout

```
warehouse/
└── silver/
    └── energy_readings/
        ├── metadata/
        │   ├── v1.metadata.json         ← Table metadata (schema, partition spec)
        │   ├── v2.metadata.json         ← Updated after each commit
        │   ├── snap-001.avro            ← Snapshot 1: list of manifest files
        │   ├── snap-002.avro            ← Snapshot 2: after second write
        │   └── manifest-list-001.avro   ← Points to individual manifest files
        └── data/
            ├── event_timestamp_day=2024-01-01/
            │   └── 00000-0-abc.parquet  ← Data file
            └── event_timestamp_day=2024-01-02/
                └── 00000-0-def.parquet
```

**Key insight**: The `metadata/` directory is what makes Iceberg powerful. Every query
starts by reading the latest `metadata.json`, finding the current snapshot, and reading
only the relevant manifest files — without listing all data files.

---

## Snapshot Isolation & Time Travel

Every write (INSERT, UPDATE, DELETE, MERGE) creates a new **snapshot**. Snapshots:

1. Are immutable — once created, never modified
2. Reference a specific set of data files via manifest files
3. Are tracked in `metadata.json` with their timestamp and operation type

**Time travel** works because old snapshots still reference their original data files,
and Iceberg never deletes files that are still referenced by a live snapshot.

```
Snapshot 1 (T=10:00) ──► manifest-1 ──► data files A, B, C
Snapshot 2 (T=10:30) ──► manifest-2 ──► data files A, B, C, D  (added D)
Snapshot 3 (T=11:00) ──► manifest-3 ──► data files A, C, D     (deleted B)

Query at T=10:15: Spark reads Snapshot 1 → files A, B, C ✓
Query at T=10:45: Spark reads Snapshot 2 → files A, B, C, D ✓
Current query:    Spark reads Snapshot 3 → files A, C, D ✓
```

---

## Hidden Partitioning

Traditional Hive partitioning exposes partitions as real columns:
```sql
-- Hive: partition column visible, error-prone
SELECT * FROM energy WHERE ingestion_date = '2024-01-01'  -- must use exact column
```

Iceberg uses **partition transforms** that are invisible to queries:
```sql
-- Iceberg: no partition column in WHERE clause needed
SELECT * FROM energy WHERE event_timestamp BETWEEN '2024-01-01' AND '2024-01-02'
```

Iceberg handles the routing internally using the transform `days(event_timestamp)`.

Available transforms: `identity`, `year`, `month`, `day`, `hour`, `bucket(N)`, `truncate(W)`

---

## Schema Evolution — How It Works

When you `ALTER TABLE ... ADD COLUMN`, Iceberg:

1. Writes a new `metadata.json` with the updated schema
2. Assigns the new column a unique column ID (not just a name)
3. Old Parquet files (which lack this column) return `NULL` for it
4. New Parquet files include the column normally

**Column IDs vs Names**: Iceberg tracks columns by a stable integer ID, not by name.
This is why `RENAME COLUMN` works — the ID stays the same, only the name alias changes.
Old engines that read by name will need to adapt; engines that read by ID are unaffected.

```
Schema v1:  reading_id(1), device_id(2), energy_kwh(3)
Schema v2:  reading_id(1), device_id(2), energy_kwh(3), renewable_pct(4)  ← ID 4 added
Schema v3:  reading_id(1), device_id(2), energy_kwh(3), renewable_pct(4), quality_flag(5←was is_anomaly)
```

---

## Partition Evolution

When you `ALTER TABLE ... ADD PARTITION FIELD`, Iceberg:

1. Assigns the new partition spec a new `spec-id`
2. New data files written after this point use the new spec
3. Old data files retain their original spec
4. Query planning handles both specs transparently

**Example in this project**:
- Original spec: `days(event_timestamp), identity(location)`
- After evolution: `days(event_timestamp), identity(location), hours(event_timestamp)`
- A query filtering by hour now benefits from the new partition on new files,
  while still correctly reading old files (just scanning the full day partition)

---

## Row-level Deletes — Merge-on-Read vs Copy-on-Write

### Copy-on-Write (CoW)
- On DELETE/UPDATE: rewrites the affected Parquet files without the deleted rows
- **Pros**: Fast reads (no overhead at read time)
- **Cons**: Slow writes (full file rewrite for even one row change)
- **Best for**: Read-heavy tables, infrequent updates

### Merge-on-Read (MoR)
- On DELETE: writes a small **delete file** alongside the data file
- At read time: Spark merges data files with delete files on the fly
- **Pros**: Very fast writes
- **Cons**: Slightly slower reads (merge overhead)
- **Best for**: Frequent updates, CDC pipelines, GDPR erasure requests

In this project, the Silver table uses MoR (`write.delete.mode = merge-on-read`),
which is why the GDPR delete runs in milliseconds.

---

## Iceberg vs Delta Lake — When to Choose What

| Situation | Choose |
|---|---|
| Databricks-only stack | Delta Lake (tighter Databricks integration) |
| Multi-engine (Spark + Trino + Flink) | **Apache Iceberg** |
| AWS Glue Catalog | **Apache Iceberg** (native support) |
| Need partition evolution | **Apache Iceberg** |
| Netflix/Apple/LinkedIn scale | **Apache Iceberg** (proven at petabyte scale) |
| Simple Spark-only team | Either; Delta has better docs for beginners |

---

## Interview Talking Points

1. **"Why did you choose Iceberg over Delta Lake?"**
   > "Iceberg is an open standard governed by the Apache Foundation, so it works with Spark, Trino, Flink, Hive, and Dremio without vendor lock-in. Delta Lake is excellent but is primarily driven by Databricks. For production systems that need flexibility, Iceberg is the safer long-term bet."

2. **"Explain time travel in Iceberg."**
   > "Every commit creates an immutable snapshot — a pointer to a specific set of data files via manifest files. Since old data files are never deleted while a snapshot references them, I can read any past snapshot by timestamp or snapshot ID without any backup restoration."

3. **"What is partition evolution and why does it matter?"**
   > "It lets you change your partition strategy without rewriting all existing data. Iceberg assigns each partition spec a spec-id; old files keep their spec, new files use the new spec. Query planning handles both transparently. This is impossible with Hive or plain Parquet."

4. **"How does schema evolution work internally?"**
   > "Iceberg tracks columns by stable integer IDs, not names. So when you rename a column, only the alias changes — the ID persists. Old files lacking a newly added column simply return NULL for it. No rewrites needed."
