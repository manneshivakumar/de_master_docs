# 01 — Databricks Master Reference
**Level**: Senior / Architect / Staff | **Format**: Interview + Production Ready  
**Template per topic**: One-liner → Why it matters → Core Concepts → Deep Dive → Example/Use Case → Best Practices → Interview Answer

---

## Table of Contents
1. [Databricks Platform Architecture](#1-databricks-platform-architecture)
2. [Delta Lake Internals & Transaction Log](#2-delta-lake-internals--transaction-log)
3. [Unity Catalog — Governance Architecture](#3-unity-catalog--governance-architecture)
4. [Managed vs External Tables](#4-managed-vs-external-tables)
5. [Auto Loader — Scalable Cloud Ingestion](#5-auto-loader--scalable-cloud-ingestion)
6. [COPY INTO — Idempotent Batch Ingestion](#6-copy-into--idempotent-batch-ingestion)
7. [Delta MERGE — CDC & Upsert Patterns](#7-delta-merge--cdc--upsert-patterns)
8. [Liquid Clustering vs Partitioning vs ZORDER](#8-liquid-clustering-vs-partitioning-vs-zorder)
9. [OPTIMIZE & VACUUM — Table Maintenance](#9-optimize--vacuum--table-maintenance)
10. [Photon Engine & Vectorized Execution](#10-photon-engine--vectorized-execution)
11. [Databricks SQL Warehouses & Serving](#11-databricks-sql-warehouses--serving)
12. [Delta Change Data Feed (CDF)](#12-delta-change-data-feed-cdf)
13. [Spark Structured Streaming on Databricks](#13-spark-structured-streaming-on-databricks)
14. [Delta Live Tables (DLT / Lakeflow Pipelines)](#14-delta-live-tables-dlt--lakeflow-pipelines)
15. [MLflow on Databricks](#15-mlflow-on-databricks)
16. [Databricks Workflows & Job Orchestration](#16-databricks-workflows--job-orchestration)
17. [Performance Optimization on Databricks](#17-performance-optimization-on-databricks)
18. [Cost Optimization — DBUs, Serverless & Cluster Strategy](#18-cost-optimization--dbus-serverless--cluster-strategy)
19. [Databricks System Design Patterns (Medallion at Scale)](#19-databricks-system-design-patterns-medallion-at-scale)
20. [Databricks Interview Framework & Anti-Patterns](#20-databricks-interview-framework--anti-patterns)

---

## 1. Databricks Platform Architecture

**One-liner**: Databricks is a unified analytics platform combining a control plane, compute plane, object-storage data plane, and Unity Catalog governance plane — not just Spark as a service.

**Why it matters**: Understanding the 4-plane architecture is the difference between tool-user answers and architect-level answers. Every design decision — cluster type, table type, ingestion method — maps to one of these planes.

**Core Concepts**:
- **Control Plane**: Workspace, job orchestration, metadata service, REST API, Web UI — hosted by Databricks in their cloud account
- **Compute Plane**: Clusters (classic & serverless), SQL Warehouses — runs in customer's cloud account (classic) or Databricks-managed VPC (serverless)
- **Storage/Data Plane**: Cloud object storage (S3/ADLS/GCS) + Delta transaction logs — always in customer's account
- **Governance Plane**: Unity Catalog — centralized metastore for catalogs, schemas, tables, volumes, functions, lineage, RBAC
- **Databricks Runtime**: Optimized Spark + Delta + Photon + ML libraries bundled together
- **Serverless Compute**: Databricks-managed compute in their cloud, instant startup, per-second billing, no cluster management

**Deep Dive**:

```
┌─────────────────────────────────────────────────────────────┐
│                    DATABRICKS PLATFORM                       │
├─────────────────────────────────────────────────────────────┤
│ CONTROL PLANE (Databricks Cloud Account)                    │
│   Workspace │ Job Scheduler │ API │ Unity Catalog Service   │
├─────────────────────────────────────────────────────────────┤
│ COMPUTE PLANE (Customer Account or Databricks-managed)      │
│   Classic Clusters │ SQL Warehouses │ Serverless Compute    │
├─────────────────────────────────────────────────────────────┤
│ STORAGE PLANE (Customer Cloud Account)                      │
│   S3 / ADLS / GCS → Delta Tables → _delta_log/             │
├─────────────────────────────────────────────────────────────┤
│ GOVERNANCE PLANE (Unity Catalog)                            │
│   Catalog → Schema → Table/View/Volume/Function             │
│   RBAC │ Column Masking │ Row Filters │ Lineage │ Audit     │
└─────────────────────────────────────────────────────────────┘
```

**Data flow**:
1. Sources → Ingestion (Auto Loader / COPY INTO / Lakeflow Connect)
2. Raw landing → Bronze Delta tables (append-only)
3. Transform → Silver Delta tables (cleaned, merged, deduped)
4. Aggregate → Gold Delta tables (business-ready, BI-facing)
5. Serve → SQL Warehouses / REST endpoints / BI tools
6. Govern → Unity Catalog controls every layer

**Classic vs Serverless Compute**:
| Dimension | Classic Clusters | Serverless |
|-----------|-----------------|------------|
| Startup time | 3–8 min | <5 sec |
| Infra management | Customer | Databricks |
| Isolation | Full VPC | Databricks-managed |
| Cost model | Per-DBU + instance | Per-DBU (no instance cost) |
| Use case | Custom configs, ML, long-running | ETL, SQL, notebooks, short jobs |

**Best Practices**:
- Default to serverless for ETL and SQL workloads — reduces ops overhead by 80%
- Classic clusters only when you need custom runtime libraries, network peering, or specialized hardware
- Treat Unity Catalog as mandatory infrastructure, not optional governance — retrofit is expensive
- Never run BI dashboards on the same cluster as ETL — noisy-neighbor problem
- Design governance (catalog structure, table ownership) before ingestion scales

**Interview Answer** (4–6 lines):  
"Databricks is four planes working together: a control plane for orchestration, a compute plane for execution, a storage plane backed by Delta Lake on object storage, and a governance plane via Unity Catalog. The real differentiator is not Spark — it's the combination of transactional storage (Delta), centralized governance (Unity Catalog), vectorized execution (Photon), and managed serverless experiences. When I design on Databricks, I pick compute tier based on workload shape (serverless for most ETL, classic for custom ML), choose managed tables in Unity Catalog by default, and treat governance architecture as a day-one decision — retrofitting ownership and lineage onto a running platform is extremely painful."

---

## 2. Delta Lake Internals & Transaction Log

**One-liner**: Delta Lake adds ACID transactions to object storage by maintaining a `_delta_log/` directory of JSON commit entries — making S3/ADLS behave like a transactional database.

**Why it matters**: Delta Lake is the backbone of the entire Databricks platform. Every advanced feature — time travel, MERGE, CDC, streaming, schema evolution — is built on the transaction log. You must understand it deeply.

**Core Concepts**:
- **Transaction Log** (`_delta_log/`): Ordered sequence of JSON commit files, each describing one atomic operation (add/remove files, schema change, metadata update)
- **Snapshot Isolation**: Readers see a consistent snapshot; writers create new snapshots without blocking readers
- **Checkpoint Files**: Every 10 commits (default), a Parquet checkpoint consolidates all prior log entries for faster state reconstruction
- **Optimistic Concurrency**: Writers read current snapshot, write tentatively, then commit — if conflict detected (another writer changed overlapping files), retry
- **Schema Enforcement**: Delta rejects writes that don't match the table schema (unlike Hive)
- **Schema Evolution**: With `mergeSchema` option, new columns can be added automatically
- **Data Files**: Parquet files stored in the table directory; Delta log tracks which files are "live" (not yet deleted or superseded)

**Deep Dive**:

```
Table directory: s3://bucket/delta/orders/
├── _delta_log/
│   ├── 00000000000000000000.json  ← commit 0: CREATE TABLE
│   ├── 00000000000000000001.json  ← commit 1: INSERT batch
│   ├── 00000000000000000002.json  ← commit 2: UPDATE/MERGE
│   ├── 00000000000000000010.checkpoint.parquet  ← checkpoint
│   └── _last_checkpoint             ← pointer to latest checkpoint
├── part-00001-abc123.snappy.parquet
├── part-00002-def456.snappy.parquet
└── ...

Commit JSON structure:
{
  "commitInfo": {"timestamp": 1700000000000, "operation": "MERGE"},
  "add": {"path": "part-00003-new.snappy.parquet", "size": 1234567},
  "remove": {"path": "part-00001-abc123.snappy.parquet", "deletionTimestamp": 1700000000000}
}
```

**ACID Properties on Object Storage**:
```
Atomicity   → single commit JSON either fully written or not
Consistency → schema enforcement at write time
Isolation   → snapshot isolation — readers see point-in-time consistent view
Durability  → once commit JSON written to object storage, change is permanent
```

**Time Travel**:
```sql
-- Query historical data by version
SELECT * FROM orders VERSION AS OF 5;
SELECT * FROM orders TIMESTAMP AS OF '2024-01-15 00:00:00';

-- Restore to previous version
RESTORE TABLE orders TO VERSION AS OF 5;

-- Show history
DESCRIBE HISTORY orders;
```

**Key Transaction Log Operations**:
```python
# Schema enforcement — this FAILS if new column not in schema
df.write.format("delta").mode("append").save("/delta/orders")

# Schema evolution — merges new columns automatically
df.write.format("delta").mode("append") \
    .option("mergeSchema", "true").save("/delta/orders")

# Check table properties
spark.sql("DESCRIBE EXTENDED orders").show(truncate=False)

# Check transaction log directly
import json
dbutils.fs.ls("s3://bucket/delta/orders/_delta_log/")
log = dbutils.fs.head("s3://bucket/delta/orders/_delta_log/00000000000000000001.json")
print(json.loads(log))
```

**Concurrency Control — Write Conflicts**:
```
Conflict matrix:
INSERT  vs INSERT  → no conflict (append, different files)
INSERT  vs UPDATE  → conflict if same partition
UPDATE  vs UPDATE  → conflict if overlapping files
DELETE  vs INSERT  → conflict if same partition
MERGE   vs MERGE   → conflict if overlapping source files
```
- Strategy: short transactions, partition-aligned writes, idempotent retries

**Best Practices**:
- Always use Delta format — not Parquet, CSV, or JSON directly in production
- Enable `delta.autoOptimize.autoCompact` and `delta.autoOptimize.optimizeWrite` for write optimization
- Set `delta.logRetentionDuration` based on time-travel SLA (default 30 days)
- VACUUM regularly but respect retention window — VACUUM 0 HOURS destroys time travel
- Use `DESCRIBE HISTORY` to audit all writes — critical for compliance and debugging

**Interview Answer** (4–6 lines):  
"Delta Lake's transaction log is an ordered series of JSON commit files in `_delta_log/` that gives object storage ACID semantics. Every write creates a new commit entry listing files added or removed; readers reconstruct the current state by replaying the log from the latest checkpoint. This enables snapshot isolation (readers never block writers), time travel (query any historical version), and schema enforcement. The practical implications are huge: I can replay pipelines, audit every change, roll back bad writes, and run streaming + batch simultaneously on the same table without coordination locks. The key operational concern is checkpoint and log compaction frequency — every 10 commits by default — plus VACUUM retention alignment with your time-travel SLA."

---

## 3. Unity Catalog — Governance Architecture

**One-liner**: Unity Catalog is Databricks' centralized governance layer providing a three-level namespace (catalog.schema.table), fine-grained RBAC/ABAC, column masking, row filters, and automatic lineage — all enforced at the platform level.

**Why it matters**: Unity Catalog is the enterprise boundary for multi-team Databricks deployments. Without it, you have siloed Hive metastores per workspace, no cross-workspace governance, and no lineage. It is a day-one architectural decision.

**Core Concepts**:
- **Three-Level Namespace**: `catalog.schema.table` (vs legacy `database.table` in Hive metastore)
- **Metastore**: One per region (or per org) — shared across all workspaces in that region
- **Securable Objects**: Catalog → Schema → Table / View / Volume / Function / Model
- **Principals**: Users, service principals, groups (synced from IdP via SCIM)
- **Privilege Model**: GRANT/REVOKE at any level; privileges inherit downward
- **Column Masking**: Apply dynamic masking functions to PII columns based on caller's group membership
- **Row Filters**: Predicate-based row-level security applied transparently at query time
- **Automatic Lineage**: Table-level and column-level lineage captured automatically via Spark plan analysis
- **External Locations**: Managed credential+path mapping for accessing external cloud storage securely
- **Delta Sharing**: Open protocol for sharing data across organizations/clouds without data copy

**Deep Dive**:

```sql
-- Namespace structure
CREATE CATALOG prod_catalog;
CREATE SCHEMA prod_catalog.finance;
CREATE TABLE prod_catalog.finance.transactions (
  txn_id BIGINT,
  user_id BIGINT,
  amount DECIMAL(18,2),
  ssn STRING  -- will be masked
);

-- RBAC grants
GRANT USE CATALOG ON CATALOG prod_catalog TO `data-analysts`;
GRANT USE SCHEMA ON SCHEMA prod_catalog.finance TO `data-analysts`;
GRANT SELECT ON TABLE prod_catalog.finance.transactions TO `data-analysts`;

-- Column masking (PII protection)
CREATE FUNCTION prod_catalog.governance.mask_ssn(ssn STRING)
RETURN CASE
  WHEN is_member('pii-approved') THEN ssn
  ELSE CONCAT('***-**-', RIGHT(ssn, 4))
END;

ALTER TABLE prod_catalog.finance.transactions
ALTER COLUMN ssn SET MASK prod_catalog.governance.mask_ssn;

-- Row-level security
CREATE FUNCTION prod_catalog.governance.region_filter()
RETURN IF(is_member('global-analysts'), true,
          current_user_region() = region);

ALTER TABLE prod_catalog.finance.transactions
SET ROW FILTER prod_catalog.governance.region_filter ON ();

-- Query lineage programmatically
SELECT * FROM system.access.table_lineage
WHERE target_table_name = 'transactions'
ORDER BY event_time DESC;
```

**Unity Catalog Architecture**:
```
Organization
└── Metastore (1 per region)
    ├── Workspace A ─────────────────────────────┐
    ├── Workspace B ─── Attaches to Metastore ───┤
    └── Workspace C ─────────────────────────────┘
        
    ├── prod_catalog
    │   ├── finance (schema)
    │   │   ├── transactions (managed table)
    │   │   └── summary (view)
    │   └── marketing (schema)
    │       └── campaigns (external table → External Location)
    └── dev_catalog
        └── sandbox (schema)
```

**Governance Tiers**:
| Layer | Mechanism | Use Case |
|-------|-----------|----------|
| Object access | GRANT/REVOKE | Who can read/write tables |
| Column-level | Column masking functions | PII redaction per role |
| Row-level | Row filter functions | Tenant isolation, regional data |
| Audit | `system.access.audit` | Compliance, security investigation |
| Lineage | `system.access.table_lineage` | Impact analysis, data contracts |

**Best Practices**:
- Design catalog structure around domains/business units, not technical layers
- Use groups (not individual users) for all privilege grants — maintainable at scale
- Implement column masking as first-class infrastructure before PII data lands
- Enable lineage from day one — retroactive lineage capture is incomplete
- Use External Locations for all external cloud paths — never raw credentials in notebooks
- Tag tables with `data_classification`, `owner`, `sla_tier` for searchability

**Interview Answer** (4–6 lines):  
"Unity Catalog introduces a three-level namespace — catalog, schema, table — replacing the legacy two-level Hive metastore, and provides centralized governance across all workspaces attached to the same metastore. The key architectural decision is treating Unity Catalog as mandatory infrastructure from day one: once you have thousands of tables without governance, retrofitting ownership, masking, and lineage is extremely expensive. In practice, I design the catalog hierarchy around business domains, grant privileges to groups (not individuals), implement column masking for PII before data lands, and use the system tables for automated lineage impact analysis. The platform enforcement of row filters and column masks — applied transparently at query time — means I don't need application-level security workarounds."

---

## 4. Managed vs External Tables

**One-liner**: Managed tables give Databricks full lifecycle control (data moves/deletes with DROP TABLE), while external tables point to customer-owned storage paths — choose external only when you have a concrete reason.

**Why it matters**: This choice has long-term implications for optimization capabilities, platform automation, governance, and operational complexity. Defaulting to "external everywhere" is a common senior-level mistake.

**Core Concepts**:
- **Managed Table**: Data files stored in Unity Catalog-managed location; `DROP TABLE` deletes both metadata AND data files
- **External Table**: Data files at a customer-specified External Location; `DROP TABLE` deletes metadata only, data persists
- **External Location**: A Unity Catalog object mapping a storage credential to a cloud path — required for external tables
- **Predictive Optimization**: Databricks auto-runs OPTIMIZE/VACUUM for managed tables only
- **Liquid Clustering Auto-Tune**: Available only for managed tables
- **Delta Sharing**: Works with both, but managed tables have tighter platform integration

**Deep Dive**:

```sql
-- Managed table (default — preferred)
CREATE TABLE prod_catalog.finance.orders (
  order_id BIGINT,
  customer_id BIGINT,
  amount DECIMAL(18,2),
  order_ts TIMESTAMP
) USING DELTA
CLUSTER BY (customer_id, order_ts);
-- Data stored at: <catalog-managed-path>/finance/orders/
-- DROP TABLE = metadata + data deleted

-- External table (use when justified)
CREATE TABLE prod_catalog.finance.raw_events (
  event_id STRING,
  event_ts TIMESTAMP,
  payload STRING
) USING DELTA
LOCATION 's3://company-datalake/raw/events/';
-- Data stays at s3://company-datalake/raw/events/ after DROP TABLE

-- External Location setup (prerequisite for external tables)
CREATE EXTERNAL LOCATION company_datalake
URL 's3://company-datalake/'
WITH (STORAGE CREDENTIAL company_s3_cred);

GRANT READ FILES ON EXTERNAL LOCATION company_datalake TO `etl-service-principal`;
```

**Comparison Matrix**:
| Dimension | Managed | External |
|-----------|---------|----------|
| Data location | UC-managed path | Customer-specified path |
| DROP TABLE | Deletes data + metadata | Deletes metadata only |
| Predictive Optimization | ✅ Auto-enabled | ❌ Manual only |
| Platform integration | Maximum | Reduced |
| Multi-engine access | Via Delta Sharing | Direct path access |
| Compliance/ownership | Platform manages | Customer manages |
| Use case | Default for all new tables | Cross-engine, compliance, existing data |

**When to Use External Tables** (legitimate reasons):
1. Pre-existing data lake you can't/won't move to UC-managed location
2. Multi-engine sharing (Athena + Databricks) where both need direct path access
3. Regulatory requirement to control exact storage path/account
4. Migration scenario — existing table at known path, gradual adoption

**Best Practices**:
- Default to managed unless you can articulate a specific reason for external
- Use Delta Sharing as the preferred multi-engine sharing mechanism (instead of external tables)
- For external tables, always use External Locations (not raw credentials) in Unity Catalog
- Document why each external table is external — prevents "we forgot why" years later
- Enabling predictive optimization on managed tables reduces maintenance DBU overhead significantly

**Interview Answer** (4–6 lines):  
"Managed tables are my default: Databricks controls the lifecycle, predictive optimization runs automatically, and platform integration is maximum. I choose external tables only when there's a concrete reason — existing data at a fixed path I can't move, multi-engine access requirements, or regulatory need for explicit storage account control. The interview trap is saying 'external is safer because you own the data' — that ignores the trade-offs: you lose platform-managed maintenance, auto-optimization, and deeper UC integration. For multi-engine sharing, I prefer Delta Sharing over raw external table path access because it provides governance, auditing, and works cross-cloud without sharing credentials."

---

## 5. Auto Loader — Scalable Cloud Ingestion

**One-liner**: Auto Loader is Databricks' structured streaming source for cloud object storage that automatically discovers new files, handles schema inference/evolution, and scales to billions of files using cloud notification services.

**Why it matters**: It is the production-grade standard for landing data into Bronze in the medallion architecture. It solves the "new files in S3" problem with checkpointing, exactly-once semantics, and automatic schema evolution — things you'd otherwise build yourself.

**Core Concepts**:
- **cloudFiles format**: Custom Databricks source built on Structured Streaming
- **File Discovery Modes**:
  - *Directory Listing* (default): Lists cloud path on each trigger — simple but slow at scale
  - *File Notification* (recommended for scale): Uses SQS/Event Grid/Pub-Sub to receive new file notifications instantly
- **Checkpoint**: Stores processed file state in a cloud path — enables exactly-once processing and restart recovery
- **Schema Inference**: Auto-detects schema on first run, stores in `_schemas` directory
- **Schema Evolution**: With `cloudFiles.schemaEvolutionMode = addNewColumns`, new columns are automatically added to the Delta table
- **Rescue Data Column**: `cloudFiles.rescuedDataColumn` captures unparseable records instead of failing

**Deep Dive**:

```python
# Basic Auto Loader pattern — Bronze ingestion
bronze_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "s3://chk/orders/schema")
    .option("cloudFiles.inferColumnTypes", "true")
    .load("s3://raw/orders/")
)

(bronze_stream
    .writeStream
    .format("delta")
    .option("checkpointLocation", "s3://chk/orders/checkpoint")
    .option("mergeSchema", "true")
    .trigger(availableNow=True)   # batch-style trigger: process all available then stop
    .toTable("bronze.orders")
)
```

```python
# Production pattern with schema evolution and rescue column
bronze_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", "s3://chk/events/schema")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")    # auto-add new cols
    .option("cloudFiles.rescuedDataColumn", "_rescued_data")      # capture bad records
    .option("cloudFiles.useNotifications", "true")                 # SQS/Event Grid
    .load("s3://raw/events/")
    .withColumn("_ingestion_ts", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
)

(bronze_stream
    .writeStream
    .format("delta")
    .option("checkpointLocation", "s3://chk/events/checkpoint")
    .trigger(processingTime="5 minutes")
    .toTable("bronze.events")
)
```

```python
# Trigger modes comparison
.trigger(processingTime="1 minute")   # micro-batch every 1 min — continuous ingestion
.trigger(availableNow=True)           # process all backlog then stop — scheduled job pattern
.trigger(once=True)                   # DEPRECATED — use availableNow instead
```

**File Notification Setup (AWS)**:
```
Auto Loader creates automatically:
  1. SQS queue in customer's AWS account
  2. S3 Event Notification → SQS subscription
  3. Reads from SQS instead of listing directory
  
Benefit: Near-instant file discovery, no listing overhead
Requirement: IAM permissions for SQS + S3 event notifications
```

**Schema Evolution Modes**:
| Mode | Behavior | Use Case |
|------|----------|----------|
| `none` | Fail on schema mismatch | Strict schemas |
| `addNewColumns` | Add new columns silently | Evolving sources |
| `rescue` | Put unexpected data in rescue column | Resilient ingestion |
| `failOnNewColumns` | Fail + report new columns | Explicit change management |

**Best Practices**:
- Use `availableNow` trigger for scheduled batch-style jobs (runs faster than continuous streaming for daily loads)
- Always set `schemaLocation` — prevents re-inferring schema on every restart
- Use file notification mode for tables receiving >10K files/day
- Add `_metadata.file_path` and ingestion timestamp columns to Bronze for lineage
- Set `cloudFiles.rescuedDataColumn` to avoid pipeline failures from source format drift
- Use `maxFilesPerTrigger` or `maxBytesPerTrigger` to control batch size and memory pressure

**Interview Answer** (4–6 lines):  
"Auto Loader is the standard Bronze ingestion mechanism on Databricks — it builds on Structured Streaming, checkpoints processed file state for exactly-once delivery, and scales to billions of files using cloud notification services (SQS/Event Grid) instead of directory listing. The critical operational decisions are: trigger mode (availableNow for scheduled jobs, processingTime for continuous), schema evolution mode (addNewColumns for resilient ingestion), and file discovery mode (notifications for high-volume, listing for simple cases). I always add a `_metadata.file_path` column and ingestion timestamp to Bronze for lineage and debugging. The checkpoint location is the state backbone — if you lose it, you replay from scratch or from the last known version."

---

## 6. COPY INTO — Idempotent Batch Ingestion

**One-liner**: COPY INTO is a SQL command that idempotently loads files from cloud storage into a Delta table — it tracks which files have already been loaded and skips them on re-execution.

**Why it matters**: For batch ingestion scenarios (daily drops, vendor file deliveries), COPY INTO provides a simpler alternative to Auto Loader with native SQL syntax, no streaming state to manage, and built-in idempotency.

**Core Concepts**:
- **Idempotency**: Re-running COPY INTO is safe — already-loaded files are skipped automatically (tracked in Delta log metadata)
- **Incremental by Default**: Loads new files only; use `COPY_OPTIONS ('force' = 'true')` to reload all
- **SQL-Native**: Runs from Databricks SQL or notebooks as a standard SQL command
- **Schema Inference**: Can infer schema from source files or use existing table schema
- **Format Support**: JSON, CSV, Parquet, Avro, ORC, text, binary

**Deep Dive**:

```sql
-- Basic COPY INTO
COPY INTO bronze.orders
FROM 's3://raw-bucket/orders/'
FILEFORMAT = JSON;

-- With schema inference and options
COPY INTO bronze.events
FROM (
  SELECT
    event_id::STRING,
    event_ts::TIMESTAMP,
    payload::STRING,
    current_timestamp() AS _ingestion_ts
  FROM 's3://raw-bucket/events/'
)
FILEFORMAT = PARQUET
COPY_OPTIONS ('mergeSchema' = 'true');

-- CSV with options
COPY INTO bronze.customers
FROM 's3://raw-bucket/customers/'
FILEFORMAT = CSV
FORMAT_OPTIONS (
  'header' = 'true',
  'delimiter' = ',',
  'inferSchema' = 'true'
);

-- Force reload all files (bypass idempotency check)
COPY INTO bronze.orders
FROM 's3://raw-bucket/orders/'
FILEFORMAT = JSON
COPY_OPTIONS ('force' = 'true');

-- Load specific files (glob pattern)
COPY INTO bronze.orders
FROM 's3://raw-bucket/orders/2024-01-*.json'
FILEFORMAT = JSON;
```

**Auto Loader vs COPY INTO Decision**:
| Dimension | COPY INTO | Auto Loader |
|-----------|-----------|-------------|
| Trigger model | Manual / scheduled | Streaming (continuous or scheduled) |
| State management | No streaming state | Checkpoint required |
| Operational complexity | Low (SQL) | Medium (streaming job) |
| Scale | Medium (tens of thousands of files) | High (billions of files) |
| Schema evolution | Basic | Advanced (evolution modes) |
| Best for | Controlled batch drops | High-volume continuous ingestion |
| File notifications | No | Yes (SQS/Event Grid) |

**Best Practices**:
- Use COPY INTO for vendor file drops, daily batch loads, or migration scenarios
- Do NOT use for high-frequency or unpredictable file arrivals — Auto Loader is better
- Wrap in Databricks Workflow tasks for scheduling instead of manual execution
- Log `COPY INTO` return metrics (rows_copied, files_copied) for observability
- Use glob patterns to scope to specific date partitions when file volume is large

**Interview Answer** (4–6 lines):  
"COPY INTO is the SQL-native idempotent batch ingestion command for Delta tables — re-running it is safe because Delta tracks loaded files and skips them. I use it over Auto Loader when the source is a controlled batch file delivery (daily vendor drops, migration, scheduled exports) where I don't need continuous streaming semantics. The key trade-off: COPY INTO is simpler with no streaming state, but it doesn't scale to billions of files and lacks Auto Loader's advanced schema evolution modes. For anything beyond tens of thousands of files per load or continuous ingestion, Auto Loader is the right choice."

---

## 7. Delta MERGE — CDC & Upsert Patterns

**One-liner**: Delta MERGE (upsert) applies a set of matched/not-matched conditions to atomically insert, update, or delete rows in a Delta table — the core primitive for CDC and SCD implementation.

**Why it matters**: MERGE is how Databricks handles all CDC scenarios (insert/update/delete from source systems). Done wrong, it causes full-table scans, write amplification, and SLA misses. Done right, it is an efficient, exactly-once upsert mechanism.

**Core Concepts**:
- **MERGE semantics**: SQL standard MERGE — WHEN MATCHED (update/delete), WHEN NOT MATCHED (insert), WHEN NOT MATCHED BY SOURCE (delete)
- **Delta MERGE optimizations**: File-level pruning (only touch affected files), predicate pushdown on merge key
- **Write Amplification Risk**: MERGE rewrites entire files that contain matched rows — large files = large rewrites
- **Deduplication Requirement**: Source must be deduplicated before MERGE; multiple source rows matching same key = non-deterministic
- **Monotonicity Guard**: Use `source.version > target.version` to avoid late-arriving events overwriting newer data

**Deep Dive**:

```python
# Standard CDC MERGE pattern (PySpark)
from delta.tables import DeltaTable
from pyspark.sql import functions as F

def upsert_to_silver(micro_batch_df, batch_id):
    """foreachBatch function for streaming CDC → Delta MERGE"""
    
    # Step 1: Deduplicate within the micro-batch (last write wins per key)
    deduped = (
        micro_batch_df
        .withColumn("rank", F.row_number().over(
            Window.partitionBy("customer_id")
                  .orderBy(F.col("_cdc_timestamp").desc())
        ))
        .filter("rank = 1")
        .drop("rank")
    )
    
    # Step 2: MERGE into target
    silver_table = DeltaTable.forName(spark, "silver.customers")
    
    (silver_table.alias("target")
        .merge(
            deduped.alias("source"),
            "target.customer_id = source.customer_id"
        )
        .whenMatchedDelete(condition="source.op = 'D'")
        .whenMatchedUpdateAll(condition="source.op IN ('U', 'I') AND source._cdc_timestamp > target._updated_at")
        .whenNotMatchedInsertAll(condition="source.op != 'D'")
        .execute()
    )

# Trigger streaming MERGE
(spark.readStream
    .table("bronze.customers_cdc")
    .writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", "s3://chk/silver_customers")
    .trigger(processingTime="5 minutes")
    .start()
)
```

```sql
-- SQL MERGE with monotonicity guard
MERGE INTO silver.customers AS target
USING (
  -- Deduplicate source before MERGE
  SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY _cdc_ts DESC) AS rn
    FROM staged_cdc_changes
  ) WHERE rn = 1
) AS source
ON target.customer_id = source.customer_id
WHEN MATCHED AND source.op = 'D' THEN DELETE
WHEN MATCHED AND source._cdc_ts > target._updated_at THEN 
  UPDATE SET target.name = source.name, 
             target.email = source.email,
             target._updated_at = source._cdc_ts
WHEN NOT MATCHED AND source.op != 'D' THEN 
  INSERT (customer_id, name, email, _updated_at)
  VALUES (source.customer_id, source.name, source.email, source._cdc_ts);
```

**MERGE Performance Optimization**:
```sql
-- Add partition predicate to scope file scan
MERGE INTO silver.orders AS target
USING staged_changes AS source
ON target.order_id = source.order_id 
   AND target.order_date >= '2024-01-01'   -- ← CRITICAL: scope to recent partitions
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
```

**SCD Type 2 with Delta MERGE**:
```sql
MERGE INTO silver.customers_scd2 AS target
USING staged_changes AS source
ON target.customer_id = source.customer_id AND target.is_current = true
WHEN MATCHED AND source.op = 'U' AND (
    target.email != source.email OR target.name != source.name
) THEN
  UPDATE SET target.is_current = false, target.valid_to = source.event_ts
WHEN NOT MATCHED THEN
  INSERT (customer_id, name, email, valid_from, valid_to, is_current)
  VALUES (source.customer_id, source.name, source.email, source.event_ts, NULL, true);

-- Then insert the new "current" row (requires second pass or UNION approach)
INSERT INTO silver.customers_scd2
SELECT customer_id, name, email, event_ts, NULL, true
FROM staged_changes s
WHERE op = 'U' AND EXISTS (
  SELECT 1 FROM silver.customers_scd2 t 
  WHERE t.customer_id = s.customer_id
);
```

**Best Practices**:
- Always deduplicate source before MERGE — multiple rows per key = undefined behavior
- Add partition predicates to MERGE ON clause to enable file pruning (critical for large tables)
- Use monotonicity guard (`source.version > target.version`) to handle late arrivals
- OPTIMIZE the target table before heavy MERGE cycles to reduce file fragmentation
- Monitor MERGE operation time via `DESCRIBE HISTORY` — sudden increase = layout degradation
- For high-frequency MERGE (sub-minute), consider append + periodic reconciliation instead

**Interview Answer** (4–6 lines):  
"Delta MERGE is the primary CDC mechanism on Databricks — it handles insert/update/delete from source systems atomically. The three non-negotiables before MERGE: deduplicate the source (multiple rows per key cause non-deterministic updates), add partition predicates to scope file pruning (without this, MERGE scans the entire table), and use a monotonicity guard to reject late-arriving events from overwriting newer data. The performance failure mode is write amplification — MERGE rewrites every Parquet file containing a matched row, so poorly laid-out tables with large files and no partitioning make MERGE extremely slow. I'd optimize layout (liquid clustering on the merge key), keep files at 128–512MB, and OPTIMIZE the target table before heavy MERGE cycles."

---

## 8. Liquid Clustering vs Partitioning vs ZORDER

**One-liner**: Liquid clustering replaces static partitioning and ZORDER with an incremental, background-maintained clustering strategy that optimizes data co-location for any access pattern without requiring table rewrites.

**Why it matters**: "Partition everything by date" is the most common senior-level anti-pattern on Databricks. Understanding the three layout strategies and when to use each separates architects from tool users.

**Core Concepts**:
- **Partitioning**: Physical directory split by column value; excellent for coarse pruning on low-cardinality, stable predicates; disastrous for high-cardinality or changing access patterns
- **ZORDER**: Space-filling curve co-location within files for multiple columns; runs during OPTIMIZE; improves locality but increases maintenance burden and doesn't adapt to new access patterns
- **Liquid Clustering**: Incremental background clustering that reorganizes data across Parquet files for specified columns; adapts over time; OPTIMIZE FULL for full reclustering; no partition directories

**Deep Dive**:

```sql
-- Liquid Clustering (preferred for new tables)
CREATE TABLE sales (
  order_id     BIGINT,
  customer_id  BIGINT,
  product_id   BIGINT,
  order_ts     TIMESTAMP,
  region       STRING,
  amount       DECIMAL(18,2)
)
USING DELTA
CLUSTER BY (customer_id, order_ts);   -- cluster on query filter columns

-- Change clustering keys later (non-breaking, no rewrite needed)
ALTER TABLE sales CLUSTER BY (region, order_ts);

-- Recluster incrementally (run after heavy writes)
OPTIMIZE sales;

-- Full recluster (more thorough, more expensive)
OPTIMIZE sales FULL;

-- Auto-cluster (let Databricks choose based on query patterns)
ALTER TABLE sales CLUSTER BY AUTO;

-- Disable clustering
ALTER TABLE sales CLUSTER BY NONE;
```

```sql
-- Traditional partitioning (use sparingly)
CREATE TABLE events (
  event_id   STRING,
  event_ts   TIMESTAMP,
  event_type STRING,
  user_id    BIGINT
)
USING DELTA
PARTITIONED BY (DATE(event_ts));   -- ONLY if always filtering by date
-- Antipattern: PARTITIONED BY (user_id) → millions of partitions
```

```sql
-- ZORDER (legacy, still useful in some scenarios)
OPTIMIZE orders ZORDER BY (customer_id, order_ts);
-- Co-locates data by these columns within each file
-- Must be re-run after each OPTIMIZE cycle
-- Does not adapt to new access patterns
```

**Three-Way Comparison**:
| Dimension | Partitioning | ZORDER | Liquid Clustering |
|-----------|-------------|--------|-------------------|
| Pruning mechanism | Directory skip | File-level stats | File-level stats (Hilbert curve) |
| Cardinality | Low (< 10K distinct values) | Any | Any |
| Adaptability | None (requires table rewrite) | Re-run OPTIMIZE | Background incremental |
| Maintenance | Manual | Each OPTIMIZE cycle | Incremental, OPTIMIZE FULL for deep |
| Write amplification | High (partitioned writes) | Medium | Low (incremental) |
| Small file risk | Very high (many partitions) | Low | Low |
| Recommended for | Stable low-cardinality filters | Legacy tables | New tables, evolving patterns |

**When to Still Use Partitioning**:
- Filter on date/month/year AND data is always accessed by that partition
- Table receives large daily batch writes aligned to partition boundary
- Compliance requirement to isolate data by date for VACUUM/TTL
- Partition cardinality < 1,000 distinct values expected over table lifetime

**Best Practices**:
- Default to liquid clustering for all new tables
- Cluster by the top 1–4 columns appearing in WHERE/JOIN predicates
- Never partition by high-cardinality columns (user_id, order_id, UUID)
- Run `OPTIMIZE` regularly after heavy writes; `OPTIMIZE FULL` only when needed
- Use `CLUSTER BY AUTO` for tables with evolving or unknown access patterns
- Check `DESCRIBE EXTENDED table` to see current clustering columns

**Interview Answer** (4–6 lines):  
"Partitioning is a directory-level split for coarse, predictable, low-cardinality filters — partition by date only when you always filter by date and cardinality stays manageable. ZORDER co-locates data within files using a space-filling curve but requires manual re-run each OPTIMIZE cycle and doesn't adapt. Liquid clustering is the modern default for new tables: it incrementally reorganizes data using a Hilbert curve, adapts when you change clustering keys (no table rewrite needed), and avoids the small-file explosion caused by over-partitioning. The interview trap is 'partition everything by date' — for a table filtered by `customer_id` and `order_ts`, liquid clustering on those two columns will outperform date partitioning and require less maintenance."

---

## 9. OPTIMIZE & VACUUM — Table Maintenance

**One-liner**: OPTIMIZE compacts small files and improves data layout (clustering/ZORDER); VACUUM removes unreferenced old files to reclaim storage — together they keep Delta tables performant and storage-efficient.

**Why it matters**: Delta tables accumulate small files from streaming writes, MERGE operations, and incremental loads. Without OPTIMIZE, queries degrade as they open thousands of tiny Parquet files. Without VACUUM, storage costs balloon from retained deleted versions.

**Core Concepts**:
- **Small File Problem**: Streaming writes (micro-batch) produce many small files; each file requires a separate S3 LIST/GET — too many files = query latency spikes
- **OPTIMIZE**: Reads and rewrites small files into target-size Parquet files (default 128MB–1GB depending on table size) — does NOT delete old files
- **ZORDER (within OPTIMIZE)**: `OPTIMIZE t ZORDER BY (col)` compacts AND co-locates data by column values
- **VACUUM**: Deletes Parquet files older than retention period (default 7 days) that are no longer referenced by any transaction log entry
- **Retention Period**: `delta.deletedFileRetentionDuration` — controls how far back time travel works; never VACUUM below this
- **Predictive Optimization**: For Unity Catalog managed tables, Databricks automatically schedules OPTIMIZE/VACUUM based on usage patterns

**Deep Dive**:

```sql
-- Basic OPTIMIZE (compaction only)
OPTIMIZE silver.orders;

-- OPTIMIZE with ZORDER (compaction + co-location)
OPTIMIZE silver.orders ZORDER BY (customer_id, order_ts);

-- OPTIMIZE scoped to a partition (faster, less expensive)
OPTIMIZE silver.orders WHERE order_date = '2024-01-15';

-- OPTIMIZE FULL (for liquid clustering tables — deep recluster)
OPTIMIZE silver.orders FULL;

-- VACUUM (removes files older than 7-day default)
VACUUM silver.orders;

-- VACUUM with explicit retention (be careful — reduces time travel window)
VACUUM silver.orders RETAIN 168 HOURS;  -- 7 days

-- VACUUM dry-run (show what WOULD be deleted without deleting)
VACUUM silver.orders DRY RUN;

-- Check VACUUM retention setting
DESCRIBE EXTENDED silver.orders;
-- Look for: delta.deletedFileRetentionDuration

-- Adjust retention
ALTER TABLE silver.orders SET TBLPROPERTIES (
  'delta.deletedFileRetentionDuration' = 'interval 30 days'
);
```

```python
# Auto-optimize at write time (reduces need for periodic OPTIMIZE)
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")   # merge small output files
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")     # compact after write

# Or set at table level
spark.sql("""
  ALTER TABLE silver.orders SET TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
  )
""")
```

```python
# Maintenance schedule as Databricks Workflow
# Run nightly via job task:
# Task 1: OPTIMIZE (compact files)
spark.sql("OPTIMIZE silver.orders")

# Task 2: VACUUM (clean old files, 7-day retention)
spark.sql("VACUUM silver.orders RETAIN 168 HOURS")

# Monitor file health
df = spark.sql("DESCRIBE HISTORY silver.orders").limit(10)
display(df)

# Check number of files (too many = needs OPTIMIZE)
spark.sql("""
  SELECT count(*) as file_count, 
         sum(size) / 1e9 as total_gb,
         avg(size) / 1e6 as avg_mb
  FROM (DESCRIBE DETAIL silver.orders)
""")
```

**OPTIMIZE Timing Strategy**:
| Write Pattern | OPTIMIZE Frequency |
|---------------|-------------------|
| High-frequency streaming (micro-batch) | After each batch OR every 1–4 hours |
| Hourly batch loads | Every 4–6 hours |
| Daily batch loads | Daily after load completes |
| Weekly full loads | Weekly after load |
| Read-heavy (rarely written) | Monthly or on-demand |

**VACUUM Safety Rules**:
- NEVER vacuum with retention < your time-travel SLA
- NEVER vacuum a table being used by concurrent streaming jobs (streaming checkpoints may reference old files)
- Always run `DRY RUN` first in production to verify what will be deleted
- Disable Delta's safety check `spark.databricks.delta.retentionDurationCheck.enabled = false` only if you fully understand implications

**Best Practices**:
- Enable `autoOptimize.optimizeWrite` and `autoCompact` for all streaming tables
- Use predictive optimization for Unity Catalog managed tables — eliminates manual scheduling
- Separate OPTIMIZE and VACUUM into different jobs — OPTIMIZE is compute-heavy, VACUUM is I/O-heavy
- Target file sizes: 128MB–512MB for most tables; up to 1GB for scan-heavy analytics tables
- Monitor `DESCRIBE DETAIL` for `numFiles` — more than 10K files on a table is a warning sign

**Interview Answer** (4–6 lines):  
"OPTIMIZE compacts small files into right-sized Parquet files (128MB–1GB target) to reduce the number of files queries must open — small files are the number-one Databricks performance killer after streaming writes. VACUUM removes files older than the retention period that are no longer live in any transaction log entry — without it, storage costs compound indefinitely. The key operational constraint: never VACUUM below your time-travel retention SLA, and never VACUUM a table with active streaming readers whose checkpoints may reference old files. For production, I enable `autoOptimize.optimizeWrite` at the table level for streaming tables, and use predictive optimization for Unity Catalog managed tables so the platform handles scheduling automatically."

---

## 10. Photon Engine & Vectorized Execution

**One-liner**: Photon is Databricks' native vectorized C++ query engine that replaces JVM-based Spark execution for supported operations, delivering 2–8× speedups for SQL and DataFrame workloads by processing columnar data in CPU-efficient batches.

**Why it matters**: Photon is a free performance multiplier for SQL workloads — same code, faster execution. But it has coverage limitations, and falling back to the JVM mid-query negates the benefit. Understanding when Photon helps (and doesn't) prevents false expectations.

**Core Concepts**:
- **Vectorized Execution**: Processes columns as arrays rather than row-by-row, enabling SIMD CPU instructions and better cache utilization
- **C++ Native**: Avoids JVM overhead (GC pauses, object serialization, boxing/unboxing)
- **Columnar Format**: Works with Parquet columnar data natively — no row-conversion overhead
- **Coverage**: Most SQL operations, DataFrame transformations, Delta reads/writes; NOT all Python UDFs, complex ML operations, or custom Spark extensions
- **Fallback Behavior**: Unsupported operations fall back to JVM Spark transparently — queries don't fail, but the segment runs slower
- **Availability**: Available on all Databricks runtimes ≥ 9.1 LTS; enabled by default on SQL Warehouses; opt-in on job clusters

**Deep Dive**:

```sql
-- Photon-accelerated workloads (fast)
SELECT customer_id, 
       COUNT(*)           AS order_count,
       SUM(amount)        AS total_revenue,
       AVG(amount)        AS avg_order_value,
       MAX(order_ts)      AS last_order_ts
FROM silver.orders
WHERE order_ts >= '2024-01-01'
  AND region = 'US-WEST'
GROUP BY customer_id
ORDER BY total_revenue DESC
LIMIT 1000;

-- Window functions — Photon-accelerated
SELECT customer_id, order_id, amount,
       SUM(amount) OVER (PARTITION BY customer_id ORDER BY order_ts) AS running_total,
       ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_ts DESC) AS rn
FROM silver.orders;

-- Joins — Photon-accelerated
SELECT o.order_id, c.name, p.product_name, o.amount
FROM silver.orders o
JOIN silver.customers c ON o.customer_id = c.customer_id
JOIN silver.products p  ON o.product_id = p.product_id;
```

```python
# Verify Photon is being used — check execution plan
df = spark.sql("""
  SELECT region, SUM(amount) FROM silver.orders 
  GROUP BY region
""")
df.explain("formatted")
# Look for "PhotonGroupingAgg", "PhotonFilter", "PhotonProject" nodes

# Python UDFs bypass Photon — avoid for hot paths
from pyspark.sql.functions import udf
@udf("double")
def slow_calc(x):
    return x * 1.1   # Forces Python serialization, bypasses Photon

# Use built-in functions instead (Photon-native)
df.withColumn("adjusted", col("amount") * 1.1)  # Photon-accelerated
```

**Photon Coverage Matrix**:
| Operation | Photon Status |
|-----------|--------------|
| SELECT, filter, projection | ✅ Fully accelerated |
| Aggregations (COUNT, SUM, AVG, MAX, MIN) | ✅ Fully accelerated |
| Window functions | ✅ Fully accelerated |
| Hash joins, broadcast joins | ✅ Fully accelerated |
| Sort, ORDER BY | ✅ Fully accelerated |
| Delta reads/writes | ✅ Fully accelerated |
| Python UDFs | ❌ Falls back to JVM Spark |
| Pandas UDFs (Arrow) | ⚠️ Partial — depends on operation |
| Custom Spark extensions | ❌ Falls back to JVM Spark |
| Complex ML operations | ❌ Falls back to JVM Spark |

**Photon Pricing**:
- SQL Warehouses: Photon included, higher DBU rate than non-Photon compute
- Job clusters: Photon DBU rate ~2× higher — need net throughput gain > 2× for cost neutrality
- Best ROI: complex SQL, large table scans, heavy aggregations on SQL Warehouses

**Best Practices**:
- Default to Databricks SQL Warehouses for BI/SQL workloads — Photon enabled by default
- Avoid Python UDFs on hot Photon code paths — use built-in SQL functions or Scala UDFs
- Verify Photon is being used via `explain("formatted")` for critical queries
- On job clusters, profile DBU cost vs wall-clock speedup before committing to Photon tier
- Keep Databricks Runtime current — Photon coverage expands with each release

**Interview Answer** (4–6 lines):  
"Photon is Databricks' native C++ vectorized engine that replaces JVM Spark execution for supported operations — it processes columnar Parquet data in SIMD-friendly batches, avoiding JVM GC overhead and row serialization. The key interview nuance is coverage: Photon accelerates standard SQL, aggregations, joins, and Delta reads/writes, but falls back to JVM Spark transparently for Python UDFs or unsupported operations — so you can't assume an entire pipeline runs under Photon. The practical implication: design hot paths using native SQL functions and DataFrame operations, not Python UDFs, to stay in the Photon execution path. SQL Warehouses have Photon enabled by default and are the right choice for BI and serving workloads where Photon's SQL coverage is highest."

---

## 11. Databricks SQL Warehouses & Serving

**One-liner**: SQL Warehouses are purpose-built serverless/classic compute endpoints for SQL query serving, BI concurrency, and dashboard workloads — isolated from ETL compute and optimized for multi-user query throughput.

**Why it matters**: Running BI dashboards on general-purpose ETL clusters is a classic architecture mistake — noisy-neighbor problems, unpredictable query latency, and cost waste. SQL Warehouses provide the right isolation, auto-scaling, and result caching for serving use cases.

**Core Concepts**:
- **SQL Warehouse Types**:
  - *Serverless*: Databricks-managed compute, <5s startup, per-second billing, recommended default
  - *Pro*: Customer-account compute, more customization, supports Photon + advanced features
  - *Classic*: Legacy, limited features, avoid for new deployments
- **Auto-Scaling**: Adds/removes clusters as concurrent query load changes (scale up = more parallel queries, not bigger queries)
- **Result Cache**: Query results cached for 24h; identical queries served from cache instantly (no compute)
- **Query Queue**: Concurrent queries queue when all clusters are busy; scale-up policy controls when new clusters spin up
- **Warehouse Sizing**: T-shirt sizes (2X-Small to 4X-Large) control per-cluster query capacity; scaling controls concurrency

**Deep Dive**:

```sql
-- Check warehouse query history and performance
SELECT 
  query_id,
  query_text,
  duration / 1000.0 AS duration_sec,
  rows_produced,
  read_bytes / 1e9 AS read_gb,
  status,
  error_message
FROM system.query.history
WHERE warehouse_id = '<your-warehouse-id>'
  AND start_time >= DATEADD(hour, -24, CURRENT_TIMESTAMP())
ORDER BY duration DESC
LIMIT 50;

-- Expensive queries per warehouse (cost analysis)
SELECT 
  user_name,
  COUNT(*) AS query_count,
  AVG(duration / 1000.0) AS avg_duration_sec,
  MAX(duration / 1000.0) AS max_duration_sec,
  SUM(read_bytes) / 1e12 AS total_tb_scanned
FROM system.query.history
WHERE warehouse_id = '<warehouse-id>'
GROUP BY user_name
ORDER BY total_tb_scanned DESC;
```

```python
# Databricks SQL connector for external applications
from databricks import sql

with sql.connect(
    server_hostname="<workspace>.azuredatabricks.net",
    http_path="/sql/1.0/warehouses/<warehouse-id>",
    access_token="<pat>"
) as connection:
    with connection.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) FROM gold.daily_revenue WHERE report_date = current_date()")
        result = cursor.fetchall()
        print(result)
```

**Warehouse Sizing Strategy**:
```
Sizing rule of thumb:
- Query complexity → choose T-shirt size (bigger = more memory/CPU per query)
- Concurrency → choose scaling (min/max clusters control parallel capacity)

2X-Small: Simple queries, <10 concurrent users
Small: Standard BI, 10-50 concurrent users  
Medium: Complex aggregations, 50-200 concurrent users
Large: Very complex queries, heavy transformations
X-Large+: Reserved for specific heavy analytical workloads

Auto-scaling:
  min_num_clusters = 1    (cost control)
  max_num_clusters = 10   (concurrency ceiling)
  auto_stop_mins = 10     (idle shutdown)
```

**Result Cache Behavior**:
```
Query A executes at 9:00 → scans data, returns results, cached
Query A executes at 9:15 → cache hit, returns in <100ms, no compute
Query A executes at 9:30 (after table write) → cache invalidated, re-executes

Cache is invalidated when:
  - Underlying Delta table is written to
  - 24 hours elapse
  - Warehouse restarts
```

**Best Practices**:
- Use Serverless warehouses by default — instant startup, no cold-start latency for BI users
- Separate SQL warehouses by workload tier (dev, prod, high-priority, bulk-ETL)
- Set `auto_stop_mins = 5-10` for dev/ad-hoc warehouses to prevent idle DBU burn
- Use result cache aggressively — design gold tables to be stable between refreshes
- Enable query federation only when necessary — pushes cost to remote system
- Monitor `system.query.history` for expensive queries and optimize rather than over-sizing the warehouse

**Interview Answer** (4–6 lines):  
"SQL Warehouses are the right compute for BI and SQL serving — isolated from ETL, with auto-scaling for concurrency, result caching, and sub-5-second startup on serverless. The architectural principle is strict workload isolation: never serve dashboards from general ETL clusters, or you get noisy-neighbor latency spikes. I size by query complexity (T-shirt size) and concurrency (min/max clusters), use serverless by default for instant startup, and monitor `system.query.history` to find expensive queries to optimize rather than always reaching for bigger hardware. Result caching is underutilized — for stable Gold aggregations queried repeatedly throughout the day, it effectively makes query cost approach zero."

---

## 12. Delta Change Data Feed (CDF)

**One-liner**: Delta CDF (Change Data Feed) exposes row-level change events (insert, update_preimage, update_postimage, delete) from a Delta table as a structured stream — enabling downstream incremental propagation without re-scanning the full table.

**Why it matters**: CDF eliminates the need to compare full table snapshots for downstream updates. It's the Databricks-native mechanism for silver → gold incremental propagation, materialized view refresh, and cross-table dependency chains.

**Core Concepts**:
- **Change Types**: `insert`, `update_preimage` (before), `update_postimage` (after), `delete`
- **`_change_type` column**: Added to CDF output identifying the change type
- **`_commit_version` and `_commit_timestamp`**: Metadata columns for ordering and watermarking
- **Batch CDF read**: `readChanges` option with version range for offline incremental processing
- **Streaming CDF read**: `readStream` with `readChangeFeed = true` for continuous downstream propagation
- **Prerequisite**: `delta.enableChangeDataFeed = true` must be set on the source table BEFORE changes start — historical changes before enabling are not available

**Deep Dive**:

```sql
-- Enable CDF on an existing table
ALTER TABLE silver.customers 
SET TBLPROPERTIES (delta.enableChangeDataFeed = true);

-- Enable on CREATE
CREATE TABLE silver.customers (
  customer_id BIGINT,
  name STRING,
  email STRING,
  updated_at TIMESTAMP
) TBLPROPERTIES (delta.enableChangeDataFeed = true);
```

```python
# Batch CDF read — process changes between versions
changes = (
    spark.read
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", 5)        # From version 5
    .option("endingVersion", 10)         # To version 10
    .table("silver.customers")
)
# Alternatively by timestamp:
# .option("startingTimestamp", "2024-01-15 00:00:00")
# .option("endingTimestamp",   "2024-01-16 00:00:00")

changes.show()
# customer_id | name | email | _change_type     | _commit_version | _commit_timestamp
# 101         | Alice | ...  | update_postimage | 7               | 2024-01-15 10:30:00
# 101         | Alice | ...  | update_preimage  | 7               | 2024-01-15 10:30:00
# 202         | Bob   | ...  | delete           | 8               | 2024-01-15 11:00:00
# 303         | Carol | ...  | insert           | 9               | 2024-01-15 12:00:00
```

```python
# Streaming CDF — continuous downstream propagation
cdf_stream = (
    spark.readStream
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", "latest")
    .table("silver.customers")
)

def propagate_to_gold(batch_df, batch_id):
    """Apply changes from silver CDF to gold aggregation table"""
    
    # Extract only relevant change types
    inserts_updates = batch_df.filter(
        col("_change_type").isin(["insert", "update_postimage"])
    )
    deletes = batch_df.filter(col("_change_type") == "delete")
    
    gold_table = DeltaTable.forName(spark, "gold.customer_summary")
    
    # Upsert inserts/updates
    if inserts_updates.count() > 0:
        (gold_table.alias("t")
            .merge(inserts_updates.alias("s"), "t.customer_id = s.customer_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )
    
    # Handle deletes
    if deletes.count() > 0:
        delete_ids = deletes.select("customer_id")
        (gold_table.alias("t")
            .merge(delete_ids.alias("s"), "t.customer_id = s.customer_id")
            .whenMatchedDelete()
            .execute()
        )

(cdf_stream
    .writeStream
    .foreachBatch(propagate_to_gold)
    .option("checkpointLocation", "s3://chk/gold_customer_summary")
    .trigger(processingTime="5 minutes")
    .start()
)
```

**CDF vs Full Snapshot Comparison**:
| Approach | Scan Volume | Latency | Complexity |
|----------|-------------|---------|------------|
| Full table scan | 100% of data every run | Hours | Low |
| CDF incremental | Only changed rows | Minutes | Medium |
| MERGE without CDF | Read entire source | Medium | Medium |
| CDF + streaming | Changed rows only, continuous | Seconds–minutes | Medium-High |

**Best Practices**:
- Enable CDF on all Silver tables that feed Gold — eliminates full-scan propagation
- Use `_commit_version` as a watermark for ordered processing
- Only read `update_postimage` for most downstream use cases — `preimage` needed only for auditing
- CDF retention follows Delta log retention — ensure it's set appropriately for batch job cadence
- Do not use CDF for Bronze-to-Silver (use Auto Loader); CDF is for Silver-to-Gold and downstream

**Interview Answer** (4–6 lines):  
"Delta CDF exposes row-level changes (insert/update/delete) as a readable stream — enabling downstream tables to consume only what changed rather than re-scanning the full source table. This is the Databricks-native mechanism for Silver-to-Gold incremental propagation: instead of a nightly full table join, Gold tables subscribe to CDF and apply only the day's changes. The key constraints: CDF must be enabled before changes start (no retroactive access), and it follows Delta log retention — if your batch runs less frequently than the retention window, you'll miss changes. I use `update_postimage` for most downstream work and `_commit_version` as an ordering watermark in streaming consumers."

---

## 13. Spark Structured Streaming on Databricks

**One-liner**: Databricks extends Spark Structured Streaming with Delta Lake as a first-class sink, enhanced Auto Loader source, Photon-accelerated micro-batches, and operational tooling (streaming query dashboards, restart recovery) for production-grade continuous pipelines.

**Why it matters**: Most real-time pipelines on Databricks use Structured Streaming + Delta, not a separate streaming engine. Understanding trigger modes, stateful operations, checkpointing, and the `foreachBatch` pattern is required at senior level.

**Core Concepts**:
- **Micro-batch execution**: Default mode — processes batches at defined intervals; trade-off between latency and throughput
- **Trigger modes**: `processingTime`, `availableNow`, `continuous` (experimental), `once` (deprecated)
- **Checkpoint**: State store + progress metadata — mandatory for exactly-once semantics and restart recovery
- **State store**: RocksDB-backed (default on Databricks) for scalable stateful operations
- **foreachBatch**: Escape hatch for complex sink logic — apply arbitrary DataFrame operations per micro-batch
- **Watermark**: Event-time bound after which late data is dropped from stateful computations

**Deep Dive**:

```python
# Production streaming pattern: Auto Loader → Delta with foreachBatch
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Source: Auto Loader reading JSON events
events_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "s3://chk/events/schema")
    .load("s3://raw/events/")
    .withWatermark("event_ts", "2 hours")  # allow 2h late arrivals
)

# Stateful windowed aggregation
windowed_agg = (
    events_stream
    .groupBy(
        F.window("event_ts", "10 minutes", "5 minutes"),  # 10-min window, 5-min slide
        "user_id",
        "event_type"
    )
    .agg(
        F.count("*").alias("event_count"),
        F.sum("value").alias("total_value")
    )
)

# Sink: Delta table with MERGE for late-arrival handling
def upsert_aggregates(batch_df, batch_id):
    silver = DeltaTable.forName(spark, "silver.user_events_agg")
    (silver.alias("t")
        .merge(
            batch_df.alias("s"),
            "t.user_id = s.user_id AND t.window = s.window AND t.event_type = s.event_type"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

query = (
    windowed_agg
    .writeStream
    .foreachBatch(upsert_aggregates)
    .option("checkpointLocation", "s3://chk/user_events_agg")
    .trigger(processingTime="5 minutes")
    .outputMode("update")
    .start()
)

# Monitor the stream
query.status
query.lastProgress
query.awaitTermination()
```

```python
# Trigger mode comparison
.trigger(processingTime="30 seconds")  # continuous micro-batch — for low-latency pipelines
.trigger(processingTime="5 minutes")   # moderate latency — most ETL use cases
.trigger(availableNow=True)            # process all backlog then stop — scheduled job pattern
.trigger(once=True)                    # DEPRECATED: use availableNow

# RocksDB state store (default on Databricks — better than in-memory for large state)
spark.conf.set(
    "spark.sql.streaming.stateStore.providerClass",
    "com.databricks.sql.streaming.state.RocksDBStateStoreProvider"
)
# RocksDB benefits: persistent state across restarts, large state without OOM
```

```python
# Checkpoint recovery — restart from last checkpoint
# Simply re-run the same streaming query with the same checkpointLocation
# Databricks will recover state and resume from where it left off

# Check streaming query metrics
display(spark.streams.active)  # list all active streams
for stream in spark.streams.active:
    print(f"{stream.name}: {stream.status}")
    print(f"Lag: {stream.lastProgress.get('numInputRows', 0)} rows/trigger")
```

**State Management for Streaming**:
```python
# Arbitrary stateful processing with applyInPandasWithState (Python)
from pyspark.sql.streaming.state import GroupStateTimeout
import pandas as pd

def update_session_state(key, pdfs, state):
    """Track user session state across micro-batches"""
    # key = (user_id,)
    # pdfs = pandas DataFrame of events for this key in this batch
    # state = current state for this key
    
    if state.hasTimedOut:
        # Session expired — emit final session record
        session = state.get
        yield pd.DataFrame([{"user_id": key[0], "session_end": True, **session}])
        state.remove()
        return
    
    # Update state with new events
    current = state.get if state.exists else {"event_count": 0, "start_ts": None}
    for _, row in pdfs.iterrows():
        current["event_count"] += 1
        if current["start_ts"] is None:
            current["start_ts"] = row["event_ts"]
    
    state.update(current)
    state.setTimeoutDuration(30 * 60 * 1000)  # 30-minute session timeout
    yield pd.DataFrame()  # no output until timeout

result = (events_stream
    .groupBy("user_id")
    .applyInPandasWithState(
        update_session_state,
        outputStructType="user_id STRING, session_end BOOLEAN, event_count LONG, start_ts TIMESTAMP",
        stateStructType="event_count LONG, start_ts TIMESTAMP",
        outputMode="append",
        timeoutConf=GroupStateTimeout.ProcessingTimeTimeout
    )
)
```

**Best Practices**:
- Use RocksDB state store for all stateful streaming — prevents OOM on large state
- Always set watermarks for event-time operations — otherwise state grows unbounded
- Use `availableNow` trigger for scheduled pipelines — cleaner than `once`, faster than continuous
- Checkpoint location must be in durable cloud storage — loss of checkpoint = full replay
- Monitor `numInputRows` and trigger batch duration — these indicate backpressure or source lag
- Separate streaming pipeline clusters from batch ETL — streaming needs stable, long-running compute

**Interview Answer** (4–6 lines):  
"Structured Streaming on Databricks uses Delta as a native sink, which gives you ACID writes, time travel on streaming output, and `foreachBatch` for complex upsert logic. The key operational decisions are trigger interval (tradeoff between latency and throughput), watermark duration (controls late data tolerance and state cleanup), and state store backend (RocksDB by default on Databricks — handles large state without OOM). The checkpoint is the backbone of exactly-once delivery — I always store it in durable cloud storage and never change it mid-pipeline. For stateful aggregations with late arrivals, I use watermarks + `foreachBatch` with Delta MERGE so late events correctly update partially-computed windows rather than being dropped."

---

## 14. Delta Live Tables (DLT / Lakeflow Pipelines)

**One-liner**: Delta Live Tables (now branded Lakeflow Pipelines) is Databricks' declarative pipeline framework where you define tables as Python/SQL functions and the platform manages dependency ordering, incremental updates, data quality enforcement, and automatic retries.

**Why it matters**: DLT shifts pipeline development from imperative (how to run) to declarative (what to compute), reducing boilerplate code for dependency management, incremental logic, and quality gating. Senior engineers need to understand when DLT adds value vs when it adds abstraction overhead.

**Core Concepts**:
- **Streaming Table**: `@dlt.table` + `spark.readStream` — continuously updated as new data arrives
- **Materialized View**: `@dlt.table` + `spark.read` — recomputed when upstream tables change
- **Live View**: Logical view computed on-the-fly, not materialized
- **Expectations**: Data quality rules declared as `@dlt.expect`, `@dlt.expect_or_drop`, `@dlt.expect_or_fail`
- **Incremental Processing**: DLT handles checkpoint management, incremental reads from Auto Loader and Delta tables
- **Pipeline Modes**: Triggered (run on schedule) vs Continuous (always-on streaming)

**Deep Dive**:

```python
import dlt
from pyspark.sql import functions as F

# Bronze: Auto Loader ingestion (streaming table)
@dlt.table(
    name="bronze_orders",
    comment="Raw orders from S3, append-only",
    table_properties={"quality": "bronze"}
)
def bronze_orders():
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", "/dlt/schemas/orders")
        .load("s3://raw/orders/")
        .withColumn("_ingestion_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )

# Silver: Cleaned + quality-gated streaming table
@dlt.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dlt.expect_or_drop("positive_amount", "amount > 0")
@dlt.expect("valid_customer", "customer_id IS NOT NULL")  # warn but keep
@dlt.table(
    name="silver_orders",
    comment="Cleaned, validated orders",
    table_properties={"quality": "silver"}
)
def silver_orders():
    return (
        dlt.read_stream("bronze_orders")
        .select(
            F.col("order_id").cast("bigint"),
            F.col("customer_id").cast("bigint"),
            F.col("amount").cast("decimal(18,2)"),
            F.to_timestamp("order_ts").alias("order_ts"),
            "_ingestion_ts"
        )
        .dropDuplicates(["order_id"])
    )

# Gold: Business aggregation (materialized view)
@dlt.table(
    name="gold_daily_revenue",
    comment="Daily revenue by region"
)
def gold_daily_revenue():
    return (
        dlt.read("silver_orders")                          # batch read (not stream)
        .join(dlt.read("silver_customers"), "customer_id")
        .groupBy(
            F.to_date("order_ts").alias("order_date"),
            "region"
        )
        .agg(F.sum("amount").alias("daily_revenue"),
             F.count("*").alias("order_count"))
    )
```

```sql
-- SQL DLT syntax
CREATE OR REFRESH STREAMING TABLE bronze_orders
COMMENT "Raw orders landing zone"
AS SELECT *, current_timestamp() AS _ingestion_ts
FROM cloud_files("s3://raw/orders/", "json");

CREATE OR REFRESH STREAMING TABLE silver_orders (
  CONSTRAINT valid_order_id EXPECT (order_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT positive_amount EXPECT (amount > 0) ON VIOLATION DROP ROW
)
AS SELECT 
  CAST(order_id AS BIGINT) AS order_id,
  CAST(customer_id AS BIGINT) AS customer_id,
  order_ts::TIMESTAMP,
  amount::DECIMAL(18,2)
FROM STREAM(LIVE.bronze_orders)
WHERE order_id IS NOT NULL;

-- Materialized View
CREATE OR REFRESH MATERIALIZED VIEW gold_daily_revenue
AS SELECT DATE(order_ts) AS order_date, SUM(amount) AS daily_revenue
FROM LIVE.silver_orders
GROUP BY 1;
```

**DLT Pipeline Configuration**:
```json
{
  "name": "orders_medallion_pipeline",
  "edition": "ADVANCED",
  "target": "production_lakehouse",
  "clusters": [{"num_workers": 4}],
  "continuous": false,
  "libraries": [{"notebook": {"path": "/Pipelines/orders_dlt"}}],
  "configuration": {
    "source_path": "s3://raw/orders/",
    "env": "prod"
  }
}
```

**DLT vs Manual Streaming**:
| Dimension | DLT | Manual Structured Streaming |
|-----------|-----|----------------------------|
| Dependency management | Automatic DAG | Manual job ordering |
| Incremental logic | Built-in | Write yourself |
| Data quality | `@expect` framework | Custom validation code |
| Observability | Built-in pipeline UI | Custom metrics |
| Flexibility | Constrained by framework | Full control |
| Debugging | Harder | Standard Spark debugging |

**Best Practices**:
- Use DLT for Bronze→Silver→Gold medallion pipelines with clear dependency chains
- Always add expectations to Silver tables — fail fast on data quality issues
- Prefer `expect_or_drop` over `expect_or_fail` in production — prevents pipeline halt on bad data
- Use triggered (not continuous) mode for batch-style workloads to control cost
- Store DLT pipeline definitions in Git for version control and CI/CD
- Use `dlt.read_stream` for upstream streaming tables, `dlt.read` for batch (materialized views)

**Interview Answer** (4–6 lines):  
"DLT (Lakeflow Pipelines) is Databricks' declarative pipeline framework — you define tables as functions with `@dlt.table`, declare quality constraints with `@expect`, and the platform resolves dependencies, manages incremental state, and retries failures automatically. The key value-add is the data quality gating layer: `expect_or_drop` removes bad rows silently while continuing the pipeline, `expect_or_fail` halts on violations — this replaces dozens of lines of custom validation code. I use DLT for multi-table medallion pipelines where dependency ordering and quality enforcement are the pain points. For complex custom logic (multi-table MERGE patterns, custom stateful processing), manual Structured Streaming gives more control and is easier to debug."

---

## 15. MLflow on Databricks

**One-liner**: MLflow on Databricks is a managed experiment tracking, model registry, and model serving platform fully integrated with Unity Catalog — tracking all ML runs, versioning models, and deploying them to low-latency serving endpoints.

**Why it matters**: At senior DE level, you need to understand how ML workflows intersect with data pipelines — feature engineering, training data lineage, model versioning, and serving infrastructure are all data engineering concerns.

**Core Concepts**:
- **Experiment Tracking**: Log parameters, metrics, artifacts for every training run — compare runs, reproduce results
- **MLflow Registry (Unity Catalog)**: Versioned model storage in catalog namespace (`catalog.schema.model`) with lifecycle stages
- **Model Serving**: Databricks Model Serving deploys registered models as REST endpoints with auto-scaling
- **`mlflow.autolog()`**: Automatically logs parameters/metrics for supported frameworks (sklearn, XGBoost, PyTorch, Spark ML)
- **Feature Store Integration**: Links models to Feature Store features for training-serving consistency tracking

**Deep Dive**:

```python
import mlflow
import mlflow.sklearn
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.model_selection import train_test_split
from sklearn.metrics import roc_auc_score

# Set experiment
mlflow.set_experiment("/ML/churn_prediction")

# Training run with MLflow tracking
with mlflow.start_run(run_name="gbm_v2_tuned") as run:
    
    # Log parameters
    params = {"n_estimators": 200, "max_depth": 5, "learning_rate": 0.05}
    mlflow.log_params(params)
    
    # Log input dataset (lineage tracking)
    mlflow.log_input(
        mlflow.data.from_spark(training_df, "silver.customer_features", targets="churn_flag"),
        context="training"
    )
    
    # Train model
    model = GradientBoostingClassifier(**params)
    model.fit(X_train, y_train)
    
    # Log metrics
    auc = roc_auc_score(y_test, model.predict_proba(X_test)[:, 1])
    mlflow.log_metric("auc_roc", auc)
    mlflow.log_metric("f1_score", f1_score(y_test, model.predict(X_test)))
    
    # Log model with signature
    from mlflow.models import infer_signature
    signature = infer_signature(X_train, model.predict(X_train))
    mlflow.sklearn.log_model(
        model,
        artifact_path="churn_model",
        signature=signature,
        registered_model_name="prod_catalog.ml_models.churn_prediction"
    )
    
    print(f"Run ID: {run.info.run_id}, AUC: {auc:.4f}")

# Promote model to production alias
client = mlflow.MlflowClient()
client.set_registered_model_alias(
    name="prod_catalog.ml_models.churn_prediction",
    alias="champion",
    version=3
)
```

```python
# Load model for batch scoring in a Databricks job
import mlflow.pyfunc

# Load production champion model
model = mlflow.pyfunc.load_model(
    "models:/prod_catalog.ml_models.churn_prediction@champion"
)

# Score Spark DataFrame (pandas UDF under the hood)
scored_df = (
    spark.table("silver.customers_features")
    .withColumn("churn_probability", 
        mlflow.pyfunc.spark_udf(spark, 
            "models:/prod_catalog.ml_models.churn_prediction@champion"
        )(*feature_cols)
    )
)
```

```python
# MLflow autologging — simplest path for standard frameworks
mlflow.sklearn.autolog(
    log_models=True,
    log_datasets=True,
    log_post_training_metrics=True
)
# Now all sklearn fit() calls automatically log everything
```

**MLflow in Data Engineering Context**:
```
Data Pipeline           MLflow Touch Points
─────────────────       ──────────────────────────────────────
Silver Features    ──→  Training dataset logged as mlflow.data input
Feature Engineering──→  Feature importance + schema logged as artifact  
Model Training     ──→  Params + metrics + model artifact logged
Model Registry     ──→  Version control, aliases (champion/challenger)
Batch Scoring Job  ──→  Load model from registry, score production data
Model Serving      ──→  REST endpoint deployment for real-time scoring
Drift Detection    ──→  Log production vs training distribution metrics
```

**Best Practices**:
- Always log input datasets with `mlflow.log_input` — enables training data lineage
- Use model aliases (`@champion`, `@challenger`) not version numbers in production code
- Store registered models in Unity Catalog (`catalog.schema.model`) for governance and lineage
- Log model signature to ensure input schema validation at serving time
- Automate model promotion via CI/CD: validation job → set alias → deploy

**Interview Answer** (4–6 lines):  
"MLflow on Databricks handles the full ML lifecycle: experiment tracking (parameters, metrics, artifacts per training run), model registry with versioned staging/production lifecycle, and model serving endpoints. The data engineering angle is lineage: MLflow integrates with Unity Catalog so every model is linked to its training dataset, feature schema, and pipeline version — critical for debugging model drift and regulatory compliance. I use model aliases (`@champion`, `@challenger`) rather than version numbers in production code so promoting a new model version doesn't require pipeline changes, just updating the alias in the registry. For batch scoring pipelines, I load the registered model as a Spark UDF to score entire Delta tables efficiently."

---

## 16. Databricks Workflows & Job Orchestration

**One-liner**: Databricks Workflows is the native orchestration layer for multi-task pipelines — supporting notebook/JAR/Python/DLT/SQL tasks with dependencies, retries, alerting, and parameterization, all integrated with Unity Catalog compute and governance.

**Why it matters**: Production data pipelines require scheduling, dependency management, retries, and SLA alerting. Understanding Workflows vs external orchestrators (Airflow/dbt) and when to use each is a common architect-level question.

**Core Concepts**:
- **Job**: A collection of tasks with a schedule and cluster configuration
- **Task Types**: Notebook, Python script, JAR, Spark Submit, SQL, DLT pipeline, dbt, Condition, For Each loop
- **Task Dependencies**: DAG of tasks with `depends_on` — parallel execution where possible
- **Cluster Configuration**: Job clusters (ephemeral, created per run), all-purpose (reused but expensive), or serverless (recommended)
- **Parameters**: `{{job.parameters}}` for runtime injection; `dbutils.widgets` for notebook parameter extraction
- **Job Clusters vs All-Purpose**: Job clusters terminate after run (cost-efficient); all-purpose persist (avoid for production ETL)
- **Repair Run**: Re-run only failed/skipped tasks in a completed run — critical for partial failure recovery

**Deep Dive**:

```json
// Databricks Workflow definition (JSON / Terraform)
{
  "name": "orders_medallion_pipeline",
  "schedule": {
    "quartz_cron_expression": "0 0 6 * * ?",
    "timezone_id": "UTC"
  },
  "job_clusters": [{
    "job_cluster_key": "etl_cluster",
    "new_cluster": {
      "spark_version": "14.3.x-scala2.12",
      "node_type_id": "m5d.2xlarge",
      "num_workers": 4,
      "spark_conf": {
        "spark.databricks.delta.optimizeWrite.enabled": "true",
        "spark.databricks.delta.autoCompact.enabled": "true"
      }
    }
  }],
  "tasks": [
    {
      "task_key": "ingest_bronze",
      "notebook_task": {
        "notebook_path": "/Pipelines/01_bronze_ingestion",
        "base_parameters": {"source_date": "{{job.start_time.iso_date}}"}
      },
      "job_cluster_key": "etl_cluster",
      "timeout_seconds": 1800,
      "max_retries": 2,
      "retry_on_timeout": true
    },
    {
      "task_key": "transform_silver",
      "depends_on": [{"task_key": "ingest_bronze"}],
      "notebook_task": {"notebook_path": "/Pipelines/02_silver_transform"},
      "job_cluster_key": "etl_cluster"
    },
    {
      "task_key": "build_gold_sales",
      "depends_on": [{"task_key": "transform_silver"}],
      "sql_task": {
        "query": {"query_id": "<saved-query-id>"},
        "warehouse_id": "<sql-warehouse-id>"
      }
    },
    {
      "task_key": "build_gold_customers",
      "depends_on": [{"task_key": "transform_silver"}],
      "notebook_task": {"notebook_path": "/Pipelines/04_gold_customers"},
      "job_cluster_key": "etl_cluster"
    },
    {
      "task_key": "dq_validation",
      "depends_on": [
        {"task_key": "build_gold_sales"},
        {"task_key": "build_gold_customers"}
      ],
      "notebook_task": {"notebook_path": "/Pipelines/05_dq_checks"}
    }
  ],
  "email_notifications": {
    "on_failure": ["oncall-team@company.com"],
    "on_success": ["data-team@company.com"]
  }
}
```

```python
# Runtime parameters in notebook tasks
import json
from databricks.sdk import WorkspaceClient

# Access job parameters inside notebook
source_date = dbutils.widgets.get("source_date")
print(f"Processing date: {source_date}")

# Trigger a job run via API (for dynamic pipelines)
w = WorkspaceClient()
run = w.jobs.run_now(
    job_id=12345,
    notebook_params={"source_date": "2024-01-15", "mode": "full_refresh"}
)
print(f"Run ID: {run.run_id}")
```

**Workflows vs External Orchestrators**:
| Dimension | Databricks Workflows | Airflow | dbt Cloud |
|-----------|---------------------|---------|-----------|
| Databricks-native | ✅ Deep integration | ⚠️ Via operator | ⚠️ Via dbt-databricks |
| Cross-platform tasks | ❌ Databricks only | ✅ Any system | ❌ dbt only |
| Observability | Databricks UI only | Airflow UI + any | dbt Cloud UI |
| ML + ETL unified | ✅ | ⚠️ Manual | ❌ |
| DAG complexity | Medium | High | Low (linear) |
| Cost | DBU for job compute | Airflow infra cost | dbt Cloud pricing |

**Best Practices**:
- Use job clusters (not all-purpose) for all scheduled production jobs
- Serverless job compute for short tasks (<30 min) — eliminates cluster startup wait
- Set `max_retries = 2` with exponential backoff for idempotent tasks
- Use `timeout_seconds` on all tasks — prevents runaway jobs from burning DBUs
- Use Repair Run for partial failures — never re-run the entire job if only one task failed
- Pass date parameters as `{{job.start_time.iso_date}}` — makes runs idempotent and replayable
- Use Condition tasks for branching logic (skip gold build if silver row count = 0)

**Interview Answer** (4–6 lines):  
"Databricks Workflows is the right orchestrator for Databricks-native pipelines — it has deep integration with job clusters, DLT pipelines, SQL warehouses, and Unity Catalog. For polyglot data platforms (Databricks + Snowflake + RDS + API sources), Airflow is the better choice because Workflows is Databricks-only. Key production practices: always use job clusters not all-purpose compute, set task-level timeouts to prevent DBU runaway, use Repair Run to re-execute only failed tasks instead of full reruns, and pass date parameters dynamically so every run is idempotent. The 'For Each' task type is underutilized — it enables dynamic fan-out patterns (process one task per tenant or date partition) without writing a custom loop."

---

## 17. Performance Optimization on Databricks

**One-liner**: Databricks performance optimization follows a deterministic order: reduce scan → fix join strategy → handle skew → improve file layout → tune execution engine — most gains come from data reduction, not cluster scaling.

**Why it matters**: This is the most common technical deep-dive topic in senior DE interviews. "My job is slow" is asked in dozens of variations. You need a systematic methodology, not a checklist of configs.

**Core Concepts**:
- **Bottleneck Hierarchy**: Scan (reading too much) → Shuffle (exchanging too much) → Skew (one key doing all the work) → Write (small files or write amplification) → Engine (Python UDF overhead)
- **Spark UI**: Stage timeline, task duration distribution, shuffle read/write, SQL plan — primary diagnostic tool
- **File pruning**: Partition elimination + file statistics filtering — reduces bytes scanned before any execution
- **Broadcast Join**: No shuffle for the small side — biggest single-step speedup for star-schema queries
- **AQE**: Runtime re-optimization — handles partition coalescing, join strategy changes, skew automatically (but doesn't fix fundamentally bad designs)

**Deep Dive**:

```python
# STEP 1: Understand the execution plan
df = spark.sql("""
  SELECT c.region, SUM(o.amount) as revenue
  FROM silver.orders o
  JOIN silver.customers c ON o.customer_id = c.customer_id
  WHERE o.order_ts >= '2024-01-01'
  GROUP BY c.region
""")

df.explain("formatted")
# Look for:
# - PhotonGroupingAgg (Photon accelerated ✅)
# - Exchange (= shuffle, look at estimated row count)
# - BroadcastHashJoin vs SortMergeJoin (broadcast = good for small dim tables)
# - FileScan + PartitionFilters (are partition filters being pushed down?)
# - Filter on file stats (data skipping active?)
```

```python
# STEP 2: Fix join strategy — force broadcast for small dimension tables
from pyspark.sql.functions import broadcast

# Option A: Hint in Python
result = orders_df.join(broadcast(customers_df), "customer_id")

# Option B: Hint in SQL
spark.sql("""
  SELECT /*+ BROADCAST(c) */ o.*, c.region
  FROM silver.orders o
  JOIN silver.customers c ON o.customer_id = c.customer_id
""")

# Check broadcast threshold
spark.conf.get("spark.sql.autoBroadcastJoinThreshold")  # default 10MB
# Increase if dimension tables are up to 200MB
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(200 * 1024 * 1024))
```

```python
# STEP 3: Handle skew

# Option A: Enable AQE skew join (automatic)
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256m")

# Option B: Salting for extreme skew
from pyspark.sql.functions import col, concat, lit, floor, rand

SALT_FACTOR = 50

# Salt the large skewed table
orders_salted = orders_df.withColumn(
    "customer_id_salted",
    concat(col("customer_id"), lit("_"), (rand() * SALT_FACTOR).cast("int"))
)

# Explode the small dimension table to match all salt values
customers_salted = (
    customers_df
    .crossJoin(spark.range(SALT_FACTOR).withColumnRenamed("id", "salt"))
    .withColumn("customer_id_salted", 
                concat(col("customer_id"), lit("_"), col("salt")))
)

# Join on salted key
result = orders_salted.join(customers_salted, "customer_id_salted")
```

```python
# STEP 4: File layout optimization

# Check current file health
spark.sql("DESCRIBE DETAIL silver.orders").select("numFiles", "sizeInBytes").show()

# Compact small files
spark.sql("OPTIMIZE silver.orders")

# For Liquid Clustering tables
spark.sql("OPTIMIZE silver.orders FULL")

# Set write-time optimization to prevent accumulation
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
```

```python
# STEP 5: Reduce data scan — predicate pushdown verification
df = spark.sql("""
  SELECT * FROM silver.orders
  WHERE order_date = '2024-01-15'  -- must match partition/cluster column
    AND region = 'US-WEST'
""")

df.explain("formatted")
# Verify: PartitionFilters and/or DataFilters in FileScan node
# If not appearing: column name mismatch, type cast issue, or expression too complex
```

**Systematic Optimization Checklist**:
```
1. SCAN REDUCTION
   □ Are partition filters being pushed down? (check explain)
   □ Is data skipping active? (ANALYZE TABLE to generate stats)
   □ Are we selecting only needed columns?
   □ Is the filter selective? (reduces downstream processing)

2. SHUFFLE REDUCTION  
   □ Can small tables be broadcast? (< 100–200MB)
   □ Are we shuffling unnecessarily? (repartition only when needed)
   □ Is spark.sql.shuffle.partitions tuned? (default 200 — often wrong)

3. SKEW HANDLING
   □ Is AQE enabled and configured?
   □ Do stage task distributions show straggler tasks in Spark UI?
   □ Skew fix: AQE → salting → pre-aggregation (in order of complexity)

4. FILE LAYOUT
   □ Is numFiles in DESCRIBE DETAIL reasonable? (< 1000 for most tables)
   □ Are file sizes near target (128MB–512MB)?
   □ Is OPTIMIZE running regularly?

5. ENGINE
   □ Is Photon being used? (check explain for Photon nodes)
   □ Are there Python UDFs on hot paths? (replace with built-ins)
   □ Are statistics current? (ANALYZE TABLE ... COMPUTE STATISTICS)
```

**Best Practices**:
- Always start with `explain("formatted")` before tuning — don't guess
- Check Spark UI Stage tab for task time distribution — uniform = no skew, one long tail = skew
- Tune `spark.sql.shuffle.partitions` to `2-4× executor core count` for your workload size
- Use `ANALYZE TABLE ... COMPUTE STATISTICS` to enable CBO for complex multi-table queries
- AQE solves many problems automatically — enable it before manual fixes

**Interview Answer** (4–6 lines):  
"My optimization approach follows a strict order: first verify what's actually slow using `explain('formatted')` and Spark UI — never guess. Then: reduce scan (are partition/file filters pushed down?), fix join strategy (broadcast small dimension tables), handle skew (AQE first, then salting), fix file layout (compact with OPTIMIZE), and finally look at engine overhead (replace Python UDFs with native functions). The most common mistake is reaching for more cluster nodes when the bottleneck is actually reading too much data — 10× more executors won't help if the query scans an entire unpartitioned table when it only needs yesterday's data."

---

## 18. Cost Optimization — DBUs, Serverless & Cluster Strategy

**One-liner**: Databricks cost is DBU × time × instance cost — optimize by right-sizing compute for workload shape, eliminating idle compute, reducing data scan, and using serverless/spot instances where appropriate.

**Why it matters**: Databricks costs spiral quickly at scale. Senior engineers are expected to architect cost-aware platforms, not just functional ones. This is consistently asked in staff-level interviews.

**Core Concepts**:
- **DBU (Databricks Unit)**: Normalized compute unit; price varies by tier (Jobs, SQL, ML, All-Purpose) and cluster type
- **All-Purpose Compute**: Highest DBU rate — charged even when idle; only for development/exploration
- **Job Compute**: Lower DBU rate — charged only during run; mandatory for production ETL
- **Serverless Compute**: Per-second billing with no instance cost; typically most cost-effective for short/medium jobs
- **Spot/Preemptible Instances**: 70–90% discount vs on-demand; use for fault-tolerant batch workloads
- **Auto-Scaling**: Adds/removes workers dynamically — cost-effective for variable workloads, adds latency for stable workloads
- **SQL Warehouse Serverless**: Per-second DBU with no idle cost when auto-stopped; best for BI with variable usage

**Deep Dive**:

```python
# Monitor DBU consumption via system tables
spark.sql("""
  SELECT 
    usage_date,
    sku_name,
    SUM(usage_quantity) AS total_dbus,
    SUM(usage_quantity * list_price) AS estimated_cost_usd
  FROM system.billing.usage u
  JOIN system.billing.list_prices p 
    ON u.sku_name = p.sku_name AND u.usage_date BETWEEN p.price_start_time AND COALESCE(p.price_end_time, current_date())
  WHERE usage_date >= DATEADD(day, -30, current_date())
  GROUP BY 1, 2
  ORDER BY estimated_cost_usd DESC
""").show(20)

# Find expensive jobs (top DBU consumers)
spark.sql("""
  SELECT 
    identity_metadata.run_as AS run_by,
    custom_tags.job_name AS job_name,
    SUM(usage_quantity) AS total_dbus
  FROM system.billing.usage
  WHERE sku_name LIKE '%JOBS%'
    AND usage_date >= DATEADD(day, -7, current_date())
  GROUP BY 1, 2
  ORDER BY total_dbus DESC
  LIMIT 20
""").show()
```

```python
# Cluster configuration best practices

# Production ETL — job cluster with spot instances
production_etl_config = {
    "spark_version": "14.3.x-scala2.12",
    "node_type_id": "m5d.4xlarge",
    "num_workers": 8,
    "aws_attributes": {
        "availability": "SPOT_WITH_FALLBACK",  # spot with on-demand fallback
        "spot_bid_price_percent": 100           # bid up to on-demand price
    },
    "spark_conf": {
        "spark.databricks.delta.optimizeWrite.enabled": "true"
    }
}

# Driver sizing: 2-4× worker node is right for large jobs
# Worker sizing: 4-5 cores per worker, 4-8GB RAM per core
# Avoid massive single nodes (all eggs in one basket)
# Avoid too many tiny nodes (shuffle overhead dominates)
```

```sql
-- Identify tables with no recent access (candidates for archiving)
SELECT 
  catalog_name,
  schema_name,
  table_name,
  last_accessed_time,
  size_gb,
  DATEDIFF(current_date(), last_accessed_time) AS days_since_access
FROM system.information_schema.tables
WHERE last_accessed_time < DATEADD(day, -90, current_date())
  AND size_gb > 10
ORDER BY size_gb DESC;

-- Storage lifecycle: move cold data to cheaper storage tier
ALTER TABLE archive.old_events SET TBLPROPERTIES (
  'delta.targetFileSize' = '1073741824',  -- 1GB files for cold archive
  'delta.deletedFileRetentionDuration' = 'interval 7 days'  -- reduce time travel
);
```

**Cost Optimization Levers (ranked by impact)**:
| Lever | Typical Saving | Complexity |
|-------|---------------|------------|
| Replace all-purpose with job/serverless clusters | 50–70% | Low |
| Spot instances for fault-tolerant batch | 70–90% discount | Low |
| Eliminate idle all-purpose clusters | 100% idle cost | Low |
| Right-size cluster (auto-scaling or fixed) | 20–40% | Medium |
| Reduce data scan (file layout, partitioning) | 10–50% | Medium |
| Serverless SQL warehouses with auto-stop | 30–60% | Low |
| Storage lifecycle (hot→warm→cold) | 40–80% on storage | Medium |
| VACUUM stale files | Storage cost reduction | Low |
| Caching pre-computed aggregates | Compute reduction | Medium |

**DBU Rate Tiers (relative cost)**:
```
All-Purpose Compute: ████████████ (highest — interactive notebooks)
SQL Pro Warehouse:   █████████   
Jobs Compute:        ████████    (standard ETL)
Jobs Light:          █████       (simple tasks)
Serverless Jobs:     ███████     (per-second, no idle)
Serverless SQL:      ████████    (per-second, no idle)
```

**Best Practices**:
- Tag ALL clusters with cost attribution labels (`team`, `project`, `env`, `owner`)
- Never use all-purpose clusters for production ETL — job clusters only
- Set `autotermination_minutes = 30` on all all-purpose clusters (prevent idle DBU burn)
- Use `SPOT_WITH_FALLBACK` for batch jobs — gets spot discount with on-demand safety net
- Monitor `system.billing.usage` weekly — cost spikes are often single misbehaving job
- Delete or archive Delta tables not accessed in 90+ days
- Use serverless job compute for jobs <1 hour — eliminates cluster startup cost amortization issue

**Interview Answer** (4–6 lines):  
"The single biggest Databricks cost lever is replacing all-purpose clusters with job clusters for production ETL — all-purpose is 50–70% more expensive and charged even when idle. Second: spot instances with fallback for fault-tolerant batch workloads (70–90% discount). Third: serverless job compute for short tasks since you pay per-second with no cluster startup amortization. I tag every cluster with team/project/env labels and monitor `system.billing.usage` weekly to catch cost spikes early. On the data side, reducing scan volume via file layout and partitioning also directly reduces compute cost — a query that scans 10TB costs 10× more than one that scans 1TB on the same cluster."

---

## 19. Databricks System Design Patterns (Medallion at Scale)

**One-liner**: The medallion architecture (Bronze→Silver→Gold) on Databricks implements a three-layer separation of raw landing, cleaned/merged data, and business aggregates — scaled to petabytes via auto-partitioned Delta tables, Unity Catalog domain isolation, and serverless compute.

**Why it matters**: System design on Databricks is the highest-leverage interview question for senior/architect roles. You must demonstrate end-to-end thinking: ingestion → storage → transform → serve → govern → monitor — not just individual feature knowledge.

**Core Concepts**:
- **Bronze**: Immutable raw landing zone — append-only, original format preserved, no schema enforcement breaking ingestion
- **Silver**: Cleaned, merged, deduped, quality-gated — conforms to business schema, drives all downstream work
- **Gold**: Business-level aggregates, BI-ready, domain-specific — optimized for query performance
- **Separation of Concern**: Each layer has different SLAs, quality expectations, and access patterns
- **Domain-oriented medallion**: Large orgs run one medallion per domain (orders, customers, products) with shared governance

**Deep Dive**:

```
Petabyte-Scale Medallion Architecture on Databricks

SOURCES                    BRONZE                    SILVER                    GOLD
──────────                 ──────                    ──────                    ────
Kafka topics    ──────→   bronze.orders_raw         silver.orders            gold.daily_revenue
Operational DB  ──CDC──→  bronze.customers_cdc  →   silver.customers     →   gold.customer_360
S3 file drops   ──────→   bronze.vendor_events      silver.product_events    gold.product_metrics
Salesforce API  ──────→   bronze.crm_raw            silver.accounts          gold.pipeline_forecast
                                                                              
COMPUTE:         Auto Loader          Structured Streaming    SQL Warehouse
                 Job Clusters         + foreachBatch MERGE     (serverless)
                 
GOVERNANCE:      Unity Catalog (all layers), RBAC by domain, column masking on PII in Silver+
QUALITY:         DLT @expect on Silver, Great Expectations on Gold, anomaly detection alerts
OBSERVABILITY:   system.billing.usage, system.query.history, custom freshness metrics
```

**Production Architecture Decision Framework**:

```python
# Design checklist for each layer

BRONZE = {
    "format": "Delta (append-only)",
    "schema_enforcement": False,     # never break ingestion on schema drift
    "schema_evolution": True,        # accept new columns
    "partitioning": "ingestion_date",
    "retention": "90 days raw, indefinite archive",
    "access": "ETL service principals only",
    "quality": "none (raw landing)",
    "ingestion": "Auto Loader (continuous) or COPY INTO (batch)",
    "key_columns": "_ingestion_ts, _source_file, _kafka_offset"
}

SILVER = {
    "format": "Delta (merge-enabled)",
    "schema_enforcement": True,       # strict business schema
    "schema_evolution": "controlled", # PR review for schema changes  
    "clustering": "Liquid (on business key + time)",
    "retention": "indefinite",
    "access": "analysts (read), ETL service principals (write)",
    "quality": "DLT @expect_or_drop, row count assertions, null checks",
    "transform": "MERGE CDC, dedup, type casting, PII tokenization",
    "cdf_enabled": True               # for Silver→Gold incremental propagation
}

GOLD = {
    "format": "Delta (or Databricks SQL materialized view)",
    "schema_enforcement": True,
    "clustering": "Liquid (on serving query patterns)",
    "retention": "indefinite",
    "access": "BI tools, analysts, data scientists (read-only)",
    "quality": "row count SLA, metric bounds, freshness checks",
    "serving": "SQL Warehouse (serverless) + result cache",
    "sla": "< 6 hours from source event"
}
```

**Multi-Domain Medallion Pattern**:
```sql
-- Unity Catalog domain isolation
CREATE CATALOG orders_domain;
CREATE CATALOG customers_domain;
CREATE CATALOG products_domain;
CREATE CATALOG analytics_domain;  -- cross-domain gold

-- Within each domain:
CREATE SCHEMA orders_domain.bronze;
CREATE SCHEMA orders_domain.silver;
CREATE SCHEMA orders_domain.gold;

-- Cross-domain Gold reads from multiple Silver domains
CREATE TABLE analytics_domain.gold.customer_order_summary AS
SELECT 
    c.customer_id, c.region, c.segment,
    COUNT(o.order_id) AS lifetime_orders,
    SUM(o.amount) AS lifetime_value
FROM customers_domain.silver.customers c
JOIN orders_domain.silver.orders o ON c.customer_id = o.customer_id
GROUP BY c.customer_id, c.region, c.segment;
```

**Failure Mode Design**:
```
Failure Scenario          Prevention                    Recovery
─────────────────         ──────────────────────────    ──────────────────────
Source schema drift       Bronze accepts all, schema    Re-run Silver with 
                         evolution mode on Auto Loader  updated transform
                         
CDC replication lag       Bronze timestamp + watermark  Backfill Silver from
                         based dedup in Silver          Bronze with date range
                         
MERGE SLA miss            Monitor DESCRIBE HISTORY      OPTIMIZE target table,
                         merge duration trending up     then re-run MERGE
                         
Small file explosion      autoOptimize + predictive     OPTIMIZE all affected
                         optimization on managed tables  tables, fix write pattern
                         
Checkpoint corruption     Checkpoint in durable S3,     Restore from last known
                         backup checkpoint before       good version, replay
                         schema changes                 Bronze from version
                         
Unity Catalog outage      Read-only mode available      Cache critical Gold
                         for data access                tables externally
```

**Best Practices**:
- Design Bronze as replay source — Bronze = your data time machine
- Silver SLA drives all downstream SLAs — instrument it first
- Gold tables should be owned by consuming teams (Data Mesh principle) on Databricks
- Use DLT for Bronze→Silver, manual Structured Streaming for complex Silver transforms
- Separate catalog hierarchies by domain (not by layer) for large orgs
- Implement data contracts at Silver → Gold boundary: schema, row count, freshness, null rates

**Interview Answer** (4–6 lines):  
"At petabyte scale, the medallion architecture on Databricks becomes a domain-oriented system: Bronze is an immutable replay buffer (Auto Loader, append-only Delta, no quality gates — never let schema drift break ingestion), Silver is the truth layer (MERGE-based CDC, quality gating via DLT expectations, PII masking applied here), and Gold is owned by consuming domains (business aggregates, served via serverless SQL Warehouses with result cache). The governance boundary is Unity Catalog: separate catalogs per domain, cross-domain joins in an analytics Gold catalog, column masking applied at Silver. The key failure modes I design against are: schema drift (Bronze absorbs it, Silver controls evolution), checkpoint corruption (store in durable cloud storage, never co-locate with data), and MERGE SLA creep (monitor DESCRIBE HISTORY merge duration, compact target tables proactively)."

---

## 20. Databricks Interview Framework & Anti-Patterns

**One-liner**: Senior Databricks interview answers demonstrate trade-off reasoning over feature knowledge — every answer should follow: clarify workload → choose pattern → explain trade-offs → describe failure handling → address cost/ops.

**Why it matters**: The gap between junior and senior interview answers on Databricks is not knowledge breadth — it's the ability to make defensible decisions given constraints, articulate trade-offs, and design for failure.

**Core Concepts**:
- **Architect frame**: Workload shape first, then technology choice — never lead with features
- **Trade-off language**: "I'd choose X over Y here because the main risk is Z, and the trade-off is W"
- **Failure-first design**: "I design for failure first, then performance, then developer convenience"
- **Cost visibility**: Always mention DBU cost implications of architectural choices
- **Governance by default**: Unity Catalog, column masking, lineage — not afterthought

**7-Step Answer Framework for Any Databricks Design Question**:
```
1. CLARIFY
   - Volume (daily GB/TB/PB)
   - Latency SLA (sub-second / minutes / hours / daily)
   - Source types (CDC, files, APIs, streaming)
   - Existing tech constraints
   - Team maturity

2. STORAGE & GOVERNANCE MODEL
   - Managed vs external tables
   - Catalog hierarchy (by domain or by environment)
   - PII classification, masking requirements

3. INGESTION PATTERN
   - Auto Loader (continuous, high-volume files)
   - COPY INTO (batch file drops)
   - Kafka → Structured Streaming (event streams)
   - Debezium CDC → Bronze (operational DB changes)

4. TRANSFORM & QUALITY STRATEGY
   - Bronze: append-only, schema evolution, no quality gates
   - Silver: MERGE/upsert, DLT expectations, schema enforcement
   - Gold: aggregations, serving-optimized, owned by consumers

5. PHYSICAL LAYOUT & PERFORMANCE
   - Liquid clustering (new tables, evolving patterns)
   - Partition (only if coarse, predictable, low-cardinality)
   - OPTIMIZE cadence based on write frequency
   - Photon (SQL Warehouse for serving)

6. FAILURE HANDLING & RELIABILITY
   - Checkpoint durability
   - Idempotent writes (dedup key, monotonicity guard)
   - Schema drift handling (Bronze absorbs, Silver controls)
   - Retry logic, DLQ for bad records
   - Repair Run for partial failures

7. COST & OPERATIONS
   - Job clusters (never all-purpose for production)
   - Serverless where supported
   - Spot instances for fault-tolerant batch
   - Monitoring: system tables, freshness SLAs, DBU attribution
```

**Top Anti-Patterns (with Senior-Level Corrections)**:

| Anti-Pattern | What Juniors Say | Senior Correction |
|-------------|------------------|-------------------|
| "Databricks is just Spark" | "We use Databricks for Spark jobs" | "Databricks value is Delta + UC + Photon + serverless — Spark alone doesn't give you this" |
| Over-partitioning | "Partition by user_id for faster queries" | "user_id has too high cardinality — liquid clustering is better; partition by date only if always filtered by date" |
| All-purpose clusters everywhere | "We use interactive clusters for all jobs" | "Job clusters for production, serverless where supported — all-purpose costs 50-70% more and burns DBUs when idle" |
| MERGE without dedup | "Just MERGE source into target" | "Deduplicate source first — multiple rows per key cause non-deterministic updates" |
| collect() on large tables | `df.collect()` | "collect() pulls all data to driver — use `.limit(100).show()` for inspection, `.write` for output" |
| Schema evolution panic | "Add NOT NULL constraint to fail on schema changes" | "Bronze accepts all schema changes, Silver enforces controlled evolution via schema registry or PR review" |
| "Exactly-once is a checkbox" | "Set acks=all and it's exactly-once" | "Exactly-once is end-to-end: checkpointing + idempotent sink writes + deduplication keys — not one feature" |
| Python UDF everywhere | `@udf` for simple transforms | "Built-in Spark/SQL functions are Photon-native and 10-100× faster than Python UDFs for simple operations" |
| Manual OPTIMIZE scheduling | "Run OPTIMIZE weekly" | "Enable predictive optimization for managed tables; for streaming, enable autoCompact + optimizeWrite at table level" |
| Gold owned by platform team | Central team owns all Gold | "Gold tables should be owned by consuming domain teams — they know the SLAs and semantic requirements" |

**Strong Interview Phrases (Principal-Level Signals)**:

```
On storage:
  "My default is managed Delta tables in Unity Catalog — external only when 
   there's a concrete multi-engine or compliance reason."

On layout:
  "I treat partitioning as a pruning tool, not a default modeling decision. 
   For new tables, liquid clustering is almost always better."

On performance:
  "I always start with explain('formatted') and Spark UI before tuning — 
   most performance problems are scan or shuffle, not cluster size."

On exactly-once:
  "Exactly-once is achieved through end-to-end design: checkpointed source, 
   idempotent sink, deduplication key — not by any single platform feature."

On cost:
  "I tag every cluster with team/project/env labels and monitor system.billing.usage 
   weekly. Cost spikes are usually one misbehaving job, not platform-wide."

On failure:
  "I design for failure first — what happens when the checkpoint is lost, when 
   the source schema changes, when MERGE takes 10× longer than expected?"

On governance:
  "Unity Catalog is day-one infrastructure, not optional governance. 
   Retrofitting ownership and lineage onto a running platform is extremely expensive."

On DLT vs manual streaming:
  "DLT for Bronze→Silver with clear dependency chains and quality gating. 
   Manual Structured Streaming when I need complex custom logic or multi-table MERGE patterns."
```

**5-Minute Pre-Interview Revision Summary**:
```
PLATFORM:     4 planes (control/compute/storage/governance)
              Serverless > job clusters > all-purpose (cost and ops)
              
DELTA:        Transaction log = ACID on object storage
              Time travel, schema enforcement, CDF, MERGE
              
UNITY CATALOG: 3-level namespace, RBAC, column masking, row filters, lineage
               Managed tables preferred, external only with justification
               
INGESTION:    Auto Loader (continuous, high-volume) vs COPY INTO (batch, simple)
              Bronze = append-only, schema evolution, no quality gates
              
LAYOUT:       Liquid clustering > ZORDER > partitioning (for new tables)
              OPTIMIZE + VACUUM = file health, OPTIMIZE FULL for deep recluster
              
PERFORMANCE:  explain() → scan reduction → join strategy → skew → file layout → engine
              Photon on SQL operations, avoid Python UDFs on hot paths
              
COST:         Job clusters, spot with fallback, serverless, tag everything
              system.billing.usage for attribution

STREAMING:    Structured Streaming + Delta, RocksDB state, watermarks
              foreachBatch + MERGE for CDC, availableNow for scheduled
              
QUALITY:      DLT @expect_or_drop on Silver, CDF for incremental propagation
              4-layer: Bronze (none) → Silver (strict) → Gold (SLA-gated) → Consumer (anomaly)
```

**Best Practices**:
- Open every answer with non-functional requirements, not a technology choice
- Name the failure modes you're designing against — shows operational maturity
- Quantify trade-offs where possible ("serverless adds 2× DBU rate but eliminates 8 min startup per run")
- Close every design answer with: how will I know this is working? (observability)
- Mention cost attribution and monitoring proactively — most candidates forget it

**Interview Answer** (4–6 lines):  
"When I answer a Databricks design question, I follow a seven-step framework: clarify workload constraints and SLAs → choose the governance/storage model (managed tables in Unity Catalog by default) → select the ingestion pattern (Auto Loader vs COPY INTO vs CDC) → design the medallion layers with explicit quality contracts → choose physical layout (liquid clustering for new tables) → design for failure (idempotent writes, checkpoint durability, schema drift handling) → and close with cost and observability. The biggest differentiator at senior level is naming the failure modes you're designing against before the interviewer asks. I always end my architecture answers with 'and here's how I'll know the system is healthy' — freshness metrics, row count SLAs, cost attribution tags, and automated alerts."

---

## Quick Reference Index

| Topic | Key Decision | Default Choice |
|-------|-------------|----------------|
| Compute | Interactive vs production | Job cluster / Serverless |
| Table type | Managed vs external | Managed (UC) |
| Ingestion | Auto Loader vs COPY INTO | Auto Loader for continuous, COPY INTO for batch |
| Layout | Partition vs liquid clustering | Liquid clustering |
| Streaming | DLT vs Structured Streaming | DLT for medallion, manual for complex logic |
| Serving | Cluster vs SQL Warehouse | SQL Warehouse (serverless) |
| Governance | Hive metastore vs Unity Catalog | Unity Catalog |
| Quality | Custom vs DLT expectations | DLT @expect |
| Skew | Manual salting vs AQE | AQE first |
| Cost | All-purpose vs job cluster | Job cluster / Serverless |

---

## 21. Structured Streaming — Advanced Deep Dive

**One-liner:** Structured Streaming is an incremental query execution engine built on Spark's Catalyst optimizer — it continuously processes new data as it arrives, maintaining state with checkpoints and delivering fault-tolerant exactly-once semantics when the sink is idempotent.

**Why it matters:** Micro-batch is the default mode. Continuous processing is experimental and at-least-once only. Understanding the difference between event time and processing time is the single biggest production correctness risk in streaming systems.

**Core Concepts:**

**Trigger Types (know all four cold):**
| Trigger | Syntax | Behavior | When to Use |
|---|---|---|---|
| Default (ASAP) | `trigger()` omitted | Runs next batch as soon as previous completes | Development only — no cost control |
| ProcessingTime | `trigger(processingTime="5 minutes")` | Fixed cadence, even if no new data | Standard production — predictable cost/latency |
| AvailableNow | `trigger(availableNow=True)` | Process all pending data then stop cleanly | Scheduled batch-style streaming — preferred over deprecated `Once` |
| Continuous | `trigger(continuous="1 second")` | Sub-second latency, at-least-once only | Rare — only when sub-second latency is a hard requirement |

**Event Time vs Processing Time:**
- **Event time** = when the event actually occurred (inside the payload). Business correctness requires event time for windowed aggregations.
- **Processing time** = when Spark received/processed the event. Cheaper but incorrect for late-arriving data.
- **Critical rule:** Always use event time for business metrics. Late events arriving after the window has closed are handled via watermarks.

**Watermarks:**
```python
# Watermark tells Spark: "events more than 10 minutes late are considered gone"
df = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "broker:9092")
    .option("subscribe", "orders")
    .load()
    .selectExpr("CAST(value AS STRING) AS json_payload", "timestamp AS kafka_ts")
    .withWatermark("event_ts", "10 minutes")  # watermark on event time
    .groupBy(window("event_ts", "5 minutes"))
    .agg(count("*").alias("event_count")))
```
- Watermark = `maxEventTimeSeen - delay`. Engine drops state for windows older than the watermark.
- It is a **one-sided guarantee** — events older than the watermark delay may be silently dropped.
- Too short → data loss from late arrivals. Too long → unbounded state growth and memory pressure.

**State Store — RocksDB vs HDFS-backed:**
| Store | Backing | Memory | Production Use |
|---|---|---|---|
| HDFS-backed | JVM heap | GC pressure on large state | Legacy default |
| RocksDB | Native memory + local disk | Efficient for large state | Default on DBR 14.0+, recommended for all production |

```python
# Force RocksDB state store (if not already default)
spark.conf.set("spark.sql.streaming.stateStore.providerClass",
    "com.databricks.sql.streaming.state.RocksDBStateStoreProvider")
```

**Exactly-Once Semantics — The Real Contract:**
- Exactly-once requires: **replayable source** (Kafka with offsets) + **idempotent sink** (Delta MERGE, Delta with `txnVersion`)
- Kafka sink is **at-least-once** by default
- `foreachBatch` + Delta MERGE = effectively-once (MERGE is idempotent, so duplicate batch writes converge)
- Without idempotent sink: checkpoint restarts replay source → duplicates appear in target

**Checkpoints — Production Rules:**
```python
# Always version checkpoint paths when making breaking changes
.option("checkpointLocation", "abfss://checkpoints@storage/job_name/v2/")
# Breaking changes requiring new checkpoint path:
# - Adding/removing stateful operators
# - Changing watermark column
# - Changing output schema of stateful aggregation
# Safe (no new checkpoint needed): changing trigger interval, adding stateless withColumn, scaling cluster
```

**Common Production Mistakes:**
| Mistake | Consequence | Fix |
|---|---|---|
| Watermark too short (10 sec on 5 min late data) | Late events silently dropped | Set watermark >= expected max lateness |
| Stream-stream join without time bounds | Unbounded state growth -> OOM | Add time range constraint on join condition |
| Stateful aggregation without RocksDB | JVM GC pauses on large state | Enable RocksDB state store |
| 1-second trigger when sink commit takes 12 seconds | Overlapping micro-batches fail | Match trigger interval to realistic sink commit time |
| Shared checkpoint path between two queries | Silent corruption / query failure | One checkpoint path per streaming query, never shared |
| foreachBatch with non-idempotent append | Duplicates on retry | Replace append with MERGE or add dedup logic |

**Real-World Patterns:**
```python
# Production CDC: Bronze to Silver with foreachBatch MERGE
def upsert_to_silver(batch_df, batch_id):
    # Deduplicate within batch first (keep latest per key)
    from pyspark.sql.window import Window
    w = Window.partitionBy("order_id").orderBy(F.col("_ts").desc())
    deduped = batch_df.withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn")

    target = DeltaTable.forName(spark, "catalog.silver.orders")
    (target.alias("t")
        .merge(deduped.alias("s"), "t.order_id = s.order_id AND t.order_date = s.order_date")
        .whenMatchedDelete(condition="s._op = 'D'")
        .whenMatchedUpdateAll(condition="s._op IN ('U', 'R')")
        .whenNotMatchedInsertAll(condition="s._op != 'D'")
        .execute())

(spark.readStream.table("catalog.bronze.orders_cdc")
    .writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", "/chk/silver/orders/v1")
    .trigger(processingTime="2 minutes")
    .start())
```

**Best Practices:**
- Use `availableNow=True` for scheduled streaming jobs (batch backfill with streaming semantics)
- Use RocksDB state store for any job with more than a few MB of state
- Always include partition column in foreachBatch MERGE ON clause
- Set watermark before stateful operations — never after
- Alert on Bronze-to-Silver lag (max event_ts in Bronze vs Silver)

**Interview Answer** (4–6 lines):
"Structured Streaming is Spark's incremental query execution engine — not a wrapper around a while-loop, but a continuous incremental query. The most important correctness decision is event time vs processing time: business aggregations must use event time from the payload, not when Spark received the message. Watermarks set the engine's tolerance for late data — too short and you silently drop events, too long and state grows unboundedly. For exactly-once end-to-end, I need both a replayable source like Kafka and an idempotent sink like Delta MERGE; the Kafka sink itself is only at-least-once. For production stateful jobs I always enable RocksDB state store — the HDFS-backed default causes JVM GC pressure at scale. And every streaming query gets its own versioned checkpoint path — sharing checkpoints is one of the fastest ways to corrupt a pipeline."

---

## 22. CDC Capture Methods and Architecture

**One-liner:** CDC converts mutable operational source state into a reliable, replayable ordered change stream — the capture method chosen determines latency, source overhead, delete visibility, and completeness.

**Why it matters:** The wrong CDC method misses deletes, adds source overhead, or silently loses changes. Log-based CDC is the production standard. The others exist only as fallbacks.

**Four Capture Methods — Comparison:**
| Method | How It Works | Source Overhead | Captures Deletes | Latency | Use When |
|---|---|---|---|---|---|
| Log-based | Reads DB transaction log (binlog/WAL) | Minimal — read-only | Yes | Near-real-time | Default for MySQL, PostgreSQL, SQL Server |
| Trigger-based | DB triggers write to audit table on change | High — fires on every DML | Yes | Near-real-time | Last resort — source overhead unacceptable at scale |
| Timestamp-based | Queries rows WHERE updated_at > watermark | None on DB engine | No — deletes invisible | Minutes | Read-only sources with no log access |
| Snapshot-based | Full or incremental table scan comparison | High — full scan | Detectable via diff | Hours | Sources with no log, no timestamp column |

**Log-Based CDC — Production Architecture:**
```
PostgreSQL WAL / MySQL binlog / SQL Server CDC
    -> Debezium (Kafka Connect)
    -> Kafka topic (JSON with op, before, after payload)
    -> S3 landing (via Kafka S3 Sink connector)
    -> Auto Loader (Bronze append-only)
    -> foreachBatch MERGE (Silver current state)
    -> Delta CDF (Gold incremental propagation)
```

**Debezium Event Structure:**
```json
{
  "op": "u",
  "before": { "id": 123, "status": "pending" },
  "after":  { "id": 123, "status": "shipped" },
  "ts_ms": 1700000000000,
  "source": { "db": "orders", "table": "orders_tbl" }
}
```
Op codes: `c`=create, `u`=update, `d`=delete, `r`=read (snapshot)

**Delta CDF — Downstream Propagation:**
```python
# Enable CDF on Silver table
spark.sql("ALTER TABLE silver.orders SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")

# Read only changed rows from Silver since last processed version
changes = (spark.readStream
    .format("delta")
    .option("readChangeFeed", "true")
    .option("startingVersion", last_processed_version)
    .table("silver.orders")
    .filter("_change_type != 'update_preimage'"))  # filter pre-image for updates
```
CDF metadata columns: `_change_type` (insert/update_preimage/update_postimage/delete), `_commit_version`, `_commit_timestamp`

**SCD Type 1 vs Type 2 in CDC:**
| SCD Type | Behavior | MERGE Implementation |
|---|---|---|
| Type 1 | Overwrite current value — no history | WHEN MATCHED THEN UPDATE SET * |
| Type 2 | Keep full history with effective dates | Expire old row (valid_to = today), insert new current row |

**SCD Type 2 MERGE Pattern:**
```python
def apply_scd2(batch_df, batch_id):
    target = DeltaTable.forName(spark, "silver.dim_customer")

    # Expire changed rows
    (target.alias("t")
        .merge(batch_df.alias("s"), "t.customer_bk = s.customer_bk AND t.is_current = true")
        .whenMatchedUpdate(
            condition="s._change_type IN ('update_postimage', 'insert') AND s.email != t.email",
            set={"valid_to": "current_date() - 1", "is_current": "false"})
        .execute())

    # Insert new current rows for changed + new customers
    (batch_df
        .filter("_change_type IN ('insert', 'update_postimage')")
        .withColumn("valid_from", F.current_date())
        .withColumn("valid_to", F.lit("9999-12-31").cast("date"))
        .withColumn("is_current", F.lit(True))
        .write.mode("append").saveAsTable("silver.dim_customer"))
```

**Handling Hard Edge Cases:**
- **Ordering guarantee**: always deduplicate by source timestamp per key within each batch — never trust Kafka ordering across partitions
- **Deletes with SCD2**: delete in source → insert a "deleted" row in Silver with `is_deleted=true` and `valid_to = event_ts`
- **Late arrivals**: use `ts > t._last_updated` guard in MERGE to prevent old events from overwriting newer state
- **Schema changes at source**: Auto Loader with `addNewColumns` handles new columns; log-based CDC requires schema registry for type changes

**Most Expensive CDC Mistakes:**
- Using ingest timestamp for ordering instead of source event timestamp
- Not handling deletes — Silver never records customer/record removals
- No Bronze raw log — can't replay Silver if MERGE logic has a bug
- Trigger-based CDC on high-write-volume source tables — source DB degraded

**Best Practices:**
- Bronze layer = append-only raw CDC log, never modify, retain 30+ days for replay
- Include partition column in MERGE ON clause to restrict file scan
- Monitor Bronze-to-Silver lag as a key freshness SLA metric
- Use Delta CDF for Gold propagation — read only the changes, not full Silver rescan

**Interview Answer** (4–6 lines):
"I default to log-based CDC — reading the database's native transaction log via Debezium. It's the lowest source overhead, captures deletes, and is near-real-time. Trigger-based CDC adds overhead to every source write — I avoid it unless the source database has no log access. Timestamp-based CDC misses deletes entirely and is only a fallback for read-only sources. In Databricks I land raw Debezium events as append-only Bronze, then use foreachBatch with a Delta MERGE to maintain Silver current state, with a guard on the source timestamp so late-arriving events don't overwrite newer state. Bronze stays for 30 days so I can replay Silver if the MERGE logic has a bug. On Databricks, Lakeflow Connect now manages CDC infrastructure for standard databases end-to-end without requiring a Debezium/Kafka setup."

---

## 23. Auto Loader Schema Evolution — All Four Modes

**One-liner:** Auto Loader supports four schema evolution modes controlling how it responds to new columns, missing columns, and type conflicts — choose based on your tolerance for schema surprises vs operational control.

**Why it matters:** Wrong mode = silent data loss (new columns dropped), failed pipeline (type conflict crashes stream), or rescue data buried in a side column. Know all four for any Databricks interview.

**The Four Modes:**
| Mode | New Column in Data | Missing Column in Schema | Type Change | Best For |
|---|---|---|---|---|
| `addNewColumns` | Auto-adds to schema | Column gets NULL | Stream fails | Flexible, auto-adapt (most common production choice) |
| `failOnNewColumns` | Stream fails — pipeline stops | Column gets NULL | Stream fails | Human approval required for schema changes |
| `rescue` | Stored in `_rescued_data` JSON column | Column gets NULL | Stored in `_rescued_data` | Never lose data — quarantine unknown fields |
| `none` | Dropped silently | Column gets NULL | Stream fails | Strict known schema, reject all evolution |

**Code — Setting the Mode:**
```python
(spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", "/chk/schema/orders/")
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")   # or rescue / failOnNewColumns / none
    .load("s3://landing/orders/")
    .writeStream
    .option("checkpointLocation", "/chk/bronze/orders/")
    .trigger(availableNow=True)
    .toTable("catalog.bronze.orders"))
```

**Rescue Mode — Handling Unknown Fields Safely:**
```python
# With rescue mode, unknown/type-conflicting fields land in _rescued_data (JSON string)
# Query rescued data to detect schema drift
spark.sql("""
    SELECT _rescued_data, COUNT(*) as cnt
    FROM catalog.bronze.orders
    WHERE _rescued_data IS NOT NULL
    GROUP BY 1
    ORDER BY 2 DESC
""")
```

**Deleted Columns — All Modes Behave the Same:**
- Auto Loader never auto-removes columns from the stored schema
- If a column disappears from incoming data, it is retained in the schema and populated with NULL for those files
- To drop a column: manually update the schema file in the schema location

**Type Changes — The Dangerous Case:**
- `addNewColumns`, `failOnNewColumns`, `none`: all fail on incompatible type changes
- `rescue`: survives by quarantining the conflicting value into `_rescued_data`
- Safe type widening (int to long, float to double) may succeed; incompatible changes (string to int) always fail except with `rescue`

**Mode Selection Rule:**
| Priority | Use Mode |
|---|---|
| Flexibility, auto-adapt production | `addNewColumns` |
| Never lose any data, even malformed | `rescue` |
| Human must approve every schema change | `failOnNewColumns` |
| Strict known schema, reject all drift | `none` |

**Best Practices:**
- Use `rescue` mode for Bronze landing — preserve everything, investigate `_rescued_data` separately
- Use `addNewColumns` for semi-structured sources where producers evolve independently
- Always monitor schema location changes — schema drift alerts should be part of your observability
- Never share schema locations between two Auto Loader streams on different source paths

**Interview Answer** (4–6 lines):
"Auto Loader supports four schema evolution modes. `addNewColumns` automatically adds new columns to the stored schema — good for flexible production ingestion. `failOnNewColumns` stops the stream when a new column appears, requiring human review before the schema is updated — useful for strict governed pipelines. `rescue` mode is the safest for Bronze landing — unknown columns and type conflicts are quarantined into a `_rescued_data` JSON column rather than crashing the stream or silently dropping data. `none` mode drops unknown columns silently and is only appropriate when the schema is completely static and controlled. One important nuance: all four modes treat deleted columns the same way — the column is retained in the schema and populated with NULL for files that don't include it. Auto Loader never auto-removes columns; you have to update the schema file manually."

---

## 24. Data Skew — Detection and Tactical Fixes

**One-liner:** Data skew occurs when one or a few partitions hold disproportionately more data than others — one task takes 10x longer than the rest, and the entire stage waits. Detect in Spark UI, fix with AQE, salting, broadcasting, or pre-aggregation.

**Why it matters:** A skewed join on a billion-row table can make a 2-minute job take 45 minutes. It's the most common production Spark performance problem and a guaranteed interview topic.

**Detection:**
```python
# 1. Check task duration distribution in Spark UI -- look for one outlier task
# 2. Check actual partition sizes programmatically
df.rdd.mapPartitions(lambda it: [sum(1 for _ in it)]).collect()

# 3. Find skewed join keys in SQL before the join
SELECT join_key, COUNT(*) as cnt
FROM large_table
GROUP BY join_key
ORDER BY cnt DESC
LIMIT 20;
-- If top 1 key has 10M rows and median is 1K -> severe skew on that key
```

**Fix 1 — Enable AQE Skew Join (easiest, no code change):**
```python
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256m")
# AQE splits skewed partitions and joins each sub-partition independently
```

**Fix 2 — Salting (for extreme skew on known high-frequency keys):**
```python
SALT_BUCKETS = 20

# Salt the large/skewed table -- distribute one key across 20 partitions
large = large_df.withColumn("salt", (F.rand() * SALT_BUCKETS).cast("int")) \
                .withColumn("salted_key", F.concat("join_key", F.lit("_"), "salt"))

# Explode the small reference table to match all salt values
small = small_df.withColumn("salt", F.explode(F.array([F.lit(i) for i in range(SALT_BUCKETS)]))) \
                .withColumn("salted_key", F.concat("join_key", F.lit("_"), "salt"))

result = large.join(small, "salted_key").drop("salt", "salted_key")
```

**Fix 3 — Broadcast the Small Side:**
```python
from pyspark.sql.functions import broadcast
result = large_df.join(broadcast(small_df), "join_key")
# Works when small side fits in executor memory
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(512 * 1024 * 1024))  # tune up to 512 MB
```

**Fix 4 — Pre-aggregate Before the Join:**
```python
# Aggregate first to eliminate skew, then join the smaller result
pre_agg = large_df.groupBy("join_key").agg(F.sum("amount").alias("total_amount"))
result = pre_agg.join(dim_df, "join_key")
```

**Fix 5 — Repartition on Better Key:**
```python
df_repartitioned = df.repartition(400, "join_key")
```

**Fix Priority Order:**
1. AQE skew join — zero code change, try first always
2. Broadcast the small side — if it fits in memory
3. Pre-aggregate before the join — if the operation allows it
4. Salting — for extreme skew when AQE is not enough
5. Data layout change — fix root cause upstream

**Skew in Delta MERGE:**
```sql
-- Bad: skew on customer_id causes one task to process millions of rows
MERGE INTO silver.orders t USING updates s ON t.customer_id = s.customer_id ...

-- Fix: add partition column to MERGE ON clause; enable AQE
spark.conf.set("spark.databricks.delta.merge.repartitionBeforeWrite.enabled", "true")
```

**Interview Answer** (4–6 lines):
"Data skew is the most common production Spark performance problem — one task processes 90% of the data while 99 others finish in seconds. I detect it in the Spark UI by looking for one outlier task in a stage, or by checking key distribution with a COUNT GROUP BY query before the join. My fix order: first enable AQE skew join handling — it's zero code change and automatically splits skewed partitions. If the small side fits in memory, broadcast it to eliminate the shuffle entirely. If pre-aggregation is possible, I reduce the skewed side before the join. For extreme skew on known hot keys, salting distributes one key across N artificial sub-partitions on both sides. For Delta MERGE, I always include the partition column in the ON clause first — that alone can reduce file scanning from a full table to a single partition."

---

## 25. Adaptive Query Execution (AQE)

**One-liner:** AQE re-optimizes the Spark query plan at runtime using actual data statistics collected during execution — rather than relying solely on pre-execution estimates that are often wrong.

**Why it matters:** Static query planning fails when statistics are stale or absent. AQE is the runtime safety net that corrects the plan after seeing real data sizes — reducing shuffles, improving join strategies, and eliminating skew overhead automatically.

**Three Core AQE Optimizations:**

**1. Coalescing Post-Shuffle Partitions:**
After a shuffle, AQE measures actual partition sizes and merges small partitions into fewer, larger ones.
```
Without AQE: 200 shuffle partitions, 190 nearly empty tasks + 10 large tasks
With AQE:   coalesced into 12 partitions based on actual data sizes
```

**2. Converting Sort-Merge Join to Broadcast Hash Join at Runtime:**
If AQE discovers one join side is smaller than the broadcast threshold after partial execution, it converts the sort-merge join to a broadcast hash join.
```
Without AQE: optimizer estimated table_B = 500 MB -> sort-merge join (expensive)
With AQE:   after partial execution, actual table_B = 8 MB -> broadcast hash join
```

**3. Optimizing Skew Joins:**
AQE detects partitions much larger than the median and automatically splits them into smaller sub-partitions, joining each independently.

**Configuration:**
```python
# Enable AQE (default on Databricks Runtime 10.0+)
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128m")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256m")
```

**When AQE Helps Most:**
- Complex multi-join pipelines with uncertain intermediate sizes
- Queries with variable partition sizes (CDC streams, event data)
- Aggregations that drastically reduce row counts mid-pipeline
- Any join where statistics are stale or absent

**When AQE Is Less Effective:**
- Streaming jobs — AQE applies only to batch
- Queries where all joins are already broadcast joins
- When accurate, up-to-date statistics exist

**AQE vs Static Broadcast Hint:**
| Approach | When Applied | Flexibility |
|---|---|---|
| Static broadcast hint | Pre-execution, fixed | Fixed, may be wrong if data grows |
| AQE runtime conversion | After partial execution | Adaptive, self-correcting |

**Best Practices:**
- AQE is on by default in Databricks Runtime 10+ — never disable it
- Run `ANALYZE TABLE ... COMPUTE STATISTICS` on frequently-joined tables to improve initial plan quality
- Use `EXPLAIN EXTENDED` to verify whether AQE converted a sort-merge to broadcast in the actual plan
- For streaming: AQE does not apply — use salting or explicit broadcast for skew handling

**Interview Answer** (4–6 lines):
"AQE re-optimizes the query plan at runtime by collecting actual data statistics during execution, rather than relying on pre-execution estimates that are often wrong or stale. Three core optimizations: coalescing post-shuffle partitions to eliminate empty-partition overhead; converting sort-merge joins to broadcast hash joins at runtime when one side turns out smaller than expected; and splitting skewed partitions to parallelize what would otherwise be a single slow task. AQE is enabled by default on Databricks Runtime 10+ and I never disable it — it's a zero-cost safety net. The important caveat is that AQE only applies to batch — streaming jobs need explicit salting or repartitioning for skew handling."

---

## 26. CI/CD for Databricks Workspaces

**One-liner:** Databricks CI/CD uses Asset Bundles to define workspace resources as code, deploys through immutable Python wheel artifacts, and promotes from dev to staging to prod via environment-specific bundle targets with Unity Catalog catalogs as the governance boundary.

**Why it matters:** Without CI/CD, Databricks workspaces become snowflake environments — notebooks drift, job configs diverge, and deploying a change requires manual steps that can't be audited or rolled back.

**Databricks Asset Bundles — Workspace as Code:**
```yaml
# databricks.yml
bundle:
  name: orders_pipeline

variables:
  catalog:
    description: Unity Catalog catalog name

targets:
  dev:
    mode: development
    workspace:
      host: https://adb-dev-123.azuredatabricks.net
    variables:
      catalog: dev

  staging:
    workspace:
      host: https://adb-staging-456.azuredatabricks.net
    variables:
      catalog: staging

  prod:
    mode: production
    workspace:
      host: https://adb-prod-789.azuredatabricks.net
    variables:
      catalog: prod

resources:
  jobs:
    orders_pipeline_job:
      name: "Orders Pipeline - ${bundle.target}"
      job_clusters:
        - job_cluster_key: pipeline_cluster
          new_cluster:
            spark_version: "15.4.x-scala2.12"
            node_type_id: Standard_D8ds_v5
            num_workers: 4
      tasks:
        - task_key: bronze_ingestion
          job_cluster_key: pipeline_cluster
          python_wheel_task:
            package_name: orders_pipeline
            entry_point: ingest_bronze
        - task_key: silver_transform
          depends_on: [{task_key: bronze_ingestion}]
          job_cluster_key: pipeline_cluster
          python_wheel_task:
            package_name: orders_pipeline
            entry_point: transform_silver
```

**CI/CD Pipeline — GitHub Actions:**
```yaml
name: Databricks CI/CD

on:
  push:
    branches: [main]
  pull_request:
    branches: [main]

jobs:
  validate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Install dependencies
        run: pip install -e ".[dev]" databricks-cli
      - name: Lint
        run: ruff check src/
      - name: Unit tests (no cluster needed)
        run: pytest tests/unit/ -v
      - name: Bundle validate
        run: databricks bundle validate --target staging
        env:
          DATABRICKS_HOST: ${{ secrets.STAGING_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.STAGING_TOKEN }}

  deploy-staging:
    needs: validate
    if: github.ref == 'refs/heads/main'
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Deploy to staging
        run: databricks bundle deploy --target staging
        env:
          DATABRICKS_HOST: ${{ secrets.STAGING_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.STAGING_TOKEN }}
      - name: Run integration tests
        run: pytest tests/integration/ -v

  deploy-prod:
    needs: deploy-staging
    runs-on: ubuntu-latest
    environment: production   # requires manual approval gate
    steps:
      - uses: actions/checkout@v4
      - name: Deploy to production
        run: databricks bundle deploy --target prod
        env:
          DATABRICKS_HOST: ${{ secrets.PROD_HOST }}
          DATABRICKS_TOKEN: ${{ secrets.PROD_TOKEN }}
```

**Environment-Parameterized Code:**
```python
# Same code runs in dev, staging, prod via environment variable
import os
catalog = os.getenv("DATABRICKS_CATALOG", "dev")

spark.sql(f"""
    MERGE INTO {catalog}.silver.orders t
    USING {catalog}.bronze.orders_raw s
    ON t.order_id = s.order_id
    WHEN NOT MATCHED THEN INSERT *
""")
```

**Key CI/CD Principles for Databricks:**
| Principle | Implementation |
|---|---|
| Artifact immutability | Python wheel built once in CI, deployed to all environments |
| Environment parity | Same bundle definition, different target variables |
| Notebooks to Python | Refactor business logic into testable Python modules |
| Service principals | Production jobs run as SPs — no human PATs in prod |
| Secrets management | Databricks Secret Scopes or Azure Key Vault — never hard-coded |
| UC catalog per env | dev / staging / prod catalogs as governance boundary |

**Rollback Pattern:**
```bash
# Data-level rollback using Delta time travel
spark.sql("RESTORE TABLE prod.silver.orders TO VERSION AS OF 42")

# Infrastructure rollback: redeploy previous git tag
git checkout v1.2.3
databricks bundle deploy --target prod
```

**Interview Answer** (4–6 lines):
"For Databricks CI/CD I use Asset Bundles — the workspace-as-code framework that defines jobs, clusters, DLT pipelines, and SQL queries in YAML and deploys them via the CLI or GitHub Actions. The key principle is environment promotion through bundle targets: same bundle definition, different target variables pointing to dev, staging, and production workspaces with separate Unity Catalog catalogs as the governance boundary. I build Python wheel artifacts once in CI and deploy the same immutable artifact to all environments — never notebooks in production, because notebooks can't be unit tested and their version control is fragile. Service principals run all production jobs — no human tokens. For rollback, I redeploy the previous git tag's bundle, and for data-level rollback I use Delta time travel."

---

## 27. Multi-Region and Disaster Recovery

**One-liner:** Databricks disaster recovery requires independently replicating the data layer (cloud storage), the metadata layer (Unity Catalog), and the workspace layer (Asset Bundles as IaC) — there is no single-button DR; it is an architectural commitment at each layer.

**Why it matters:** A regional outage without DR means complete data and pipeline loss for the duration. DR design is a principal-level concern — most candidates don't raise it unprompted.

**DR Architecture — Three Layers:**
```
Layer 1: Data (Delta tables)
  Primary region storage -> replicated to DR region
  Mechanism: S3 CRR / ADLS GRS / GCS dual-region

Layer 2: Metadata (Unity Catalog)
  Metastore is regional; metadata not auto-replicated
  Options: re-register tables from existing files, or API export/import

Layer 3: Workspace (Jobs, Notebooks, Config)
  Asset Bundles as IaC -> redeploy to DR workspace
  Secrets: replicate to DR Key Vault / Secret Scope
```

**Data Layer — Storage Replication:**
```python
# After failover: tables in DR region re-registered from replicated files
spark.sql("""
    CREATE TABLE IF NOT EXISTS prod_dr.silver.orders
    LOCATION 'abfss://silver@drstore.dfs.core.windows.net/orders/'
""")
# Delta log was replicated by storage geo-replication -- table is immediately queryable
```

**Metadata Layer — Unity Catalog DR:**
```python
# Export table definitions for re-registration on failover
from databricks.sdk import WorkspaceClient
w = WorkspaceClient(host=PRIMARY_HOST, token=PRIMARY_TOKEN)

tables = list(w.tables.list(catalog_name="prod", schema_name="silver"))
table_defs = [(t.full_name, t.storage_location, t.table_type) for t in tables]
# Store in source control -- execute on failover to DR workspace
```

**Workspace Layer — Bundle Redeployment:**
```yaml
# Pre-provision DR workspace in databricks.yml
targets:
  dr-prod:
    workspace:
      host: https://adb-dr-789.eastus2.azuredatabricks.net
    variables:
      catalog: prod_dr
      storage_root: abfss://delta@drstore.dfs.core.windows.net
```
```bash
# On failover: one command to activate DR workspace
databricks bundle deploy --target dr-prod
```

**RTO / RPO Design Targets:**
| DR Approach | RPO | RTO | Cost |
|---|---|---|---|
| Active-passive (storage replication + bundle redeploy) | Minutes (storage lag) | 30-120 min (workspace activation) | Medium |
| Active-active (dual-write to both regions) | Near-zero | Near-zero | High |
| Cold standby (no pre-provisioned DR workspace) | Hours-days | Hours | Low |

**Streaming Pipelines — DR Consideration:**
- Store checkpoints in geo-replicated storage from day one
- On failover, streaming job restarts from replicated checkpoint offset
- If checkpoint not replicated: job replays from earliest Kafka offset — idempotent MERGE absorbs duplicates

**Delta Sharing for Read Replicas:**
```sql
-- Expose live Silver data to DR-region consumers without full replication
CREATE SHARE silver_share;
ALTER SHARE silver_share ADD TABLE prod.silver.orders;
CREATE RECIPIENT dr_consumers;
GRANT SELECT ON SHARE silver_share TO RECIPIENT dr_consumers;
```

**Best Practices:**
- Treat DR as day-one architecture — storage replication must be enabled from the start, not retrofitted
- Never rely solely on Databricks for DR — the data layer (storage) is the ground truth
- Test DR failover quarterly — runbook rot is real
- Asset Bundles make workspace recreation repeatable and auditable
- Store streaming checkpoints in geo-replicated storage always

**Interview Answer** (4–6 lines):
"Databricks DR is a three-layer problem: data, metadata, and workspace. For data, I rely on cloud storage cross-region replication — S3 CRR or ADLS GRS — which replicates all Delta Parquet files and transaction logs to the DR region automatically. For metadata, Unity Catalog is regional, so I maintain a catalog re-registration script that creates all tables pointing to DR storage paths — executable in under 30 minutes on failover. For workspace configuration, Asset Bundles as IaC means I can redeploy all jobs, clusters, and DLT pipelines to a pre-provisioned DR workspace in a single CLI command. The tricky part is streaming checkpoints — I store them in geo-replicated storage so streaming jobs restart from the replicated offset rather than replaying from scratch. RPO is bounded by storage replication lag, typically under a minute; RTO is bounded by workspace activation and bundle deploy time, typically 30-90 minutes."

---

## 28. Delta vs Iceberg vs Hudi — Databricks Decision Lens

**One-liner:** Delta is the default on Databricks — deepest integration with Photon, Unity Catalog, Predictive Optimization, and DLT. Choose Iceberg only if multi-engine is a hard requirement. Choose Hudi only for high-frequency CDC upserts where MoR's native optimization is a specific advantage.

**Why it matters:** This is a guaranteed principal-level question. The answer must be decisive with clear trade-offs — not "it depends" without structure.

**Feature Comparison Matrix:**
| Feature | Delta Lake | Apache Iceberg | Apache Hudi |
|---|---|---|---|
| Transaction log | JSON files in `_delta_log/` | Metadata JSON + manifest files | Timeline log (`.hoodie/`) |
| ACID | Yes — optimistic concurrency | Yes | Yes |
| Time Travel | VERSION AS OF / TIMESTAMP AS OF | AS OF TIMESTAMP via snapshots | Commit timeline query |
| Schema Evolution | Additive + type widening | Full rename support | Yes |
| Merge Performance | Good; Deletion Vectors (soft delete) | Good; CoW or MoR | Native upsert (MoR/CoW) |
| Partition Evolution | Static at create time | Non-breaking partition changes | Limited |
| Hidden Partitioning | No (Liquid Clustering as alternative) | Yes — transforms on columns | No |
| Multi-Engine Access | Via Delta UniForm | Native — Trino, Flink, Athena, Spark | Via OSS connectors |
| Databricks Native | First-class — Photon, UC, DLT, PO | Via OSS connector | Via OSS connector |
| Best For | Databricks-native workloads | Multi-engine environments | High-frequency streaming CDC |

**Decision Framework:**
```
Is the primary compute platform Databricks?
YES -> Use Delta
      Does non-Databricks engine (Trino/Flink/Athena) need to read same tables?
      YES (hard requirement) -> Iceberg OR Delta UniForm (expose Delta as Iceberg, no migration)
      NO -> Delta (full Photon/UC/DLT integration, no trade-off)
NO (multi-engine from day 1)
      High-frequency upsert/CDC primary workload? -> Hudi
      Multi-engine analytics primary workload? -> Iceberg
```

**Delta UniForm — The Multi-Engine Bridge:**
```sql
-- Expose a Delta table as Iceberg AND Hudi simultaneously -- no format migration
ALTER TABLE prod.silver.orders
SET TBLPROPERTIES (
    'delta.universalFormat.enabledFormats' = 'iceberg'
);
-- Iceberg metadata auto-generated alongside Delta log
-- Trino can read: SELECT * FROM iceberg.prod.silver.orders
```
UniForm is the recommended path when multi-engine access is needed without committing to a format migration.

**Where Iceberg Genuinely Wins:**
- Native partition evolution — change partition strategy without full table rewrite
- Hidden partitioning — `PARTITIONED BY (days(event_ts))` auto-partitions without user-specified column
- True multi-engine neutrality — Trino, Flink, Presto, Athena read natively with no connector shim
- Better for environments without Databricks-managed catalog (Nessie, REST catalog)

**Where Hudi Genuinely Wins:**
- MoR architecture is native — writes fast delta logs, compacts asynchronously — optimal for high-frequency upsert where write latency matters
- Incremental query API — efficiently reads only changed files since a given timestamp
- Auto-compaction service — runs as background Spark job, no manual scheduling

**What Delta Does Better Than Both:**
- Photon acceleration — sort-merge joins, MERGE, OPTIMIZE, VACUUM all benefit from C++ vectorized engine
- Unity Catalog — column masking, row filters, lineage, governance are first-class, not bolt-ons
- Predictive Optimization — Databricks-managed OPTIMIZE + VACUUM with zero scheduling overhead
- Delta Live Tables — declarative pipeline framework with native expectations and auto-orchestration
- Liquid Clustering — flexible, incremental clustering without static partition lock-in

**Common Interview Trap:**
> Wrong: "It depends." — too vague, shows no conviction
> Wrong: "Iceberg is more open." — doesn't address the specific use case
> Right: "Delta by default on Databricks — Photon, Unity Catalog, Predictive Optimization. Iceberg only if multi-engine is a hard requirement and UniForm doesn't meet the need."

**Best Practices:**
- Default to Delta for all new Databricks tables
- Evaluate UniForm before committing to Iceberg migration — often satisfies multi-engine needs with no format change
- If Iceberg is required: use Unity Catalog's Iceberg catalog integration, not a standalone Hive metastore
- Hudi is rarely the right choice in a Databricks-centric environment — Deletion Vectors cover most upsert use cases

**Interview Answer** (4–6 lines):
"Delta is my default on Databricks — not because it's the home-team format, but because the integration is genuinely deeper: Photon acceleration applies natively, Unity Catalog governance is first-class, Predictive Optimization eliminates manual maintenance, and Delta Live Tables builds on Delta's streaming semantics. I choose Iceberg only when multi-engine access is a hard architectural requirement — Trino or Flink teams who need to read the same tables without a Databricks dependency. In that case, I first evaluate Delta UniForm, which exposes a Delta table as Iceberg metadata without format migration. Hudi I rarely recommend in a Databricks environment — its MoR write optimization is compelling for high-frequency CDC at extreme scale, but Delta's Deletion Vectors cover most upsert use cases with less operational complexity."

---

## Quick Reference Index (Updated)

| Topic | Key Decision | Default Choice |
|-------|-------------|----------------|
| Compute | Interactive vs production | Job cluster / Serverless |
| Table type | Managed vs external | Managed (UC) |
| Ingestion | Auto Loader vs COPY INTO | Auto Loader for continuous, COPY INTO for batch |
| Layout | Partition vs liquid clustering | Liquid clustering |
| Streaming | DLT vs Structured Streaming | DLT for medallion, manual for complex logic |
| Serving | Cluster vs SQL Warehouse | SQL Warehouse (serverless) |
| Governance | Hive metastore vs Unity Catalog | Unity Catalog |
| Quality | Custom vs DLT expectations | DLT @expect |
| Skew | Manual salting vs AQE | AQE first |
| Cost | All-purpose vs job cluster | Job cluster / Serverless |
| Streaming trigger | ProcessingTime vs AvailableNow | AvailableNow for scheduled, ProcessingTime for continuous |
| State store | HDFS vs RocksDB | RocksDB (default DBR 14+) |
| CDC method | Log vs trigger vs timestamp | Log-based (Debezium / Lakeflow Connect) |
| Schema evolution | addNewColumns vs rescue | rescue for Bronze, addNewColumns for Silver |
| Table format | Delta vs Iceberg vs Hudi | Delta; Iceberg if multi-engine hard req |
| CI/CD | Manual vs Asset Bundles | Asset Bundles (DAB) |
| DR | Cold standby vs active-passive | Active-passive with storage replication |

---
*Master document: 01_databricks_master.md | 28 topics | Senior/Architect/Staff level*
*Part of DE Master Reference Series: docs 01–16 in `/Users/shiva/02_Personal/Preperation/DE_Master_Docs/`*
