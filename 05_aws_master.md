# AWS Data Engineering — Master Reference
*Senior / Architect / Staff Engineer Level | Single Source of Truth*

---

## Table of Contents

1. [AWS Data Platform Architecture Overview](#1-aws-data-platform-architecture-overview)
2. [Amazon S3 — Data Lake Foundation](#2-amazon-s3--data-lake-foundation)
3. [AWS Glue — Managed ETL & Catalog](#3-aws-glue--managed-etl--catalog)
4. [Amazon EMR & EMR Serverless](#4-amazon-emr--emr-serverless)
5. [Amazon Athena — Serverless SQL Analytics](#5-amazon-athena--serverless-sql-analytics)
6. [Amazon Redshift — Data Warehouse](#6-amazon-redshift--data-warehouse)
7. [AWS Lake Formation & Data Governance](#7-aws-lake-formation--data-governance)
8. [Amazon Kinesis & MSK — Streaming Ingestion](#8-amazon-kinesis--msk--streaming-ingestion)
9. [AWS DMS & CDC Ingestion Patterns](#9-aws-dms--cdc-ingestion-patterns)
10. [AWS Lambda & ECS for Data Engineering](#10-aws-lambda--ecs-for-data-engineering)
11. [Orchestration — Step Functions vs MWAA](#11-orchestration--step-functions-vs-mwaa)
12. [S3 Data Lake Design — Zones, Formats & Governance](#12-s3-data-lake-design--zones-formats--governance)
13. [AWS Security & Multi-Account Strategy](#13-aws-security--multi-account-strategy)
14. [Cost Optimization on AWS Data Platform](#14-cost-optimization-on-aws-data-platform)
15. [Anti-Patterns, Interview Traps & System Design Scenarios](#15-anti-patterns-interview-traps--system-design-scenarios)

---

## 1. AWS Data Platform Architecture Overview

### One-liner
A modern AWS data platform layers S3 (storage), Glue/EMR (processing), Athena/Redshift (serving), Lake Formation (governance), and Kinesis/MSK (streaming) — with compute-storage decoupling as the core design principle.

### Why it matters
AWS is the dominant cloud for enterprise data engineering. Architects must understand not just individual services but how they compose into a coherent platform, and when to pick each tool.

### Reference Architecture

```
Sources
  → Ingestion Layer (Kinesis / MSK / DMS / AppFlow / batch landing)
  → Raw Zone in S3 (immutable, partitioned, compressed)
  → Metadata + Governance (Glue Data Catalog + Lake Formation)
  → Processing Layer (Glue / EMR / Lambda / ECS)
  → Curated/Serving Zone in S3 + Warehouse (Redshift)
  → Consumption Layer (Athena / Redshift / QuickSight / APIs / ML)
```

### Service Role Matrix

| Layer | Service | Best For | Avoid When |
|-------|---------|----------|------------|
| **Storage** | S3 | Raw + curated lake, open formats | High-concurrency OLTP |
| **Catalog** | Glue Data Catalog | Centralized schema registry for lake | You need full data catalog UX (use DataZone/OpenSearch) |
| **ETL** | AWS Glue | Managed Spark ETL, standard jobs | Deep Spark tuning or exotic deps needed |
| **Big Data** | EMR / EMR Serverless | Custom Spark, Flink, Hive; tuned performance | Simple standard jobs (Glue simpler) |
| **Ad Hoc SQL** | Athena | Ad hoc S3 queries, low-ops BI | High-concurrency dashboards, heavy transformations |
| **Warehouse** | Redshift | Predictable BI, governed SQL analytics | All data — use for curated serving layer |
| **Governance** | Lake Formation | Fine-grained table/column/row permissions | Small orgs where IAM alone is sufficient |
| **Streaming** | Kinesis Data Streams | AWS-native ordered streaming, replay | Kafka ecosystem needs, large-scale MSK |
| **Kafka** | Amazon MSK | Kafka ecosystem, multi-consumer fan-out | Simple AWS-only streaming (Kinesis simpler) |
| **CDC** | AWS DMS | Managed CDC from RDS/Oracle/SQL Server | Custom CDC with complex transformation logic |
| **Orchestration** | MWAA | Complex cross-service DAG orchestration | Simple 2-step pipelines (Step Functions simpler) |
| **Orchestration** | Step Functions | AWS-native serverless state machines | Complex DAGs with hundreds of branches |
| **Governance/Discovery** | Amazon DataZone | Data marketplace, self-service discovery | Small teams without data mesh aspirations |

### Core Design Principles (Senior Level)

- **Compute-storage decoupling**: Store in S3 open formats; compute separately with right-sized engines
- **Separation of concerns**: Ingestion ≠ Processing ≠ Serving ≠ Governance — each layer independently scalable
- **Replay from day 1**: Immutable raw zone; replayable ingestion paths; idempotent processing
- **Schema evolution as a product problem**: Not just a parser issue — it's a producer-consumer contract
- **Governance is not bolted on**: Lake Formation, KMS, and IAM designed before data volume makes it hard
- **Every decision must state**: failure mode, operational owner, cost model, security model, scaling limit

### Interview Answer (4–6 lines)
"I design AWS data platforms around compute-storage decoupling: S3 as the open-format system of record, Glue Data Catalog + Lake Formation for centralized governance, Glue or EMR for processing based on complexity, and Athena or Redshift for serving based on query pattern. The critical design decisions are: choosing between Athena (low-ops, pay-per-scan) and Redshift (predictable BI performance), Glue (managed convenience) vs EMR (tuning control), and Kinesis (AWS-native) vs MSK (Kafka ecosystem). I always design for replay from day 1 — immutable raw zone, replayable ingestion, idempotent loads — because that's what enables safe backfills and incident recovery."

---

## 2. Amazon S3 — Data Lake Foundation

### One-liner
Amazon S3 is the default system of record for AWS data platforms — strongly consistent, infinitely scalable object storage that is the foundation for lake zones, open table formats, and cross-engine data sharing.

### Why it matters
S3 is not "just storage" — it's the architectural center of gravity for AWS data platforms. Every service (Glue, EMR, Athena, Redshift Spectrum, SageMaker) reads from and writes to S3. Platform reliability depends on S3 design quality.

### Core S3 Characteristics

```
S3 Properties:
├── 11 nines durability (99.999999999%)
├── Strong read-after-write consistency (since Dec 2020)
├── Object-based (not block/file) — impacts small-file patterns
├── Unlimited capacity, charged per GB
└── Event-driven integration via S3 Event Notifications
```

### Partitioning Strategy

```python
# ✅ GOOD: Predicate-aligned partitioning
s3://lake/orders/year=2024/month=01/day=15/file.parquet

# ✅ GOOD: Hive-style for Athena/Glue auto-discovery
s3://lake/events/dt=2024-01-15/region=us-east-1/file.parquet

# ❌ BAD: Over-partitioning — kills query performance
s3://lake/events/year=2024/month=01/day=15/hour=14/minute=30/user_id=12345/file.parquet
# Creates millions of tiny files → Athena list operations → slow + expensive

# ❌ BAD: Under-partitioning
s3://lake/events/file.parquet
# Full scan on every query
```

**Partition design rule:** Partition only on columns actually used in WHERE clauses. Date-only partitioning is usually correct for time-series data; avoid high-cardinality partitions.

### File Sizing Guidance

| File Size | Problem | Impact |
|-----------|---------|--------|
| < 1 MB | Too small | Thousands of metadata operations per query; slow listing |
| 1–128 MB | Suboptimal | Reduced parallelism |
| 128 MB – 1 GB | ✅ Sweet spot | Optimal for Spark/Athena columnar read |
| > 1 GB | Too large | Reduces parallelism; all-or-nothing retry |

**Compaction strategy:** Periodically merge small files into optimal sizes. For Delta Lake / Iceberg: use built-in OPTIMIZE. For raw parquet: Glue/Spark compaction job.

### S3 CLI Patterns

```bash
# Sync with deletion (use carefully — only within isolated prefixes)
aws s3 sync s3://raw-bucket/path s3://curated-bucket/path --delete

# Copy with KMS encryption
aws s3 cp data.parquet s3://my-bucket/curated/ \
  --sse aws:kms \
  --sse-kms-key-id arn:aws:kms:region:account:key/key-id

# Lifecycle policy (IaC pattern — Terraform or CDK preferred)
# raw zone: 90 days Standard → 1 year IA → Glacier
# curated zone: 1 year Standard
```

### Interview Answer (4–6 lines)
"S3 is the architectural center of gravity for AWS data platforms — it's the immutable raw zone, the curated serving layer, and the open-format interoperability hub. The key design decisions are partitioning strategy (aligned to actual query predicates, not just dates), file sizing (128MB–1GB for optimal columnar read), and lifecycle management (tiered storage for raw vs curated). S3 strong consistency (since December 2020) removed most of the eventual-consistency workaround patterns. The most common self-inflicted performance problems are over-partitioning (millions of tiny files) and under-partitioning (full scans). For multi-team governance, I layer Lake Formation on top rather than relying on bucket policies alone."

---

## 3. AWS Glue — Managed ETL & Catalog

### One-liner
AWS Glue is a managed Spark ETL service plus the central metadata catalog for the AWS lake — it reduces infrastructure management at the cost of reduced runtime control compared to EMR.

### Why it matters
Glue is the default choice for AWS-native ETL. Understanding its capabilities, limitations, and when to use EMR instead is a standard senior interview requirement.

### Glue Components

```
AWS Glue Components:
├── Glue Data Catalog (metadata registry — schemas, partitions, connections)
├── Glue Crawlers (auto-discover schema from S3/RDS/Kafka)
├── Glue ETL Jobs (managed Spark + Python Shell + Ray)
├── Glue Studio (visual ETL authoring)
├── Glue DataBrew (no-code data preparation)
└── Glue Schema Registry (Kafka/Avro schema governance)
```

### Glue Data Catalog Architecture

```
Glue Data Catalog:
├── Databases → Tables → Columns (Hive metastore-compatible)
├── Partition metadata for S3-backed tables
├── Shared across: Athena, EMR, Redshift Spectrum, Spark
└── Lake Formation: adds row/column security layer on top

Crawler behavior:
├── Scans S3 prefix → infers schema → creates/updates table
├── Detects new partitions on re-run
├── Limitations:
│   ├── May infer wrong types (strings from ambiguous data)
│   ├── Schema changes require careful management
│   └── Not designed for production pipeline-triggered schema updates
```

### Glue Job Types

| Job Type | Runtime | Use Case |
|----------|---------|----------|
| **Spark** | Apache Spark (managed) | Large-scale ETL, complex transformations |
| **Python Shell** | Python + pandas | Light transforms, small data, orchestration |
| **Streaming** | Spark Structured Streaming | Micro-batch streaming on Kinesis/MSK |
| **Ray** | Ray distributed | ML workloads, Python-native distributed |

### Glue vs EMR Decision

```
Choose Glue when:
  ✅ Standard Spark ETL without deep tuning
  ✅ Platform bootstrap speed matters
  ✅ Team without Spark/Hadoop ops experience
  ✅ Crawler-driven catalog automation is valuable
  ✅ Cost predictability over performance optimization

Choose EMR when:
  ✅ Need deep Spark tuning (AQE, shuffle, partitioning)
  ✅ Custom dependencies or non-standard frameworks
  ✅ Streaming + batch unification (Flink, HBase, Presto)
  ✅ Long-running clusters for ongoing workloads
  ✅ Performance-critical production ETL
  ✅ Multi-framework (Spark + Flink + Hive in same cluster)
```

### Glue Bookmark (Incremental Processing)

```python
# Glue job bookmark — tracks processed files
glueContext = GlueContext(SparkContext.getOrCreate())

# Enable bookmark in job parameters
# --job-bookmark-option: job-bookmark-enable

# Read only new/changed data since last run
datasource = glueContext.create_dynamic_frame.from_catalog(
    database="raw_db",
    table_name="events",
    transformation_ctx="datasource",  # ctx enables bookmark tracking
)
```

**Bookmark limitations:** Works at file level (S3 key modification time). Not suitable for CDC patterns with UPSERT/DELETE semantics — use DMS or streaming for that.

### Interview Answer (4–6 lines)
"I use AWS Glue for managed ETL when the workload fits standard Spark patterns and platform bootstrap speed matters over deep runtime control. The Glue Data Catalog is a first-class architecture component — it's the Hive-compatible metadata registry shared across Athena, EMR, Redshift Spectrum, and Spark jobs. Crawlers are useful for initial discovery but shouldn't be used for production schema management — they can infer wrong types and don't handle schema evolution contracts. For complex Spark tuning, custom dependencies, or high-performance workloads, I shift to EMR which gives full control over cluster configuration, Spark settings, and framework choice. The key trade-off is simplicity (Glue) vs control (EMR)."

---

## 4. Amazon EMR & EMR Serverless

### One-liner
Amazon EMR is AWS's managed big-data platform for running Spark, Hive, Flink, and other frameworks — EMR Serverless eliminates cluster management while retaining compute power for burst workloads.

### Why it matters
EMR is the right choice when Glue's managed runtime isn't enough — for tuned Spark jobs, streaming workloads, or advanced frameworks. Knowing the EC2 vs Serverless trade-off is a common interview question.

### EMR Deployment Options

| Option | Cluster Lifecycle | Cost Model | Startup | Best For |
|--------|------------------|------------|---------|----------|
| **EMR on EC2** | Long-running or transient | Per-instance-hour | Minutes | Performance-tuned, multi-framework, long-running |
| **EMR Serverless** | On-demand per job | Per vCPU/memory-second | Sub-minute | Burst workloads, unpredictable schedules |
| **EMR on EKS** | Kubernetes pods | Per pod | Pod startup | K8s-native, mixed container workloads |

### EMR Serverless Deep Dive

```python
# EMR Serverless — no cluster management
import boto3

client = boto3.client('emr-serverless')

# Create application (done once)
response = client.create_application(
    name='spark-etl-app',
    releaseLabel='emr-6.15.0',
    type='SPARK',
    initialCapacity={
        'DRIVER': {'workerCount': 1, 'workerConfiguration': {'cpu': '4vCPU', 'memory': '16GB'}},
        'EXECUTOR': {'workerCount': 10, 'workerConfiguration': {'cpu': '4vCPU', 'memory': '16GB'}},
    },
    autoStartConfiguration={'enabled': True},
    autoStopConfiguration={'enabled': True, 'idleTimeoutMinutes': 15},
)

# Submit job run
job_run = client.start_job_run(
    applicationId=application_id,
    executionRoleArn='arn:aws:iam::123456789012:role/emr-serverless-role',
    jobDriver={
        'sparkSubmit': {
            'entryPoint': 's3://bucket/scripts/transform.py',
            'sparkSubmitParameters': '--conf spark.executor.cores=4 --conf spark.executor.memory=16g',
        }
    },
)
```

### EMR Performance Tuning

```python
# Key EMR Spark configuration for production
spark_conf = {
    # Memory management
    "spark.executor.memory": "16g",
    "spark.executor.memoryOverhead": "4g",
    "spark.driver.memory": "8g",
    
    # Parallelism
    "spark.sql.shuffle.partitions": "400",  # Or use AQE
    "spark.default.parallelism": "400",
    
    # Adaptive Query Execution (Spark 3)
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
    "spark.sql.adaptive.skewJoin.enabled": "true",
    
    # S3 performance
    "spark.hadoop.fs.s3a.fast.upload": "true",
    "spark.hadoop.fs.s3a.multipart.size": "128M",
    
    # Delta Lake specific
    "spark.databricks.delta.optimizeWrite.enabled": "true",
}
```

### Interview Answer (4–6 lines)
"I use EMR when I need full Spark tuning control, custom framework dependencies, or streaming + batch unification that Glue can't handle. EMR Serverless is my default for new workloads because it eliminates cluster lifecycle management and charges per-job execution — ideal for irregular or burst processing. For sustained high-throughput workloads where pre-warming matters, EMR on EC2 with right-sized instance types is more cost-effective. The EMR vs Glue decision comes down to control versus convenience: Glue is faster to bootstrap but has a ceiling on tuning and framework support. I profile Spark jobs via the Spark UI and tune shuffle partitions, AQE settings, and memory allocation from actual stage metrics — not guesswork."

---

## 5. Amazon Athena — Serverless SQL Analytics

### One-liner
Amazon Athena is a serverless, pay-per-scan SQL engine for querying S3 data using standard SQL — no cluster management, charged only for data scanned.

### Why it matters
Athena is the default tool for ad hoc lake analytics, data discovery, and lightweight serving. Understanding its cost model and optimization levers is essential — poor table design can generate unexpectedly high bills.

### How Athena Works

```
Query lifecycle:
User SQL → Athena Query Planner → Reads from S3 (parallel)
                               → Uses partition metadata from Glue Catalog
                               → Returns results to S3 results bucket
                               → Charged per GB of data scanned

Cost model: $5 per TB scanned (standard)
Cost control: columnar formats, compression, partition pruning = less data scanned
```

### Athena Query Optimization

```sql
-- ✅ GOOD: Partition pruning reduces scan cost
SELECT order_id, total
FROM orders
WHERE dt = '2024-01-15'    -- Prunes to single partition
AND region = 'us-east-1';

-- ❌ BAD: Full table scan
SELECT * FROM orders;       -- Scans everything, costs proportionally

-- ✅ GOOD: Column projection — Parquet skips unread columns
SELECT order_id, total FROM orders WHERE dt = '2024-01-15';

-- ❌ BAD: SELECT * on wide table — reads all columns including unused ones
SELECT * FROM orders WHERE dt = '2024-01-15';

-- ✅ GOOD: CTAS to create optimized version
CREATE TABLE orders_optimized
WITH (
  format = 'PARQUET',
  parquet_compression = 'SNAPPY',
  partitioned_by = ARRAY['dt'],
  bucketed_by = ARRAY['customer_id'],
  bucket_count = 100
) AS SELECT * FROM orders_raw;
```

### Athena Performance Levers

| Lever | Mechanism | Impact |
|-------|-----------|--------|
| **Columnar format** | Parquet/ORC — skip unread columns | 10x–100x scan reduction |
| **Compression** | SNAPPY/ZSTD — smaller files | 3x–5x scan reduction + faster |
| **Partition pruning** | WHERE on partition column | Proportional to partition hit ratio |
| **File sizing** | 128MB–1GB per file | Reduces metadata overhead |
| **Iceberg tables** | Hidden partitioning + file skipping | Additional scan reduction |

### Athena vs Redshift Decision

```
Use Athena when:
  ✅ Ad hoc queries on raw/curated S3 data
  ✅ Low-ops environment (no cluster to manage)
  ✅ Query volume is unpredictable or sparse
  ✅ Open-format interoperability matters
  ✅ Cost driven by actual usage, not cluster size

Use Redshift when:
  ✅ Repeated, predictable BI dashboard queries
  ✅ High-concurrency user workloads (100+ simultaneous)
  ✅ Complex transformations need warehouse engine optimization
  ✅ Consistent sub-second query latency required
  ✅ Workload management (WLM queues) for mixed workloads
```

### Interview Answer (4–6 lines)
"Athena is my default for ad hoc S3 analytics and low-ops lake access — no cluster management, charged only for data scanned. The cost model directly incentivizes good table design: Parquet with Snappy compression, partition pruning on query predicates, and proper file sizing can reduce scanned bytes by 10–100x. The critical limitations are high-concurrency BI (Redshift handles this better) and complex transformation pipelines (Glue/EMR are better). Athena with Iceberg tables adds time-travel and schema evolution capabilities. I always separate Athena query result buckets from table storage buckets and enforce governance through Lake Formation rather than bucket-level ACLs."

---

## 6. Amazon Redshift — Data Warehouse

### One-liner
Amazon Redshift is AWS's petabyte-scale columnar data warehouse — optimized for complex analytical SQL with workload management, concurrency scaling, and native S3 integration via Spectrum.

### Why it matters
Redshift is the primary serving layer for governed BI and high-concurrency dashboards on AWS. Redshift architecture (distribution keys, sort keys, WLM) is a frequent interview deep-dive topic.

### Redshift Architecture

```
Redshift Cluster:
├── Leader Node: SQL parsing, query planning, result aggregation
└── Compute Nodes: parallel execution, local columnar storage (RA3: S3-backed)

RA3 nodes (current standard):
├── Compute and storage decoupled
├── Managed Storage in S3 (cheaper, unlimited)
├── Local SSD cache for hot data
└── Enables scaling compute without data movement
```

### Distribution Keys

```sql
-- Distribution Styles
DISTSTYLE EVEN         -- Round-robin; good for small tables or when no join key
DISTSTYLE ALL          -- Copy to every node; dimension tables (small, frequently joined)
DISTSTYLE KEY(col)     -- Collocate matching values on same node; large fact joins

-- ✅ GOOD: Fact table distributed by primary join key
CREATE TABLE fact_orders (
    order_id BIGINT,
    customer_id BIGINT DISTKEY,  -- Join key with customer_dim
    order_date DATE SORTKEY,     -- Range filter column
    total_amount DECIMAL(12,2)
) DISTSTYLE KEY;

-- ✅ GOOD: Dimension table replicated everywhere
CREATE TABLE customer_dim (
    customer_id BIGINT,
    name VARCHAR(100),
    region VARCHAR(50)
) DISTSTYLE ALL;
```

### Sort Keys

```sql
-- Compound sort key: efficient range scans on first column
SORTKEY (order_date, region)

-- Interleaved sort key: balanced queries across multiple columns
-- Deprecated in modern Redshift — use compound + AZ64 compression instead

-- Automatic table optimization (ATO) in modern Redshift
-- Redshift analyzes queries and recommends/applies sort/dist keys automatically
```

### Workload Management (WLM)

```sql
-- WLM queue configuration (via Redshift console or parameter group)
-- Example: 3 queues
-- Queue 1: ETL/batch — 40% memory, unlimited slots
-- Queue 2: BI dashboards — 40% memory, 20 slots, 2-min timeout
-- Queue 3: Ad hoc users — 20% memory, 5 slots

-- Short query acceleration (SQA) — fast-lanes queries estimated < 1s
-- Concurrency scaling — spin up additional clusters for query bursts
```

### Redshift Performance Tuning

```sql
-- Diagnose slow queries
SELECT query, trim(querytxt) as sql, starttime, elapsed/1000000 as elapsed_sec
FROM stl_query
ORDER BY elapsed DESC LIMIT 10;

-- Check distribution skew
SELECT owner, slice, rows FROM svv_table_info WHERE "table" = 'fact_orders';

-- Check sort key effectiveness
ANALYZE COMPRESSION fact_orders;

-- VACUUM and ANALYZE — must run regularly
VACUUM fact_orders;
ANALYZE fact_orders;
```

### Redshift vs Redshift Serverless

| | Provisioned Redshift | Redshift Serverless |
|---|---|---|
| **Billing** | Per-node-hour (always running) | Per RPU-second (only when running) |
| **Startup** | Already running | Cold start (seconds) |
| **Performance** | Fully tunable | Less control |
| **Cost fit** | Steady high utilization (>60%) | Variable/unpredictable workloads |
| **WLM** | Full WLM control | Limited |

### Interview Answer (4–6 lines)
"Redshift is my serving layer for governed BI workloads requiring consistent, concurrent query performance. The most important design decisions are distribution key (on the primary join column for large fact tables) and sort key (on the primary filter column). RA3 nodes decouple compute from storage, making it practical to scale compute without data migration. For concurrency spikes, Concurrency Scaling adds elastic cluster capacity automatically. The classic Redshift performance problems — slow dashboards, WLM queue backup — are usually workload-shaping problems: missing SORTKEY, bad distribution causing data skew, or ETL and BI workloads competing in the same WLM queue. I always separate ETL and BI workloads into separate WLM queues."

---

## 7. AWS Lake Formation & Data Governance

### One-liner
AWS Lake Formation provides centralized, fine-grained access control — table, column, and row-level — layered over S3 and Glue Catalog, replacing the complexity of per-bucket IAM policies.

### Why it matters
Without Lake Formation, governing a multi-team data lake requires complex, duplicated bucket policies and IAM roles. Lake Formation centralizes authorization so permissions are defined once and enforced across Athena, Redshift Spectrum, EMR, and Glue.

### Lake Formation vs IAM-Only

```
IAM-Only Governance (old pattern):
├── Bucket policies per team
├── IAM roles per service/team
├── No table/column-level control
└── Changes require updating multiple places

Lake Formation Governance:
├── Permissions defined on Glue Catalog tables/columns
├── Enforced transparently across query engines
├── Table-level, column-level, row-level filters
├── Data share across accounts (RAM integration)
└── Single pane for audit and access management
```

### Permission Model

```python
# Grant table-level access
lakeformation_client.grant_permissions(
    Principal={'DataLakePrincipalIdentifier': 'arn:aws:iam::123456789012:role/analyst-role'},
    Resource={
        'Table': {
            'DatabaseName': 'orders_db',
            'Name': 'fact_orders'
        }
    },
    Permissions=['SELECT'],
)

# Grant column-level access (hide PII columns)
lakeformation_client.grant_permissions(
    Principal={'DataLakePrincipalIdentifier': 'arn:aws:iam::123456789012:role/junior-analyst'},
    Resource={
        'TableWithColumns': {
            'DatabaseName': 'orders_db',
            'Name': 'customers',
            'ColumnNames': ['customer_id', 'region', 'segment'],
            # Excludes: email, phone, ssn (not granted)
        }
    },
    Permissions=['SELECT'],
)
```

### LF-Tags (Attribute-Based Access Control)

```python
# Tag-based governance — scale to thousands of tables
lakeformation_client.add_lf_tags_to_resource(
    Resource={'Table': {'DatabaseName': 'orders_db', 'Name': 'fact_orders'}},
    LFTags=[
        {'TagKey': 'DataSensitivity', 'TagValues': ['PII']},
        {'TagKey': 'Domain', 'TagValues': ['Finance']},
    ]
)

# Grant access by tag (applies to all tagged resources automatically)
lakeformation_client.grant_permissions(
    Principal={'DataLakePrincipalIdentifier': 'arn:aws:iam::123456789012:role/finance-team'},
    Resource={'LFTagPolicy': {
        'ResourceType': 'TABLE',
        'Expression': [
            {'TagKey': 'Domain', 'TagValues': ['Finance']},
            {'TagKey': 'DataSensitivity', 'TagValues': ['Public', 'Internal']},
        ]
    }},
    Permissions=['SELECT'],
)
```

### Cross-Account Data Sharing

```
Account A (Producer) → Lake Formation grants to Account B
Account B (Consumer) → Creates resource link → Queries via Athena

Use cases:
├── Central governance team controls producer permissions
├── Consumer teams access data without duplicating it
└── Audit trail in producer account for compliance
```

### Amazon DataZone vs Lake Formation

| | Lake Formation | Amazon DataZone |
|---|---|---|
| **Focus** | Access control and permissions | Data discovery, marketplace, governance |
| **User** | Data engineers/admins | Data consumers (self-service discovery) |
| **Abstraction** | Table/column/row access | Business domain, data products, subscriptions |
| **When** | Need fine-grained access control | Need data mesh / self-service discovery UX |

### Interview Answer (4–6 lines)
"Lake Formation replaces the bucket-policy-per-team anti-pattern with centralized, tag-based access control at the table, column, and row level. It's enforced transparently across Athena, Redshift Spectrum, and EMR — you define permissions once on the Glue Catalog object, not per-service. LF-Tags enable attribute-based access control that scales: tag tables by domain and sensitivity, then grant access by tag combination rather than by individual resource. For cross-account scenarios, Lake Formation integrates with RAM to share catalog tables without data copying. Amazon DataZone extends this with a self-service data discovery marketplace — it's the governance story for data mesh architectures where consumers need to find and subscribe to data products."

---

## 8. Amazon Kinesis & MSK — Streaming Ingestion

### One-liner
Amazon Kinesis provides AWS-native ordered streaming with replay; Amazon MSK is managed Apache Kafka for the full Kafka ecosystem — choose based on AWS vs Kafka native requirements.

### Why it matters
Streaming ingestion is the real-time foundation of modern data platforms. Choosing between Kinesis and MSK — and understanding their trade-offs — is a standard AWS architect interview question.

### Kinesis Architecture

```
Kinesis Data Streams:
├── Shards: ordered, partitioned stream units
│   └── 1 MB/s ingestion + 2 MB/s egress per shard
├── Partition key: determines shard routing (hot partition risk)
├── Retention: 24h default, up to 365 days
└── Enhanced fan-out: 2 MB/s per consumer per shard (dedicated throughput)

Kinesis Data Firehose:
├── Managed delivery to S3, Redshift, Elasticsearch, Splunk
├── Buffering (size + time), compression, format conversion
└── No replay — delivery-only, not replay-able
```

```python
# Kinesis producer — partition key is critical
import boto3
kinesis = boto3.client('kinesis')

kinesis.put_record(
    StreamName='orders-stream',
    Data=json.dumps(order_event).encode(),
    PartitionKey=str(order['customer_id']),  # Hash determines shard
    # Bad: PartitionKey='all' → all events to shard 0 = hot partition
)

# Kinesis consumer (Lambda trigger or KCL)
def lambda_handler(event, context):
    for record in event['Records']:
        data = json.loads(base64.b64decode(record['kinesis']['data']))
        process_event(data)
```

### MSK (Managed Kafka) Architecture

```
Amazon MSK:
├── Fully managed Apache Kafka
├── Handles broker provisioning, patching, HA
├── MSK Serverless: auto-scaling capacity
├── MSK Connect: managed Kafka Connect connectors
└── Schema Registry: Glue Schema Registry integration

MSK vs Kinesis:
├── MSK: full Kafka API, existing Kafka ecosystem, multi-consumer fan-out
└── Kinesis: simpler, AWS-native, tighter IAM integration, no broker ops
```

### Kinesis vs MSK Decision

| Criterion | Kinesis | Amazon MSK |
|-----------|---------|------------|
| **Kafka ecosystem** | ❌ No (proprietary) | ✅ Full Kafka compatibility |
| **AWS-native integration** | ✅ Lambda triggers, IAM | Requires IAM + Kafka auth |
| **Operational overhead** | Low (fully managed) | Medium (broker config, topic mgmt) |
| **Multi-consumer fan-out** | Limited (enhanced fan-out) | Native Kafka consumer groups |
| **Throughput** | Shard-limited (scale manually) | Auto-scaling (MSK Serverless) |
| **Replay** | ✅ (up to 365 days) | ✅ (configurable retention) |
| **Cost at low volume** | ✅ Cheaper | More expensive (broker hours) |

### Real-Time Streaming Architecture

```
High-throughput event pipeline:

Producers → Kinesis/MSK
              ↓
        Lambda (lightweight transform)  OR
        Flink (complex CEP, windowing)  OR
        Spark Structured Streaming (micro-batch)
              ↓
        S3 (raw landing) + Kinesis Firehose delivery
              ↓
        Glue/EMR (batch enrichment)
              ↓
        Redshift / DynamoDB (serving)
```

### Interview Answer (4–6 lines)
"I choose Kinesis when I'm building AWS-native and don't need the full Kafka ecosystem — it integrates natively with Lambda, IAM, and Firehose with minimal operational overhead. I choose MSK when teams have existing Kafka expertise, need native Kafka consumer group semantics, require Kafka Connect connectors, or need MSK Serverless for auto-scaling throughput. The Kinesis partition key design is critical — a bad partition key (low cardinality or fixed value) creates hot shards that bottleneck throughput. For downstream delivery, Kinesis Firehose handles S3 landing with buffering and compression; for complex stream processing (windowing, joins), I use Flink or Spark Structured Streaming on EMR."

---

## 9. AWS DMS & CDC Ingestion Patterns

### One-liner
AWS Database Migration Service (DMS) provides managed CDC (Change Data Capture) ingestion from relational databases — streaming row-level changes to S3, Kinesis, or Kafka with minimal application code.

### Why it matters
CDC is the foundation of near-real-time data replication from transactional systems. DMS is the default AWS-managed path; knowing its capabilities and limitations is essential for designing database integration architectures.

### DMS Architecture

```
Source DB (RDS/Oracle/MySQL/SQL Server/PostgreSQL)
    ↓ (DMS reads transaction log / binlog / WAL)
DMS Replication Instance
    ↓ (full load + ongoing CDC)
Target (S3 / Kinesis / MSK / Redshift / RDS)

DMS Tasks:
├── Full Load: initial one-time snapshot
├── CDC: ongoing change capture (INSERT/UPDATE/DELETE events)
└── Full Load + CDC: combined (common pattern)
```

### DMS Configuration for S3 CDC

```python
# DMS S3 target endpoint configuration
# Changes land as Parquet files with change type column
# Columns added: Op (I/U/D), CdcPath, CdcTimestamp

# S3 output format:
# Op | pk | column1 | column2 | ...
# I  | 1  | "alice" | ...        ← Insert
# U  | 1  | "alice2"| ...        ← Update
# D  | 1  | ...                  ← Delete

# Downstream processing: merge CDC stream into Delta/Iceberg table
# Using MERGE with Op column to handle I/U/D operations
```

### CDC Pattern: DMS → S3 → Delta Lake

```sql
-- Downstream: merge DMS CDC output into Delta table
MERGE INTO delta.`s3://curated/customers` target
USING (
    SELECT * FROM parquet.`s3://raw/cdc/customers/`
    WHERE _loaded_at > (SELECT max(_loaded_at) FROM delta.`s3://curated/customers`)
) source
ON target.customer_id = source.customer_id
WHEN MATCHED AND source.Op = 'D' THEN DELETE
WHEN MATCHED AND source.Op = 'U' THEN UPDATE SET *
WHEN NOT MATCHED AND source.Op = 'I' THEN INSERT *
```

### DMS Limitations

- **Not for complex transformations**: DMS is ingestion only; transformations happen downstream (Glue/Spark)
- **LOB handling**: Large object columns need special configuration; can impact performance
- **Oracle source**: Requires LogMiner; has performance impact on source
- **Network**: Replication instance needs connectivity to source DB — often requires VPC peering or Direct Connect

### Interview Answer (4–6 lines)
"AWS DMS is my default for managed CDC from relational sources — it reads the transaction log (binlog for MySQL, WAL for PostgreSQL, LogMiner for Oracle) and streams row-level changes to S3 or Kinesis without requiring application changes. The common pattern is: DMS full load + CDC to S3 in Parquet format, then downstream merge jobs on Delta Lake or Iceberg using the operation type column (I/U/D). DMS is an ingestion tool, not a transformation tool — complex business logic happens downstream in Glue or Spark. Key limitations: LOB handling needs care, Oracle LogMiner has source-side performance impact, and network connectivity between the replication instance and source DB requires careful VPC design."

---

## 10. AWS Lambda & ECS for Data Engineering

### One-liner
Lambda handles event-driven, short-burst data tasks (S3 triggers, Kinesis processing, orchestration glue); ECS/Fargate handles longer-running, memory-intensive, or dependency-heavy containerized jobs.

### Why it matters
Not every data task justifies a Spark cluster. Lambda and ECS fill the gap between tiny event-driven logic and full EMR jobs — knowing when to use each avoids over-engineering.

### Lambda in Data Engineering

```python
# Lambda: S3 event trigger → lightweight transform → next step
import boto3, json

def handler(event, context):
    for record in event['Records']:
        bucket = record['s3']['bucket']['name']
        key = record['s3']['object']['key']
        
        # Lightweight operations: format conversion, metadata extraction,
        # triggering downstream (Step Functions, Glue job, SNS notification)
        
        # ❌ NOT for: loading 10GB files, complex transformations
        # ✅ FOR: route events, trigger workflows, small file processing

# Lambda limits:
# - 15 min max execution
# - 10 GB memory max
# - 512 MB ephemeral storage (/tmp) — expandable to 10 GB
# - Cold start: 100ms-1s for Python (VPC adds more)
```

### ECS/Fargate for Data Engineering

```python
# ECS Fargate: containerized ETL job — runs until completion
# Use when: long-running, specific dependencies, more memory than Lambda

# docker-compose style (Task Definition):
{
    "family": "etl-job",
    "containerDefinitions": [{
        "name": "etl",
        "image": "my-etl:latest",
        "memory": 8192,
        "cpu": 2048,
        "environment": [
            {"name": "PARTITION_DATE", "value": "2024-01-15"},
            {"name": "S3_BUCKET", "value": "my-lake"},
        ],
        "logConfiguration": {
            "logDriver": "awslogs",
            "options": {"awslogs-group": "/ecs/etl-job"}
        }
    }]
}

# Trigger from Airflow (EcsRunTaskOperator) or Step Functions
```

### Lambda vs ECS Decision

```
Use Lambda when:
  ✅ Duration < 15 minutes
  ✅ Stateless, event-triggered
  ✅ Bursty, unpredictable frequency
  ✅ Minimal dependencies (Lambda layer or small package)
  ✅ Quick coordination, routing, lightweight transforms

Use ECS/Fargate when:
  ✅ Duration > 15 minutes
  ✅ Complex dependency requirements (custom libs, ML frameworks)
  ✅ Memory > 10 GB
  ✅ Stateful or sequential processing
  ✅ Consistent, predictable run patterns (provisioned cheaper)
```

### Interview Answer (4–6 lines)
"Lambda is my choice for event-driven, short-lived data tasks: S3-triggered format conversion, Kinesis record processing, triggering downstream workflows, or orchestration glue between services. ECS/Fargate is the right choice when tasks run longer than 15 minutes, need large memory, have complex dependencies that don't fit Lambda layers, or require a custom container environment. The key limitation of Lambda in data engineering is the 15-minute execution limit and cold start on VPC-attached functions — neither is acceptable for heavy batch jobs. For scheduled batch ETL, I prefer ECS tasks triggered via EventBridge or Airflow over Lambda to avoid those constraints."

---

## 11. Orchestration — Step Functions vs MWAA

### One-liner
AWS Step Functions provides serverless state machine orchestration for AWS-native workflows; MWAA (Managed Workflows for Apache Airflow) is managed Airflow for complex, cross-system DAG orchestration.

### Why it matters
Orchestration choice is a platform-level architectural decision. Using the wrong tool creates operational complexity or capability gaps.

### Step Functions Deep Dive

```json
// Step Functions state machine — visual workflow
{
  "Comment": "ETL Pipeline",
  "StartAt": "StartGlueJob",
  "States": {
    "StartGlueJob": {
      "Type": "Task",
      "Resource": "arn:aws:states:::glue:startJobRun.sync",
      "Parameters": {
        "JobName": "transform-orders",
        "Arguments": {"--partition_date.$": "$.partition_date"}
      },
      "Next": "LoadToRedshift",
      "Catch": [{
        "ErrorEquals": ["States.ALL"],
        "Next": "NotifyFailure"
      }]
    },
    "LoadToRedshift": { ... },
    "NotifyFailure": {
      "Type": "Task",
      "Resource": "arn:aws:states:::sns:publish",
      "Parameters": {"TopicArn": "arn:aws:sns:...", "Message.$": "$.error"}
    }
  }
}
```

**Step Functions Strengths:**
- Serverless, no infrastructure to manage
- Native AWS service integrations (Glue, Lambda, ECS, EMR, DMS)
- Visual workflow designer + execution history
- Express Workflows for high-frequency, short-duration (up to 5 min)
- Standard Workflows for long-running, audit-required (up to 1 year)

### MWAA (Managed Airflow) vs Step Functions

| | Step Functions | MWAA (Airflow) |
|---|---|---|
| **Best for** | AWS-native workflows, simple to medium complexity | Complex multi-system DAGs, rich operator ecosystem |
| **Complexity ceiling** | Limited DAG logic; branching gets verbose | No practical ceiling with TaskFlow + dynamic mapping |
| **Operators/integrations** | AWS services (native) | 1000+ providers (Spark, dbt, Snowflake, Databricks...) |
| **Developer experience** | JSON/YAML state machines | Python DAGs |
| **Observability** | AWS X-Ray, CloudWatch | Airflow UI, lineage, custom metrics |
| **Cost** | Per state transition | Per environment-hour (always running) |
| **Team expertise** | AWS-native teams | Data engineering teams |

### Decision Framework

```
Choose Step Functions when:
  ✅ Workflow is primarily AWS services (Glue → Lambda → Redshift)
  ✅ Simple linear or branching flows
  ✅ Want serverless, no infrastructure to manage
  ✅ Need Express Workflows for high-frequency triggers

Choose MWAA when:
  ✅ Complex DAGs spanning multiple systems (Spark, dbt, Kafka, external APIs)
  ✅ Need backfill, catchup, SLA management
  ✅ Rich Airflow operator ecosystem required
  ✅ Team already uses Airflow
  ✅ DAGs require dynamic task mapping or complex dependency logic
```

### Interview Answer (4–6 lines)
"Step Functions is my choice for AWS-native orchestration where workflows are linear or branching state machines involving Glue, Lambda, EMR, and Redshift — the JSON state machine is verbose but the serverless model and native service integration are valuable. MWAA is my choice when orchestration spans multiple external systems (Spark, dbt, Databricks, Snowflake), requires complex DAG logic, or when I need backfill capabilities and the Airflow operator ecosystem. The cost difference matters: Step Functions charges per state transition (cost-effective for event-driven), while MWAA charges per running environment hour (better value for high DAG volume). For simple 3-step AWS pipelines, Step Functions wins on simplicity; for enterprise data platform orchestration, MWAA wins on flexibility."

---

## 12. S3 Data Lake Design — Zones, Formats & Governance

### One-liner
A well-designed S3 data lake uses zone separation (raw/curated/serving), open columnar formats (Parquet/Iceberg), partition strategies aligned to query patterns, and governance layers (Glue Catalog + Lake Formation).

### Why it matters
"We'll put everything in S3" describes storage, not a data lake. The design quality of zones, formats, partitioning, and governance determines whether S3 becomes a goldmine or a data swamp.

### Zone Architecture

```
s3://company-data-lake/
├── raw/                    # Immutable, never modified after landing
│   ├── source=salesforce/
│   ├── source=postgres/
│   └── source=kinesis/
├── standardized/           # Validated, deduplicated, schema-enforced
│   ├── domain=orders/
│   ├── domain=customers/
│   └── domain=events/
├── curated/                # Business-modeled, aggregated, serving-ready
│   ├── product=finance/
│   └── product=marketing/
└── sandbox/                # Per-team exploratory (no SLA guarantee)
    ├── team=data-science/
    └── team=analytics/
```

**Zone contracts:**
- **Raw zone**: Never modify; append-only; source record preservation
- **Standardized zone**: Schema-enforced, partitioned, deduplicated; first queryable layer
- **Curated zone**: Business logic applied; SLA-governed; consumer-facing

### Open Table Formats

| Format | ACID | Time Travel | Schema Evolution | AWS Maturity |
|--------|------|-------------|-----------------|--------------|
| **Plain Parquet** | ❌ | ❌ | Limited | ✅ Everywhere |
| **Delta Lake** | ✅ | ✅ | ✅ | EMR, Glue, Athena |
| **Apache Iceberg** | ✅ | ✅ | ✅ | ✅ Best on AWS (Athena native) |
| **Apache Hudi** | ✅ | ✅ | ✅ | EMR native |

**AWS recommendation:** Apache Iceberg is the preferred open table format for S3-based lakes — natively supported in Athena, Glue, and EMR with Lake Formation permissions.

### Data Governance Checklist

```
S3 Data Lake Governance:
├── ✅ Zone-level bucket isolation (separate S3 buckets per zone)
├── ✅ KMS encryption per data classification
├── ✅ Lake Formation permissions (not just bucket policies)
├── ✅ Glue Data Catalog as schema registry
├── ✅ Partition strategy documented and enforced
├── ✅ File size standards (128MB-1GB)
├── ✅ Schema evolution contracts (additive-only without versioning)
├── ✅ Data quality gates before promotion (raw → standardized)
├── ✅ Retention policies with S3 Lifecycle rules
└── ✅ Lineage tracking (OpenLineage or AWS native)
```

### Interview Answer (4–6 lines)
"A production S3 data lake requires deliberate zone design: raw (immutable), standardized (schema-enforced, partitioned), and curated (business-modeled, SLA-governed) — with governance layered via Glue Catalog and Lake Formation, not just bucket policies. For open table formats, I default to Apache Iceberg on AWS — it's natively supported in Athena and Glue, provides ACID guarantees, schema evolution, and time travel. Partition strategy must be designed around actual query predicates, not assumed date-only partitioning — over-partitioning creates millions of tiny files that kill Athena performance. The most common lake anti-pattern is no governance at bootstrap: adding Lake Formation after thousands of tables exist is painful — it must be designed first."

---

## 13. AWS Security & Multi-Account Strategy

### One-liner
Production AWS data platforms use multi-account isolation (per environment, per business unit), least-privilege IAM, KMS per data classification, and Lake Formation for centralized data access governance.

### Why it matters
Security is a first-class design concern. The answer "just use IAM" is a red flag at senior level — mature security architecture requires account boundaries, key management, and data-layer access control.

### Multi-Account Strategy

```
Account structure (recommended):
├── Management account (billing, organizational policies)
├── Security account (GuardDuty, Security Hub, CloudTrail central)
├── Shared services (Glue Catalog, Lake Formation, IAM Identity Center)
├── Data platform - Dev account
├── Data platform - Staging account  
├── Data platform - Production account
└── Consumer team accounts (cross-account access via LF sharing)

Why multi-account:
├── Blast radius isolation (prod failure can't affect dev)
├── IAM permission boundaries enforced at account level
├── Billing visibility per environment
└── SCPs (Service Control Policies) enforce org-wide guardrails
```

### IAM Patterns for Data Engineering

```python
# Least privilege role for Glue ETL job
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": ["s3:GetObject", "s3:PutObject"],
            "Resource": [
                "arn:aws:s3:::raw-bucket/orders/*",
                "arn:aws:s3:::curated-bucket/orders/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": ["glue:GetTable", "glue:GetDatabase", "glue:UpdateTable"],
            "Resource": ["arn:aws:glue:*:123456789012:catalog",
                        "arn:aws:glue:*:123456789012:database/orders_db",
                        "arn:aws:glue:*:123456789012:table/orders_db/*"]
        },
        {
            "Effect": "Allow",
            "Action": "kms:GenerateDataKey",
            "Resource": "arn:aws:kms:...:key/orders-key"
        }
    ]
}
```

### Encryption Strategy

```
KMS key hierarchy:
├── CMK per data domain (orders-key, customer-key, finance-key)
├── Key policy: only authorized roles can use each key
├── S3 bucket SSE-KMS enforced via bucket policy deny
└── Cross-account: key policy grants access to consumer account roles

S3 bucket policy: enforce encryption
{
    "Effect": "Deny",
    "Principal": "*",
    "Action": "s3:PutObject",
    "Resource": "arn:aws:s3:::sensitive-bucket/*",
    "Condition": {
        "StringNotEquals": {"s3:x-amz-server-side-encryption": "aws:kms"}
    }
}
```

### Interview Answer (4–6 lines)
"Secure AWS data platform design starts with multi-account strategy: separate production, staging, and dev accounts with SCPs enforcing org-wide guardrails. IAM roles follow least-privilege with resource-specific ARNs — never `Resource: *` for production roles. KMS uses separate customer-managed keys per data domain so a compromised key doesn't expose all data. Lake Formation handles data-layer access control (table, column, row) across compute engines, making IAM bucket policies the coarse-grained fallback rather than the primary control. For audit, I centralize CloudTrail to the security account and configure alerts for sensitive data access patterns via GuardDuty."

---

## 14. Cost Optimization on AWS Data Platform

### One-liner
AWS data platform costs are driven by compute (cluster sizing, serverless invocations), storage (data volume, tier selection), data transfer, and query scan volume — each requiring specific optimization levers.

### Why it matters
Data platforms can generate unexpectedly high AWS bills. Architects are expected to design with cost awareness from the start, not as an afterthought.

### Cost Drivers by Service

| Service | Primary Cost Driver | Optimization Lever |
|---------|--------------------|--------------------|
| **S3** | Storage volume + requests | S3 Intelligent Tiering; delete old data; compress |
| **Athena** | Data scanned per query | Parquet + partitioning + compression; avoid SELECT * |
| **Redshift** | Node-hours (provisioned) or RPU-seconds (serverless) | Right-size; Serverless for variable load; pause off-hours |
| **Glue ETL** | DPU-hours | Use Python Shell for small jobs; tune DPU allocation |
| **EMR** | EC2 instance-hours | Spot instances for transient clusters; Graviton instances |
| **Kinesis** | Shard-hours + PUT requests | Right-size shards; batch records; use enhanced fan-out sparingly |
| **Lambda** | Invocations + duration × memory | Right-size memory; minimize cold starts |

### Athena Cost Control

```sql
-- Cost = $5 per TB scanned

-- Reduce scanned bytes:
-- 1. Columnar format (Parquet vs CSV): 10-100x reduction
-- 2. Compression (SNAPPY vs none): 3-5x reduction
-- 3. Partition pruning: proportional to partitions skipped
-- 4. Column selection vs SELECT *

-- Example: 1TB CSV table
-- SELECT * → $5.00
-- SELECT specific columns from Parquet + SNAPPY → ~$0.05 (100x cheaper)
-- Add WHERE on partition column → potentially $0.001 (5000x cheaper)
```

### EMR Cost Optimization

```python
# Spot instances for transient ETL clusters (60-90% savings)
EMR_CLUSTER_CONFIG = {
    "InstanceGroups": [
        {
            "Name": "Master",
            "InstanceRole": "MASTER",
            "InstanceType": "m5.xlarge",
            "InstanceCount": 1,
            "Market": "ON_DEMAND",  # Master always on-demand
        },
        {
            "Name": "Core",
            "InstanceRole": "CORE",
            "InstanceType": "r5.2xlarge",
            "InstanceCount": 5,
            "Market": "SPOT",       # Core + task on spot
            "BidPrice": "OnDemandPrice",
        }
    ]
}

# Graviton (ARM) instances: 20% cheaper + better perf/$ for Spark
# Use r6g, m6g, c6g instance families
```

### Interview Answer (4–6 lines)
"AWS data platform cost optimization targets the biggest drivers per service. For Athena, the lever is table design — Parquet with compression and partition pruning can reduce scan cost by 100–5000x compared to raw CSV. For EMR, spot instances on core/task nodes provide 60–90% savings on transient clusters, with Graviton instances adding another 20%. Redshift Serverless is more cost-effective for variable workloads; pausing provisioned clusters during off-hours saves significantly for scheduled-only pipelines. For S3, I use Intelligent Tiering for infrequently accessed lake data and enforce lifecycle policies to transition old raw data to Glacier. The meta-principle is: most cost problems are design problems — fix the table layout before scaling the cluster."

---

## 15. Anti-Patterns, Interview Traps & System Design Scenarios

### Common Anti-Patterns

| Anti-Pattern | Why It's Bad | Correct Approach |
|-------------|-------------|------------------|
| "S3 is just storage" | Misses S3 as the architectural core of the platform | Design S3 zones, formats, governance explicitly |
| Serverless is always cheaper | False at high/sustained utilization | Model actual cost before choosing serverless |
| Full refresh pipelines everywhere | Wastes compute; hits quota limits | Incremental patterns, CDC, idempotent merges |
| Athena for high-concurrency BI | Expensive and slow under load | Redshift for repeated high-concurrency queries |
| IAM alone for lake governance | Doesn't scale; no column/row control | Lake Formation on top of IAM |
| One Glue job for everything | Glue for every use case → cost, performance issues | Match tool to job: Glue/EMR/Lambda based on requirements |
| No partition strategy | Full table scans; Athena costs explode | Partition aligned to query predicates |
| Over-partitioning | Millions of tiny files → slow metadata | Limit cardinality; compound partition strategy |
| No replay design | Can't recover from failures | Immutable raw zone + idempotent transforms |
| All teams in one AWS account | No blast-radius isolation | Multi-account per environment, per domain |

### Interview Trick Questions & Model Answers

**"How would you build a secure data lake on AWS?"**
> "I'd define data domains with separate S3 buckets per zone, encrypt with domain-specific KMS CMKs (not the default S3-managed key), enforce bucket policies that deny non-KMS puts, use Lake Formation for table/column/row access control across compute engines, implement CloudTrail for audit, and use a multi-account strategy to isolate environments. IAM alone is insufficient — it can't do column-level or row-level control, and managing hundreds of bucket policy conditions doesn't scale."

**"When would you choose Athena over Redshift?"**
> "Athena for ad hoc queries on S3 data where volume is unpredictable and operational simplicity matters — you pay only for bytes scanned, nothing when idle. Redshift for repeated BI dashboard queries with predictable concurrency patterns — it provides consistent sub-second latency, WLM for mixed workloads, and concurrency scaling for bursts. The failure mode of using Athena for BI dashboards is cost explosion from unoptimized queries and poor concurrency under load."

**"How do you prevent S3 from becoming a data swamp?"**
> "Data swamps form through: uncontrolled file proliferation (missing compaction), no schema registry (Glue Catalog not used), missing partition strategy, ungoverned access (no Lake Formation), and no data quality gates. I prevent it by: enforcing zone contracts (raw → standardized → curated with quality gates), registering every table in Glue Catalog with schema, applying compaction policies on Iceberg/Delta tables, governing access via Lake Formation, and setting up data freshness SLAs with alerting."

### System Design: End-to-End AWS Data Platform

```
Requirement: Enterprise data platform for 50TB/day ingestion, 
10 teams, PII data, BI + ML workloads

Architecture:

Ingestion:
├── Transactional CDC: DMS → S3 raw (Parquet with Op column)
├── Event streaming: Kinesis Data Streams → Firehose → S3 raw
├── Batch files: S3 raw landing via AppFlow (Salesforce) / SFTP
└── APIs: Lambda → Kinesis → S3

Storage:
├── S3 raw zone: immutable, zone-per-source, KMS encrypted
├── S3 standardized zone: Iceberg tables, validated, partitioned
├── S3 curated zone: domain-specific, serving-ready
└── Redshift: governed serving layer for BI dashboards

Processing:
├── CDC merge: EMR Spark MERGE into Iceberg (near-real-time)
├── Batch transforms: Glue for standard jobs; EMR for complex
└── Streaming: Flink on EMR for windowed aggregations

Governance:
├── Glue Data Catalog: all tables registered
├── Lake Formation: table/column/row permissions by team
├── KMS: one CMK per data domain
└── DataZone: self-service discovery for analyst teams

Orchestration:
├── MWAA: complex cross-system DAGs
└── EventBridge: event-driven triggers (new S3 file → Glue job)

Security:
├── Multi-account: prod / staging / dev / consumer accounts
├── LF-Tags: attribute-based access by domain + sensitivity
├── VPC: all processing in private subnets; S3 VPC endpoint
└── CloudTrail: centralized to security account
```

### One-Line Interview Positioning Phrases

- *"S3 is the architectural center of gravity — everything else is compute on top of it."*
- *"Most performance problems are self-inflicted through bad file sizing, wrong partitioning, and weak metadata hygiene."*
- *"Serverless is not always cheaper — model the cost at your actual utilization."*
- *"Schema evolution is a producer-consumer contract problem, not just a storage problem."*
- *"I design for replay from day 1 — immutable raw zone, idempotent transforms, replayable ingestion."*
- *"IAM alone doesn't scale for multi-team lake governance — Lake Formation is the right abstraction."*
- *"The difference between a data lake and a data swamp is governance, not storage volume."*

---

*Document complete. 15 topics. Senior/Architect/Staff level. Interview + production ready.*
