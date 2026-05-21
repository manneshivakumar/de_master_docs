# 10 — Data Platform System Design: Senior/Architect/Staff Master Reference

> Single source of truth · Interview-ready · Production-grade  
> Template per topic: One-liner → Why it matters → Core Concepts → Deep Dive → Example/Use Case → Best Practices → Interview Answer

---

## Table of Contents

1. System Design Interview Framework
2. Distributed Systems Fundamentals — CAP, PACELC, Consistency
3. Data Platform Architecture Layers
4. Batch vs Streaming vs CDC — Decision Framework
5. Lakehouse Architecture & Medallion Pattern
6. Data Warehouse Architecture Patterns
7. CDC Pipeline System Design
8. Real-Time Analytics Platform Design
9. Multi-Tenancy & Workload Isolation
10. Data Mesh & Domain-Oriented Architecture
11. Feature Store Design — ML + Analytics Reuse
12. Data Quality Architecture — End-to-End
13. Metadata, Lineage & Data Discoverability
14. Disaster Recovery, HA & RPO/RTO Design
15. Legacy-to-Modern Platform Migration
16. Cost Optimization Framework
17. Schema Evolution & Data Contract Architecture
18. Global / Multi-Region Data Platform
19. Self-Serve Data Platform Design
20. Data Governance Architecture

---

## 1. System Design Interview Framework

**One-liner:** Every data system design answer should follow: clarify requirements → state assumptions → propose architecture → discuss trade-offs → address failures → cover operations and cost.

**Why it matters:** System design interviews evaluate whether a candidate can translate ambiguous business requirements into concrete, trade-off-aware architectures. Candidates who jump to tools before clarifying requirements are immediately identified as junior. Principal-level answers sound like someone who has built and operated these systems in production.

**Core Concepts:**
- **Requirements clarification** — functional (what it does) vs non-functional (SLA, scale, consistency, cost)
- **Trade-off reasoning** — every architectural decision sacrifices something; name it explicitly
- **Failure mode thinking** — what breaks, how it's detected, how it's recovered
- **Evolution path** — MVP architecture → what changes at 10x scale

**Deep Dive:**

**The 7-step answer structure:**
```
1. Clarify requirements (2-3 questions)
   - What is the latency SLA? (sub-second / seconds / hourly / daily)
   - What is the scale? (GB/TB/PB per day, events/sec)
   - What consistency is required? (eventually consistent OK? or strong consistency needed?)
   - Who are the consumers? (BI, ML, operational APIs, compliance)
   - What are the replay/backfill requirements?

2. State assumptions
   - "I'll assume cloud-native (AWS) deployment"
   - "I'll assume the team is comfortable operating Spark"
   - "I'll assume data quality validation is required before serving"

3. High-level architecture (draw or describe components and data flow)
   Sources → Ingestion → Raw/Bronze → Transform/Silver → Serve/Gold → Consumers
                              ↓               ↓              ↓
                          Catalog        Orchestration    Quality/Lineage

4. Layer-by-layer design (go deeper on each component)
   - What format/storage? Why?
   - What compute? Why?
   - What partitioning strategy?
   - What metadata management?

5. Trade-offs (always proactively state what you chose NOT to do)
   - "I chose batch over streaming because SLA is hourly and the operational complexity
      of streaming isn't justified at this scale"
   - "I chose ELT over ETL because the warehouse has enough compute and SQL skills
      are widely available on the team"

6. Failure modes
   - Schema change at source → schema enforcement layer, DLQ, quarantine
   - Late-arriving data → watermark / reprocessing window design
   - Pipeline failure mid-run → idempotent writes + checkpoint recovery
   - Source system outage → backfill runbook, gap detection

7. Operations and cost
   - Monitoring: what metrics, what alerts, what runbooks?
   - Cost model: storage + compute + egress, approximate estimate
   - Evolution: what changes at 10x? at 100x?
```

**Decision dimensions architects evaluate:**
| Dimension | Questions to Ask |
|-----------|----------------|
| Scale | How much data? How fast growing? Peak vs average? |
| Latency | Seconds? Minutes? Hours? Business impact of staleness? |
| Correctness | Duplicates acceptable? Late data handled how? |
| Consistency | Strong / eventual / bounded staleness? |
| Cost | Budget envelope? Compute vs storage trade-off? |
| Operability | Team size? On-call maturity? Managed vs self-hosted? |
| Governance | PII? GDPR/HIPAA? RBAC requirements? Lineage required? |
| Reprocessability | Can pipelines replay? From how far back? How long? |

**Best Practices:**
- Start every answer with "Before I dive into the design, let me clarify a few requirements" — it immediately signals seniority
- State trade-offs proactively before the interviewer asks; it demonstrates system thinking
- Name the failure modes: "the most dangerous failure in this design is X because Y"
- Separate MVP design (what you'd build now) from evolved design (what changes at scale)
- Use concrete numbers: "With 1TB/day and daily batch, one m5.4xlarge EMR cluster runs for ~2 hours at ~$12" — shows production experience

**Interview Answer (4-6 lines):**
My system design approach is: clarify requirements first (latency SLA, scale, consistency, consumers), then propose an architecture that explicitly makes trade-offs rather than trying to optimize everything simultaneously. I state trade-offs proactively — what I chose not to build and why. I address failure modes explicitly: what breaks, how it's detected, and what the recovery runbook is. I close with the operational model: monitoring, cost estimate, and how the design evolves at 10x. The difference between a senior and principal-level answer is that the senior describes what to build; the principal explains why each decision was made and what it sacrifices.

---

## 2. Distributed Systems Fundamentals — CAP, PACELC, Consistency

**One-liner:** CAP theorem governs behavior during network partitions; PACELC is more practically useful because it also covers the latency-consistency tradeoff during normal operation.

**Why it matters:** System design interviewers at principal level test whether you can reason about distributed system guarantees precisely. Saying "we'll use eventual consistency" without understanding when it breaks is a red flag.

**Core Concepts:**
- **CAP theorem** — a distributed system can guarantee only 2 of: Consistency, Availability, Partition Tolerance
- **CP systems** — sacrifice availability during partitions; return error rather than potentially stale data (e.g., HBase, ZooKeeper)
- **AP systems** — sacrifice consistency during partitions; serve potentially stale data (e.g., Cassandra, DynamoDB default)
- **PACELC** — extends CAP: during **P**artition → **A**vailability vs **C**onsistency; **E**lse → **L**atency vs **C**onsistency
- **Eventual consistency** — replicas converge if no new writes arrive; no guarantee on when
- **Linearizability** — strongest consistency; every operation appears instantaneous and globally ordered
- **Read-your-writes / monotonic reads** — session guarantees; weaker than linearizability but sufficient for many use cases

**Deep Dive:**

**Consistency models — practical data engineering mapping:**
```
Linearizability (strongest):
  → Use for: metadata operations, schema changes, access control decisions
  → Systems: etcd, ZooKeeper, Google Spanner
  → Cost: highest latency, lowest availability under partition

Sequential consistency:
  → Use for: ordered event logs, consistent audit trails
  → Systems: Kafka (within partition), Raft-based systems
  → Cost: still requires coordination

Causal consistency:
  → Use for: user sessions, related event sequences
  → Systems: DynamoDB with conditional writes, custom vector clock designs
  → Cost: must track causal dependencies

Eventual consistency:
  → Use for: clickstream aggregates, metric dashboards, non-critical reads
  → Systems: DynamoDB (default), S3 (now strongly consistent for new writes), Cassandra
  → Cost: lowest latency, simplest to operate; requires idempotent readers

Read-your-writes:
  → Use for: user-facing applications where "I just wrote that" must work
  → Pattern: route reads to leader or add version checking
```

**PACELC examples in data engineering:**
```
Kafka:
  P: AP — during partition, broker still accepts writes; followers may lag
  E: favors Latency — acks=1 or acks=all controls the tradeoff

Delta Lake:
  P: CP — transaction log uses optimistic concurrency; rejecting write if conflict detected
  E: favors Latency for reads (snapshot isolation; stale reads OK for analytical workloads)

Cassandra:
  P: AP by design
  E: tunable via consistency level (ONE → fast + stale; QUORUM → slower + consistent)
  
DynamoDB:
  P: AP (eventually consistent by default)
  E: L by default; C available via strongly consistent reads (2x read cost)

S3 (current):
  Strong read-after-write consistency for all operations since Dec 2020
  Previously eventually consistent — many older architectures still work around this
```

**Replication strategies:**
| Model | Write Availability | Read Freshness | Conflict Resolution |
|-------|-------------------|----------------|-------------------|
| Leader-follower (sync) | Lower (leader + followers must ACK) | Fresh | No conflicts (leader wins) |
| Leader-follower (async) | High | Stale by replication lag | Leader wins on failover |
| Multi-leader | Very high | May be stale | Last-write-wins or CRDTs |
| Leaderless (quorum) | Very high | Tunable (R+W > N) | Read repair / anti-entropy |

**Best Practices:**
- Identify consistency requirements per business workflow: payments vs clickstream have different needs
- Never say "eventual consistency is fine" without stating the acceptable staleness window
- For data warehouses: snapshot isolation is sufficient for analytics; strong consistency adds unnecessary cost
- Use logical timestamps (Lamport clocks, sequence numbers) over wall-clock time for ordering in distributed systems

**Interview Answer (4-6 lines):**
CAP theorem tells you what happens during network partitions: choose between returning potentially stale data (AP) or returning an error (CP). PACELC is more useful for daily decisions because most of the time there's no partition — and then the tradeoff is latency vs consistency. In data engineering, I map different workflows to appropriate consistency models: metadata and schema changes need linearizability; analytical reads tolerate snapshot isolation; clickstream aggregates tolerate eventual consistency. The key insight is that consistency is not binary — most systems mix models per operation type. I choose the weakest consistency model that still satisfies the business invariant, because weaker consistency enables higher availability and lower latency.

---

## 3. Data Platform Architecture Layers

**One-liner:** A data platform has eight layers — ingestion, storage, processing, serving, orchestration, metadata/catalog, data quality, and governance/security — and the failure of any one layer degrades trust across the entire platform.

**Why it matters:** Principal engineers are expected to design systems that are complete, not just pipelines. A system without observability is incomplete. A system without lineage is ungovernable. Naming all layers and explaining how they interact demonstrates platform-level thinking.

**Core Concepts:**
- **Data plane** — actual data flow: ingestion → storage → processing → serving
- **Control plane** — orchestration, scheduling, dependency management, metadata
- **Governance plane** — access control, compliance, lineage, retention, classification
- **Observability plane** — monitoring, alerting, data quality SLOs, incident response

**Deep Dive:**

**Complete architecture reference:**
```
┌──────────────────────────────────────────────────────────────────┐
│                         SOURCE SYSTEMS                           │
│   OLTP DBs │ SaaS APIs │ Event Streams │ Files │ IoT / Sensors   │
└─────────────────────────────┬────────────────────────────────────┘
                              │
┌─────────────────────────────▼────────────────────────────────────┐
│                    INGESTION LAYER                                │
│  CDC (Debezium/DMS) │ Batch Extract (Fivetran/Airbyte/custom)    │
│  Streaming (Kafka/Kinesis) │ File drops (S3/SFTP)                │
│  Schema Registry │ DLQ / Quarantine                              │
└─────────────────────────────┬────────────────────────────────────┘
                              │
┌─────────────────────────────▼────────────────────────────────────┐
│                    STORAGE LAYER                                  │
│  Bronze (raw, immutable, append-only)                            │
│  Silver (cleaned, merged, schema-enforced)                       │
│  Gold (aggregated, business-ready, tested)                       │
│  Format: Delta/Iceberg/Parquet │ Partitioning │ Retention        │
└─────────────────────────────┬────────────────────────────────────┘
                              │
┌─────────────────────────────▼────────────────────────────────────┐
│                   PROCESSING LAYER                                │
│  Batch: Spark/dbt │ Streaming: Flink/Spark Structured Streaming  │
│  ELT in warehouse │ Feature derivation │ SCD/Dim management      │
└─────────────────────────────┬────────────────────────────────────┘
                              │
┌─────────────────────────────▼────────────────────────────────────┐
│                     SERVING LAYER                                 │
│  Warehouse (Snowflake/BigQuery/Redshift) │ OLAP (Druid/Pinot)    │
│  Search (Elasticsearch) │ Feature Store (Feast/Tecton)           │
│  Key-Value (DynamoDB/Redis) │ Semantic/BI layer (dbt metrics)     │
└──────────────────────────────────────────────────────────────────┘

    ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐
    │  CONTROL PLANE  │  │ GOVERNANCE PLANE│  │ OBSERVABILITY   │
    │  Airflow/Prefect│  │  Unity Catalog  │  │  Datadog/PD     │
    │  dbt Core       │  │  Lake Formation │  │  Monte Carlo    │
    │  Asset lineage  │  │  RBAC/ABAC      │  │  Prometheus     │
    │  Dependencies   │  │  PII/GDPR       │  │  Custom SLOs    │
    └─────────────────┘  └─────────────────┘  └─────────────────┘
```

**Layer responsibilities and failure impact:**
| Layer | Missing = | Symptom |
|-------|-----------|---------|
| Ingestion | Data never arrives | Silent staleness |
| Storage (raw) | Can't replay | Permanent data loss on bugs |
| Processing | Wrong business logic | Incorrect reports |
| Serving | Data inaccessible or wrong format | Consumer failures |
| Orchestration | Unmanaged dependencies | Wrong order, stale data |
| Catalog/Metadata | No discoverability | Data swamps |
| Quality | Silent bad data | Trust erosion |
| Governance | Compliance risk | Audit failure, breach |
| Observability | Unknown failures | Long MTTR |

**Best Practices:**
- Design all layers from day one, even if MVP implementations are simple (single Airflow DAG, basic DQ checks)
- Raw/bronze layer must be immutable — it is the insurance policy for every downstream bug
- Separate storage from compute — enables independent scaling and multi-engine access
- Treat the catalog as first-class infrastructure, not an afterthought; discoverability enables self-service

**Interview Answer (4-6 lines):**
I think of a data platform as eight interlocking layers: ingestion, storage, processing, serving, orchestration, catalog/metadata, data quality, and governance/security. The data plane (ingestion → storage → processing → serving) handles data flow; the control plane (orchestration, metadata) manages execution and discovery; the governance plane (access control, lineage, compliance) ensures trust. Most platform failures I've seen trace back to one missing layer: no raw zone means you can't replay when logic changes; no observability means failures are discovered by downstream consumers; no quality gating means trust erosion. I design all layers from the start, even if MVP implementations are minimal.

---

## 4. Batch vs Streaming vs CDC — Decision Framework

**One-liner:** Choose batch unless low latency creates measurable business value; choose CDC when you need sub-minute ingestion from databases with minimal source load; choose streaming only when per-event processing is genuinely required.

**Why it matters:** "Real-time everything" is a common over-engineering trap. The right pattern depends on latency SLA, event availability, source system tolerance, team maturity, and cost. Getting this decision wrong is expensive.

**Core Concepts:**
- **Batch** — process data in discrete windows (hourly, daily); simple, reliable, cheap; latency = batch interval
- **Micro-batch** — batch at very short intervals (seconds); Spark Structured Streaming default; latency = seconds
- **Streaming** — continuous per-event processing; Flink/Kafka Streams; latency = milliseconds-seconds
- **CDC** — capture database changes from transaction logs; latency = seconds; minimal source load
- **Push-based** — source pushes events (webhooks, Kafka producers)
- **Pull-based** — system polls source (batch extract, query-based CDC)

**Deep Dive:**

**Decision matrix:**
| Criteria | Batch | CDC | Micro-Batch | True Streaming |
|----------|-------|-----|-------------|---------------|
| Latency | Hours-days | Seconds-minutes | 30s-5min | Milliseconds |
| Source load | High (full scan) | Very low (log read) | Low (incremental) | Very low |
| Captures deletes | Only if soft-delete | Yes | With tombstones | With tombstones |
| Operational complexity | Low | Medium | Medium | High |
| Cost | Lower | Medium | Medium | Higher |
| Replay/backfill | Easy | Requires snapshot | Via checkpoint | Via offset reset |
| Best for | BI reports, EOD aggregations | OLTP sync, incremental DW | Near-real-time analytics | Fraud, alerts, live features |

**The latency value calculation:**
```
Before choosing streaming, answer:
  Q: "What business decision can be made in 30 seconds that cannot wait 5 minutes?"
  
  Cases where streaming IS justified:
  - Fraud detection: blocking a transaction in <200ms = real money
  - Inventory: overselling because stock not updated = lost revenue
  - Operational alerting: system health where every minute costs $10K
  - Personalization: recommendation accuracy degrades significantly with stale features

  Cases where streaming is NOT justified (but often chosen):
  - Analytics dashboards refreshed every 5 minutes → micro-batch is sufficient
  - Daily reporting that uses "latest data" → batch with generous SLA
  - "We want real-time" without a defined business outcome → batch first
```

**CDC vs batch extract comparison:**
```
Batch full extract:
  - SELECT * FROM orders WHERE updated_at > last_run  (query-based)
  - Pros: simple, no special permissions
  - Cons: heavy DB load, misses hard deletes, latency = polling interval, 
          schema changes can break queries

Log-based CDC (Debezium):
  - Reads MySQL binlog / PostgreSQL WAL
  - Pros: sub-minute latency, very low source DB load, captures deletes
  - Cons: requires DB config, replication slot risk (PostgreSQL),
          schema evolution needs Schema Registry
  
  Decision: if source DB can give WAL access → CDC; else → incremental batch
```

**Best Practices:**
- Default to batch for new pipelines; add streaming only when a specific latency SLA justifies it
- Use CDC as the upgrade path from batch when sub-minute freshness is needed without operational streaming overhead
- Design for replay in ALL three patterns — batch by partition rerun, CDC by snapshot+replay, streaming by offset reset
- Document the latency SLA explicitly: "this pipeline delivers data within 5 minutes of source commit" — prevents scope creep

**Interview Answer (4-6 lines):**
My decision framework: batch first unless low latency creates measurable business value. I quantify the freshness benefit — if 5-minute-stale data produces the same business decision as 30-second-stale data, the streaming complexity isn't justified. CDC is the natural upgrade from daily batch when sub-minute freshness is needed: it reads the database transaction log with near-zero source load, captures hard deletes, and enables incremental processing. True per-event streaming is reserved for latency-critical paths — fraud detection, inventory, real-time personalization — where millisecond decisions directly affect revenue or risk.

---

## 5. Lakehouse Architecture & Medallion Pattern

**One-liner:** A lakehouse combines open file storage (S3/ADLS) with ACID table formats (Delta/Iceberg) and multiple compute engines — the medallion pattern structures data quality into Bronze (raw), Silver (clean), Gold (aggregated) layers.

**Why it matters:** The lakehouse is now the dominant architecture for modern data platforms. Understanding its components, trade-offs vs pure warehouse, and how the medallion layers map to real production requirements is essential for any senior data engineering interview.

**Core Concepts:**
- **Lakehouse** — warehouse-quality governance and performance on top of a data lake (cheap object storage)
- **Open table format** — Delta Lake, Apache Iceberg, Apache Hudi; adds ACID, schema evolution, time travel to Parquet files
- **Multi-engine** — same data accessible by Spark, Databricks SQL, Presto/Trino, Hive, Python — no lock-in
- **Bronze layer** — raw ingested data; immutable append-only; preserves source fidelity; used for replay
- **Silver layer** — cleaned, deduplicated, merged, schema-enforced; business entity representation
- **Gold layer** — aggregated, business-ready, serving-optimized; consumed by BI tools and APIs

**Deep Dive:**

**Medallion layer design:**
```
BRONZE (Raw / Landing):
  - One table per source object/topic
  - Append-only (never overwrite raw data)
  - Preserves source schema exactly (no business logic)
  - Stores: Kafka topic payload, CDC envelope, raw file content
  - Retention: 30-90 days (or longer for compliance)
  - Purpose: replay, audit, debugging

Example:
  s3://data-lake/bronze/orders-prod.public.orders/   ← Debezium CDC events
  s3://data-lake/bronze/api-events/clickstream/      ← Raw JSON events
  s3://data-lake/bronze/sftp-drops/hr-payroll/       ← Raw CSV files

SILVER (Cleaned / Integrated):
  - Business entity tables (one per domain entity)
  - SCD Type 2 or current-state depending on need
  - Schema enforced + validated (DQ checks applied)
  - CDC MERGE applied (upsert + delete handling)
  - Joins across sources happen here
  - Format: Delta Lake with OPTIMIZE + ZORDER

Example:
  s3://data-lake/silver/orders/             ← Merged order entity (all fields)
  s3://data-lake/silver/customers/          ← SCD2 customer dimension
  s3://data-lake/silver/order_items/        ← Line items linked to orders

GOLD (Aggregated / Serving):
  - Pre-aggregated for access patterns
  - Modeled for BI consumption (star schema)
  - dbt models / Gold transformations
  - Partitioned for dashboard query performance

Example:
  s3://data-lake/gold/daily_sales_by_region/
  s3://data-lake/gold/customer_lifetime_value/
  s3://data-lake/gold/inventory_snapshot/
```

**Lakehouse vs Warehouse trade-offs:**
| Dimension | Lakehouse | Cloud Data Warehouse |
|-----------|-----------|---------------------|
| Storage cost | Low (S3/ADLS at $0.02/GB) | Higher (internal format, $0.04-0.10/GB) |
| Query performance | Good (vectorized, Delta caching) | Excellent (optimized internal storage) |
| Multi-engine | Yes (Spark, Trino, DuckDB) | No (vendor lock-in) |
| SQL governance/security | Good (Unity Catalog) | Excellent (native column masking, RBAC) |
| Schema evolution | Good (mergeSchema, Delta) | Good (ALTER TABLE ADD COLUMN) |
| ML/Data science | Native (same storage) | Bridge needed (UNLOAD to S3) |
| Operational simplicity | Higher complexity | Lower (managed service) |
| Vendor lock-in | Lower | Higher |

**Best Practices:**
- Never allow writes directly to Bronze — only ingestion jobs write Bronze; all others read-only
- Silver is the source of truth for entity data; Gold is a serving convenience layer
- Keep Bronze indefinitely if possible — it's your time machine; its storage cost is cheap insurance
- Run OPTIMIZE + VACUUM on Silver/Gold weekly; don't let small files accumulate
- Use Unity Catalog (Databricks) or Lake Formation (AWS) for unified access control across all layers

**Interview Answer (4-6 lines):**
The lakehouse combines the cost efficiency of object storage with warehouse-quality ACID semantics via open table formats. The medallion architecture structures this into three layers: Bronze is raw, immutable data preserved exactly as received — it's the replay and audit layer; Silver is the cleaned, merged business entity layer where DQ validation happens and CDC is applied; Gold is aggregated and serving-optimized for BI and APIs. The key design principle is that Bronze is write-once/read-many and should never be overwritten — it's the insurance policy that lets you replay the entire pipeline when business logic changes. Compared to a pure warehouse, the lakehouse wins on cost at scale and multi-engine flexibility; the warehouse wins on operational simplicity and native governance maturity.

---

## 6. Data Warehouse Architecture Patterns

**One-liner:** Modern cloud data warehouses separate storage from compute, support near-unlimited scale, and serve as the ELT transformation engine — the design challenge is now governance, cost control, and query performance, not raw capacity.

**Why it matters:** Many organizations run primarily warehouse-centric architectures (Snowflake, BigQuery, Redshift). Understanding warehouse-specific patterns — distribution keys, clustering, materialized views, query optimization — is essential for platform architects.

**Core Concepts:**
- **Storage-compute separation** — data stored in cloud storage (S3/GCS); compute clusters are ephemeral; scale independently
- **Virtual warehouse / slots** — isolated compute pools; multiple workloads can run without contention
- **Auto-suspend / auto-resume** — warehouse powers down when idle; eliminates idle cost
- **Clustering keys** — Snowflake: reclustering by access pattern; Redshift: sort + distribution keys
- **Materialized views** — pre-computed query results; auto-refreshed; improve query performance for repeated patterns
- **ELT over ETL** — load raw data into warehouse, then transform using SQL; leverages warehouse scale

**Deep Dive:**

**Snowflake architecture patterns:**
```sql
-- 1. Multi-cluster warehouse for BI isolation
-- Prevents analyst queries from blocking ETL loads
CREATE WAREHOUSE bi_queries WITH 
    WAREHOUSE_SIZE = 'MEDIUM'
    AUTO_SUSPEND = 120      -- Suspend after 2 min idle
    AUTO_RESUME = TRUE
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 5   -- Scale out during peak
    SCALING_POLICY = 'ECONOMY';

-- 2. Clustering keys for analytical workloads
-- Table is 10B rows; 80% of queries filter on event_date + region
ALTER TABLE events CLUSTER BY (event_date, region);
-- Snowflake re-clusters automatically via background service
-- Before: full 10B row scan
-- After: ~2% of micro-partitions scanned for a single day+region query

-- 3. Dynamic Data Masking for PII
CREATE MASKING POLICY email_mask AS (val STRING) RETURNS STRING ->
    CASE WHEN CURRENT_ROLE() IN ('ANALYST_ADMIN') THEN val
         ELSE REGEXP_REPLACE(val, '.+@', '****@')
    END;
ALTER TABLE customers MODIFY COLUMN email SET MASKING POLICY email_mask;

-- 4. Time Travel for debugging and compliance
SELECT * FROM orders AT (TIMESTAMP => '2024-01-15 10:00:00'::TIMESTAMP);
SELECT * FROM orders BEFORE (STATEMENT => '<query_id>');  -- Before a bad DML

-- 5. Zero-Copy Clone for dev/test environments
CREATE TABLE orders_dev CLONE orders;  -- Instant, no storage copy until divergence
```

**Redshift architecture patterns:**
```sql
-- 1. Distribution key — controls how data is distributed across nodes
-- Good: join key → co-located joins, no network shuffle
CREATE TABLE orders (
    order_id     BIGINT NOT NULL,
    customer_id  BIGINT NOT NULL,
    amount       DECIMAL(10,2)
) DISTSTYLE KEY DISTKEY (customer_id);  -- Joins on customer_id are local

-- 2. Sort key — controls physical sort order for range scans
ALTER TABLE orders SET SORTKEY (order_date, customer_id);
-- Queries filtering ORDER_DATE use zone maps to skip blocks

-- 3. AQUA (Advanced Query Accelerator) — hardware-accelerated pushdown
-- Enabled by default on ra3 instances; pushes scans to storage layer

-- 4. Materialized view for pre-aggregated BI
CREATE MATERIALIZED VIEW daily_sales_mv AS
SELECT DATE_TRUNC('day', order_date) AS day,
       region,
       SUM(amount) AS total_revenue,
       COUNT(*) AS order_count
FROM orders JOIN customers USING (customer_id)
GROUP BY 1, 2;
-- Refresh:
REFRESH MATERIALIZED VIEW daily_sales_mv;
```

**BigQuery architecture patterns:**
```sql
-- 1. Partitioned + clustered tables for cost and performance
CREATE TABLE project.dataset.orders
PARTITION BY DATE(order_date)            -- Partition pruning by date
CLUSTER BY region, product_category     -- Clustering for co-filter pruning
AS SELECT ...;

-- 2. Slot reservations for workload isolation
-- Production ETL: dedicated 1000 slots
-- Analyst queries: on-demand (pay per query)

-- 3. Authorized views for column-level access control
CREATE VIEW project.restricted.orders_view AS
SELECT order_id, amount, region         -- Excludes customer PII
FROM project.raw.orders;
-- Grant view access without granting table access
```

**Best Practices:**
- Always separate ETL warehouse from BI warehouse via separate virtual warehouses/clusters — prevents resource contention
- Set auto-suspend on all warehouses; idle warehouses are pure cost
- Use clustering/sort keys based on actual query patterns, not schema design
- Materialized views are the highest-ROI optimization for repeated dashboard queries

**Interview Answer (4-6 lines):**
Modern cloud data warehouses solve the capacity problem — storage-compute separation means you can scale either independently. The design challenges shift to governance (who can see what, column masking, row-level security), cost control (auto-suspend, workload isolation, right-sizing virtual warehouses), and query performance (clustering keys, materialized views, partition pruning). My default warehouse architecture separates compute pools: dedicated ETL warehouse, dedicated BI warehouse, and analyst ad-hoc warehouse — preventing heavy transformation jobs from starving interactive queries. Materialized views pre-compute the most expensive dashboard aggregations and are the highest-ROI optimization for production BI workloads.

---

## 7. CDC Pipeline System Design

**One-liner:** A production CDC pipeline chains log-based capture (Debezium) → durable transport (Kafka) → idempotent merge (Spark/Delta) with deduplication at each layer and replication slot monitoring as the critical operational concern.

**Why it matters:** CDC is the dominant ingestion pattern for operational database data. Designing it correctly — including the failure modes specific to CDC (slot bloat, schema drift, out-of-order events) — demonstrates production experience.

**Core Concepts:**
- Already covered in detail in `03_streaming_kafka_master.md` (Topic 15)
- Key addition here: system-level design perspective

**Deep Dive:**

**Full CDC system design:**
```
Source DB (PostgreSQL) 
    ↓ WAL logical replication (pgoutput plugin)
Debezium Connector (Kafka Connect cluster, k8s)
    ↓ Avro events with Schema Registry
Kafka (RF=3, min.isr=2, 30-day retention, S3 tiered)
    ↓ Spark Structured Streaming (EMR Serverless or Databricks)
Bronze Delta (append-only, raw Debezium envelopes)
    ↓ CDC MERGE job (foreachBatch)
Silver Delta (current state, merged, schema-enforced)
    ↓ dbt incremental models
Gold Delta (aggregated, BI-ready)

Control plane:
  Airflow DAG: monitors connector health, triggers backfill if gap detected
  Prometheus: slot_lag_mb, consumer_lag, checkpoint_duration, schema_changes
  PagerDuty: slot_lag > 10GB (critical), consumer_lag > 100K (warning)
```

**CDC failure mode matrix:**
| Failure | Detection | Recovery |
|---------|-----------|----------|
| Replication slot bloat | slot_lag_mb alert > 10GB | Monitor continuously; set max_slot_wal_keep_size |
| Connector crash/restart | Connector status check | At-least-once re-delivery; idempotent MERGE handles duplicates |
| Schema change at source | Schema registry rejection | New topic version; consumer migration |
| Out-of-order CDC events | Data anomaly in Silver | Monotonicity guard in MERGE condition |
| Large transaction burst | Kafka consumer lag spike | Scale Spark streaming resources; backpressure is handled |
| Initial snapshot timeout | Connector stuck in snapshot | Use incremental snapshot (Debezium 1.6+) |

**Multi-source CDC architecture:**
```
Pattern: One Debezium cluster per source DB; central Kafka; unified Silver

EU-DB (PostgreSQL EU-West)
  → Debezium EU cluster
  → eu-west-1.orders-db.public.orders (Kafka topic)
  → MirrorMaker 2 → Central Kafka
  
US-DB (PostgreSQL US-East)
  → Debezium US cluster
  → us-east-1.orders-db.public.orders (Kafka topic)
  → MirrorMaker 2 → Central Kafka

Central Kafka → Spark Streaming → Silver Delta (unified, region column added)
```

**Best Practices:**
- Monitor replication slot lag from day one — not monitoring it is how you fill your PostgreSQL disk at 3 AM
- Use `snapshot.mode=initial` for first deployment; `schema_only` for subsequent restarts if data is already loaded
- Apply `ExtractNewRecordState` SMT to flatten Debezium envelope before Kafka consumer
- Store raw Debezium envelopes (before/after) in Bronze before flattening — enables reprocessing with full context

**Interview Answer (4-6 lines):**
A production CDC system has three layers of deduplication: idempotent Kafka producer (prevents broker duplicates from retries), within-batch deduplication in foreachBatch by primary key (handles Kafka at-least-once re-delivery), and a monotonicity guard in the Delta MERGE condition — `source.ts >= target.ts` — preventing out-of-order events from overwriting newer data. The most operationally critical risk is PostgreSQL replication slot bloat: if the Debezium connector stops and the slot isn't dropped, WAL accumulates indefinitely until disk fills. I set up a Prometheus alert on slot lag from day one and configure `max_slot_wal_keep_size` as a safety backstop. Schema changes require the most careful coordination — I enforce Schema Registry BACKWARD compatibility so adding nullable columns is automatically safe.

---

## 8. Real-Time Analytics Platform Design

**One-liner:** A real-time analytics platform serves sub-minute query results by separating the write path (streaming aggregation) from the read path (OLAP store or cache), avoiding the trap of querying the stream processor directly.

**Why it matters:** This is one of the most common system design interview questions. The key insight — separating write and read paths — is what distinguishes a production design from an academic one.

**Core Concepts:**
- **Hot path** — latency-critical processing; pre-aggregation → write to hot serving store (Redis/Druid/Pinot)
- **Cold path** — accuracy-focused processing; full historical aggregations → lakehouse/warehouse
- **Lambda architecture** — maintains both hot and cold paths; complexity of dual codebases
- **Kappa architecture** — single streaming path; historical reprocessing via log replay
- **OLAP store** — Apache Druid, Apache Pinot, ClickHouse; optimized for sub-second analytical queries at high QPS
- **Materialized serving** — pre-computed aggregations written to serving store; decouples compute from query

**Deep Dive:**

**Real-time clickstream analytics — system design:**
```
Scale: 5M events/second, dashboard latency SLA < 30 seconds

WRITE PATH (hot):
  Browser/App → Kafka (partitioned by site_id, 200 partitions)
      → Flink (stateful, 5-min tumbling window, event time + watermark)
          → Pre-aggregates: page_views, uniq_users, revenue per site per window
          → Write to Apache Druid (real-time ingestion API)
              → Dashboard queries Druid: sub-second response

WRITE PATH (cold):
  Kafka → Spark Structured Streaming (5-min trigger)
      → Bronze Delta (raw events, append-only)
      → Silver Delta (sessionized, deduped)
      → Gold Delta (hourly/daily aggregates)
      → Snowflake (historical reporting, reconciliation)

READ PATH:
  Real-time dashboard → Druid API (< 1 second, last 24h)
  Historical report   → Snowflake SQL (< 30 seconds, up to 2 years)
  
  KEY INSIGHT: Dashboard does NOT query Flink directly
  → Flink writes TO Druid; dashboard reads FROM Druid
  → Avoids thundering herd from 1000 concurrent dashboard refreshes
  → Druid handles fan-out; Flink handles stream processing

FAILURE HANDLING:
  - Kafka: RF=3, min.isr=2; 7-day retention for replay
  - Flink: checkpoint every 60s to S3; recover from last checkpoint on failure
  - Druid: replicated segments; historical node serves if real-time falls behind
  - Late events: Flink watermark=5min; late events go to side output → backfill job

SCHEMA: Avro + Schema Registry; BACKWARD compat enforced on event schema
DEDUP: event_id field on every event; Flink dedup state with 24h TTL
```

**OLAP engine selection:**
| Engine | Strengths | Weaknesses | Best for |
|--------|-----------|------------|---------|
| Apache Druid | Sub-second, high concurrency, real-time ingestion | Complex ops, limited SQL | Clickstream, time-series dashboards |
| Apache Pinot | Very low latency, star-tree index, upsert support | Less mature ecosystem | User-facing analytics, product analytics |
| ClickHouse | SQL-native, columnar, extremely fast aggregations | Limited streaming ingestion | Ad-hoc analytics, log analysis |
| Elasticsearch | Full-text search, aggregations, good tooling | Expensive at scale, weak joins | Log search, metric dashboards |
| BigQuery/Redshift | Fully managed, rich SQL | Higher latency for concurrent queries | Enterprise BI |

**Best Practices:**
- Always write to a serving store first; never route dashboards to the stream processor
- Pre-aggregate in the streaming job — emit summaries, not raw events, to the serving store
- Cold path lakehouse retains raw events for exact reconciliation and historical replay
- Design deduplication at ingest: stable event_id on every producer-generated event

**Interview Answer (4-6 lines):**
The critical design insight for real-time analytics is separating write and read paths. The stream processor (Flink/Spark) writes pre-aggregated results to an OLAP store (Druid/Pinot/ClickHouse); dashboards read from that store — not from the stream processor. This prevents the thundering-herd problem where 1000 dashboard refreshes simultaneously query Flink. The hot path handles sub-minute aggregations with windowing and watermarks; the cold path in the lakehouse provides exact historical reconciliation. I always design with an event_id field for deduplication at each layer, and I size the Kafka retention to cover the maximum replay window needed for backfill or logic correction.

---

## 9. Multi-Tenancy & Workload Isolation

**One-liner:** Multi-tenant data platforms must isolate storage, compute, and billing per tenant while enabling shared infrastructure efficiency — failure to isolate creates noisy-neighbor failures that are hard to diagnose.

**Why it matters:** Every shared data platform is eventually a multi-tenant platform. Noisy-neighbor problems, security boundary violations, and cost attribution failures are the most common production platform incidents at scale.

**Core Concepts:**
- **Noisy neighbor** — one tenant's workload consumes resources starving others; often manifests as unexpected latency spikes
- **Workload isolation** — separate compute pools (virtual warehouses, Spark clusters) per tenant tier
- **Storage isolation** — separate namespaces/schemas/databases per tenant; prevents data leakage
- **Quota management** — per-tenant compute quotas, storage quotas, API rate limits
- **Cost attribution** — tag all resources by tenant; enables chargeback/showback billing
- **Blast radius** — limit the impact of one tenant's failure or misconfiguration on others

**Deep Dive:**

**Snowflake multi-tenancy pattern:**
```sql
-- Pattern 1: One database per tenant (strongest isolation)
CREATE DATABASE tenant_acme;
CREATE DATABASE tenant_globex;

-- Pattern 2: One schema per tenant in shared DB (medium isolation)
CREATE SCHEMA analytics.tenant_acme;
CREATE SCHEMA analytics.tenant_globex;

-- Resource isolation: separate virtual warehouses
CREATE WAREHOUSE acme_etl WITH WAREHOUSE_SIZE = 'LARGE' AUTO_SUSPEND = 60;
CREATE WAREHOUSE globex_etl WITH WAREHOUSE_SIZE = 'SMALL' AUTO_SUSPEND = 60;
-- No shared compute → no noisy-neighbor on compute

-- Row-level security for shared tables (cost-optimized multi-tenancy)
CREATE ROW ACCESS POLICY tenant_rls AS (tenant_id VARCHAR) RETURNS BOOLEAN ->
    tenant_id = CURRENT_CONTEXT()['tenant_id'];
ALTER TABLE orders ADD ROW ACCESS POLICY tenant_rls ON (tenant_id);
-- All tenants share one orders table; RLS enforces data isolation

-- Cost attribution via tags
ALTER WAREHOUSE acme_etl SET TAG cost_center = 'ACME', environment = 'prod';
-- Query Snowflake ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY for chargeback
```

**Databricks / Spark multi-tenancy pattern:**
```python
# Pattern: Job cluster per tenant (strongest isolation)
# Each tenant run gets its own autoscaling cluster; terminated after job
tenant_cluster_config = {
    "cluster_name": f"etl-{tenant_id}",
    "autoscale": {"min_workers": 1, "max_workers": 10},
    "instance_type": "r5.4xlarge",
    "auto_termination_minutes": 30,
    "spark_conf": {
        "spark.databricks.delta.preview.enabled": "true",
        "tenant_id": tenant_id,
    },
    "custom_tags": {"tenant": tenant_id, "cost_center": cost_center},
}

# Pattern: Pool of pre-warmed clusters with queue isolation
# High-priority tenants: dedicated pool
# Standard tenants: shared pool with quotas
# Development: spot instances, no SLA guarantee

# Storage isolation: separate S3 prefixes per tenant
TENANT_STORAGE = {
    "acme":   "s3://data-lake/tenants/acme/",
    "globex": "s3://data-lake/tenants/globex/",
}
# IAM role per tenant: ACME role can only read/write s3://data-lake/tenants/acme/
```

**Quota design:**
```
Tiered quota model:
  Tier 1 (Enterprise): dedicated compute pool, 10TB storage, 1000 API calls/min
  Tier 2 (Professional): shared pool (burst to 50% of capacity), 1TB, 100 API calls/min
  Tier 3 (Standard): shared pool (up to 10%), 100GB, 10 API calls/min

Enforcement:
  - Compute: Spark pool size limits, warehouse max clusters
  - Storage: S3 bucket lifecycle + size alerts
  - API: API gateway rate limiting per tenant key

Monitoring per tenant:
  - CPU hours consumed (→ chargeback)
  - Storage bytes written/stored
  - Query latency P95 per tenant
  - Resource utilization vs quota (approaching 80% = warning)
```

**Best Practices:**
- Separate compute pools by workload class (ETL, BI, ML, development) before separating by tenant
- Use row-level security only for low-cardinality tenant separation; separate schemas for strong isolation
- Tag every resource with tenant_id, team, environment from day one — retrofitting tagging is painful
- Define and enforce quotas before launch; waiting until a tenant abuses shared resources is reactive

**Interview Answer (4-6 lines):**
Multi-tenant data platforms have three isolation dimensions: storage (separate schemas/buckets to prevent data leakage), compute (separate pools to prevent noisy-neighbor CPU/memory contention), and billing (tagged resources for chargeback). The most common production failure is compute noisy-neighbor: a poorly-optimized query from Tenant A consumes all available warehouse credits and causes timeouts for Tenant B. I mitigate this with per-tenant virtual warehouses or compute pools with maximum size limits, quotas, and priority queues. Cost attribution requires tagging from day one — I enforce that every cluster, job, and warehouse carries team, tenant, and environment tags so finance can run chargeback reports without heroics.

---

## 10. Data Mesh & Domain-Oriented Architecture

**One-liner:** Data Mesh addresses central team bottlenecks by making domain teams own, produce, and govern their own data products — with a federated computational governance model ensuring platform-wide standards.

**Why it matters:** Data Mesh appears in nearly every principal/staff architect interview. Understanding both its genuine value and its operational challenges (immaturity requirement, platform investment needed, governance risk) separates informed architects from buzzword enthusiasts.

**Core Concepts:**
- **Domain ownership** — teams closest to business context own their data products end-to-end
- **Data as product** — each dataset has an owner, SLA, quality guarantees, documentation, and consumers
- **Self-serve data platform** — platform team provides infrastructure capabilities; domain teams build without central bottleneck
- **Federated computational governance** — global standards enforced as code/policy; domain teams apply within them
- **DATSINAV properties** — data product is: **D**iscoverable, **A**ddressable, **T**rustworthy, **S**elf-describing, **I**nter-operable, **N**atively accessible, **A**ccess-controlled, **V**aluable
- **Distributed ownership** — domain teams have autonomy within platform guardrails

**Deep Dive:**

**Data Mesh vs centralized platform:**
```
Centralized platform problem at scale:
  500 engineers, 50 domain teams
  → Central data team of 15 has 500 backlog items
  → Average wait: 3-4 weeks for a new dataset
  → Domain teams lose context; central team makes wrong assumptions
  → Platform becomes a bottleneck and a trust gap

Data Mesh solution:
  Domain team "Orders" owns and produces: orders_fact, customer_orders_summary
  Domain team "Inventory" owns and produces: inventory_snapshot, stock_levels
  Domain team "Finance" consumes from both + produces: revenue_recognition
  
  Platform team provides:
  - Storage infrastructure (lakehouse, S3, Delta)
  - Compute infrastructure (Spark/DBT templates)
  - Catalog and lineage (data product registry)
  - Quality framework (standard DQ templates)
  - Security policies (RBAC templates, column masking standards)
  - Observability tooling
  
  Domain team provides:
  - The data product itself
  - SLA guarantee
  - Documentation
  - Quality assertions
  - Schema compatibility management
```

**Data product contract (ODCS):**
```yaml
# data-product.yaml — shipped with every data product
apiVersion: v1
kind: DataProduct
metadata:
  name: orders-fact
  domain: commerce
  owner: orders-platform-team@company.com
  version: "2.1.0"
spec:
  description: "All confirmed orders with status history"
  sla:
    freshness: "< 5 minutes from source commit"
    availability: "99.9% uptime"
    completeness: "> 99.95% of source orders"
  schema:
    - name: order_id
      type: string
      description: "Unique order identifier"
      nullable: false
    - name: customer_id
      type: string
      pii: false
    - name: amount
      type: decimal(10,2)
  quality:
    - rule: "order_id is unique"
    - rule: "amount > 0"
    - rule: "status IN ('PENDING', 'CONFIRMED', 'SHIPPED', 'DELIVERED', 'CANCELLED')"
  consumers:
    - team: finance
      sla_commitment: "schema backward compatible for 6 months"
```

**Federated governance implementation:**
```python
# Platform-level policy enforced as code
# All data products must:
# 1. Pass standard DQ suite before publishing
# 2. Register in central catalog
# 3. Use approved storage format (Delta)
# 4. Include owner tag
# 5. Encrypt PII columns

# CI/CD enforcement:
# .github/workflows/data-product.yml
# on: push to main
# jobs:
#   validate-contract: run data-product.yaml schema validation
#   run-quality-checks: run dbt tests
#   register-catalog: update data catalog entry
#   notify-consumers: send schema change notification if breaking
```

**When Data Mesh is and isn't appropriate:**
```
USE Data Mesh when:
  ✓ > 5 domain teams producing data
  ✓ Central team is a bottleneck (3+ week wait times)
  ✓ Domain teams have engineering capability
  ✓ Platform infrastructure is mature enough to be self-serve
  ✓ Federated governance can be enforced as code

AVOID Data Mesh when:
  ✗ < 3 domain teams (centralized works fine)
  ✗ Domain teams lack data engineering skills
  ✗ Platform infrastructure isn't self-serve yet
  ✗ No ability to enforce standards across domains
  ✗ Organization values central consistency over domain autonomy
```

**Best Practices:**
- Build the self-serve platform BEFORE decentralizing ownership — domain teams without guardrails create inconsistent chaos
- Data contracts (ODCS format) are the communication boundary between domain teams
- Platform team becomes an enablement team: build templates, paved roads, documentation
- Start with 1-2 pilot domain teams before rolling out broadly

**Interview Answer (4-6 lines):**
Data Mesh solves the central team bottleneck problem at scale — when 50 domain teams are waiting 4 weeks for a central data engineering team to build their datasets, business agility suffers. It works by making domain teams responsible for their own data products end-to-end, with a platform team providing self-serve infrastructure and federated governance enforcing standards as code. The prerequisites are often underestimated: domain teams need engineering capability, the platform must be genuinely self-serve, and governance must be automatable. Data Mesh without a mature platform and strong governance standards produces data swamps with distributed ownership — arguably worse than the centralized bottleneck it was meant to solve.

---

## 11. Feature Store Design — ML + Analytics Reuse

**One-liner:** A feature store solves the training-serving skew problem by ensuring ML models use the same feature computation logic in training (batch) and serving (real-time), with point-in-time correct lookups to prevent data leakage.

**Why it matters:** Feature stores are increasingly asked at senior ML/data engineer interviews. The core problems — training-serving skew, point-in-time correctness, feature sharing across teams — have specific architectural solutions.

**Core Concepts:**
- **Training-serving skew** — model trained on features computed one way, served with features computed differently; causes production accuracy degradation
- **Point-in-time correct join** — when building training data, use feature values as they existed at the time of the label event (no future data leakage)
- **Offline store** — batch-computed features stored in the lakehouse/warehouse; used for training
- **Online store** — low-latency key-value store (Redis/DynamoDB) serving features for real-time inference
- **Feature pipeline** — Spark/Flink job that computes features from raw data and writes to both stores

**Deep Dive:**

**Feature store architecture:**
```
RAW EVENTS (Kafka/S3)
    ↓
FEATURE COMPUTATION (Spark/Flink)
    ↓                           ↓
OFFLINE STORE                ONLINE STORE
(Delta/Parquet in S3)        (Redis/DynamoDB)
  Historical features          Current features
  Training datasets            Real-time inference
  Point-in-time joins          < 10ms latency
    ↓                              ↓
ML TRAINING               ML SERVING
(Feature retrieval by       (Feature lookup by
 entity + timestamp)         entity ID at prediction time)
```

**Point-in-time correct join (critical concept):**
```python
# Problem: Building training data for fraud model
# Label: was order O-123 fraudulent? (determined 24h after transaction)
# Feature: customer's 30-day spend BEFORE the transaction
# WRONG: join on current customer features → data leakage (uses future spend)
# CORRECT: join on customer features AT THE TIME of the transaction

from pyspark.sql import functions as F

# Labels with timestamps
labels = spark.read.parquet("s3://ml/labels/fraud/") 
# order_id, label, event_time

# Feature history with validity timestamps
customer_features = spark.read.format("delta") \
    .load("s3://features/offline/customer_30d_spend/")
# customer_id, spend_30d, feature_ts (when feature was computed)

# Point-in-time correct join:
# For each label event, find the feature version that was valid at that time
# = last feature update BEFORE or AT the label event_time

from pyspark.sql.functions import col, lag, lead
from pyspark.sql.window import Window

training_data = labels.alias("l") \
    .join(
        customer_features.alias("f"),
        (col("l.customer_id") == col("f.customer_id")) &
        (col("f.feature_ts") <= col("l.event_time")),  # Feature existed BEFORE label event
        "left"
    ) \
    .withColumn("_rn", F.row_number().over(
        Window.partitionBy("l.order_id").orderBy(col("f.feature_ts").desc())
    )) \
    .filter(col("_rn") == 1)  # Keep the most recent feature before the label event
    .drop("_rn")
# Result: each label row has the feature value that existed AT prediction time
```

**Online-offline consistency (preventing training-serving skew):**
```python
# Both training and serving use the SAME feature computation code
# Pattern: write feature once, serve from two stores

@feature_definition(name="customer_spend_30d", entity="customer_id")
def compute_customer_spend(raw_events: DataFrame) -> DataFrame:
    """Shared feature computation — used for both training and serving"""
    return raw_events \
        .filter(col("event_type") == "purchase") \
        .filter(col("event_time") >= F.current_timestamp() - F.expr("INTERVAL 30 DAYS")) \
        .groupBy("customer_id") \
        .agg(F.sum("amount").alias("spend_30d"))

# Offline: Spark batch job runs this daily, writes to Delta
# Online: Flink streaming job runs same logic, writes to Redis
# Training SDK: retrieves from Delta with point-in-time join
# Serving SDK: retrieves from Redis in < 10ms
```

**Best Practices:**
- Encode feature computation logic once and deploy to both offline and online paths — never duplicate
- Always use point-in-time joins for supervised learning; label + future features = data leakage = model failure
- Separate feature discovery (catalog), computation (pipelines), storage (offline/online), and serving (SDK) as independent components
- Version features: when computation logic changes, create a new feature version rather than overwriting

**Interview Answer (4-6 lines):**
A feature store solves two problems: training-serving skew (ensuring the same feature values used in training are available at serving time) and point-in-time correctness (ensuring training labels are joined with features as they existed at prediction time, not future values). The architecture has an offline store (Delta/Parquet) for batch training feature retrieval with point-in-time joins, and an online store (Redis/DynamoDB) for sub-10ms real-time inference. The key design principle is a single feature computation definition deployed to both — offline via Spark batch, online via Flink streaming — so they produce identical values. Training-serving skew from different computation paths is how you get a model that achieves 95% accuracy offline but degrades to 70% in production.

---

## 12. Data Quality Architecture — End-to-End

**One-liner:** Production data quality requires checks at four layers — ingestion validation, transformation assertions, publication gating, and consumer-facing monitoring — not just ad-hoc SQL checks added after incidents.

**Why it matters:** Data quality failures are the #1 cause of analytics trust erosion. Building quality as a platform capability rather than individual pipeline checks determines whether quality is sustainable at scale.

**Core Concepts:**
- Already covered in `08_data_quality_governance_master.md` in detail
- Key addition: system design perspective and integration architecture

**Deep Dive:**

**Data quality architecture — four layers:**
```
Layer 1: INGESTION VALIDATION (at source boundary)
  - Schema enforcement: reject events with wrong types
  - Null checks on required fields
  - Range validation: amount > 0, status IN valid_values
  - Quarantine bad records to DLQ/Bronze Quarantine table
  
  Implementation:
  - Schema Registry (Kafka) — rejects non-compliant schemas
  - Spark schema enforcement (StructType with strict mode)
  - AWS Glue schema validation before S3 write

Layer 2: TRANSFORMATION ASSERTIONS (in processing layer)
  - Row count reconciliation: silver_rows ≈ bronze_rows ± expected_deletes
  - Null rate checks: customer_id.null_rate < 0.001
  - Business rule checks: total_revenue_change not > 50% vs last_run
  - Dedup verification: order_id is unique in Silver
  
  Implementation:
  - dbt tests (schema tests + custom SQL tests)
  - Great Expectations suites
  - Custom Spark assertions in foreachBatch

Layer 3: PUBLICATION GATING (before Gold / serving layer)
  - Block promotion if quality score below threshold
  - Notify downstream consumers of quality issues
  - Version-gate: Gold tables only receive data that passed Layer 2
  
  Implementation:
  - Airflow quality gate task (DQ check → pass/fail → write or quarantine)
  - dbt build with --warn-error flag blocks run on test failure
  - Data contract check: schema matches contract spec

Layer 4: CONSUMER-FACING MONITORING (ongoing observability)
  - Freshness monitoring: table last updated within SLA window
  - Volume anomaly detection: row count ≠ expected distribution
  - Distribution drift: column value distributions shifted significantly
  - Lineage impact: upstream failure propagated through lineage graph
  
  Implementation:
  - Monte Carlo, Bigeye, or custom Prometheus metrics
  - dbt source freshness checks
  - Airflow SLA miss callbacks
```

**Quality gate implementation:**
```python
# Airflow quality gate — blocks pipeline if assertions fail
from airflow.operators.python import PythonOperator, BranchPythonOperator

def run_quality_checks(**context):
    from great_expectations.data_context import DataContext
    
    context_ge = DataContext("/opt/ge")
    batch = context_ge.get_batch(
        datasource_name="silver_orders",
        data_connector_name="delta",
        data_asset_name="orders",
        partition_request={"partition_definition": {"date": context["ds"]}}
    )
    
    results = context_ge.run_checkpoint(
        checkpoint_name="orders_daily_checkpoint",
        validations=[{"batch_request": batch.batch_request}]
    )
    
    if results.success:
        return "promote_to_gold"
    else:
        # Alert + quarantine
        send_alert(f"Quality check failed for orders {context['ds']}: {results}")
        return "quarantine_silver_partition"

quality_gate = BranchPythonOperator(
    task_id="quality_gate",
    python_callable=run_quality_checks,
    dag=dag,
)

quality_gate >> [promote_to_gold, quarantine_silver_partition]
```

**Best Practices:**
- Build quality checks from day one, not after the first incident
- Never allow bad data into Gold/serving layer — gate at Silver
- Alert data producers (upstream teams) on quality failures, not just consumers
- Use lineage to auto-identify downstream impact when a quality failure occurs

**Interview Answer (4-6 lines):**
Production data quality is a four-layer architecture: ingestion validation (schema enforcement, required field checks at the boundary), transformation assertions (row count reconciliation, business rule validation, dedup checks in the processing layer), publication gating (block promotion to Gold if quality threshold not met), and consumer-facing monitoring (freshness, volume anomaly, distribution drift). Each layer catches different failure types: ingestion catches schema drift from source teams; transformation catches computation bugs; gating prevents bad data from reaching consumers; monitoring catches gradual drift that passes point-in-time checks. The most important design decision is that Gold data should only receive data that passed Layer 2 and Layer 3 gates — the serving layer is the trust boundary.

---

## 13. Metadata, Lineage & Data Discoverability

**One-liner:** Metadata is the operating system of a data platform — without it, data is undiscoverable, lineage is opaque, impact analysis is manual, and governance is tribal knowledge.

**Why it matters:** At scale, the inability to answer "what does this table mean, who owns it, and what breaks if it changes?" is a direct blocker to organizational data productivity. Metadata architecture determines whether your platform scales as an organization.

**Core Concepts:**
- **Technical metadata** — schema, partitions, file sizes, row counts, last updated timestamp
- **Business metadata** — description, owner, domain, SLA, sensitivity classification, tags
- **Lineage** — upstream sources → transformation logic → downstream consumers for each dataset
- **Data catalog** — unified metadata store; enables discovery, impact analysis, access governance
- **Column lineage** — which source columns contributed to each target column (deeper than table-level lineage)
- **Data observability** — runtime metadata: freshness, volume, schema changes, distribution anomalies

**Deep Dive:**

**Metadata layers:**
```
Technical metadata (auto-captured):
  - Schema (column names, types, nullable)
  - Partition structure
  - Storage statistics (file count, size, row count)
  - Last write timestamp
  - Format (Parquet/Delta/ORC)
  Source: Hive Metastore, Unity Catalog, Glue Data Catalog

Business metadata (human-curated):
  - Description: "Contains all confirmed orders from the e-commerce platform"
  - Owner: orders-platform@company.com
  - Domain: Commerce
  - SLA: "Updated within 5 minutes of source commit"
  - Sensitivity: INTERNAL (no PII)
  - Tags: #orders, #revenue, #commerce
  Source: Data catalog (Datahub, Atlan, Alation)

Operational metadata (pipeline-generated):
  - Last successful run timestamp
  - Row count per run (trend analysis)
  - Quality check pass/fail history
  - Recent schema changes (DDL history)
  Source: Airflow metadata DB, dbt artifacts, Great Expectations results

Lineage metadata (auto-captured from processing):
  - Table lineage: raw_orders → silver_orders → daily_revenue → revenue_dashboard
  - Column lineage: orders.amount → revenue_recognition.gross_revenue
  - Job lineage: which Airflow DAG/dbt model produced this table
  Source: OpenLineage, dbt lineage graph, Spark listener
```

**OpenLineage integration:**
```python
# Auto-capture lineage from Spark jobs via OpenLineage
# No code changes needed — install as Spark plugin

# spark-defaults.conf:
# spark.extraListeners=io.openlineage.spark.agent.OpenLineageSparkListener
# spark.openlineage.transport.type=http
# spark.openlineage.transport.url=https://lineage-api.company.com

# Auto-captures:
# - Input datasets (S3 paths, tables read)
# - Output datasets (S3 paths, tables written)
# - Job name (DAG task ID, Spark app name)
# - Run ID and status
# - Schema at time of read/write

# dbt: native lineage via dbt artifacts
# dbt docs generate → manifest.json contains full DAG
# Upload to data catalog via dbt-datahub integration
```

**Impact analysis pattern:**
```
Scenario: Source team wants to remove column "legacy_code" from orders table

Without lineage: Send email, hope no one uses it, break things silently

With lineage:
  1. Query catalog: which tables reference orders.legacy_code?
     → silver_orders.legacy_code (direct pass-through)
     → order_analytics.category_breakdown (derived via CASE WHEN)
  2. Which downstream tables reference those?
     → daily_revenue_report (uses order_analytics)
     → executive_dashboard (reads daily_revenue_report)
  3. Notify owners of impacted tables 6 weeks in advance
  4. Coordinate migration, verify replacement columns, deprecate
  5. No surprises at 3 AM
```

**Best Practices:**
- Use OpenLineage (open standard) for lineage capture — avoid proprietary lineage that locks to one tool
- Automate technical metadata capture; require business metadata for all new data products via CI check
- Integrate lineage into incident response: "table X failed → what downstream tables might be stale?"
- Make the catalog the entry point for data access, not documentation wikis

**Interview Answer (4-6 lines):**
Metadata is what makes a data platform governable and self-service. Technical metadata (schema, statistics, freshness) is auto-captured from storage systems and pipeline runs; business metadata (description, owner, SLA, sensitivity) is human-curated and gated on new table creation via CI checks. Lineage — especially column-level lineage captured via OpenLineage from Spark and dbt — is what enables impact analysis: "if I change column X, what tables and dashboards break?" Without lineage, schema changes become high-risk events requiring manual tribal knowledge. I treat the data catalog as first-class infrastructure: access to data starts from catalog discovery, not direct S3 path guessing.

---

## 14. Disaster Recovery, HA & RPO/RTO Design

**One-liner:** DR design starts with RPO (how much data loss is acceptable) and RTO (how long can the platform be down) — these numbers drive every architecture decision around replication, backup, and failover.

**Why it matters:** Enterprise data platforms process revenue-critical data. A production incident without a tested recovery plan turns a 30-minute outage into an 8-hour manual recovery. DR requirements must be designed in, not retrofitted.

**Core Concepts:**
- **RPO (Recovery Point Objective)** — maximum acceptable data loss; "we can tolerate losing 15 minutes of data"
- **RTO (Recovery Time Objective)** — maximum acceptable downtime; "platform must be back within 1 hour"
- **Active-active** — both regions serve traffic simultaneously; failover is instant; most expensive
- **Active-passive** — secondary region is warm standby; failover takes minutes; moderate cost
- **Pilot light** — core infrastructure replicated but compute off; failover takes 30-60 minutes; cheapest
- **Backup and restore** — periodic backups only; RPO = hours; RTO = hours; cheapest

**Deep Dive:**

**DR strategy selection by criticality:**
```
Tier 0 (Revenue-critical, real-time): Active-Active
  Example: Fraud detection pipeline
  RPO: 0 (no data loss)
  RTO: < 5 minutes
  Implementation:
    - Multi-region Kafka with MirrorMaker 2
    - Active Flink cluster in both regions
    - DynamoDB global tables (automatic multi-region replication)
    - Route53 health-check-based failover
  Cost: 2x baseline

Tier 1 (Business-critical, batch): Active-Passive
  Example: Daily financial reporting pipeline
  RPO: 1 hour
  RTO: 1 hour
  Implementation:
    - Cross-region S3 replication (SRR or CRR)
    - Delta table transaction log replicated
    - Warm standby EMR cluster in secondary region (10% capacity, scale up on failover)
    - Automated recovery runbook tested quarterly
  Cost: 1.3x baseline

Tier 2 (Operational, recoverable): Pilot Light
  Example: Marketing analytics, historical reporting
  RPO: 4 hours
  RTO: 4 hours
  Implementation:
    - Daily S3 cross-region backup
    - Infrastructure-as-code (Terraform) for rapid cluster reconstruction
    - Kafka topic offsets checkpointed to S3 (replay from offset on recovery)
  Cost: 1.1x baseline

Tier 3 (Low priority): Backup and Restore
  Example: Development, sandbox environments
  RPO: 24 hours
  RTO: 24 hours
  Implementation:
    - Daily S3 backup (lifecycle + cross-region copy)
    - Delta VACUUM retention kept at 30 days
  Cost: baseline
```

**Data recovery patterns:**
```python
# Replayable pipeline design (critical for DR)
# All pipelines must be runnable from a specified start time

def run_pipeline(start_date: str, end_date: str):
    """Idempotent pipeline: safe to run multiple times for same date range"""
    
    # Dynamic partition overwrite: only affects processed partitions
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    
    df = spark.read.format("delta") \
        .load("s3://primary/bronze/orders/") \
        .filter(f"event_date BETWEEN '{start_date}' AND '{end_date}'")
    
    transform(df).write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .format("delta") \
        .save("s3://primary/silver/orders/")
    
    # DR test: re-run for last 7 days monthly to verify replayability

# DR recovery runbook (Airflow triggered on failover alert):
# 1. Detect: CloudWatch alarm on primary region health
# 2. Notify: PagerDuty alert + Slack #on-call channel
# 3. Activate: Scale up secondary region cluster (15 min)
# 4. Replay: Run catch-up pipeline from last checkpoint (30 min)
# 5. Switch: Update DNS to secondary endpoint
# 6. Validate: Run DQ checks on secondary data
# Total RTO: ~60 minutes (Tier 1 target)
```

**Best Practices:**
- Define RPO/RTO explicitly for each pipeline tier — "we'll figure it out" is not a DR plan
- Test the recovery runbook quarterly — untested runbooks fail at 3 AM
- Replayable pipelines are the foundation of DR — if you can't re-run from a checkpoint, you can't recover
- Separate DR from backup: backups are for data recovery; DR is for service availability

**Interview Answer (4-6 lines):**
DR design starts with RPO and RTO requirements, which determine architecture tier. Revenue-critical pipelines need active-active with near-zero RPO; business-critical pipelines with 1-hour tolerance use warm standby; lower-priority pipelines use backup-and-restore. The most important enabler for any DR strategy is replayable pipelines: every pipeline must be idempotent and re-runnable from a checkpoint date without manual intervention. Without this, recovery becomes a heroic manual effort regardless of how well the infrastructure is replicated. I also require quarterly DR drills — runbooks that are never tested always fail during actual incidents.

---

## 15. Legacy-to-Modern Platform Migration

**One-liner:** Platform migration succeeds with a strangler-fig approach — run old and new in parallel, validate equivalence, migrate consumers one by one, and decommission only after cut-over confidence — not a big-bang rewrite.

**Why it matters:** Most real-world data engineering involves migrating from a legacy system (Informatica, Oracle ODI, SSIS, ad-hoc scripts) to a modern lakehouse. The migration strategy is as important as the target architecture.

**Core Concepts:**
- **Strangler-fig pattern** — gradually replace legacy system functionality by building new system alongside; route traffic incrementally
- **Dual-run** — run old and new systems in parallel; reconcile outputs; validate equivalence before cut-over
- **Contract migration** — define the contract the old system provides; ensure new system meets it before decommissioning
- **Cut-over criteria** — explicit, measurable criteria for when to switch consumers to new system
- **Rollback plan** — how to revert to old system if new system fails post-cut-over

**Deep Dive:**

**Migration phases:**
```
Phase 0: Assessment (2-4 weeks)
  - Catalog all pipelines: ~50 ETL jobs
  - Identify hidden dependencies (shared DB objects, implicit schedules)
  - Map SLAs: which pipelines are revenue-critical vs nice-to-have?
  - Identify "islands of safety": which pipelines can migrate independently?
  
  Output: Pipeline dependency graph + criticality tiers + migration backlog

Phase 1: Foundation (4-8 weeks)
  - Deploy target infrastructure: lakehouse (Databricks), orchestration (Airflow)
  - Define standards: naming conventions, storage layout, testing framework
  - Migrate 1-2 LOW-risk, ISOLATED pipelines as templates
  - Build the "paved road": job templates, DQ framework, CI/CD pipeline

Phase 2: Incremental Migration (3-9 months)
  For each pipeline (start low-risk, build confidence):
  a. Port logic to new platform
  b. Run dual: old system writes to old destination, new writes to new destination
  c. Reconcile: row counts, totals, key distributions match within tolerance
  d. Run dual for minimum 2 weeks (covers weekly/monthly edge cases)
  e. Migrate consumers to new destination
  f. Decommission old pipeline after consumer migration confirmed
  g. Retain old system in read-only mode for 4 weeks (rollback window)

Phase 3: Cut-over of Revenue-Critical Pipelines
  - Extra validation: 4 weeks dual-run minimum
  - Business sign-off: finance/ops validate new numbers
  - Staged consumer migration: 10% → 50% → 100% with monitoring

Phase 4: Decommission
  - Archive old pipeline code
  - Verify no consumers remain on old system (catalog lineage check)
  - Shut down legacy infrastructure
  - Document lessons learned
```

**Reconciliation framework:**
```python
def reconcile_migration(legacy_table: str, new_table: str, 
                         reconciliation_date: str, key_cols: list):
    """Compares old and new system outputs for migration validation"""
    
    legacy = spark.sql(f"""
        SELECT {', '.join(key_cols)}, COUNT(*) as count, SUM(amount) as total
        FROM {legacy_table}
        WHERE event_date = '{reconciliation_date}'
        GROUP BY {', '.join(key_cols)}
    """)
    
    new = spark.sql(f"""
        SELECT {', '.join(key_cols)}, COUNT(*) as count, SUM(amount) as total
        FROM {new_table}
        WHERE event_date = '{reconciliation_date}'
        GROUP BY {', '.join(key_cols)}
    """)
    
    diff = legacy.join(new, key_cols, "full_outer") \
        .withColumn("count_diff_pct", 
            F.abs(legacy.count - new.count) / legacy.count * 100) \
        .withColumn("total_diff_pct",
            F.abs(legacy.total - new.total) / legacy.total * 100) \
        .filter("count_diff_pct > 0.01 OR total_diff_pct > 0.01")  # 0.01% tolerance
    
    if diff.count() > 0:
        raise ValueError(f"Reconciliation failed for {reconciliation_date}: {diff.count()} discrepancies")
    
    return True
```

**Best Practices:**
- Migrate contracts and observability first, then code — a migrated pipeline without monitoring is a time bomb
- Never decommission legacy until consumers have explicitly validated new system
- Build the reconciliation framework before the first pipeline migration — you'll need it for every pipeline
- Principal-level insight: migration is an opportunity to redesign ownership and operating model, not just rewrite ETL

**Interview Answer (4-6 lines):**
Platform migrations succeed with the strangler-fig approach: run new alongside old, validate equivalence, migrate consumers incrementally, decommission only after confidence is established. The most dangerous approach is big-bang rewrite — attempting to replace everything simultaneously guarantees a high-profile incident. I start by mapping all pipelines (dependency graph, SLA criticality, consumer count), then migrate in risk order: isolated, low-criticality pipelines first to build templates and confidence, revenue-critical pipelines last with extended dual-run validation. I build reconciliation tooling before the first migration — row count + financial totals comparison with explicit tolerance thresholds — and require business sign-off for revenue-critical cut-overs.

---

## 16. Cost Optimization Framework

**One-liner:** Data platform cost optimization requires identifying the top-10 cost drivers, then applying the right lever for each — storage lifecycle, compute auto-scaling, query optimization, and architecture right-sizing.

**Why it matters:** Cloud data platform costs scale with data volume and complexity. Without active cost management, costs can grow 3-5x faster than business value. Principal engineers are expected to own cost alongside performance.

**Core Concepts:**
- **Storage cost** — dominant for data lakes at scale; lifecycle policies and compression are high-leverage
- **Compute cost** — dominant for transformation and query; auto-scaling and spot instances are key
- **Egress cost** — data transfer out of cloud regions/zones; often overlooked; can be 10-20% of total bill
- **Query efficiency** — partition pruning, column pruning, caching reduce both cost and latency
- **Idle resource cost** — always-on clusters, idle warehouses, development environments left running

**Deep Dive:**

**Cost optimization by category:**

**Storage optimization:**
```
1. Compression: Parquet/ORC with zstd compression
   Typical saving: 60-80% vs uncompressed
   
2. Lifecycle policies: 
   Hot (S3 Standard): last 30 days → $0.023/GB
   Warm (S3 Infrequent Access): 30-180 days → $0.0125/GB  
   Cold (S3 Glacier): > 180 days → $0.004/GB
   Typical saving: 40-60% on storage bill for mature tables

3. Small file compaction:
   1M × 10KB files = same data as 10 × 1GB files
   Cost: both cost same in S3 storage, but 1M files = 1M LIST operations ($5.50/1M)
   Compaction reduces: S3 API costs + downstream scan overhead

4. VACUUM on Delta/Iceberg:
   Removes old file versions; prevents unbounded storage growth
   Keep only necessary retention window (default 7 days; often 30 days needed for time travel)
```

**Compute optimization:**
```python
# 1. Spot/preemptible instances (60-80% savings)
emr_config = {
    "TaskInstanceGroups": [{
        "InstanceType": "r5.4xlarge",
        "InstanceCount": 10,
        "Market": "SPOT",           # 70% cheaper than on-demand
        "BidPrice": "0.50",         # Set to 60-70% of on-demand price
    }]
}

# 2. Auto-scaling (avoid over-provisioned idle capacity)
databricks_config = {
    "autoscale": {
        "min_workers": 2,   # Keep 2 always-on for warm startup
        "max_workers": 20,  # Scale up to 20 under load
    },
    "auto_termination_minutes": 30,  # Terminate after 30min idle
}

# 3. Right-size clusters per workload type
# Heavy ETL: r5.4xlarge (memory-optimized)
# Light SQL: m5.2xlarge (compute-optimized, cheaper)
# ML training: p3.2xlarge (GPU, only when needed)

# 4. Serverless for intermittent jobs
# EMR Serverless: pay per vCPU-hour + GB-hour; zero cost when idle
# Databricks Serverless SQL: auto-scale to zero
```

**Query cost reduction:**
```sql
-- 1. Partition pruning (reduce bytes scanned = reduce cost)
-- BigQuery: $5/TB scanned
-- Snowflake: credit per compute-second

-- WITHOUT partition pruning (scans entire table):
SELECT COUNT(*) FROM orders WHERE YEAR(order_date) = 2024;
-- BigQuery cost: $5 × 10TB = $50

-- WITH partition pruning (scans only 2024 partition):
SELECT COUNT(*) FROM orders WHERE order_date BETWEEN '2024-01-01' AND '2024-12-31';
-- BigQuery cost: $5 × 0.5TB = $2.50 (50x reduction)

-- 2. Materialize expensive aggregations
CREATE MATERIALIZED VIEW daily_sales AS
SELECT DATE_TRUNC('day', order_date) AS day, SUM(amount) AS revenue
FROM orders GROUP BY 1;
-- 100 dashboard queries/day × $5/query = $500/day
-- After materialization: $5 once/day refresh + $0.01 × 100 queries = $6/day
-- Saving: $494/day
```

**Cost attribution and governance:**
```python
# Tag everything — without tags, cost attribution is impossible
tags = {
    "team": "orders-platform",
    "environment": "prod",
    "pipeline": "cdc-orders-silver",
    "cost_center": "CC-2024",
    "ticket": "JIRA-1234",
}

# Monthly cost review process:
# 1. AWS Cost Explorer: top 10 services by cost
# 2. Per-team attribution: filter by 'team' tag
# 3. Identify anomalies: day-over-day spike = specific job gone wrong
# 4. Set budget alerts: SNS notification at 80% of monthly budget
# 5. Reserved instances for predictable base load (30-40% saving)
```

**Best Practices:**
- Set budget alerts before the bill arrives; retroactive optimization is harder than proactive
- Cost review should be part of sprint planning, not just quarterly finance reviews
- The highest-leverage optimization is almost always the same: partition pruning + right-sizing + auto-termination
- Separate dev/staging/prod in different accounts for clear cost attribution

**Interview Answer (4-6 lines):**
My cost optimization framework: (1) instrument first — tag every resource, set budget alerts, query cost attribution weekly; (2) identify top-10 cost drivers — usually compute idle time, uncompressed storage, and unoptimized queries; (3) apply targeted levers — spot instances for 70% compute savings, lifecycle policies for 60% storage savings, partition pruning for 50%+ query cost reduction; (4) right-size rather than over-provision. The most common waste I find is always-on development clusters, warehouses with no auto-suspend, and tables scanned without partition filters in dashboards. I advocate for making query cost visible to engineers — when you can see "$5/query" in the UI, teams optimize naturally.

---

## 17. Schema Evolution & Data Contract Architecture

**One-liner:** Schema evolution managed without formal contracts causes silent breaking changes that propagate through lineage and damage downstream consumers; data contracts formalize the producer-consumer agreement and enable safe independent deployment.

**Why it matters:** Schema drift is the most common source of silent data pipeline failures. Data contracts are the industry response — formalizing what producers commit to so consumers can depend on it safely.

**Core Concepts:**
- Already covered in detail in `08_data_quality_governance_master.md` and `03_streaming_kafka_master.md`
- Key addition: architectural integration of contracts into the platform

**Deep Dive:**

**Schema evolution classification:**
```
SAFE CHANGES (backward-compatible):
  + Add nullable column with DEFAULT
  + Add new optional field
  + Widen numeric type (INT → BIGINT)
  → Consumer must handle: new field may be NULL/missing
  → Action: bump minor version; notify consumers; CI validates compatibility

BREAKING CHANGES (non-backward-compatible):
  - Remove existing column
  - Rename column
  - Narrow type (DOUBLE → INT)
  - Change column semantics (revenue in cents → revenue in dollars)
  → Consumer: code breaks without migration
  → Action: bump major version; create new topic/table version;
             run dual-write period; migrate all consumers; deprecate v1

SEMANTIC CHANGES (no schema change but behavior changes):
  - NULL semantics changed (NULL now means "pending" vs "unknown")
  - Enum values added/removed
  - Grain changed (row = order vs row = order_item)
  → Consumer: breaks silently; no schema error
  → Action: version the data product; explicit changelog entry; consumer migration
```

**Data contract CI enforcement:**
```yaml
# .github/workflows/schema-check.yml
on:
  pull_request:
    paths:
      - 'schemas/**'
      - 'dbt/models/**'

jobs:
  schema-compatibility:
    runs-on: ubuntu-latest
    steps:
      - name: Check Avro schema compatibility
        run: |
          # Compare PR schema against registry
          python scripts/check_compatibility.py \
            --registry-url ${{ secrets.SCHEMA_REGISTRY_URL }} \
            --subject orders-prod.public.orders-value \
            --schema schemas/orders.avsc \
            --compatibility BACKWARD
          
      - name: Validate data contract
        run: |
          python scripts/validate_contract.py data-product.yaml
          # Checks: required fields present, SLA values reasonable, owner exists

      - name: Notify consumers on breaking change
        if: ${{ steps.schema-check.outputs.breaking == 'true' }}
        run: |
          python scripts/notify_consumers.py \
            --contract data-product.yaml \
            --change-type "BREAKING" \
            --message "Column X removed in v2.0.0; see migration guide in CHANGELOG.md"
```

**Best Practices:**
- Make schema evolution visible: every change to a column definition requires a PR
- Automate compatibility checking in CI so breaking changes can never be accidentally merged
- Deprecation period: minimum 30 days (ideally 90) between announcing breaking change and removing old schema
- Document semantic changes in the data product changelog even if they're not schema-level changes

**Interview Answer (4-6 lines):**
Schema evolution without governance is how you get 3 AM incidents when a producer removes a column they thought was unused. Data contracts formalize the producer-consumer agreement: the producer commits to a schema, SLA, and breaking change notification process; the consumer depends on that commitment. I enforce this via CI: every schema change runs a compatibility check against the Schema Registry before merge, and breaking changes trigger automatic consumer notifications with a required migration period. The hardest part isn't the tooling — it's the cultural shift to making schema changes a cross-team coordination event rather than a local implementation detail.

---

## 18. Global / Multi-Region Data Platform

**One-liner:** Multi-region data platforms must balance data residency requirements (data must stay in region), disaster recovery (replicate for availability), and egress costs (cross-region transfer is expensive).

**Why it matters:** Enterprise platforms serving global organizations face regulatory data residency requirements (GDPR — EU data must stay in EU) combined with DR requirements (must survive regional failure). Balancing these is a principal-level architecture challenge.

**Core Concepts:**
- **Data residency** — legal requirement that data not leave a geographic region (GDPR, HIPAA, China Cybersecurity Law)
- **Data sovereignty** — government's right to govern data stored within its borders
- **Egress cost** — AWS charges ~$0.09/GB for cross-region data transfer; at PB scale this is significant
- **Metadata federation** — metadata (schema, lineage, catalog) centralized globally; data stays regional
- **Active-active** — both regions serve traffic; complex conflict resolution
- **Regional autonomy** — each region operates independently; central governance enforces standards

**Deep Dive:**

**Multi-region architecture pattern:**
```
GLOBAL CONTROL PLANE (single instance):
  - Central data catalog (Datahub/Atlan)
  - Global schema registry
  - Policy engine (LF-Tags, Unity Catalog at global level)
  - Cost attribution dashboard
  - Incident management

REGIONAL DATA PLANES (one per region):
  EU-WEST-1 (Frankfurt):
    - S3 bucket: s3://data-lake-eu/
    - Kafka cluster (MSK): eu-orders-topic
    - Databricks workspace: EU cluster
    - Delta tables: EU customer data (GDPR-compliant)
    
  US-EAST-1 (Virginia):
    - S3 bucket: s3://data-lake-us/
    - Kafka cluster (MSK): us-orders-topic
    - Databricks workspace: US cluster
    - Delta tables: US customer data
    
  AP-SOUTHEAST-1 (Singapore):
    - S3 bucket: s3://data-lake-ap/
    - Similar structure

CROSS-REGION FEDERATION PATTERNS:
  Pattern 1 (Data doesn't cross borders):
    Regional pipelines produce regional Gold tables
    BI tools query regional endpoint based on user's region
    Global aggregates computed from pre-aggregated summaries (not PII)
    "ACME had 10K orders in EU, 50K in US, 5K in AP" — no PII crosses borders
    
  Pattern 2 (Analytics crosses borders, PII anonymized first):
    EU Silver → EU anonymization job → EU anonymized events
    EU anonymized events → MirrorMaker 2 → Global Kafka
    Global Spark job → Global Gold (no PII) → Global analytics
```

**Egress cost management:**
```python
# Avoid: pulling full EU dataset to US for analysis
# Cost: 100TB × $0.09/GB × 1000GB/TB = $9,000 per transfer

# Use: send pre-aggregated summaries across regions
# Daily summary: {region: EU, date: 2024-01-15, orders: 10423, revenue: 1.2M}
# Size: 1KB vs 100TB = 100M× cheaper

# Data locality check before launching cross-region job:
def check_data_locality(source_region: str, compute_region: str) -> None:
    if source_region != compute_region:
        estimated_cost = estimate_egress_cost(source_size_gb, source_region, compute_region)
        if estimated_cost > CROSS_REGION_COST_THRESHOLD:
            raise ValueError(
                f"Cross-region transfer estimated at ${estimated_cost:.2f}. "
                f"Consider running compute in {source_region} instead."
            )
```

**Best Practices:**
- Keep data local by default; move only pre-aggregated, anonymized summaries across regions
- Centralize metadata (schema, lineage, catalog) globally; replicate data plane regionally
- Use VPC endpoint for S3 within region to eliminate cross-AZ egress cost
- Document data residency requirements in data product contracts; enforce via storage bucket policies

**Interview Answer (4-6 lines):**
Multi-region data architecture requires separating what can be global from what must be regional. Data (especially PII subject to GDPR) stays in its region; metadata (schema, lineage, catalog) is federated globally. The critical design constraint is that data residency requirements cannot be satisfied by security controls alone — the data must physically not exist outside the regulated region. For global analytics, I move pre-aggregated, anonymized summaries across regions rather than raw data — this satisfies both residency requirements and minimizes egress cost. I maintain a global control plane for governance policies and a regional data plane per regulatory zone.

---

## 19. Self-Serve Data Platform Design

**One-liner:** A self-serve data platform provides domain teams with infrastructure, templates, and guardrails to build and publish data products independently — reducing central team bottleneck while maintaining platform-wide standards.

**Why it matters:** At scale, a central data engineering team cannot service all domain requests. Self-serve is the architectural response — but it requires significant platform investment before domains can be autonomous.

**Core Concepts:**
- **Paved roads** — opinionated templates, patterns, and tooling that make the right thing easy
- **Golden paths** — the preferred, documented way to accomplish common tasks
- **Platform team** — provides infrastructure, tooling, standards, documentation; enablement role
- **Domain team** — builds data products using platform capabilities; owns their domain data
- **Self-service does not mean no governance** — standards are enforced as automated code, not manual review

**Deep Dive:**

**Self-serve platform capabilities:**
```
INFRASTRUCTURE CAPABILITIES (provided by platform team):
  Storage:     Managed Delta lakehouse, S3 with lifecycle policies
  Compute:     Databricks workspace with cluster templates, EMR Serverless
  Orchestration: Airflow with pre-configured connections, DAG templates
  Quality:     Great Expectations suite templates, dbt test library
  Catalog:     Pre-integrated Datahub with auto-discovery
  CI/CD:       GitHub Actions templates for data pipelines
  Monitoring:  Pre-built Grafana dashboards, alerting templates

DOMAIN TEAM RESPONSIBILITIES:
  1. Use platform templates to build pipelines
  2. Define data product contract (YAML spec)
  3. Write domain-specific DQ rules
  4. Publish data product to catalog
  5. Own SLA and on-call rotation for their data products
  6. Respond to downstream consumer questions

WHAT DOMAIN TEAMS DON'T NEED TO DO:
  - Configure underlying storage infrastructure
  - Set up Kafka/Airflow from scratch
  - Implement access control from scratch
  - Build monitoring dashboards from scratch
  - Maintain the catalog/lineage tooling
```

**Onboarding a new domain team:**
```
Day 1: Access provisioning
  - IAM role with permissions scoped to their S3 prefix
  - Airflow namespace with team-specific pool and connections
  - Databricks workspace group membership
  - Data catalog team setup

Week 1: Template delivery
  - Spark job template: Bronze → Silver → Gold pattern
  - dbt project template: standard folder structure, macros, test library
  - Data contract template: data-product.yaml with required fields
  - CI/CD template: .github/workflows/data-pipeline.yml

Month 1: First data product
  - Guided by platform team for first pipeline (pair programming)
  - Review: data contract complete, DQ tests pass, lineage captured
  - Publish to catalog: discoverable by other teams
  - SLA monitoring: alerts configured

Month 2+: Autonomous operation
  - Domain team builds independently
  - Platform team available for consultation, not execution
  - Monthly platform office hours for new features and questions
```

**Best Practices:**
- "Paved roads" don't mean only one way — they mean the right way is well-documented and easy
- Governance must be encoded as CI checks, not human review — human review doesn't scale
- Measure self-service adoption: time-to-first-data-product per team is the north star metric
- Domain autonomy requires domain maturity — not every domain is ready to own their data products

**Interview Answer (4-6 lines):**
A self-serve data platform is the organizational evolution of a centralized data team — not a replacement. The platform team shifts from execution to enablement: building templates, golden paths, and automated governance rather than building every pipeline. Domain teams gain autonomy to build and publish their own data products, but within platform-enforced guardrails (schema contracts validated in CI, DQ thresholds enforced before Gold promotion, catalog registration required). The prerequisite that's often missed: domain teams need data engineering capability before they can be autonomous. Rolling out self-service to teams without that capability creates data swamps, not data products.

---

## 20. Data Governance Architecture

**One-liner:** Data governance is a platform capability — not a manual process — enforced through access control, data classification, lineage, quality contracts, and automated policy application at the infrastructure level.

**Why it matters:** Governance failures (GDPR violations, SOX audit failures, data breaches from excessive access) have legal and financial consequences. Governance that depends on tribal knowledge or manual review doesn't scale and breaks under organizational change.

**Core Concepts:**
- Already covered in detail in `08_data_quality_governance_master.md`
- Key addition: governance as a platform architectural component

**Deep Dive:**

**Governance architecture — three planes:**
```
DISCOVERY PLANE (who/what is this data?):
  - Data catalog: tables, owners, descriptions, tags
  - Classification: PII/SENSITIVE/INTERNAL/PUBLIC labels
  - Lineage: who created it from what
  - Quality score: how trustworthy is it?
  
  Tools: Unity Catalog, Datahub, Alation, Collibra

CONTROL PLANE (who can access/modify?):
  - RBAC: role-based access control (data_analyst, data_engineer, data_admin)
  - ABAC: attribute-based (access based on data sensitivity tags)
  - Column masking: PII columns masked for non-privileged roles
  - Row-level security: tenants see only their data
  - Dynamic data masking: unmask for authorized roles on-the-fly
  
  Tools: Snowflake RBAC + Dynamic Masking, Databricks Unity Catalog, Lake Formation

COMPLIANCE PLANE (is it meeting regulatory requirements?):
  - GDPR: right to erasure implementation, data minimization, consent tracking
  - HIPAA: PHI classification + access logging + encryption at rest/in-transit
  - SOC2: audit trails, access reviews, incident response procedures
  - Data retention: automated deletion after retention period
  
  Tools: AWS Macie (PII discovery), custom deletion jobs, audit log analysis
```

**Unity Catalog governance pattern (Databricks):**
```sql
-- 1. Data classification with tags
ALTER TABLE silver.customers SET TAGS ('pii' = 'true', 'sensitivity' = 'high');
ALTER COLUMN silver.customers.email SET TAGS ('pii_type' = 'email');

-- 2. Column masking based on tag + role
CREATE FUNCTION mask_pii_email(email STRING)
RETURNS STRING
RETURN CASE 
    WHEN IS_MEMBER('pii_data_access') THEN email
    ELSE REGEXP_REPLACE(email, r'(.{2})[^@]+@', r'\1****@')
END;

ALTER TABLE silver.customers ALTER COLUMN email 
SET MASK mask_pii_email;

-- 3. Row-level security
CREATE ROW FILTER tenant_filter ON silver.orders
USING (tenant_id = CURRENT_USER_INFO('tenant_id'));
ALTER TABLE silver.orders SET ROW FILTER tenant_filter ON (tenant_id);

-- 4. Audit trail (Unity Catalog System Tables)
SELECT user_name, action_name, table_name, event_time
FROM system.access.audit
WHERE action_name IN ('SELECT', 'UPDATE', 'DELETE')
  AND table_name = 'silver.customers'
  AND event_time >= current_date - interval 30 days
ORDER BY event_time DESC;
```

**GDPR right-to-erasure implementation:**
```python
# GDPR erasure pipeline — triggered by customer deletion request
def process_erasure_request(customer_id: str, request_id: str):
    """
    Removes or anonymizes all PII for a customer across all tables
    Idempotent: safe to run multiple times for same request_id
    """
    tables_with_pii = [
        ("silver.customers", "customer_id", ["email", "phone", "address"]),
        ("silver.orders", "customer_id", ["shipping_address"]),
        ("silver.events", "customer_id", ["ip_address", "device_fingerprint"]),
    ]
    
    for table, key_col, pii_cols in tables_with_pii:
        # Delta MERGE: anonymize PII for this customer
        set_clause = ", ".join([
            f"t.{col} = SHA2(CONCAT(s.{col}, '{request_id}'), 256)"
            for col in pii_cols
        ])
        spark.sql(f"""
            MERGE INTO {table} t
            USING (SELECT '{customer_id}' AS {key_col}) s
            ON t.{key_col} = s.{key_col}
            WHEN MATCHED THEN UPDATE SET {set_clause}, t.gdpr_erased = true
        """)
    
    # Audit: log the erasure action
    audit_log.append({
        "request_id": request_id,
        "customer_id": customer_id,
        "tables_erased": [t[0] for t in tables_with_pii],
        "completed_at": datetime.utcnow().isoformat(),
    })
    
    print(f"GDPR erasure complete for customer {customer_id}, request {request_id}")
```

**Best Practices:**
- Implement governance as code: masking policies, access rules, classification tags should be in version control
- PII discovery: run AWS Macie or custom column-name pattern matching quarterly to find ungoverned PII columns
- Access reviews: automated quarterly report showing who has access to sensitive tables; require re-approval
- Make governance visible to data producers: new table creation should prompt classification in CI

**Interview Answer (4-6 lines):**
Production data governance is a platform capability, not a manual process. I implement it across three planes: discovery (catalog with sensitivity tags, lineage, quality scores), control (RBAC, column masking, row-level security enforced at the engine level), and compliance (GDPR erasure pipelines, HIPAA audit trails, automated retention deletion). The critical principle is policy-as-code: masking policies, access rules, and classification tags live in version control and are applied via CI/CD. Human-driven governance — where an admin manually applies masks or reviews access — doesn't survive organizational change. I verify governance with automated quarterly access reviews and annual DR drills for compliance procedures.

---

## Quick Reference — System Design Answer Framework

```
OPENING:
"I'll clarify requirements, state assumptions, propose architecture, then cover trade-offs, failures, and cost."

REQUIREMENTS QUESTIONS (always ask 2-3):
  1. "What is the latency SLA — sub-second, minutes, or hours?"
  2. "What is the expected scale — TB/day, events/second?"
  3. "What are the replay/backfill requirements?"

ARCHITECTURE LAYERS TO COVER:
  Ingestion → Storage → Processing → Serving → Orchestration → Quality → Governance → Observability

TRADE-OFFS TO STATE PROACTIVELY:
  "I chose X over Y because Z, accepting trade-off of W"

FAILURE MODES TO NAME:
  Schema change · Late data · Pipeline failure · Source outage · Data corruption

CLOSING:
  "The MVP is X; at 10x scale I'd add Y because Z"
```

### Key Interview Phrases

- *"I'd start by clarifying the business SLA and the correctness contract — not the tools."*
- *"The right design depends on whether freshness creates business value or just complexity."*
- *"I optimize for replayability and operability, not only happy-path throughput."*
- *"I want immutable raw data so we can reprocess when logic changes."*
- *"For me, a platform isn't complete unless backfills and failures are routine, not heroic."*
- *"I separate the data plane from the control plane and governance concerns."*
- *"I'd choose the simplest architecture that satisfies the SLA with headroom for growth."*
- *"Schema evolution is a product contract, not a technical afterthought."*
