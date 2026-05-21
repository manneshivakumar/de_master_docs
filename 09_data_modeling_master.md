# Data Modeling & Storage Formats — Master Reference
*Senior / Architect / Staff Engineer Level | Single Source of Truth*

---

## Table of Contents

1. [Data Modeling Fundamentals](#1-data-modeling-fundamentals)
2. [Dimensional Modeling — Star & Snowflake Schemas](#2-dimensional-modeling--star--snowflake-schemas)
3. [SCD Types & History Strategies](#3-scd-types--history-strategies)
4. [Data Vault 2.0](#4-data-vault-20)
5. [Medallion / Lakehouse Architecture](#5-medallion--lakehouse-architecture)
6. [Fact Table Design Patterns](#6-fact-table-design-patterns)
7. [Dimension Design Patterns](#7-dimension-design-patterns)
8. [Entity Resolution & Surrogate Keys](#8-entity-resolution--surrogate-keys)
9. [Bitemporal Modeling](#9-bitemporal-modeling)
10. [File Formats — Parquet, ORC, Avro](#10-file-formats--parquet-orc-avro)
11. [Open Table Formats — Delta Lake, Iceberg, Hudi](#11-open-table-formats--delta-lake-iceberg-hudi)
12. [Partitioning, Clustering & File Sizing](#12-partitioning-clustering--file-sizing)
13. [Schema Evolution & Data Contracts](#13-schema-evolution--data-contracts)
14. [CDC Data Modeling Patterns](#14-cdc-data-modeling-patterns)
15. [Performance Tuning & Anti-Patterns](#15-performance-tuning--anti-patterns)
16. [Modeling Scenarios & Interview Positioning](#16-modeling-scenarios--interview-positioning)

---

## 1. Data Modeling Fundamentals

### One-liner
Data modeling is the discipline of shaping data for correctness, evolvability, performance, governance, and usability — not just schema design.

### Why it matters
Weak data models are the root cause of most data platform problems: inconsistent metrics, expensive queries, brittle pipelines, and failed migrations. Strong modeling separates senior engineers from the rest.

### Three Modeling Levels

| Level | Description | Audience |
|-------|-------------|----------|
| **Conceptual** | Business entities, relationships, bounded contexts | Business stakeholders |
| **Logical** | Attributes, keys, cardinality, history strategy, normalization | Data architects |
| **Physical** | Tables, partitions, file formats, merge strategy, indexes | Data engineers |

### Core Design Principles (Senior Level)

1. **Declare grain first** — Every fact table and event table must state a single, unambiguous grain. Most modeling failures stem from unclear grain.

2. **Model for access patterns, not source structure** — Source-driven schemas create brittle, unmaintainable platforms. Model for the business questions being answered.

3. **Separate business keys from technical keys** — Natural keys for semantics; surrogate keys for joins, history, and performance.

4. **Treat time as a first-class dimension** — Valid time vs transaction/load time; effective dating; late-arriving data; restatements.

5. **Distinguish immutable events from mutable state** — Event model ≠ latest-state snapshot. These serve different purposes and should live in separate layers.

6. **Separate ingestion models from consumption models** — Raw bronze tables are not public contracts. Curated semantic layer is the contract.

7. **Conformance beats local optimization** — One conformed definition of customer/order/revenue beats many fast but inconsistent versions.

### Modeling Architecture Choices

```
Typical layered architecture:

Sources (OLTP, SaaS, CDC, files)
    ↓
Raw/Landing (immutable, source-fidelity preserved)
    ↓
Standardized/Integration (canonical typing, dedup, key resolution, business rules)
    ↓
Core Model (dimensional / Data Vault / event-sourced / hybrid)
    ↓
Serving Layer (marts, semantic layer, feature tables, APIs, ML features)
```

### Paradigm Comparison

| Paradigm | Best For | Weakness |
|----------|----------|----------|
| **Dimensional (Kimball)** | BI reporting, self-service analytics, stable metrics | Requires upfront design; hard with unstable source semantics |
| **3NF (Inmon)** | Enterprise integration, operational consistency | Verbose for analytics; more joins |
| **Data Vault 2.0** | Multi-source, high-change, auditability | Query complexity; needs serving layer |
| **Wide tables / OBT** | Narrow high-performance use cases, ML features | Schema sprawl, duplication, governance decay |
| **Medallion Lakehouse** | Mixed workloads, ELT, fast delivery | Easy to create duplicate semantics without discipline |

### Interview Answer (4–6 lines)
"Data modeling is not just schema design — it's the discipline of shaping data for semantic correctness, queryability, evolvability, and governance. My first step is always to declare the grain: what one row represents in every fact table. Then I choose the right paradigm based on the primary workload: dimensional for BI and metrics, Data Vault for multi-source integration with high change rates, wide tables for narrow feature-engineering use cases. I always separate the ingestion model from the consumption model — raw tables are never public contracts. The most common platform problems I've seen — inconsistent metrics, slow queries, brittle pipelines — trace back to weak modeling, not weak SQL."

---

## 2. Dimensional Modeling — Star & Snowflake Schemas

### One-liner
Dimensional modeling organizes data into fact tables (measurements at a declared grain) and dimension tables (descriptive context) to optimize for analytical query performance and business user comprehension.

### Why it matters
Dimensional modeling remains the dominant pattern for BI and analytics consumption layers. Despite lakehouse evolution, the consumption patterns haven't changed — users still need intuitive, consistently-defined metrics with dimensional slicing.

### Star Schema Architecture

```
                    dim_date
                       │
                       │
dim_customer ──── fact_orders ──── dim_product
                       │
                       │
                    dim_channel

Fact table: one row per order_id + line_id (declared grain)
Dimensions: denormalized for single-join access

Benefits:
├── Simple, few joins per query
├── Intuitive for business users
├── Optimized for columnar analytics engines
└── Clear semantic boundaries per dimension
```

### Star vs Snowflake

```
Star Schema:
    dim_product (product_id, product_name, category_name, brand_name)
    → One join from fact to dimension
    → Slightly denormalized (some redundancy)
    → BI performance optimized

Snowflake Schema:
    dim_product (product_id, product_name, category_id)
        → dim_category (category_id, category_name, brand_id)
            → dim_brand (brand_id, brand_name)
    → Multiple joins required
    → More normalized, less redundancy
    → Better for ETL/storage, worse for query simplicity
```

**Architect answer:** "I default to star schema for the serving layer — the query simplicity benefit outweighs slight storage redundancy when engines are columnar and BI user experience matters. I use snowflake-style normalization in integration/core layers where update consistency matters."

### Fact Table Anatomy

```sql
CREATE TABLE fact_orders (
    -- Surrogate keys to dimensions
    date_key         INT NOT NULL,
    customer_key     BIGINT NOT NULL,
    product_key      BIGINT NOT NULL,
    channel_key      INT NOT NULL,
    
    -- Degenerate dimension (no separate dimension table needed)
    order_id         BIGINT NOT NULL,
    order_line_id    INT NOT NULL,
    
    -- Measures (additive, semi-additive, non-additive)
    quantity         INT,            -- additive
    unit_price       DECIMAL(10,2),  -- non-additive (rate)
    total_amount     DECIMAL(12,2),  -- additive
    discount_pct     DECIMAL(5,2),   -- non-additive (percentage)
    
    -- Audit columns
    _loaded_at       TIMESTAMP,
    _source          VARCHAR(50)
)
PARTITIONED BY (date_key);

-- Grain declaration: one row per order + line_id
-- Never mix grain: don't add payment-level columns to order-line fact
```

### Measure Additivity (Critical Interview Topic)

| Type | Definition | Example | Aggregation |
|------|-----------|---------|-------------|
| **Additive** | Sums across all dimensions | Sales amount, quantity | SUM across any cut |
| **Semi-additive** | Sums across some, not all | Account balance (not time) | SUM by account, AVG over time |
| **Non-additive** | Never sum | Ratio, percentage, price | Must compute from components |

> Interview trap: "What's wrong with `SUM(discount_pct)`?" — It's a ratio, non-additive. Must compute as `SUM(discount_amount) / SUM(total_amount)`.

### Interview Answer (4–6 lines)
"Dimensional modeling centers on two principles: declare the grain before designing anything else, and ensure measure additivity is explicit. A fact table is a measurement at a specific grain — order-line level, not order level. Mixing grains in one fact table is the most common modeling mistake I see. I use star schema for the serving layer because single-join access from BI tools dramatically simplifies query patterns. Conformed dimensions — the same `dim_date`, `dim_customer`, `dim_product` shared across all facts — are what make cross-domain analysis possible without metric inconsistency."

---

## 3. SCD Types & History Strategies

### One-liner
Slowly Changing Dimension (SCD) strategies define how dimension changes are captured — from overwriting history (Type 1) to full historical versioning (Type 2) to bitemporal tracking (Type 6/7).

### Why it matters
History strategy is a business decision with technical implications. The wrong SCD choice destroys historical accuracy or creates query complexity that breaks BI tools.

### SCD Type Comparison

| Type | What It Does | Use When | Risk |
|------|-------------|----------|------|
| **Type 0** | Never changes | True reference data (country codes) | Ignores legitimate changes |
| **Type 1** | Overwrite (no history) | Corrections, non-material attribute changes | Loses history; backfills may corrupt |
| **Type 2** | Add new row with version | Material attribute changes needing history | Query complexity; row explosion |
| **Type 3** | Add column (prev + current) | Two-state comparison only | Doesn't scale beyond 2 states |
| **Type 4** | Separate history table | Fast current-state + full history | Two-table joins required |
| **Type 6** | Type 1+2+3 combined | "Best of all" — current + history + column for current value | Most complex; high maintenance |

### SCD Type 2 — Full Implementation

```sql
-- SCD Type 2: Add new row for each change
CREATE TABLE dim_customer (
    customer_sk    BIGINT NOT NULL,       -- surrogate key (technical)
    customer_bk    VARCHAR(50) NOT NULL,  -- business key (natural)
    
    -- Tracked attributes (trigger new row on change)
    customer_name  VARCHAR(200),
    email          VARCHAR(200),
    tier           VARCHAR(50),
    region         VARCHAR(50),
    
    -- History metadata
    valid_from     TIMESTAMP NOT NULL,
    valid_to       TIMESTAMP NOT NULL,    -- 9999-12-31 for current
    is_current     BOOLEAN NOT NULL,
    
    -- Audit
    _source        VARCHAR(50),
    _loaded_at     TIMESTAMP
);

-- MERGE for SCD Type 2 (close old + insert new)
MERGE INTO dim_customer d
USING (SELECT * FROM staging_customer) s
ON d.customer_bk = s.customer_bk
AND d.is_current = TRUE
WHEN MATCHED AND (
    d.tier    <> s.tier OR
    d.region  <> s.region OR
    d.email   <> s.email
) THEN UPDATE SET
    is_current = FALSE,
    valid_to   = CURRENT_TIMESTAMP
-- INSERT new version via separate step (DB-dependent)
;

-- Insert new versions where change detected
INSERT INTO dim_customer (customer_sk, customer_bk, tier, region, email,
                          valid_from, valid_to, is_current, _loaded_at)
SELECT nextval('customer_sk_seq'), s.customer_bk, s.tier, s.region, s.email,
       CURRENT_TIMESTAMP, TIMESTAMP '9999-12-31', TRUE, CURRENT_TIMESTAMP
FROM staging_customer s
WHERE EXISTS (
    SELECT 1 FROM dim_customer d
    WHERE d.customer_bk = s.customer_bk
    AND d.is_current = FALSE
    AND d.valid_to = CURRENT_TIMESTAMP  -- Just closed above
);
```

### Point-in-Time Join (Critical SCD2 Pattern)

```sql
-- Get customer tier as it was at the time of each order
SELECT
    f.order_id,
    f.order_ts,
    f.total_amount,
    d.tier AS customer_tier_at_order_time
FROM fact_orders f
JOIN dim_customer d
    ON  f.customer_bk  = d.customer_bk
    AND f.order_ts     >= d.valid_from
    AND f.order_ts     <  d.valid_to;
-- This is the correct join — NOT just ON customer_bk = customer_bk
-- without time bounds, you get CURRENT tier applied to HISTORICAL orders
```

### dbt Snapshot (SCD2 via dbt)

```yaml
# snapshots/customer_snapshot.sql
{% snapshot customer_snapshot %}
  {{
    config(
      target_schema='snapshots',
      unique_key='customer_id',
      strategy='check',
      check_cols=['tier', 'region', 'email'],
    )
  }}
  SELECT * FROM {{ source('crm', 'customers') }}
{% endsnapshot %}
```

### Interview Answer (4–6 lines)
"SCD choice is a business decision: Type 1 for corrections and non-material attributes, Type 2 when historical analysis of attribute states matters, Type 6 when you need current values with history. The most important implementation detail for Type 2 is the point-in-time join pattern — joining facts to the dimension version active at the time of the event, not the current version. Getting this wrong applies today's customer tier to historical orders, producing incorrect cohort analysis. I also always ask whether 'history' means what the business believes was true (valid time) or what the system recorded (transaction time) — they diverge for backdated corrections, requiring bitemporal modeling."

---

## 4. Data Vault 2.0

### One-liner
Data Vault 2.0 is a modeling methodology that separates business keys (Hubs), relationships (Links), and descriptive context (Satellites) — optimized for multi-source integration, auditability, and schema change resilience.

### Why it matters
Data Vault solves what dimensional modeling struggles with: integrating dozens of heterogeneous sources with high change rates, team-parallel development, and full audit history. It's the right integration layer architecture before dimensional serving.

### Data Vault Components

```
Hub (H_CUSTOMER):
├── Hash key (HK_CUSTOMER) — MD5/SHA1 of business key
├── Business key (BK_CUSTOMER_ID)
├── Load date (LOAD_DTS)
└── Record source (REC_SRC)

Link (L_ORDER_CUSTOMER):
├── Hash key (HK_ORDER_CUSTOMER)
├── FK: HK_CUSTOMER
├── FK: HK_ORDER
├── Load date (LOAD_DTS)
└── Record source (REC_SRC)

Satellite (S_CUSTOMER_DETAILS):
├── HK_CUSTOMER (FK to Hub)
├── Load date (LOAD_DTS)
├── Load end date (LOAD_END_DTS)  -- for historization
├── Hash diff (HASH_DIFF)          -- detect changes efficiently
├── Business attributes (name, email, tier, ...)
└── Record source (REC_SRC)
```

### Data Vault SQL Patterns

```sql
-- Hub loading (idempotent insert-only)
INSERT INTO h_customer (hk_customer, bk_customer_id, load_dts, rec_src)
SELECT DISTINCT
    MD5(bk_customer_id)::VARCHAR AS hk_customer,
    bk_customer_id,
    CURRENT_TIMESTAMP AS load_dts,
    'crm_system' AS rec_src
FROM staging_customer s
WHERE NOT EXISTS (
    SELECT 1 FROM h_customer h WHERE h.hk_customer = MD5(s.bk_customer_id)::VARCHAR
);

-- Satellite loading (insert new rows on change)
INSERT INTO s_customer_details (hk_customer, load_dts, hash_diff, name, email, tier, rec_src)
SELECT
    MD5(s.bk_customer_id)::VARCHAR,
    CURRENT_TIMESTAMP,
    MD5(CONCAT(s.name, '|', s.email, '|', s.tier))::VARCHAR AS hash_diff,
    s.name, s.email, s.tier,
    'crm_system'
FROM staging_customer s
LEFT JOIN s_customer_details sat
    ON sat.hk_customer = MD5(s.bk_customer_id)::VARCHAR
    AND sat.load_end_dts IS NULL
WHERE sat.hash_diff IS NULL
   OR sat.hash_diff <> MD5(CONCAT(s.name, '|', s.email, '|', s.tier))::VARCHAR;
```

### Data Vault vs Dimensional Modeling

| Aspect | Data Vault | Dimensional |
|--------|-----------|-------------|
| **Integration** | ✅ Multi-source, parallel teams | ❌ Hard with many heterogeneous sources |
| **Change resilience** | ✅ Add columns, new sources easily | ❌ Schema changes require model redesign |
| **Audit trail** | ✅ Full history of every change | Depends on SCD strategy |
| **Query simplicity** | ❌ Complex; requires serving layer | ✅ Simple star schema for BI |
| **Team scale** | ✅ Parallel development by domain | Harder to parallelize |
| **BI usability** | ❌ Not directly consumable | ✅ Business-user friendly |

**The right pattern:** Data Vault as integration/raw vault → Information Mart (dimensional) as serving layer. Don't serve directly from Data Vault to BI tools.

### Interview Answer (4–6 lines)
"Data Vault 2.0 separates concerns into Hubs (business keys), Links (relationships), and Satellites (time-variant descriptive attributes). Its core advantage is change resilience and team parallelism — you can add new sources or columns to satellites without redesigning the entire model. I use it as the integration layer when dealing with many heterogeneous source systems with high change rates and strict auditability requirements. The critical nuance: Data Vault is not a consumption model. You must build dimensional information marts on top for BI users. Teams that try to serve analytics directly from Data Vault create query complexity that kills adoption. The hash key and hash diff patterns are what enable idempotent loading and efficient change detection."

---

## 5. Medallion / Lakehouse Architecture

### One-liner
The Medallion architecture organizes data into Bronze (raw), Silver (cleaned/validated), and Gold (business-ready) layers — providing progressive data quality refinement in a lakehouse environment.

### Why it matters
Medallion is the dominant lakehouse pattern. It provides structure without rigidity, separates concerns by quality tier, and enables multiple teams to consume data at the appropriate level of trust.

### Layer Definitions

```
Bronze (Raw Zone):
├── Exact copy of source data
├── Append-only or overwrite by partition
├── No business logic applied
├── Immutable after landing (event immutability)
├── Includes all source columns + audit metadata
├── Tables: bronze.orders_raw, bronze.customers_raw
└── Consumer: pipeline engineers only

Silver (Standardized/Validated Zone):
├── Schema enforced, types cast
├── Deduplicated (using business key + event ordering)
├── Null handling and basic business rules applied
├── SCD2 / history strategy applied for entities
├── Data quality checks gate promotion from bronze
├── Tables: silver.orders, silver.customers
└── Consumer: data engineers, data scientists

Gold (Serving/Curated Zone):
├── Business-modeled (dimensional, wide, aggregated)
├── Domain-specific marts
├── Metric definitions standardized
├── Optimized for consumption (partitioned, clustered)
├── SLA-governed
├── Tables: gold.fact_orders, gold.dim_customer, gold.orders_daily_summary
└── Consumer: BI tools, dashboards, applications
```

### Medallion Implementation Patterns

```python
# Silver deduplication pattern
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Deduplicate: keep latest version per business key
silver_df = (
    bronze_df
    .withColumn("rn", F.row_number().over(
        Window.partitionBy("order_id")
              .orderBy(F.desc("event_ts"), F.desc("_loaded_at"))
    ))
    .filter("rn = 1")
    .drop("rn")
)

# Add audit columns
silver_df = silver_df.withColumn("_silver_loaded_at", F.current_timestamp())

# Write as Delta/Iceberg with MERGE for idempotency
silver_df.createOrReplaceTempView("silver_source")

spark.sql("""
    MERGE INTO silver.orders target
    USING silver_source source
    ON target.order_id = source.order_id
    WHEN MATCHED AND source.event_ts > target.event_ts
        THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
```

### Interview Answer (4–6 lines)
"The Medallion architecture provides progressive data quality refinement: Bronze preserves raw source fidelity (never modify), Silver enforces schema, deduplicates by business key, and applies quality gates, Gold delivers business-modeled, SLA-governed consumption layers. The critical design decisions are: Bronze is immutable (source of truth for replay), Silver gates promotion with data quality checks (bad records quarantined, not silently dropped), and Gold follows domain ownership with explicit grain declarations. The common failure mode is treating Bronze as the public contract — Bronze is a recovery mechanism, not a serving layer. I also add `_loaded_at`, `_source`, and `_quality_score` audit columns through the chain for lineage tracking."

---

## 6. Fact Table Design Patterns

### One-liner
Fact tables capture measurements at a declared grain; design patterns — transaction facts, periodic snapshots, accumulating snapshots, factless facts — each serve different analytical questions.

### Why it matters
Fact table pattern choice determines what business questions can be answered and at what cost. Mixing patterns or grains leads to double-counting, incorrect aggregations, and unsolvable metric inconsistencies.

### Four Fact Table Types

#### 1. Transaction Fact Table
```sql
-- One row per atomic business event (most common)
-- Grain: order line item
fact_orders_line:
  date_key, customer_key, product_key, order_id, order_line_id
  quantity, unit_price, total_amount, discount_amount
-- Use for: revenue analysis, sales volume, line-level reporting
```

#### 2. Periodic Snapshot Fact Table
```sql
-- One row per entity per time period (state at end of period)
-- Grain: account + month
fact_account_monthly_snapshot:
  month_key, account_key, customer_key
  balance_eom, credit_limit, utilization_rate
-- Use for: balance sheet, account status at period end
-- Gotcha: balance is SEMI-ADDITIVE — sum across accounts OK, sum across time NOT OK
```

#### 3. Accumulating Snapshot Fact Table
```sql
-- One row per lifecycle instance; row UPDATED as process advances
-- Grain: one row per claim/application/order
fact_claim_lifecycle:
  claim_key,
  submitted_date_key, reviewed_date_key, approved_date_key, paid_date_key,
  submitted_to_reviewed_days, reviewed_to_approved_days, total_cycle_days,
  claim_amount, approved_amount
-- Use for: process analysis, SLA measurement, pipeline velocity
-- Note: rows get UPDATE SET when later milestone dates fill in
```

#### 4. Factless Fact Table
```sql
-- No measures; captures existence of relationship or coverage
-- Grain: student + class + enrollment_date
fact_enrollment:
  date_key, student_key, course_key, section_key
  -- No measure columns!
-- Use for: "which students are enrolled in at least one course?"
-- Pattern: LEFT JOIN from dimension to detect what's NOT in the fact
```

### Grain Enforcement in SQL

```sql
-- Detect grain violations (duplicate primary grain)
SELECT order_id, line_id, COUNT(*) as cnt
FROM fact_orders
GROUP BY order_id, line_id
HAVING COUNT(*) > 1;

-- Deduplication before load
WITH ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY order_id, line_id
               ORDER BY event_ts DESC, _loaded_at DESC
           ) AS rn
    FROM staging_orders
)
SELECT * FROM ranked WHERE rn = 1;
```

### Interview Answer (4–6 lines)
"The most important step in fact table design is declaring and protecting the grain. Once grain is clear, measure additivity follows: additive measures sum across all dimensions, semi-additive across some (account balance can't sum over time), non-additive measures like rates must be derived from additive components. I choose fact type based on the business question: transaction facts for event-level analysis, periodic snapshots for period-end state, accumulating snapshots for lifecycle/pipeline velocity, and factless facts for coverage and eligibility analysis. The most dangerous mistake is mixing grains in one fact table — order-level and payment-level measures in the same table creates unresolvable double-counting problems."

---

## 7. Dimension Design Patterns

### One-liner
Dimensions provide the descriptive context for fact measurements — advanced patterns like conformed dimensions, role-playing dimensions, bridge tables, and junk dimensions handle real-world modeling complexity.

### Why it matters
Dimension design quality determines metric consistency and cross-domain analysis capability. Poor dimension design is the leading cause of "why don't these two reports agree?" problems.

### Conformed Dimensions

```
Conformed dimension = same dimension shared across multiple fact tables

Enterprise-wide dim_date, dim_customer, dim_product:
├── fact_orders uses dim_customer (customer_key)
├── fact_support_tickets uses dim_customer (same customer_key)
├── fact_campaigns uses dim_customer (same customer_key)
└── Result: consistent customer-level analysis across all domains

Without conformance:
├── Marketing "customer" ≠ Finance "customer" ≠ Support "customer"
└── Cannot answer: "which customers ordered AND opened a support ticket?"
```

### Role-Playing Dimensions

```sql
-- Same physical dimension used in different semantic roles
-- dim_date is reused as order_date, ship_date, delivery_date

SELECT
    o.order_id,
    order_d.calendar_date AS order_date,
    ship_d.calendar_date  AS ship_date,
    deliv_d.calendar_date AS delivery_date,
    DATEDIFF(day, order_d.calendar_date, deliv_d.calendar_date) AS cycle_days
FROM fact_orders o
JOIN dim_date order_d ON o.order_date_key = order_d.date_key
JOIN dim_date ship_d  ON o.ship_date_key  = ship_d.date_key
JOIN dim_date deliv_d ON o.delivery_date_key = deliv_d.date_key;
```

### Bridge Table (Many-to-Many)

```sql
-- Customer can belong to multiple segments
-- Segment can contain multiple customers

bridge_customer_segment:
  customer_key, segment_key, allocation_factor  -- weighting for double-count prevention

-- Query with bridge:
SELECT
    s.segment_name,
    SUM(f.revenue * b.allocation_factor) AS allocated_revenue
FROM fact_orders f
JOIN bridge_customer_segment b ON f.customer_key = b.customer_key
JOIN dim_segment s ON b.segment_key = s.segment_key
GROUP BY s.segment_name;
-- allocation_factor prevents double-counting customer revenue across segments
```

### Junk Dimension

```sql
-- Consolidate low-cardinality operational flags into one dimension
-- Instead of 5 flag columns on fact table (exploding dim count):
CREATE TABLE dim_order_flags (
    flag_key         INT PRIMARY KEY,
    is_rush_order    BOOLEAN,  -- 2 values
    is_gift_wrap     BOOLEAN,  -- 2 values
    is_returns_prot  BOOLEAN,  -- 2 values
    payment_method   VARCHAR(20),  -- 5 values
    promo_applied    BOOLEAN   -- 2 values
    -- Total combinations: 2x2x2x5x2 = 160 rows in junk dim
);
-- Removes 5 flag columns from fact table → cleaner fact grain
```

### Interview Answer (4–6 lines)
"Conformed dimensions are the infrastructure for cross-domain analytics — when `dim_customer` is shared across all fact tables, you can analyze customer behavior across orders, support, and marketing without joining to three different customer definitions. Role-playing dimensions let one physical dimension serve multiple semantic roles — `dim_date` appears as order date, ship date, and delivery date with different alias joins. Bridge tables handle many-to-many relationships (customer-to-segment, account-to-owner) with allocation factors to prevent double-counting. Junk dimensions consolidate low-cardinality operational flags into a single dimension, keeping fact tables clean. The underlying principle is: dimension design should serve the business's analytic vocabulary, not mirror the source system's structure."

---

## 8. Entity Resolution & Surrogate Keys

### One-liner
Entity resolution identifies and merges records referring to the same real-world entity across sources; surrogate keys decouple the physical model from source key instability.

### Why it matters
In any multi-source data platform, the same customer appears in 5 CRMs with 5 different IDs. Without entity resolution and stable surrogate keys, joins are broken, metrics are wrong, and cross-system analysis is impossible.

### Surrogate Key Design

```sql
-- Surrogate key: system-generated, stable, performance-optimized
-- Business key: natural identifier from source (may change, reuse, or collide)

dim_customer:
  customer_sk  BIGINT GENERATED ALWAYS AS IDENTITY,  -- surrogate key
  customer_bk  VARCHAR(100),                          -- business key (source ID)
  source       VARCHAR(50),                           -- which source system
  ...

-- Why surrogate keys matter:
-- 1. Source keys can be reused (deleted customer ID reused for new customer)
-- 2. Source keys may change (SSN, email used as key in old systems)
-- 3. Integer surrogate keys join faster than long string natural keys
-- 4. History (SCD2) requires stable key across versions
```

### Hash Keys (Data Vault Pattern)

```sql
-- Hash key: deterministic surrogate using MD5/SHA1 of business key
-- Advantage: idempotent — no need for sequence coordination across parallel loads

CAST(MD5(UPPER(TRIM(customer_id))) AS VARCHAR(32)) AS hk_customer

-- Multi-key hash (combine source + natural key to prevent cross-source collision)
CAST(MD5(CONCAT(UPPER(TRIM(rec_src)), '|', UPPER(TRIM(customer_id)))) AS VARCHAR(32))
```

### Hash Diff (Change Detection)

```sql
-- Hash diff: fingerprint of tracked attribute values
-- Avoids row-by-row comparison; detects changes efficiently

CAST(MD5(CONCAT(
    COALESCE(customer_name, ''), '|',
    COALESCE(email, ''), '|',
    COALESCE(tier, '')
)) AS VARCHAR(32)) AS hash_diff

-- Load logic: only insert satellite row if hash_diff changed
INSERT INTO satellite WHERE hash_diff <> current_hash_diff
```

### Interview Answer (4–6 lines)
"Surrogate keys are essential for dimensional models with history — they're stable identifiers that outlive source key changes, reuse, or merges. In Data Vault, I use hash keys computed deterministically from business keys, which enables parallel team loads without sequence coordination. The hash diff pattern computes a fingerprint of tracked attributes to detect changes efficiently without column-by-column comparison. Entity resolution is the harder problem: when a customer exists in three source systems with different IDs, I build a resolution layer that establishes a golden record with survivorship rules (most recent, most complete, highest-confidence source). The golden `master_customer_key` becomes the surrogate key across all fact tables."

---

## 9. Bitemporal Modeling

### One-liner
Bitemporal modeling tracks two independent time axes — valid time (when something was true in the real world) and transaction time (when it was recorded in the system) — enabling accurate historical reconstruction and backdated corrections.

### Why it matters
SCD Type 2 only tracks transaction time (when recorded). Bitemporal modeling is needed when business events are backdated — a contract signed Jan 1 but entered Feb 1, or a correction applied after the fact. Without bitemporal, corrections corrupt historical analysis.

### Two Time Dimensions

```
Valid Time (VT): When was this TRUE in the business world?
    └── Customer moved to London on Jan 1, 2024

Transaction Time (TT): When was this RECORDED in the system?
    └── System updated on Feb 15, 2024 (15-day delay)

SCD Type 2:         Only tracks Transaction Time
                    → Jan 15 reports show customer in London
                    → Jan 1-14 reports incorrect (shows old location)

Bitemporal:         Tracks BOTH
                    → Can reconstruct "what did we know on Jan 5?"
                    → AND "what was actually true on Jan 5?"
```

### Bitemporal Table Structure

```sql
CREATE TABLE customer_bitemporal (
    customer_bk       VARCHAR(100),
    
    -- Business attributes
    customer_name     VARCHAR(200),
    region            VARCHAR(50),
    tier              VARCHAR(50),
    
    -- Valid time (business reality period)
    valid_from        TIMESTAMP NOT NULL,
    valid_to          TIMESTAMP NOT NULL DEFAULT '9999-12-31',
    
    -- Transaction time (system recording period)
    transaction_from  TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    transaction_to    TIMESTAMP NOT NULL DEFAULT '9999-12-31',
    
    PRIMARY KEY (customer_bk, valid_from, transaction_from)
);

-- Query: "What did we know about customer on Feb 1, for valid period Jan 15?"
SELECT * FROM customer_bitemporal
WHERE customer_bk = '12345'
AND valid_from <= '2024-01-15' AND valid_to > '2024-01-15'   -- Valid time filter
AND transaction_from <= '2024-02-01' AND transaction_to > '2024-02-01';  -- TT filter
```

### Interview Answer (4–6 lines)
"Bitemporal modeling is needed when two questions must be answered independently: 'what was true in the business world on date X?' (valid time) and 'what did our system record as of date Y?' (transaction time). SCD Type 2 only captures transaction time — when the system was updated. If a contract was backdated to January 1 but entered on February 15, SCD2 reports incorrectly for January. Bitemporal adds both axes: valid_from/valid_to for business reality and transaction_from/transaction_to for system recording time. It's heavier to implement and query, so I apply it selectively to entities where backdated corrections or regulatory restatement requirements make it necessary — typically financial positions, legal contracts, and compliance records."

---

## 10. File Formats — Parquet, ORC, Avro

### One-liner
Parquet and ORC are columnar formats optimized for analytical reads; Avro is row-oriented and optimized for event transport and schema evolution — each is the right tool for a different use case.

### Why it matters
File format choice determines query cost (bytes scanned), compression ratio, schema evolution capabilities, and engine compatibility. The wrong format for analytics can cost 100x more in Athena and 10x slower in Spark.

### Format Deep Dive

#### Apache Parquet

```
Parquet Internal Layout:
├── File Header
├── Row Group 1 (128MB default)
│   ├── Column Chunk: order_id (INT64, snappy compressed)
│   │   ├── Data Page 1 (8KB - 1MB)
│   │   └── Dictionary Page (low-cardinality encoded)
│   ├── Column Chunk: amount (DOUBLE, plain)
│   └── Column Chunk: customer_id (INT64, delta encoding)
├── Row Group 2 ...
└── File Footer (schema, row group offsets, column statistics)
    ├── min/max per column per row group
    └── null count per column per row group

Key capabilities:
├── Columnar: skip entire column chunks not in SELECT
├── Row group stats: skip row groups that fail min/max predicates
├── Dictionary encoding: excellent for low-cardinality columns
└── Nested types: supports MAP, ARRAY, STRUCT natively
```

#### Apache ORC

```
ORC advantages over Parquet:
├── Better built-in indexes (Bloom filter, min/max, row count)
├── ACID support in Hive/Hudi
├── Generally competitive or faster in Hive ecosystem

ORC disadvantages:
├── Less universal engine support than Parquet
└── Less common outside Hive/Hudi ecosystem
```

#### Apache Avro

```
Avro characteristics:
├── Row-oriented (reads entire row together)
├── Schema embedded in file (self-describing)
├── Excellent schema evolution: additive changes backward compatible
├── Compact binary serialization for streaming
└── Strong in Kafka (Confluent Schema Registry)

Use Avro for:
├── Kafka message serialization
├── Event log streams where rows are consumed whole
├── Systems requiring schema evolution contracts
└── Write-heavy, read-by-full-row patterns

Don't use Avro for:
├── Wide analytical tables with selective column access
└── Parquet/ORC are 10-100x more efficient for analytics
```

### Format Selection Matrix

| Use Case | Best Format | Reason |
|----------|-------------|--------|
| Analytical queries (Spark, Athena, Presto) | **Parquet** | Columnar, compression, predicate pushdown |
| Hive/EMR analytical workloads | **ORC** or Parquet | ORC has native Hive optimizations |
| Kafka / event streaming | **Avro** | Row-oriented, schema evolution, compact |
| Data exchange / external sharing | **Parquet** | Universal support across all engines |
| Delta/Iceberg table data files | **Parquet** | Default for both table formats |

### Compression Codec Comparison

| Codec | Ratio | Speed | Use Case |
|-------|-------|-------|----------|
| **Snappy** | Moderate (1.5-2x) | Very fast | Default for Spark/Parquet; balanced |
| **ZSTD** | Good (2-4x) | Fast | Best compression+speed balance |
| **GZIP** | High (3-5x) | Slow | Cold storage; less common in lakes |
| **LZ4** | Low (1.5x) | Fastest | Hot data, speed-critical paths |
| **Uncompressed** | None | N/A | Testing or when downstream decompresses |

### Interview Answer (4–6 lines)
"Parquet is the default analytical file format — columnar layout means only queried columns are read, row group statistics enable predicate pushdown to skip entire row groups without reading data, and compression ratios of 2–10x reduce both storage cost and scan time. Athena charges per byte scanned, so Parquet + Snappy vs plain CSV can reduce query cost by 100x. ORC is competitive and preferred in the Hive ecosystem. Avro is the right choice for streaming event transport — Kafka message serialization, schema registry integration — but it's the wrong format for analytical lake tables where selective column reads are the dominant pattern. The file format distinction is separate from the table format distinction: Delta/Iceberg are metadata layers that sit on top of Parquet files."

---

## 11. Open Table Formats — Delta Lake, Iceberg, Hudi

### One-liner
Open table formats (Delta Lake, Apache Iceberg, Apache Hudi) add ACID transactions, time travel, schema evolution, and upsert/delete semantics to raw file storage — making object storage analytically reliable.

### Why it matters
Without table formats, S3/ADLS is just a file system — no atomic commits, no schema enforcement, no delete semantics. Table formats are what enable production-grade lakehouses.

### Why You Need Table Formats

```
Plain Parquet on S3 → Problems:
├── No atomic commit: partial write visible to readers
├── No DELETE: must rewrite entire partition
├── No UPDATE: complex overwrite logic
├── Schema drift: new source columns break readers silently
├── No snapshot isolation: readers see mid-write state
└── No time travel: cannot query "yesterday's data" after overwrite

Delta/Iceberg/Hudi → Solutions:
├── Atomic commits: transaction log ensures all-or-nothing
├── MERGE with INSERT/UPDATE/DELETE in one operation
├── Schema enforcement + evolution
├── Snapshot isolation: readers see consistent state
└── Time travel: query any historical snapshot
```

### Delta Lake Deep Dive

```python
# Delta Lake: transaction log-based ACID

# Write
df.write.format("delta").mode("overwrite").save("s3://lake/delta/orders/")

# MERGE (upsert + delete)
from delta.tables import DeltaTable

delta_table = DeltaTable.forPath(spark, "s3://lake/delta/orders/")
delta_table.alias("target").merge(
    source_df.alias("source"),
    "target.order_id = source.order_id"
).whenMatchedUpdate(set={"total": "source.total"}) \
 .whenNotMatchedInsertAll() \
 .execute()

# Time travel
df_yesterday = spark.read.format("delta") \
    .option("timestampAsOf", "2024-01-14") \
    .load("s3://lake/delta/orders/")

# Optimize (compaction + Z-ordering)
delta_table.optimize().executeZOrderBy("customer_id")

# Vacuum (clean up old snapshots — irreversible after!)
delta_table.vacuum(retentionHours=168)  # 7 days minimum
```

### Apache Iceberg Deep Dive

```sql
-- Iceberg: snapshot-based metadata tree
-- Best for multi-engine environments

CREATE TABLE prod.db.orders (
    order_id     BIGINT,
    customer_id  BIGINT,
    order_ts     TIMESTAMP,
    total        DECIMAL(12,2)
) USING iceberg
PARTITIONED BY (days(order_ts));  -- Hidden partitioning transform

-- Time travel
SELECT * FROM prod.db.orders
TIMESTAMP AS OF '2024-01-14 00:00:00';

-- Iceberg partition evolution (no data rewrite needed!)
ALTER TABLE prod.db.orders
ADD PARTITION FIELD bucket(16, customer_id);  -- Add partition without rewriting data

-- Schema evolution
ALTER TABLE prod.db.orders ADD COLUMN loyalty_tier STRING;
```

### Apache Hudi Deep Dive

```python
# Hudi: designed for record-level upserts / CDC
# Copy-on-Write vs Merge-on-Read

# Hudi write with UPSERT
(df.write.format("hudi")
    .option("hoodie.table.name", "orders")
    .option("hoodie.datasource.write.operation", "upsert")  # or insert, bulk_insert
    .option("hoodie.datasource.write.recordkey.field", "order_id")
    .option("hoodie.datasource.write.precombine.field", "event_ts")  # resolve duplicates
    .option("hoodie.datasource.write.table.type", "COPY_ON_WRITE")  # or MERGE_ON_READ
    .mode("append")
    .save("s3://lake/hudi/orders/"))
```

**Copy-on-Write vs Merge-on-Read:**

| | Copy-on-Write (CoW) | Merge-on-Read (MoR) |
|---|---|---|
| **Write** | Rewrites entire file on update | Appends delta log file |
| **Read** | Fast (no merge at read) | Slower (merge deltas at read) |
| **Compaction** | Not needed | Required (merge delta logs periodically) |
| **Use when** | Read-heavy, infrequent updates | Write-heavy, frequent updates |

### Format Selection Guide

```
Choose Delta Lake when:
  ✅ Databricks-centric environment (native integration)
  ✅ Strong Spark ecosystem
  ✅ Simplest mental model (transaction log = list of JSON files)

Choose Apache Iceberg when:
  ✅ Multi-engine access (Spark + Trino + Flink + Athena)
  ✅ Need best partition evolution support
  ✅ AWS-centric (Athena native Iceberg support)
  ✅ Open architecture priority

Choose Apache Hudi when:
  ✅ CDC ingestion with heavy record-level upserts
  ✅ Near-real-time updates are dominant pattern
  ✅ AWS EMR environment (Hudi native on EMR)
```

### Interview Answer (4–6 lines)
"Delta Lake, Iceberg, and Hudi all solve the same core problem — adding ACID semantics and table management to raw object storage — but have different design philosophies. Delta uses a transaction log (ordered JSON log files + Parquet checkpoints), Iceberg uses a snapshot metadata tree with hidden partitioning, and Hudi is optimized for record-level upserts with its copy-on-write vs merge-on-read duality. My default for AWS multi-engine environments is Iceberg — native Athena support, best partition evolution without data rewrite, and the widest engine compatibility. For Databricks-centric environments, Delta Lake is the obvious choice. Hudi excels when CDC ingestion with frequent row-level updates is the dominant write pattern. I always emphasize: regular OPTIMIZE/compaction and VACUUM are operational requirements, not optional — without them, small files and stale snapshots degrade performance over time."

---

## 12. Partitioning, Clustering & File Sizing

### One-liner
Partitioning eliminates file-group scans at query time; clustering/Z-ordering enables secondary predicate pushdown within partitions; file sizing controls metadata overhead and scan parallelism.

### Why it matters
Partitioning is the single highest-impact query performance lever in lake environments. Wrong partitioning (especially over-partitioning) is the most common self-inflicted performance problem.

### Partitioning Strategy

```python
# ✅ GOOD: Partition by common query filter, controlled cardinality
df.write \
    .partitionBy("dt", "region") \
    .format("parquet") \
    .save(path)
# Queries filtering by dt or dt+region prune all non-matching partitions

# ❌ BAD: Over-partitioning — too many tiny partitions
df.write \
    .partitionBy("dt", "region", "product_category", "user_id") \
    .format("parquet") \
    .save(path)
# Millions of partitions → millions of tiny files → metadata explosion

# ❌ BAD: Partition by a column rarely used in WHERE clause
df.write.partitionBy("payment_method").save(path)
# Partitioning only helps if queries filter on that column
```

**Partition design rules:**
- Partition on the **primary temporal filter** (dt, event_date, load_date)
- Partition on **low-cardinality categorical** filters that queries commonly use (region, source_system)
- Never partition on **high-cardinality columns** (user_id, order_id, timestamp with seconds)
- Target **≥10 files per partition** after all partition combinations

### File Sizing Guidance

```
File size targets:
├── Optimal for Spark/Athena/Trino: 128MB – 1GB per file
├── Too small (< 10MB): metadata overhead dominates; thousands of LIST operations
├── Too large (> 2GB): poor parallelism; all-or-nothing retry if task fails
└── After streaming ingest: run compaction to merge small files periodically

Compaction in Delta Lake:
delta_table.optimize().executeCompaction()  # Merge small files

Compaction in Iceberg:
spark.sql("CALL prod.system.rewrite_data_files('db.orders')")

Compaction in Hudi:
# Hudi MoR requires explicit compaction to merge delta logs
```

### Clustering & Z-Order

```sql
-- Delta Lake Z-ORDER: co-locate related rows for secondary predicate pushdown
-- After partitioning by dt, Z-order by customer_id and product_id
OPTIMIZE delta.`s3://lake/orders/`
ZORDER BY (customer_id, product_id);

-- Iceberg sort order (equivalent)
ALTER TABLE prod.db.orders
WRITE ORDERED BY customer_id, product_id;

-- When to use Z-ORDER/clustering:
-- Queries filter by customer_id OR product_id frequently after date partition
-- Example: "find all orders for customer 12345 in last 30 days"
-- Without Z-order: scan all files in 30 partitions
-- With Z-order: skip most files because customer data is co-located
```

### Iceberg Hidden Partitioning

```sql
-- Hidden partition transforms: Iceberg abstracts partition strategy from users
PARTITIONED BY (
    days(order_ts),          -- Derived from timestamp column
    bucket(16, customer_id)  -- Hash bucket for even distribution
)

-- User queries don't need to know the partition scheme
SELECT * FROM orders WHERE order_ts >= '2024-01-01';
-- Iceberg translates predicate to partition filter automatically

-- Partition evolution without data rewrite
ALTER TABLE orders ADD PARTITION FIELD months(order_ts);
-- Old data keeps old partition; new data uses new partition
-- Both coexist transparently
```

### Interview Answer (4–6 lines)
"Partitioning is the primary scan-elimination mechanism — a well-designed partition scheme means queries touch only the files matching the WHERE clause, not the full table. The design rule is: partition on the columns most commonly in WHERE clauses with controlled cardinality. Over-partitioning is the most common mistake — partitioning by user_id or full timestamp creates millions of tiny files, causing metadata explosion that hurts even simple queries. For secondary filter columns within partitions, Z-ORDER (Delta) or sort orders (Iceberg) co-locate related rows for additional data skipping. File sizing is a maintenance concern — streaming ingestion creates tiny files that must be periodically compacted. My target is 128MB–1GB per file, with regular OPTIMIZE runs in scheduled maintenance windows."

---

## 13. Schema Evolution & Data Contracts

### One-liner
Schema evolution defines how table schemas change safely over time; data contracts formalize the producer-consumer interface, making changes governed and intentional rather than accidental.

### Why it matters
Schema drift is the #1 silent pipeline breaker. A producer adds a column and downstream jobs crash. Without explicit contracts, schema changes are landmines across the platform.

### Schema Evolution Safety

```python
# Parquet/Delta schema evolution modes

# Safe: additive only (new columns, nullable)
df.write \
    .format("delta") \
    .option("mergeSchema", "true") \  # Adds new columns to existing schema
    .mode("append") \
    .save(path)

# Dangerous: schema overwrite (drops columns, changes types)
df.write \
    .format("delta") \
    .option("overwriteSchema", "true") \  # Destroys existing schema contract
    .mode("overwrite") \
    .save(path)
```

### Schema Change Classification

| Change Type | Safety | Contract Impact |
|-------------|--------|-----------------|
| Add nullable column | ✅ Safe | Backward compatible — old readers unaffected |
| Add NOT NULL column | ❌ Breaking | Old data has null; breaks NOT NULL constraint |
| Rename column | ❌ Breaking | All consumers using old name break |
| Drop column | ❌ Breaking | Consumers expecting column break |
| Change data type (widen) | ✅ Usually safe | INT → BIGINT, DATE → TIMESTAMP |
| Change data type (narrow) | ❌ Breaking | BIGINT → INT risks overflow |
| Change column semantics | ❌ Breaking | Same name, different meaning — silent corruption |

### Data Contracts

```yaml
# Data contract definition (YAML format)
contract:
  name: orders
  owner: data-platform-team
  version: "2.1.0"
  
  schema:
    - name: order_id
      type: BIGINT
      nullable: false
      description: "Unique order identifier"
    - name: customer_id
      type: BIGINT
      nullable: false
    - name: total_amount
      type: DECIMAL(12,2)
      nullable: false
      
  quality:
    - check: order_id IS NOT NULL
    - check: total_amount >= 0
    - check: unique(order_id)
    
  freshness:
    max_delay_minutes: 60
    
  sla:
    availability: "99.9%"
    
  consumers:
    - finance-reporting
    - ml-features-team

# Contract breaking changes require:
# 1. Version bump
# 2. Consumer notification period (deprecation window)
# 3. Migration path documentation
```

### Interview Answer (4–6 lines)
"Schema evolution is a producer-consumer contract problem, not just a storage format feature. I classify changes into additive (safe: new nullable columns) and breaking (unsafe: renames, drops, type narrowing) — and treat them differently in governance. Delta Lake's `mergeSchema` handles additive evolution automatically; breaking changes require versioned tables and migration windows. Data contracts formalize this: producer declares schema, quality SLAs, and freshness expectations; consumers register against a version; breaking changes require a deprecation period. Without contracts, a producer adding a column silently breaks downstream jobs that fail on an unexpected schema. I implement contract validation in dbt tests and CI pipeline checks to catch violations before production."

---

## 14. CDC Data Modeling Patterns

### One-liner
CDC (Change Data Capture) streams row-level INSERT/UPDATE/DELETE operations from source databases; modeling patterns determine how these events are ingested, deduplicated, and merged into the lake.

### Why it matters
CDC is the bridge between OLTP and analytics. Correctly modeling CDC events — handling duplicates, ordering, deletes, and late arrivals — is the difference between reliable replication and subtle data corruption.

### CDC Event Structure

```
Typical CDC event (from Debezium/DMS/Kafka Connect):
{
    "op": "u",              # I=Insert, U=Update, D=Delete, R=Read/snapshot
    "ts_ms": 1704067200000, # Source database timestamp
    "before": {            # State BEFORE change (null for inserts)
        "order_id": 1001, "status": "pending"
    },
    "after": {             # State AFTER change (null for deletes)
        "order_id": 1001, "status": "shipped"
    },
    "source": {
        "table": "orders",
        "lsn": 12345678    # Log sequence number for ordering
    }
}
```

### CDC Landing (Bronze) — Preserve Raw Events

```python
# Bronze: land exactly as received, never modify
# Add metadata columns for processing
bronze_df = (
    cdc_df
    .withColumn("_op", F.col("op"))
    .withColumn("_ts_source", F.col("ts_ms").cast("timestamp"))
    .withColumn("_ts_loaded", F.current_timestamp())
    .withColumn("_lsn", F.col("source.lsn"))
)
```

### CDC to Silver — Merge Pattern

```sql
-- Silver: apply CDC events to produce current-state table
-- Handle: duplicates (retries), out-of-order events, deletes

MERGE INTO silver.orders target
USING (
    -- Deduplicate: take the latest event per key per micro-batch
    SELECT order_id, status, amount, _op, _ts_source, _lsn
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY order_id
                   ORDER BY _lsn DESC, _ts_source DESC  -- LSN is authoritative ordering
               ) AS rn
        FROM bronze.orders_cdc
        WHERE _ts_loaded >= @last_watermark
    ) WHERE rn = 1
) source
ON target.order_id = source.order_id
WHEN MATCHED AND source._op = 'D' THEN DELETE
WHEN MATCHED AND source._op IN ('U', 'R') THEN UPDATE SET
    status = source.status,
    amount = source.amount,
    _updated_at = source._ts_source
WHEN NOT MATCHED AND source._op IN ('I', 'R') THEN INSERT (
    order_id, status, amount, _created_at, _updated_at
) VALUES (
    source.order_id, source.status, source.amount,
    source._ts_source, source._ts_source
);
```

### Common CDC Pitfalls

| Problem | Cause | Solution |
|---------|-------|----------|
| Duplicate events | Retry/at-least-once delivery | Deduplicate by primary key + LSN before merge |
| Out-of-order events | Network, multi-partition CDC | Order by LSN/sequence number, not wall clock |
| Deletes propagated to analytics | Regulatory purge vs business delete | Soft-delete flag vs physical delete; check compliance |
| Schema changes in CDC stream | Source column added/renamed | Schema registry + data contract governance |
| Late-arriving events | CDC lag, replay from old LSN | Watermark with tolerance window; reconciliation job |

### Interview Answer (4–6 lines)
"CDC modeling has three layers: landing (Bronze) which preserves raw events exactly as received including op type (I/U/D) and source LSN; standardized (Silver) which applies a MERGE pattern to maintain current state while handling duplicates and deletes; and optionally a history table preserving the full audit trail. The critical implementation details are: use LSN (log sequence number) for ordering, not wall clock time (network delays make wall clock unreliable); deduplicate by primary key before the MERGE to handle at-least-once delivery retries; and model deletes explicitly — propagating hard deletes to analytics without business review often violates compliance requirements. I use Delta Lake or Iceberg MERGE for the silver layer because plain Parquet has no reliable delete semantics."

---

## 15. Performance Tuning & Anti-Patterns

### One-liner
Modeling and storage layout problems create query performance issues that can't be fixed with compute — the right approach fixes the model, partition strategy, and file layout before throwing hardware at symptoms.

### Why it matters
"Add more compute" is the expensive wrong answer to most lake performance problems. Understanding that performance problems are usually modeling problems wearing SQL clothes separates architects from operators.

### Bottleneck Identification Checklist

```
Query is slow — diagnostic questions:
├── Wrong grain? (fact table at wrong level of detail)
├── Join fan-out? (one-to-many joining inadvertently multiplying rows)
├── Over-partitioned? (millions of tiny files, metadata overhead dominates)
├── Under-partitioned? (full table scan because no partition filter)
├── No clustering? (secondary filter scanning all files within partition)
├── Missing statistics? (query planner making bad cardinality estimates)
├── Data skew? (one partition 100x larger than others → straggler task)
├── Large MERGE on full dimension? (no predicate pruning on merge target)
└── Wide table with few column accesses? (Parquet helps; check compression)
```

### Storage-Level Optimizations

```sql
-- Problem: MERGE scanning all historical partitions
-- BAD: merge without pruning
MERGE INTO fact_orders target
USING staging source ON target.order_id = source.order_id;

-- GOOD: Add predicate to prune merge target (Delta/Iceberg)
MERGE INTO fact_orders target
USING staging source ON target.order_id = source.order_id
    AND target.dt >= CURRENT_DATE - 7  -- Only look at recent partitions
WHEN MATCHED THEN UPDATE ...
WHEN NOT MATCHED THEN INSERT ...;

-- Delta Lake: use replaceWhere for partition-targeted overwrites
spark.sql("""
    INSERT INTO fact_orders
    REPLACE WHERE dt = '2024-01-15'  -- Only rewrites this partition
    SELECT * FROM staging WHERE dt = '2024-01-15'
""")
```

### Anti-Pattern Catalog

| Anti-Pattern | Why It's Bad | Fix |
|-------------|-------------|-----|
| Mixing grains in one fact | Unresolvable double-counting | Separate fact tables by grain |
| Raw tables as public contracts | Brittle — upstream changes break consumers | Define semantic layer contracts |
| Type 2 SCD everywhere | Unnecessary complexity for non-material attributes | Use Type 1 for corrections |
| JSON everywhere in lake | Expensive full scans; no column pruning | Flatten to typed columns; keep raw for replay |
| Full refresh instead of incremental | 100x compute waste | Incremental with watermarks + MERGE |
| Partition by user_id | Millions of tiny files | Partition by date; cluster by user_id |
| No grain test on fact tables | Silent data duplication | dbt unique test on grain columns |
| Wide tables shared across teams | Metric inconsistency; schema explosion | Separate serving layers per domain |
| Source system IDs as surrogate keys | Key reuse/changes break joins | Generate stable surrogate keys |
| No delete semantics designed | Compliance failures; stale data | Soft delete flag + GDPR purge path |

### Interview Answer (4–6 lines)
"Most query performance problems in data lakes are modeling and layout problems, not compute problems. My diagnostic starts with the grain: does the fact table have the right granularity, and is there a duplicate grain test? Then partition strategy: is the dominant WHERE clause filter matched to a partition column at the right cardinality? Then file layout: are files large enough (128MB-1GB) and are secondary filter columns Z-ordered? Only after fixing those do I look at compute tuning. The phrase I use is: 'performance problems are often modeling problems wearing SQL clothes' — adding more Spark executors to a misconfigured MERGE or a join-fanout bug doesn't fix the architecture."

---

## 16. Modeling Scenarios & Interview Positioning

### System Design: Customer 360 Model

```
Scenario: Build customer 360 from 12 source systems

1. Clarify use cases:
   ├── Marketing segmentation? → Need current state + behavior history
   ├── Finance/legal reporting? → Need bitemporal, audit trail
   └── Support operations? → Need ticket + interaction history

2. Identity resolution:
   ├── Source IDs: crm_id, erp_id, email, phone, loyalty_card
   ├── Resolution rules: exact match on email → same master customer
   ├── Confidence score for probabilistic matches
   └── Survivorship: most recent, most complete, highest-trust source

3. Layered architecture:
   Bronze → source-specific raw (unchanged)
   Silver → standardized customer entity per source
   Golden → mastered customer_master with resolved identity
   Gold   → customer_360 mart + segmentation tables

4. History strategy:
   ├── SCD Type 2 for tier, segment, region (material changes)
   ├── Type 1 for corrective attribute updates
   └── Bitemporal for legal/compliance records

5. Governance:
   ├── PII zone separation (email, phone, SSN in masked layer)
   ├── RBAC: analytics team sees anonymized; compliance sees full
   └── GDPR erasure path: delete PII; preserve anonymized behavior
```

### System Design: Orders + Payments + Refunds Model

```
Key insight: SEPARATE GRAINS require separate fact tables

fact_order_lines     (grain: order_id + line_id)
   └── measures: quantity, unit_price, total, discount_amount

fact_payments        (grain: payment_id)
   └── measures: payment_amount, payment_date, payment_method

fact_refunds         (grain: refund_id, linked to payment_id)
   └── measures: refund_amount, refund_date, refund_reason

Conformed dimensions: dim_customer, dim_product, dim_date, dim_channel

Revenue reporting complexity:
├── Booked revenue: order date
├── Collected revenue: payment settlement date
├── Net revenue: collected minus refunds
├── Recognized revenue: accrual date (accounting)
└── Same order → 4 different analytic grains
```

### Quick Interview Answer Templates

**"How do you choose between dimensional modeling and Data Vault?"**
> "Dimensional for BI-centric consumption where star schema simplicity and metric consistency matter. Data Vault for enterprise integration where I have many heterogeneous sources, high change rates, parallel team development, and strict auditability requirements. Critically, these are complementary: Data Vault as the integration layer, dimensional marts as the serving layer. The mistake is treating Data Vault as the final consumption model — BI users can't easily query it."

**"Star schema is outdated in modern lakehouses — agree or disagree?"**
> "Disagree. Storage changed — columnar engines, cheap object storage, no VACUUM needed. But consumption patterns haven't: business users still need intuitive, consistently-defined metrics with dimensional slicing. A `fact_orders` joined to `dim_customer` and `dim_date` is the same star whether it's in Snowflake or Delta Lake on S3. The star schema is not about storage constraints — it's about semantic simplicity for consumers."

**"Why are wide tables dangerous?"**
> "Wide tables duplicate business logic across columns, create schema sprawl, make lineage opaque, cause metric drift when different teams compute the 'same' measure differently, and require expensive full-table recomputation when business definitions change. They're acceptable for narrow, team-owned use cases. They become dangerous when shared across teams without governance — the platform ends up with 40 different 'revenue' columns no one can explain."

### Principal-Level Interview Soundbites

- *"Grain first, always."*
- *"Model for semantics and access patterns, not source convenience."*
- *"Separate integration models from consumption models."*
- *"History strategy is a business decision disguised as a technical one."*
- *"Conformance beats local optimization."*
- *"Most data platform pain comes from weak modeling, not weak SQL."*
- *"Performance problems are often modeling problems wearing SQL clothes."*
- *"File format vs table format: Parquet is how you store bytes; Delta/Iceberg is how you manage tables."*

---

*Document complete. 16 topics. Senior/Architect/Staff level. Interview + production ready.*
