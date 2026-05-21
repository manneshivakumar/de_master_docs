# dbt (data build tool) — Master Reference
> Senior/Architect Level | Interview + Real-World Ready | Single Source of Truth

**Domains Covered:** dbt Architecture, Models & Materializations, Incremental Strategies, Snapshots, Tests, Macros, Orchestration Integration, dbt Mesh, Semantic Layer

---

## Table of Contents

1. [dbt Architecture & How It Works](#1-dbt-architecture--how-it-works)
2. [dbt Models & Materializations](#2-dbt-models--materializations)
3. [Incremental Models](#3-incremental-models)
4. [dbt Seeds & Snapshots (SCD Type 2)](#4-dbt-seeds--snapshots)
5. [dbt Tests](#5-dbt-tests)
6. [dbt Sources & Source Freshness](#6-dbt-sources--source-freshness)
7. [dbt Macros & Jinja Templating](#7-dbt-macros--jinja-templating)
8. [dbt Packages & Cross-project Dependencies](#8-dbt-packages--cross-project-dependencies)
9. [dbt Exposures & Auto-Documentation](#9-dbt-exposures--auto-documentation)
10. [dbt Lineage & DAG](#10-dbt-lineage--dag)
11. [dbt + Airflow Integration](#11-dbt--airflow-integration)
12. [dbt + Databricks Integration](#12-dbt--databricks-integration)
13. [dbt Semantic Layer](#13-dbt-semantic-layer)
14. [dbt Best Practices](#14-dbt-best-practices)
15. [dbt Anti-patterns & Interview Traps](#15-dbt-anti-patterns--interview-traps)
16. [dbt Cloud vs dbt Core](#16-dbt-cloud-vs-dbt-core)

---

## 1. dbt Architecture & How It Works

**One-liner:**
dbt is a SQL-first transformation framework that compiles Jinja-templated SQL models into warehouse-native SQL, runs them against a target warehouse, and manages dependencies, tests, and documentation — it's the T in ELT.

**Why it matters:**
Before dbt, SQL transformations were scattered scripts, ad-hoc views, or opaque stored procedures with no dependency management, testing, or documentation. dbt brings software engineering discipline to analytics: version control, modular models, automated testing, lineage visibility, and reproducible builds. It has become the standard transformation layer in the modern data stack (S3/GCS/ADLS → Airbyte/Fivetran → Warehouse → dbt → BI tool).

**Core Concepts:**
- **ELT vs ETL**: dbt operates in the T phase — data is already loaded into the warehouse; dbt transforms it in-place using warehouse compute, not a separate processing engine
- **Compilation**: dbt compiles Jinja-templated `.sql` files into pure SQL, resolves `ref()` dependencies, and then executes against the warehouse adapter
- **Adapter model**: dbt abstracts over warehouse-specific SQL via adapters (dbt-bigquery, dbt-snowflake, dbt-databricks, dbt-redshift, dbt-postgres); the same model code works across warehouses
- **dbt project structure**: `models/` (transformation logic), `tests/` (singular tests), `macros/` (reusable Jinja), `seeds/` (CSV fixtures), `snapshots/` (SCD history), `analyses/` (ad-hoc SQL), `dbt_project.yml` (project config)
- **Execution flow**: `dbt run` → parse `dbt_project.yml` → resolve DAG via `ref()` graph → compile SQL → execute in topological order → log results to target

**Deep Dive:**
- **`ref()` function**: the most important dbt primitive. `{{ ref('stg_orders') }}` compiles to the fully qualified warehouse object name for the current target environment (`dev.stg_orders` in development, `prod.stg_orders` in production). This is what makes dbt models environment-agnostic and enables automatic DAG construction.
- **Dependency resolution**: dbt builds a full DAG by parsing all `ref()` and `source()` calls across models. `dbt run --select stg_orders+` runs `stg_orders` and all downstream models. `dbt run --select +fct_revenue` runs all upstream models needed by `fct_revenue`. `dbt run --select tag:finance` runs all models tagged `finance`.
- **Target and profiles**: `profiles.yml` defines connection parameters per target (dev, prod, staging). dbt compiles models with the active target's schema prefix, so the same code creates objects in different schemas per environment.
- **Manifest**: `manifest.json` is the compiled artifact capturing the full DAG, model metadata, and test definitions. Used by CI systems, dbt Cloud, and orchestrators to understand project state.
- **dbt Fusion (2025)**: next-generation dbt execution engine with improved compilation speed, better error messages, and native multi-dialect support. In public beta as of mid-2025.

**Example / Use Case:**
```sql
-- models/staging/stg_orders.sql
select
    order_id,
    customer_id,
    order_date::date as order_date,
    status,
    total_amount_cents / 100.0 as total_amount
from {{ source('raw', 'orders') }}
where order_date >= '2020-01-01'
```
```yaml
# models/staging/stg_orders.yml
version: 2
models:
  - name: stg_orders
    description: "Cleaned orders from raw source"
    columns:
      - name: order_id
        tests: [unique, not_null]
```

**Best Practices:**
- Keep models thin and single-purpose — one transformation concern per model
- Always use `ref()` for model dependencies and `source()` for raw tables — never hard-code schema.table
- Organize in layers: `staging/` (1:1 with source tables, clean + rename) → `intermediate/` (joins, business logic) → `marts/` (business-ready facts and dimensions)
- Configure materializations at the folder level in `dbt_project.yml` rather than in every model file

**Common Mistakes / Interview Traps:**
- Hard-coding schema names — breaks when switching environments
- Putting business logic in staging models — staging should be thin, 1:1 with source
- Not using `source()` for raw tables — loses source freshness tracking and lineage
- Mixing orchestration logic with transformation logic — dbt is a transformer, not a scheduler

**Interview Answer (Concise):**
dbt is the transformation layer in the modern data stack — it compiles Jinja-templated SQL against a warehouse, manages dependencies via `ref()`, runs tests, and generates documentation. It brings software engineering practices (version control, testing, modularity, lineage) to SQL transformations. The `ref()` function is central: it resolves model dependencies, enables environment-agnostic builds, and allows dbt to construct a full DAG. I organize dbt projects in staging → intermediate → marts layers, configure materializations at folder level, and treat dbt models as first-class versioned code with CI/CD gates before production deployment.

---

## 2. dbt Models & Materializations

**One-liner:**
A dbt model is a `.sql` file containing a SELECT statement; the materialization determines how dbt persists that result in the warehouse — as a view, table, incremental table, or ephemeral CTE.

**Why it matters:**
Materialization choice determines query performance, storage cost, and pipeline freshness. Choosing view when you need a table creates slow downstream queries. Choosing table everywhere creates unnecessary storage and refresh costs. Getting materialization right is one of the most important dbt architecture decisions.

**Core Concepts:**
- **View**: the model SQL is saved as a warehouse view; no data is stored; every downstream query re-executes the view SQL; cheapest to build (just DDL), slowest to query for complex transformations
- **Table**: the model SQL is executed and results are materialized as a physical table; `DROP TABLE IF EXISTS` then `CREATE TABLE AS SELECT`; expensive to build (scans all data every run), fast to query
- **Incremental**: only processes new/changed rows since the last run; fastest for large datasets; requires careful unique key and predicate logic (covered in Topic 3)
- **Ephemeral**: compiled as a CTE within the consuming model; never written to the warehouse; reduces object sprawl but hurts debuggability (can't query the model directly)
- **Materialized view**: warehouse-native materialized view (Snowflake, BigQuery, Databricks); dbt creates and refreshes it; combines freshness of incremental with simplicity of view; adapter support varies

**Deep Dive:**
- **View trade-off**: great for staging models that are cheap to compute and don't need storage. Bad for models with complex JOINs or aggregations that many downstream consumers query — each consumer re-executes the full view SQL.
- **Table trade-off**: great for marts and gold-layer models that BI tools query heavily. Bad for very large datasets (petabyte-scale) where full refresh is prohibitively expensive — use incremental instead.
- **Ephemeral trade-off**: useful for intermediate cleanup logic you don't want to expose as warehouse objects. Bad when: (a) many models reference the same ephemeral model (SQL duplication), (b) you need to query or debug it directly, (c) it causes the referencing model SQL to become too complex.
- **Decision matrix**:
  - Staging models → **view** (cheap compute, 1:1 source)
  - Heavy intermediate transforms → **table** if expensive, **view** if simple
  - Large fact tables or event logs → **incremental**
  - Reusable logic referenced once → **ephemeral**
  - Gold/mart layer → **table** (BI query performance)

**Example / Use Case:**
```sql
-- models/marts/fct_orders.sql
{{ config(
    materialized='table',
    tags=['finance', 'daily']
) }}

select
    o.order_id,
    o.customer_id,
    o.order_date,
    c.customer_name,
    c.country,
    o.total_amount,
    o.status
from {{ ref('stg_orders') }} o
left join {{ ref('dim_customers') }} c
    on o.customer_id = c.customer_id
```

**Best Practices:**
- Default staging to views, mart/gold to tables, large event tables to incremental
- Set default materializations per directory in `dbt_project.yml` and override per model only when needed
- Prefer table over view for models queried by BI tools — the latency difference is significant at scale
- Avoid ephemeral for models referenced by more than 2-3 other models — it inlines the SQL everywhere, creating maintenance pain

**Common Mistakes / Interview Traps:**
- Making everything incremental — incremental models require careful management; not every model benefits, and incorrect incremental logic is worse than a full refresh
- Making everything a table — wasteful for simple staging models; use views
- Ephemeral in a fan-out pattern — if 10 models reference an ephemeral model, its SQL is duplicated 10 times at compile time, creating a maintenance nightmare and potentially hurting performance

**Interview Answer (Concise):**
dbt's four core materializations reflect a cost/freshness/performance trade-off. Views are cheapest to build but slowest to query — good for staging. Tables are expensive to rebuild but fast to query — good for mart layer. Incremental processes only new rows — good for large event tables where full refresh is too expensive. Ephemeral are CTEs compiled into the consuming model — good for one-off intermediate logic you don't need to expose as a warehouse object. I set materialization defaults at the folder level in `dbt_project.yml` and override per model. The most common mistake I see is applying incremental to every model — incremental requires idempotency logic and unique key management; for most small-to-medium tables, a full table rebuild is simpler and more correct.

---

## 3. Incremental Models

**One-liner:**
Incremental models process only new or changed rows since the last run — enabling efficient transformation of large datasets where full refreshes are too slow or expensive.

**Why it matters:**
For event logs, fact tables, or any large append-heavy dataset, running a full SQL scan on every pipeline execution is prohibitively expensive. Incremental models enable efficient daily/hourly refreshes by identifying and processing only the delta. Getting the incremental logic wrong produces silent data corruption — duplicates, missing updates, or stale historical values.

**Core Concepts:**
- **`is_incremental()` macro**: returns `true` when the model is running in incremental mode (not first run, not `--full-refresh`); used to add a filter that restricts the source query to new rows
- **`unique_key`**: the column(s) that identify a row; used by the `merge` strategy to decide whether to INSERT (new row) or UPDATE (existing row)
- **Incremental strategies**: how dbt processes new rows against the existing table
  - `append`: INSERT only, no dedup — for immutable event logs with naturally unique rows
  - `merge`: MERGE statement using `unique_key` — for mutable records, best for upserts
  - `delete+insert`: DELETE matching rows, then INSERT — for warehouses that don't support efficient MERGE (Redshift, older Spark)
  - `insert_overwrite`: overwrite entire partitions — efficient for partition-aligned event data in BigQuery/Databricks/Spark

**Deep Dive:**
- **Typical incremental pattern**:
```sql
{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='merge'
) }}

select
    order_id,
    customer_id,
    status,
    updated_at
from {{ source('raw', 'orders') }}

{% if is_incremental() %}
    where updated_at > (select max(updated_at) from {{ this }})
{% endif %}
```
- **`{{ this }}`**: dbt macro that refers to the existing incremental table — used to get the watermark (e.g., `max(updated_at)`) to filter the source
- **Late-arriving data problem**: if `updated_at` is unreliable or late-arriving data is possible, the `max(updated_at)` watermark misses rows. Solution: use a lookback buffer — `where updated_at > (select max(updated_at) from {{ this }}) - interval '3 hours'`; or use `insert_overwrite` on date partitions to overwrite entire date windows
- **`--full-refresh` flag**: forces a full table rebuild regardless of `is_incremental()` state. Use when: schema changes require rebuilding, incremental logic has a bug producing incorrect data, historical recalculation is needed
- **Partition pruning alignment**: for `insert_overwrite` strategy, the source filter and the partition column must be aligned — e.g., filter by `event_date` to match a partition on `event_date`. Misalignment causes full table scans.
- **Idempotency**: re-running the same incremental run twice must produce the same result. The `merge` strategy is naturally idempotent if the unique key is correctly defined. `append` is NOT idempotent — re-running produces duplicates.

**Example / Use Case:**
Daily refresh of a 10TB clickstream fact table in BigQuery:
```sql
{{ config(
    materialized='incremental',
    incremental_strategy='insert_overwrite',
    partition_by={'field': 'event_date', 'data_type': 'date'},
    cluster_by=['user_id', 'event_type']
) }}

select
    event_id, user_id, session_id,
    event_type, event_date,
    properties
from {{ source('raw', 'clickstream') }}

{% if is_incremental() %}
    where event_date >= date_sub(current_date(), interval 3 day)
{% endif %}
```
Overwrites the last 3 days of partitions, handling late-arriving events without full table scans.

**Best Practices:**
- Always define `unique_key` when using `merge` — without it, dbt does a full table rebuild
- Use a lookback buffer (reprocess last N hours/days) rather than exact watermark — protects against late-arriving data
- Use `insert_overwrite` for partitioned event tables in BigQuery/Databricks — more efficient than MERGE for partition-aligned writes
- Test incremental logic in dev with `--full-refresh` first to validate correctness before relying on incremental mode
- Monitor for unexpected row count growth — silent duplicate bugs from incremental models are common

**Common Mistakes / Interview Traps:**
- Using `append` on a mutable table — produces duplicates for updated rows (order status changes, etc.)
- Watermark without lookback — misses late-arriving data permanently
- Incremental model without `unique_key` on `merge` strategy — full table replace on every run, defeating the purpose
- Forgetting `--full-refresh` after schema changes — new columns added to the source don't appear in the incremental table until a full refresh
- Not testing with `is_incremental() = false` path — the non-incremental (first-run) path has different behavior and must be tested separately

**Interview Answer (Concise):**
Incremental models process only new or changed rows using the `is_incremental()` macro to filter the source query. The strategy I choose depends on the use case: `merge` with `unique_key` for mutable records (order status updates, customer profiles); `insert_overwrite` for partition-aligned event data (clickstreams, logs); `append` only for truly immutable, naturally unique event streams. The most critical detail is the lookback buffer in the watermark filter — using `max(updated_at) - interval '3 hours'` instead of exact max prevents missing late-arriving records. I always run incremental models with `--full-refresh` first in a dev environment to validate correctness, and I monitor row count growth to catch silent duplicate bugs early.

---

## 4. dbt Seeds & Snapshots

**One-liner:**
Seeds load static CSV files as warehouse tables; Snapshots implement SCD Type 2 history tracking by detecting row-level changes and writing historical versions with effective date ranges.

**Why it matters:**
Seeds solve the "small lookup table" problem cleanly — instead of maintaining SQL INSERT scripts or manual loads, static reference data lives in version-controlled CSVs. Snapshots solve the auditing and historical analysis problem — when a customer changes their status or plan, you need to know what it was at any point in time, not just its current value.

**Core Concepts (Seeds):**
- CSV files placed in `seeds/` directory; `dbt seed` loads them to the warehouse as tables
- Great for: country codes, product category mappings, status code descriptions, test fixtures
- Not for: large datasets, frequently changing data, data with PII (because it's in Git)

**Core Concepts (Snapshots):**
- Snapshots detect row-level changes in a source table and write historical records with `dbt_slt_at` (valid from), `dbt_updated_at`, and `dbt_is_current` columns
- **`timestamp` strategy**: tracks changes based on an `updated_at` column — records are compared by this column; misses changes if `updated_at` doesn't update on every change
- **`check` strategy**: tracks changes by comparing specific column values (`check_cols`) regardless of timestamp; more robust but scans all specified columns on every run

**Deep Dive:**
- **Snapshot output schema**: when a row changes, the old row gets `dbt_valid_to` set to the change timestamp (no longer current), and a new row is inserted with `dbt_valid_from` = change time and `dbt_valid_to = null` (current). This is SCD Type 2 behavior.
- **Snapshot configuration**:
```sql
{% snapshot orders_snapshot %}
{{ config(
    target_schema='snapshots',
    strategy='timestamp',
    unique_key='order_id',
    updated_at='updated_at'
) }}
select * from {{ source('raw', 'orders') }}
{% endsnapshot %}
```
- **Query historical snapshots**: to see what an order's status was on 2024-03-15:
```sql
select * from {{ ref('orders_snapshot') }}
where order_id = 'ORD-001'
  and dbt_valid_from <= '2024-03-15'
  and (dbt_valid_to > '2024-03-15' or dbt_valid_to is null)
```
- **Snapshot vs incremental model**: snapshots are for auditing history of mutable records; incremental models are for efficiently processing large tables. They serve different purposes and are often used together.
- **Handling deletes**: dbt snapshots don't automatically mark deleted rows as "deleted." If a row disappears from the source, the snapshot row stays with `dbt_is_current = true`. Handle deletes by joining to source and setting a delete flag.

**Example / Use Case:**
Tracking customer plan changes for billing:
```sql
{% snapshot customer_plan_snapshot %}
{{ config(
    target_schema='snapshots',
    strategy='check',
    unique_key='customer_id',
    check_cols=['plan_name', 'billing_tier', 'is_active']
) }}
select customer_id, plan_name, billing_tier, is_active, updated_at
from {{ source('crm', 'customers') }}
{% endsnapshot %}
```
When a customer upgrades from `starter` to `pro`, the snapshot creates a new record with `dbt_valid_from = upgrade_timestamp`, enabling accurate MRR calculations for any historical period.

**Best Practices:**
- Use `timestamp` strategy when your source reliably updates `updated_at` on every change; use `check` strategy when update timestamps are unreliable or missing
- Keep snapshot queries simple (no JOINs) — snapshots should capture raw source changes, not transformed data
- Build a downstream model on top of the snapshot that interprets the history (e.g., `int_customer_plan_history`) rather than querying snapshot internals directly in marts
- Don't use seeds for large datasets or frequently changing data — seeds are re-loaded entirely on each `dbt seed` run; use a proper ingestion tool instead

**Common Mistakes / Interview Traps:**
- Confusing snapshots with incremental models — snapshots track history of mutable records (SCD2); incremental models efficiently process large tables. Interviewers frequently probe this distinction.
- Using `timestamp` strategy without validating that `updated_at` always updates — if a direct DB update bypasses the application layer, `updated_at` may not change, and the change is silently missed by the snapshot
- Querying snapshot tables directly in marts — exposes internal snapshot columns (`dbt_valid_from`, `dbt_valid_to`) to downstream consumers; wrap in an intermediate model

**Interview Answer (Concise):**
Seeds load small, static CSV files (lookup tables, test fixtures) as warehouse tables — they live in Git and are loaded with `dbt seed`. Snapshots implement SCD Type 2 history by detecting row-level changes using either a timestamp strategy (compares `updated_at`) or a check strategy (compares specific column values). When a row changes, the snapshot preserves the old version with a `dbt_valid_to` timestamp and inserts the new version with `dbt_valid_from` = change time. This enables point-in-time historical queries — "what was this customer's plan on March 15?" The key distinction from incremental models: incremental models process new rows efficiently; snapshots track the history of changes to existing rows.

---

## 5. dbt Tests

**One-liner:**
dbt tests are automated assertions that validate data quality and correctness — running after each `dbt build` to catch upstream data issues before they propagate to consumers.

**Why it matters:**
Without tests, data quality issues are discovered by business users or analysts after they've already corrupted downstream models and dashboards. dbt tests run as part of the pipeline, catching issues at the source or early in the transformation chain where they're cheapest to fix. Tests also serve as executable documentation of data contracts.

**Core Concepts:**
- **Generic tests**: built-in tests applied via YAML configuration — `not_null`, `unique`, `accepted_values`, `relationships` (referential integrity)
- **Singular tests**: custom SQL assertions in `tests/` directory — the test passes if the query returns 0 rows (rows returned = failures)
- **Unit tests** (dbt v1.8+): test model logic with mocked inputs and expected outputs; test the transformation logic independently of real data
- **Test severity**: `warn` (logs warning but pipeline continues) vs `error` (fails the dbt run); configure per test
- **Test coverage**: test at the right layer — source tests verify raw data, staging tests verify cleaning logic, mart tests verify business logic

**Deep Dive:**
- **Generic test YAML**:
```yaml
models:
  - name: fct_orders
    columns:
      - name: order_id
        tests:
          - unique
          - not_null
      - name: status
        tests:
          - accepted_values:
              values: ['pending', 'shipped', 'delivered', 'cancelled']
      - name: customer_id
        tests:
          - relationships:
              to: ref('dim_customers')
              field: customer_id
```
- **Singular test example** (custom SQL assertion):
```sql
-- tests/assert_revenue_positive.sql
-- Fails if any completed order has negative revenue
select order_id
from {{ ref('fct_orders') }}
where status = 'delivered' and total_amount < 0
```
- **Unit test (dbt v1.8+)**:
```yaml
unit_tests:
  - name: test_order_amount_calculation
    model: fct_orders
    given:
      - input: ref('stg_orders')
        rows:
          - {order_id: 1, amount_cents: 1500, discount_cents: 200}
    expect:
      rows:
        - {order_id: 1, total_amount: 13.00}
```
- **Custom generic test** (reusable assertion):
```sql
-- macros/test_not_negative.sql
{% test not_negative(model, column_name) %}
select {{ column_name }} from {{ model }} where {{ column_name }} < 0
{% endtest %}
```
Then use: `tests: [not_negative]` in YAML.
- **Test strategy by layer**:
  - *Sources*: `not_null` on primary keys, `unique` on IDs, `relationships` for FK constraints, freshness checks
  - *Staging*: validate data types, `accepted_values` for status codes, `not_null` for critical fields
  - *Marts*: business logic assertions, revenue sanity checks, grain validation (one row per customer per day)

**Best Practices:**
- Always test primary keys with `unique` + `not_null` — these are the data contract foundation
- Use `warn` severity for soft business rules, `error` for hard data integrity rules
- Write singular tests for complex business logic that generic tests can't express
- Use unit tests (dbt v1.8+) to test transformation logic in isolation — especially valuable for complex financial calculations
- Don't test everything — prioritize tests on grain definitions, primary keys, and business-critical aggregations; over-testing creates maintenance burden

**Common Mistakes / Interview Traps:**
- Using `not_null` alone for primary key validation — `unique` is equally important; duplicates on a PK are often more damaging than nulls
- Confusing dbt tests with unit tests — traditional dbt tests validate data in the warehouse; unit tests validate transformation logic with mocked inputs (only available from v1.8+)
- No test severity tiering — letting `accepted_values` failures block production deployments for non-critical enumerations creates pipeline instability
- Testing at only one layer — source data can be clean but staging transformation can introduce bugs; test at multiple layers

**Interview Answer (Concise):**
dbt provides three test types: generic tests configured in YAML (not_null, unique, accepted_values, relationships), singular tests as custom SQL assertions (rows returned = failures), and unit tests (v1.8+) that validate transformation logic with mocked inputs. I apply a layered testing strategy: source tests validate raw data integrity, staging tests validate cleaning assumptions, mart tests validate business logic and grain. I always test primary keys with both `unique` and `not_null`, use `error` severity for data integrity violations and `warn` for soft business rules. The most important shift in thinking: tests serve as executable data contracts — when upstream data changes violate a test, you catch it in the pipeline, not after it corrupts a BI dashboard.

---

## 6. dbt Sources & Source Freshness

**One-liner:**
dbt sources define the raw/external tables that dbt models consume, enabling lineage tracking, centralized documentation, and automated freshness monitoring of upstream data.

**Why it matters:**
Without `source()`, dbt models hard-code warehouse object names, breaking lineage graphs and making environment promotion error-prone. Source freshness monitoring adds a data quality gate: if the raw orders table hasn't been updated in 6 hours, you should know before downstream models run and produce stale dashboards.

**Core Concepts:**
- **`source()` function**: `{{ source('raw', 'orders') }}` — compiles to the fully qualified table name for the source, enables lineage tracking, and provides the source documentation hook
- **Source YAML definition**: declares the source database, schema, and tables with descriptions, column definitions, and tests
- **Source freshness**: configured with `loaded_at_field` and `freshness` thresholds; `dbt source freshness` queries the table and alerts if data is older than the threshold
- **Source tests**: the same generic and singular tests available on models can be applied to source tables; catches raw data quality issues before they enter the transformation layer

**Deep Dive:**
```yaml
# models/staging/sources.yml
version: 2
sources:
  - name: raw
    database: prod
    schema: raw_data
    freshness:
      warn_after: {count: 6, period: hour}
      error_after: {count: 12, period: hour}
    loaded_at_field: _ingested_at
    tables:
      - name: orders
        description: "Raw orders from the transactional database"
        freshness:
          warn_after: {count: 2, period: hour}  # override for critical table
        columns:
          - name: order_id
            tests: [unique, not_null]
          - name: status
            tests:
              - accepted_values:
                  values: ['pending', 'shipped', 'delivered', 'cancelled']
```
- **`dbt source freshness`** queries `max(_ingested_at)` and compares to current time. Integrate into CI/CD as a pre-check before running transformations — fail fast if upstream data is stale.
- **Source freshness in practice**: configure `error_after` at the SLA boundary and `warn_after` at 50% of SLA. A warn triggers investigation; an error blocks downstream runs.

**Best Practices:**
- Always define every raw table as a source, never hard-code `raw_data.orders` in model SQL
- Set freshness thresholds based on the upstream pipeline's SLA — if orders are loaded hourly, `warn_after: 2h` is appropriate
- Add `not_null` and `unique` tests on source primary keys — catches ingestion issues at the earliest possible point
- Run `dbt source freshness` as the first step in your pipeline orchestration before `dbt run`

**Common Mistakes / Interview Traps:**
- Not using `source()` at all — hard-coding table names in models makes environment switching brittle and breaks lineage
- Setting freshness thresholds without knowing the upstream pipeline's actual load frequency — false alerts create alert fatigue
- Testing sources and models with identical tests — source tests validate raw data; model tests validate transformations; they serve different purposes

**Interview Answer (Concise):**
dbt sources define the raw tables that transformation models consume via `source()` references, enabling environment-agnostic code, lineage tracking, and freshness monitoring. I define all source tables in YAML with descriptions, column documentation, and data quality tests. Source freshness is configured with `warn_after` and `error_after` thresholds using the `loaded_at_field` — running `dbt source freshness` as the first step in my pipeline catches stale upstream data before it flows through transformations. The key discipline: every raw table used in dbt must be declared as a source, never referenced directly as a schema.table string. This single practice ensures complete lineage and enables `dbt source freshness` to monitor every upstream dependency.

---

## 7. dbt Macros & Jinja Templating

**One-liner:**
dbt macros are reusable Jinja functions that generate SQL — enabling DRY (Don't Repeat Yourself) transformation logic, warehouse-agnostic code, and dynamic query construction.

**Why it matters:**
Without macros, the same business logic (e.g., revenue calculation, date spine generation, hash key computation) is copy-pasted across dozens of models. Macros centralize this logic so it's changed once and updated everywhere. They also enable warehouse-agnostic patterns — the same macro generates slightly different SQL for Snowflake vs BigQuery vs Databricks.

**Core Concepts:**
- **Macros**: Jinja functions defined in `macros/` directory; called with `{{ macro_name(arg1, arg2) }}` in models
- **dbt built-in macros**: `ref()`, `source()`, `config()`, `this`, `is_incremental()`, `run_query()`, `log()`
- **Control flow**: `{% if %}`, `{% for %}`, `{% set %}` — standard Jinja2 syntax
- **Variables**: `{{ var('start_date') }}` reads from `dbt_project.yml` vars or CLI `--vars`; `{{ env_var('WAREHOUSE_ENV') }}` reads environment variables

**Deep Dive:**
- **Custom macro example** (date spine generator):
```sql
-- macros/generate_date_spine.sql
{% macro generate_date_spine(start_date, end_date) %}
    select dateadd(day, seq4(), '{{ start_date }}'::date) as date_day
    from table(generator(rowcount => datediff('day', '{{ start_date }}'::date, '{{ end_date }}'::date) + 1))
{% endmacro %}
```
Usage: `{{ generate_date_spine('2024-01-01', '2024-12-31') }}`

- **Conditional SQL by warehouse adapter**:
```sql
{% macro safe_divide(numerator, denominator) %}
    {% if target.type == 'bigquery' %}
        safe_divide({{ numerator }}, {{ denominator }})
    {% else %}
        case when {{ denominator }} = 0 then null else {{ numerator }} / {{ denominator }} end
    {% endif %}
{% endmacro %}
```

- **Compile-time vs runtime**: Jinja executes at compile time, not runtime. `{% if is_incremental() %}` is evaluated when dbt compiles the SQL; the resulting SQL is what runs in the warehouse. This means no warehouse-side branching — all branching happens at compile time.
- **`run_query()` macro**: executes SQL and returns results at compile time; enables dynamic column lists, configuration lookups, and meta-programming — use sparingly as it adds complexity.

**Best Practices:**
- Use macros for logic used in 3+ places — below that threshold, repetition is clearer than abstraction
- Keep macros simple — complex macros with many branches are hard to debug; if you need complex logic, consider whether it belongs in a model instead
- Document macros with descriptions and argument documentation in YAML
- Avoid macros that generate entire model SQL — this makes the transformation invisible when reading the model file

**Common Mistakes / Interview Traps:**
- Over-using macros — every abstraction has a cognitive cost; junior engineers often over-macro simple patterns
- Macros that contain business logic instead of SQL patterns — business logic belongs in models, not macros
- Forgetting that Jinja runs at compile time, not query time — `{{ run_query() }}` inside a model runs before the model SQL executes in the warehouse
- Using `run_query()` in production models without understanding it fires SQL at compile time, not as part of the model execution

**Interview Answer (Concise):**
dbt macros are Jinja functions that generate SQL at compile time — enabling DRY transformations, warehouse-agnostic code, and dynamic query construction. I use macros for: (1) reusable SQL patterns referenced in 3+ models (date spines, hash keys, surrogate keys), (2) warehouse-specific function abstraction (safe_divide that compiles differently for BigQuery vs Snowflake), and (3) utility macros for common operations (union tables by naming convention, grant permissions post-build). The key mental model: Jinja executes at compile time. What dbt sends to the warehouse is pure SQL — the Jinja templating is resolved before any warehouse execution. I avoid putting business logic in macros — that belongs in models where it's visible and debuggable.

---

## 8. dbt Packages & Cross-project Dependencies

**One-liner:**
dbt packages are reusable collections of models, macros, and tests published to the dbt Hub or Git — enabling teams to share tested utility code rather than rebuilding common patterns from scratch.

**Why it matters:**
Common patterns (date spines, surrogate key generation, audit columns, generic custom tests) are solved problems. dbt packages let teams consume community-tested solutions rather than reinventing them. At scale, dbt Mesh takes this further — enabling cross-team model sharing with governance controls.

**Core Concepts:**
- **`packages.yml`**: defines package dependencies; `dbt deps` installs them
- **Key packages**: `dbt_utils` (date spine, surrogate key, pivot/unpivot), `dbt_audit_helper` (compare model outputs between environments), `dbt_expectations` (Great Expectations-style test macros), `codegen` (generate model YAML from warehouse introspection)
- **dbt Mesh**: multi-project architecture where teams own separate dbt projects that reference each other's public models via cross-project `ref()` — the enterprise answer to scaling dbt across large organizations

**Deep Dive:**
```yaml
# packages.yml
packages:
  - package: dbt-labs/dbt_utils
    version: [">=1.0.0", "<2.0.0"]
  - package: calogica/dbt_expectations
    version: [">=0.10.0"]
  - git: "https://github.com/my-org/dbt-shared-models"
    revision: v2.1.0
```
- **dbt Mesh cross-project ref**: `{{ ref('project_name', 'model_name') }}` — references a model from another dbt project. Requires the producing project to declare the model as `access: public` and define a model `contract` (column types and constraints). This creates a governed API between teams.
- **Access controls in Mesh**: `access: public` (available cross-project), `access: protected` (available within project), `access: private` (available within group only). Groups define ownership boundaries within a project.
- **Model contracts**: when a model declares a contract (column names and data types), dbt validates the compiled SQL output against the contract before deployment. Breaking contract changes require a new model version.

**Best Practices:**
- Pin package versions explicitly — `">=1.0.0", "<2.0.0"` prevents surprise breaking changes from auto-updates
- Use `dbt_utils.generate_surrogate_key(['col1', 'col2'])` instead of writing your own hash key macro — it handles null safety and cross-warehouse compatibility
- In a dbt Mesh setup, require contracts on all `public` models — this is the inter-team SLA and prevents breaking consumers silently
- Use `dbt_audit_helper` in CI to compare production vs development model outputs before promoting changes

**Common Mistakes / Interview Traps:**
- Installing packages without version pinning — `dbt deps` can install breaking major versions automatically
- Using dbt Mesh before establishing good single-project discipline — Mesh adds operational complexity; most teams shouldn't use it until they have >5 teams and >500 models
- Treating public models in dbt Mesh as an internal implementation detail — once a model is public and has consumers, breaking it requires a new version; design for stability

**Interview Answer (Concise):**
dbt packages enable code reuse — `dbt_utils` for surrogate keys and date spines, `dbt_expectations` for advanced data quality tests, `codegen` for scaffolding model YAML. They're installed via `packages.yml` and `dbt deps`. For enterprise multi-team setups, dbt Mesh extends this with cross-project `ref()` — teams own separate dbt projects and publish `public` models with declared contracts that other teams can consume. The governance model: `public` models require contracts (column types and constraints validated at build time), and breaking changes require a new model version. I adopt Mesh only when teams are genuinely independent with different deployment cadences — for most organizations, a well-structured mono-project with clear ownership groups is simpler and easier to operate.

---

## 9. dbt Exposures & Auto-Documentation

**One-liner:**
Exposures declare downstream consumers (dashboards, reports, ML models, APIs) of dbt models in YAML, extending the lineage graph to show the end-to-end data flow from source to business output.

**Why it matters:**
Without exposures, dbt's lineage graph shows source → model dependencies but stops at the mart layer. You can't see which Tableau dashboard depends on `fct_orders`. Exposures close this gap, enabling impact analysis when a model changes: "If I modify `fct_orders`, which dashboards are affected?" This is essential for safe schema evolution in large data platforms.

**Core Concepts:**
- **Exposure YAML**: declares consumers (type: dashboard, notebook, ml_model, application, analysis), owning team, and which dbt models the consumer references
- **Types**: `dashboard`, `notebook`, `analysis`, `ml_model`, `application`
- **Auto-documentation**: `dbt docs generate` produces a static site with the full lineage graph including exposures; `dbt docs serve` serves it locally

**Deep Dive:**
```yaml
# models/exposures.yml
version: 2
exposures:
  - name: revenue_dashboard
    type: dashboard
    maturity: high
    url: https://tableau.company.com/views/RevenueDashboard
    description: "Finance team's daily revenue tracking dashboard"
    owner:
      name: Finance Analytics Team
      email: analytics@company.com
    depends_on:
      - ref('fct_orders')
      - ref('dim_customers')
      - ref('fct_revenue_daily')
```
- **Impact analysis workflow**: when changing `fct_orders`, run `dbt ls --select fct_orders+` to see all models and exposures downstream. `dbt build --select fct_orders+` rebuilds and tests the full impact path. Exposure owners are notified via email/Slack before deployment.
- **Maturity tiers**: `high` maturity exposures (used by executive dashboards, financial reports) should be treated as production contracts — changes require more rigorous testing and stakeholder communication.

**Best Practices:**
- Declare all business-critical dashboards and reports as exposures with owner contact info
- Use `maturity: high` for exposures that drive business decisions — this signals that breaking changes have high blast radius
- Include the exposure URL so lineage graph viewers can click through to the actual dashboard
- Review exposures as part of PR checklist when modifying mart-layer models — check if any `high` maturity exposures are downstream

**Interview Answer (Concise):**
Exposures extend dbt's lineage graph to downstream consumers — dashboards, notebooks, ML models, and applications. By declaring which dbt models each consumer depends on in YAML, the lineage graph becomes end-to-end: source tables → transformation models → business dashboards. This enables impact analysis: when I change `fct_orders`, I can run `dbt ls --select fct_orders+` to see every exposure affected. In practice, I declare all business-critical dashboards as exposures with maturity tiers — `high` maturity exposures have a change management process, while `low` maturity can be updated more freely. Combined with auto-generated documentation, exposures make dbt the single source of truth for data lineage across the entire analytics platform.

---

## 10. dbt Lineage & DAG

**One-liner:**
dbt automatically constructs a directed acyclic graph (DAG) of all model dependencies via `ref()` and `source()` calls — enabling selective model execution, impact analysis, and CI optimization.

**Why it matters:**
In a project with hundreds of models, knowing which models to rebuild when a source changes is critical. dbt's DAG makes this explicit and machine-readable. Selective execution (`--select`, `--exclude`) enables CI pipelines to only rebuild affected models, cutting build times from hours to minutes.

**Core Concepts:**
- **DAG construction**: dbt parses all `ref()` calls to build the dependency graph automatically — no manual specification required
- **Node selection**: `--select model_a+` (downstream), `--select +model_b` (upstream), `--select model_a,model_b` (union), `--select tag:finance` (by tag), `--select path:models/marts` (by directory)
- **State-based selection**: `--select state:modified+` — builds only models that changed since the last production run (requires `manifest.json` from production as comparison baseline)
- **Exposure in DAG**: exposures appear as terminal nodes; `dbt ls --select +exposure:revenue_dashboard` shows all upstream dependencies of a dashboard

**Deep Dive:**
- **CI optimization with state**: pass the production `manifest.json` to CI and use `dbt build --select state:modified+` — only rebuilds models that changed (plus their downstream dependents). Transforms a full 2-hour CI build into a 10-minute incremental one.
- **DAG anti-patterns**: circular dependencies (A → B → A) are caught at compile time with a clear error. Fan-out from a single model to hundreds of consumers creates a bottleneck — if that model changes, everything downstream rebuilds.
- **Visualizing the DAG**: `dbt docs generate && dbt docs serve` — interactive DAG visualization in the browser; filter by model, tag, or exposure.

**Best Practices:**
- Use `--select state:modified+` in CI for incremental builds — the single biggest CI performance improvement in large dbt projects
- Avoid deep DAG chains (>6 levels) — they make debugging and backfills slow; consider materializing intermediate stages as tables to break up the lineage
- Tag models by team, domain, and tier — enables selective builds (`--select tag:finance,tag:daily`)

**Interview Answer (Concise):**
dbt's DAG is automatically constructed from `ref()` and `source()` calls — no manual graph specification required. This enables selective execution: `--select model_a+` rebuilds a model and all downstream dependents; `--select +model_b` rebuilds all upstream dependencies of a model. The most powerful CI optimization is state-based selection: by comparing the current `manifest.json` to the production baseline, `--select state:modified+` rebuilds only changed models and their downstream impact. This typically reduces CI build times from hours to minutes in large projects. I treat the dbt DAG as the authoritative data lineage graph for the transformation layer and extend it to sources and exposures for end-to-end lineage visibility.

---

## 11. dbt + Airflow Integration

**One-liner:**
Orchestrating dbt with Airflow means using Airflow for scheduling, dependencies, and retry logic while delegating SQL transformation execution to dbt — with varying degrees of integration depth depending on the approach.

**Why it matters:**
dbt has no native scheduler — it's a transformation tool, not an orchestrator. Airflow provides the scheduling, dependency management, alerting, and SLA monitoring that production data pipelines require. The integration approach determines how much visibility Airflow has into individual dbt model failures vs. treating dbt as a black box.

**Core Concepts:**
- **BashOperator**: simplest approach — `dbt run --select my_model`; treats dbt run as a black box; only knows pass/fail at the `dbt run` level
- **dbt Cloud API**: trigger dbt Cloud jobs via HTTP API; good if using dbt Cloud managed execution; less ops overhead but requires dbt Cloud subscription
- **Astronomer Cosmos**: open-source library that parses `manifest.json` and creates one Airflow task per dbt model/test — granular visibility, retry at model level, lineage in Airflow graph; current best practice for Airflow + dbt

**Deep Dive:**
- **BashOperator approach**:
```python
dbt_run = BashOperator(
    task_id='dbt_run_fct_orders',
    bash_command='cd /dbt && dbt run --select fct_orders --profiles-dir /dbt/profiles',
)
dbt_test = BashOperator(
    task_id='dbt_test_fct_orders',
    bash_command='cd /dbt && dbt test --select fct_orders --profiles-dir /dbt/profiles',
)
dbt_run >> dbt_test
```
Limitation: if `fct_orders` fails because a model 3 levels upstream failed, the Airflow task `dbt_run_fct_orders` fails but you don't know which specific dbt model caused it without checking logs.

- **Astronomer Cosmos**:
```python
from cosmos import DbtDag, ProjectConfig, ProfileConfig, ExecutionConfig

dbt_dag = DbtDag(
    project_config=ProjectConfig('/dbt'),
    profile_config=ProfileConfig(profile_name='my_profile', target_name='prod'),
    execution_config=ExecutionConfig(dbt_executable_path='/usr/local/bin/dbt'),
    schedule_interval='@daily',
    dag_id='dbt_pipeline',
)
```
Cosmos reads `manifest.json`, creates one Airflow task per dbt model (and one per test), renders the full DAG in Airflow UI, and enables model-level retry. This is the recommended production approach.

- **Trigger patterns**: common pattern is: `source_freshness_check` → `dbt build --select +fct_orders` → `notify_consumers`; using Airflow's dependency management to gate dbt runs on upstream data freshness

**Best Practices:**
- Use Cosmos for production setups — granular task-level observability and retry is worth the setup overhead
- Run `dbt source freshness` as a sensor before `dbt run` to gate on upstream data availability
- Separate `dbt run` from `dbt test` as distinct Airflow tasks — this allows retrying tests without re-running models
- Use Airflow for scheduling/dependencies; let dbt handle parallelism within a run (dbt runs models in parallel based on DAG topology)

**Common Mistakes / Interview Traps:**
- Using a single BashOperator for `dbt build` on 500 models — when it fails, you have no visibility into which model failed; every failure requires log inspection
- Running `dbt run` and `dbt test` in the same Bash command — prevents retry isolation between run and test phases
- Using Airflow to orchestrate individual dbt models via separate BashOperators — this reimplements dbt's own DAG in Airflow; use Cosmos instead to parse dbt's DAG natively

**Interview Answer (Concise):**
dbt integrates with Airflow at three levels of granularity. BashOperator is simplest — call `dbt run` as a command — but treats dbt as a black box with no model-level visibility. dbt Cloud API is good for managed dbt Cloud jobs via HTTP trigger from Airflow. Astronomer Cosmos is the current best practice — it parses `manifest.json` and creates one Airflow task per dbt model, enabling model-level observability, retry, and full lineage visibility in the Airflow graph. In production, I gate dbt runs on `dbt source freshness` checks as an upstream Airflow sensor, separate `dbt run` and `dbt test` as distinct tasks for retry isolation, and use Cosmos to maintain visibility into which specific model fails when a run fails.

---

## 12. dbt + Databricks Integration

**One-liner:**
The `dbt-databricks` adapter runs dbt models against Databricks SQL Warehouses or All-Purpose Clusters, natively materializing to Delta Lake tables with Unity Catalog integration.

**Why it matters:**
Databricks is a dominant lakehouse platform. The `dbt-databricks` adapter enables SQL-based transformations on Delta Lake tables, with native support for Delta-specific optimizations (liquid clustering, partition by, `USING DELTA`), Unity Catalog's three-level namespace (`catalog.schema.table`), and Photon acceleration on SQL Warehouses.

**Core Concepts:**
- **dbt-databricks adapter**: official adapter maintained by Databricks; runs dbt models as SQL against Databricks SQL Warehouses (serverless or provisioned) or legacy All-Purpose clusters via JDBC/ODBC
- **Unity Catalog integration**: configure `catalog` in `dbt_project.yml` or profile to target Unity Catalog; dbt resolves `ref()` to `catalog.schema.model_name` three-level namespace
- **Delta Lake materializations**: dbt tables on Databricks are Delta tables by default; `USING DELTA` is implicit in `dbt-databricks`

**Deep Dive:**
```yaml
# profiles.yml for Databricks
my_profile:
  target: prod
  outputs:
    prod:
      type: databricks
      host: adb-1234567890.azuredatabricks.net
      http_path: /sql/1.0/warehouses/abc123
      token: "{{ env_var('DATABRICKS_TOKEN') }}"
      catalog: prod_catalog
      schema: analytics
      threads: 8
```

```sql
-- Databricks-specific config: liquid clustering
{{ config(
    materialized='table',
    cluster_by=['customer_id', 'order_date'],  -- liquid clustering
    file_format='delta',
    tags=['finance']
) }}
```

- **Photon optimization**: SQL Warehouses with Photon automatically accelerate dbt model SQL for columnar operations — no dbt-level configuration needed, just use SQL Warehouses
- **dbt + Unity Catalog governance**: dbt models write to Unity Catalog tables; column-level tags, row filters, and masking policies applied via Unity Catalog are respected at query time for all downstream consumers including BI tools

**Best Practices:**
- Use Databricks SQL Warehouses (not All-Purpose clusters) for dbt runs — better isolation, auto-scaling, Photon acceleration, and per-query billing
- Set `threads: 8-16` in the Databricks profile — dbt sends SQL in parallel; more threads = faster DAG traversal
- Use liquid clustering instead of static partitioning for mart tables — better performance without partition management overhead
- Run `dbt build` via Airflow or Databricks Workflows, not manually — production runs should be orchestrated

**Interview Answer (Concise):**
The `dbt-databricks` adapter runs dbt transformations against Databricks SQL Warehouses, materializing results as Delta Lake tables in Unity Catalog. The three-level Unity Catalog namespace (`catalog.schema.table`) is natively supported via the `catalog` configuration in the profile — dbt resolves `ref()` to fully qualified Unity Catalog paths. For performance, I use SQL Warehouses (for Photon acceleration and auto-scaling) with 8-16 threads for parallel model execution. I use liquid clustering instead of static partitioning for mart tables, and I integrate `dbt build` into Airflow or Databricks Workflows for production orchestration. The Unity Catalog integration means governance policies (masking, row filters, access controls) applied in Unity Catalog are automatically enforced for all consumers of dbt models.

---

## 13. dbt Semantic Layer

**One-liner:**
The dbt Semantic Layer defines business metrics in YAML (once) and makes them queryable from any integrated BI tool or data application — eliminating metric inconsistency across dashboards and teams.

**Why it matters:**
The "metric inconsistency" problem is endemic in data platforms: Finance calculates revenue one way, Marketing another. The semantic layer defines the single canonical definition of `revenue`, `active_customers`, `churn_rate` in version-controlled YAML. Every BI tool, notebook, and data app queries these definitions via the dbt Semantic Layer API rather than writing their own SQL.

**Core Concepts:**
- **Semantic models**: define the entities, dimensions, measures, and time grains that a metric uses — maps to a dbt model as its data source
- **Metrics**: defined on top of semantic models; specify the calculation type (simple, ratio, cumulative, derived), filters, and time grain options
- **MetricFlow**: the query engine powering the dbt Semantic Layer; accepts metric + dimension + time grain queries and generates optimized SQL
- **Integrations**: Tableau (via connector), Lightdash, Mode, Hex, Python SDK, dbt Cloud CLI

**Deep Dive:**
```yaml
# models/semantic_models/sem_orders.yml
semantic_models:
  - name: orders
    model: ref('fct_orders')
    entities:
      - name: order_id
        type: primary
      - name: customer_id
        type: foreign
    dimensions:
      - name: order_date
        type: time
        type_params:
          time_granularity: day
      - name: country
        type: categorical
    measures:
      - name: order_count
        agg: count
        expr: order_id
      - name: revenue
        agg: sum
        expr: total_amount

metrics:
  - name: total_revenue
    label: "Total Revenue"
    type: simple
    type_params:
      measure: revenue
    filter: |
      {{ Dimension('order_id__status') }} = 'delivered'

  - name: revenue_per_customer
    label: "Revenue per Customer"
    type: ratio
    type_params:
      numerator: revenue
      denominator: customer_count
```

**Best Practices:**
- Define semantic models on mart-layer models (facts and dimensions), not staging models — semantic models should reference stable, tested data
- Use the semantic layer for cross-team shared metrics (revenue, DAU, churn); let individual teams define their own local metrics in their BI tools
- Version-control metric definitions as rigorously as model SQL — a change to the `revenue` metric definition has company-wide impact

**Interview Answer (Concise):**
The dbt Semantic Layer solves metric inconsistency by defining business metrics (revenue, active users, churn rate) once in version-controlled YAML and making them queryable from any integrated tool via the MetricFlow query engine. I define semantic models on top of mart-layer dbt models (facts and dimensions), declare entities, dimensions, measures, and then build metrics referencing those measures. The semantic layer accepts queries like "revenue by country by week" and generates the correct SQL automatically — no manual SQL required from BI consumers. This eliminates the "two dashboards, two different revenue numbers" problem that plagues most large data platforms.

---

## 14. dbt Best Practices

**One-liner:**
Production dbt projects require disciplined project structure, layered modeling, test coverage, CI/CD integration, and incremental strategy to remain maintainable as they scale to hundreds of models and multiple teams.

**Why it matters:**
A dbt project that starts clean can become unmaintainable quickly without structure. Models become tangled, tests disappear, macros proliferate, and deployments become risky. Establishing best practices early prevents technical debt that's expensive to reverse.

**Core Concepts:**
- **Staging → Intermediate → Marts layering**: the most important structural decision
- **Thin staging**: staging models are 1:1 with source tables — clean, rename, cast, no joins or business logic
- **Business logic in marts**: all joins, aggregations, and business logic belong in intermediate or mart models
- **CI/CD**: automated test runs on PRs using `--select state:modified+`; production deployment only after passing tests

**Deep Dive:**
- **Project structure**:
```
models/
  staging/          # 1:1 source, thin, views
    source_a/
      stg_orders.sql + stg_orders.yml
  intermediate/     # business logic, joins
    int_order_items_enhanced.sql
  marts/            # business-ready, tables
    finance/
      fct_orders.sql + dim_customers.sql
snapshots/
macros/
seeds/
tests/
```
- **CI/CD pipeline**: (1) PR triggers `dbt build --select state:modified+ --defer --state prod` — builds changed models plus dependents, defers unmodified models to production results; (2) test results must all pass; (3) PR approved → merge → production `dbt build` on schedule
- **Deferred execution**: `--defer --state prod` means dbt uses production table results for unmodified upstream models — CI doesn't rebuild the entire DAG, only the changed parts and their downstream impact
- **Model contracts**: declare expected column names and types on `public` models; dbt validates the compiled SQL schema matches the contract before deployment; breaking changes require a new model version

**Best Practices:**
- One model, one clear purpose — avoid models that do many things; decompose into intermediate models
- Default staging to `view`, marts to `table`, large events to `incremental` — configure at folder level in `dbt_project.yml`
- `not_null` + `unique` on every primary key — this should be non-negotiable across all models
- Test before you merge — `dbt test --select state:modified+` in CI catches issues before they reach production
- Incremental models need full-refresh triggers — add `--full-refresh` to weekly runs even if daily runs are incremental
- Use semantic versioning for dbt project releases — tag major changes (schema changes in public models, new mandatory tests)

**Interview Answer (Concise):**
The most important dbt best practice is the staging → intermediate → marts layer discipline: staging is 1:1 with sources (clean, rename, cast — no business logic), intermediate handles joins and business logic, and marts expose business-ready facts and dimensions. I configure materializations at the folder level (staging → view, marts → table, large events → incremental) rather than per-model. Every primary key gets `unique` + `not_null` tests. CI runs `dbt build --select state:modified+ --defer --state prod` — only rebuilding changed models and their downstream impact, using production results for unmodified upstream models. I use model contracts on shared mart models to catch breaking schema changes at build time before they affect downstream consumers.

---

## 15. dbt Anti-patterns & Interview Traps

**One-liner:**
The most damaging dbt anti-patterns silently corrupt data (bad incremental logic, untested models), create operational brittleness (no CI, no contracts), or accumulate technical debt (business logic in macros, staging that does too much).

**Why it matters:**
Senior dbt interviews probe candidates on what they've gotten wrong, not just what they know theoretically. Demonstrating awareness of failure modes signals real production experience.

**Core Concepts:**
- **Data correctness anti-patterns**: incorrect incremental watermarks producing silent duplicates; snapshot strategy mismatch (timestamp on a table that doesn't reliably update timestamps); no `unique_key` on merge strategy
- **Structural anti-patterns**: business logic in macros; deep DAG chains (6+ levels); everything as a table (wasteful) or everything as a view (slow BI)
- **Operational anti-patterns**: no CI/CD; no tests; no model contracts on shared models; manual production deployments

**Deep Dive:**
| Anti-pattern | Consequence | Fix |
|---|---|---|
| Incremental without `unique_key` | Full table replace on every run | Add `unique_key` for merge strategy |
| Watermark without lookback buffer | Misses late-arriving data permanently | Use `max(updated_at) - interval 3h` |
| Business logic in macros | Invisible to model readers, hard to debug | Move to intermediate model SQL |
| No tests on primary keys | Duplicates/nulls silently propagate | Add `unique` + `not_null` to all PKs |
| Staging with JOINs | Staging layer becomes intermediate layer | Thin staging, joins in intermediate |
| Everything ephemeral | Can't query or debug intermediate models | Only use ephemeral for 1-reference helpers |
| No CI | Breaking changes reach production untested | `dbt build --select state:modified+` on PR |
| Cross-DAG dependencies in multi-project | Tight coupling between independent teams | Use dbt Mesh contracts as the interface |

**Interview Answer (Concise):**
The anti-patterns I most commonly see in production are: (1) incremental models with exact watermarks and no lookback buffer — misses late-arriving data silently; (2) business logic buried in macros — invisible when reading model files, difficult to debug; (3) staging models that contain JOINs — violates the staging layer's purpose and creates unmaintainable downstream dependencies; (4) no primary key tests — duplicates and nulls propagate silently through the transformation chain. The operational anti-pattern with highest blast radius is no CI — a bad incremental model or a broken macro can corrupt production tables before anyone notices. I enforce `dbt build --select state:modified+ --defer` in CI for every PR as a hard gate before production.

---

## 16. dbt Cloud vs dbt Core

**One-liner:**
dbt Core is the open-source Python library you run yourself; dbt Cloud is Databricks Labs' managed platform that adds a hosted scheduler, CI/CD, IDE, semantic layer serving, and team collaboration features on top of Core.

**Why it matters:**
The choice between dbt Core and dbt Cloud is an infrastructure and cost decision, not a features decision — both run the same transformation logic. Understanding the trade-offs enables architects to make the right recommendation for their organization's scale, team size, and budget.

**Core Concepts:**
- **dbt Core**: open-source, run via CLI, no built-in scheduler (use Airflow/Prefect/Dagster), no managed IDE, requires self-managed CI/CD
- **dbt Cloud**: hosted, includes: managed scheduler with job notifications, browser-based IDE with autocomplete, CI/CD integration (Slim CI), Semantic Layer API serving, environment management, SSO, audit logs
- **dbt Cloud tiers**: Developer (free, single user), Team ($100/seat/month), Enterprise (custom pricing)

**Deep Dive:**
| Dimension | dbt Core | dbt Cloud |
|---|---|---|
| Scheduler | External (Airflow, Cron) | Built-in job scheduler |
| IDE | Local editor (VSCode + dbt extension) | Browser-based (Cloud IDE) |
| CI/CD | Self-managed (GitHub Actions) | Slim CI (state-based, built-in) |
| Semantic Layer | Self-hosted MetricFlow | Managed, API-served |
| Audit logs | None built-in | Available in Enterprise |
| Cost | Free (infrastructure cost only) | $100+/seat/month |
| Control | Full control | Vendor-managed |
| Best for | Teams with strong ops + existing orchestration | Teams that want managed platform, less ops overhead |

- **Slim CI (dbt Cloud)**: `dbt build --select state:modified+` configured automatically against production artifacts; no manual manifest management
- **dbt Cloud + Airflow**: you can use dbt Cloud for IDE/CI and trigger dbt Cloud jobs via its API from Airflow — best of both worlds for teams that need Airflow's orchestration capabilities with dbt Cloud's managed execution

**Best Practices:**
- Start with dbt Core + Airflow if your team has strong infrastructure maturity — more control, lower cost
- Move to dbt Cloud when: IDE experience matters for data analyst adoption, managed CI is a priority, or Semantic Layer API serving is needed
- Even with dbt Cloud, understand Core — Cloud jobs are running Core under the hood; debugging requires Core knowledge

**Interview Answer (Concise):**
dbt Core is the open-source transformation engine — you run it via CLI, manage your own scheduling (Airflow, Cron), and build your own CI/CD. dbt Cloud is the managed platform that wraps Core with a browser IDE, built-in scheduler, Slim CI (state-based CI against production artifacts automatically), Semantic Layer API serving, and team management. For most organizations with existing Airflow infrastructure and strong engineering maturity, dbt Core + Airflow is the right choice — lower cost, more control, full integration with existing orchestration. dbt Cloud is compelling when: the team includes data analysts who benefit from a browser IDE, managed CI reduces ops burden, or the Semantic Layer needs to be served as an API. The important nuance: both run identical transformation logic; the difference is entirely in the managed infrastructure and tooling layer.
