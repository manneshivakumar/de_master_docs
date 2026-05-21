# Apache Airflow — Master Reference
*Senior / Architect / Staff Engineer Level | Single Source of Truth*

---

## Table of Contents

1. [Airflow Architecture & Core Concepts](#1-airflow-architecture--core-concepts)
2. [DAG Design & Authoring Patterns](#2-dag-design--authoring-patterns)
3. [Executors — Deep Dive & Selection](#3-executors--deep-dive--selection)
4. [TaskFlow API & Dynamic Task Mapping](#4-taskflow-api--dynamic-task-mapping)
5. [Sensors, Deferrable Operators & Triggerer](#5-sensors-deferrable-operators--triggerer)
6. [XCom, Connections, Variables & Secrets](#6-xcom-connections-variables--secrets)
7. [Scheduling — Cron, Timetables, Assets & Event-Driven](#7-scheduling--cron-timetables-assets--event-driven)
8. [Idempotency, Backfills & Replay Safety](#8-idempotency-backfills--replay-safety)
9. [Scaling, Performance & Metadata DB Tuning](#9-scaling-performance--metadata-db-tuning)
10. [SLAs, Alerting & Observability](#10-slas-alerting--observability)
11. [Security, RBAC & Secrets Governance](#11-security-rbac--secrets-governance)
12. [Multi-Tenant Airflow Platform Design](#12-multi-tenant-airflow-platform-design)
13. [CI/CD, Testing & DAG Quality](#13-cicd-testing--dag-quality)
14. [Airflow 3.x — Migration & Key Changes](#14-airflow-3x--migration--key-changes)
15. [Airflow vs. Alternatives](#15-airflow-vs-alternatives)
16. [Astronomer Cosmos — Airflow + dbt Integration](#16-astronomer-cosmos--airflow--dbt-integration)
17. [Anti-Patterns, Interview Traps & System Design Scenarios](#17-anti-patterns-interview-traps--system-design-scenarios)

---

## 1. Airflow Architecture & Core Concepts

### One-liner
Apache Airflow is a **batch workflow orchestration control plane** — it coordinates task dependencies, retries, backfills, and observability across external compute systems like Spark, dbt, and warehouses.

### Why it matters
Without a dedicated orchestrator, data pipelines are either cron jobs with no visibility or tightly coupled monoliths with no retry strategy. Airflow centralizes workflow governance — making pipelines observable, reproducible, and operationally sound at enterprise scale.

### Core Components

```
┌────────────────────────────────────────────────────────────────┐
│                     AIRFLOW ARCHITECTURE                       │
│                                                                │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────────┐   │
│  │  Scheduler   │──▶│   Executor   │──▶│    Workers       │   │
│  │ (parse DAGs, │   │ (dispatch    │   │ (run task code)  │   │
│  │  schedule TIs│   │  tasks)      │   │                  │   │
│  └──────┬───────┘   └──────────────┘   └──────────────────┘   │
│         │                  │                    │              │
│         ▼                  ▼                    ▼              │
│  ┌──────────────────────────────────────────────────────────┐  │
│  │           Metadata Database (PostgreSQL prod)            │  │
│  │   DAG state, Task Instance state, XComs, Runs, Logs     │  │
│  └──────────────────────────────────────────────────────────┘  │
│         │                                                      │
│         ▼                                                      │
│  ┌──────────────┐   ┌──────────────┐                          │
│  │  Webserver   │   │  Triggerer   │ ← async deferrable tasks │
│  │  /API Server │   │  (Airflow 2+)│                          │
│  └──────────────┘   └──────────────┘                          │
└────────────────────────────────────────────────────────────────┘
```

| Component | Role | Scaling Implication |
|-----------|------|---------------------|
| **Scheduler** | Parses DAGs, creates DAG Runs, evaluates dependencies, queues TIs | Primary bottleneck at scale |
| **Executor** | Receives queued TIs, dispatches to workers | Strategy choice affects isolation/latency |
| **Workers** | Execute actual task code | Scale horizontally (Celery) or elastically (K8s) |
| **Metadata DB** | Source of truth for all state — PostgreSQL in prod | DB health = platform health |
| **Webserver/API Server** | UI + REST API; reads metadata DB | Stateless; scale horizontally |
| **Triggerer** | Lightweight async event loop for deferrable tasks | Frees worker slots from blocking waits |
| **DAG Processor** | (Airflow 3) Isolates DAG parsing from scheduler | Reduces parse interference |

### Key Object Hierarchy

- **DAG**: Static definition of workflow topology — schedule, dependencies, defaults. Contains NO data.
- **Task / Operator**: Unit of orchestration work; ideally idempotent.
- **Task Instance (TI)**: A task + specific DAG Run + logical date. Has lifecycle state: `queued → running → success/failed/deferred`.
- **DAG Run**: One instantiated execution of a DAG, tied to a `logical_date` (data interval start).
- **Hook**: Reusable abstraction for connecting to external systems (DB, S3, API). Used inside operators.

### Critical Mental Model: Airflow is a CONTROL PLANE

> **"Airflow orchestrates; it does not process."**

- **Heavy compute belongs outside Airflow**: Spark jobs, dbt runs, warehouse queries, Kubernetes batch jobs
- **Airflow manages**: when to run, what order, retries, alerts, lineage hooks, observability
- The biggest architectural mistakes come from blurring this line — using `PythonOperator` to process gigabytes instead of submitting work to an engine

### Interview Answer (4–6 lines)
"Airflow is a control-plane orchestration platform, not a compute engine. Its core components are the scheduler — which parses DAGs and creates task instances — the executor, which dispatches tasks to workers, and the metadata database, which is the source of truth for all state. The triggerer handles async deferred tasks without blocking worker slots. At scale, the real bottlenecks are metadata DB pressure and scheduler parsing throughput, not worker count. The right mental model is: Airflow coordinates, external systems compute."

---

## 2. DAG Design & Authoring Patterns

### One-liner
A well-designed DAG is thin, idempotent, partition-aware, and defines control flow — not business logic.

### Why it matters
DAG code quality directly affects platform stability. Heavy DAG files slow the scheduler parser, non-idempotent tasks fail backfills, and bad dependency topology creates operational nightmares at scale.

### Core DAG Configuration

```python
from datetime import datetime, timedelta
from airflow.sdk import dag, task  # Airflow 3 stable API

@dag(
    dag_id="elt_orders",
    schedule="0 2 * * *",          # Daily at 2am
    start_date=datetime(2024, 1, 1),
    catchup=False,                  # Don't run all past intervals on deploy
    max_active_runs=1,              # Prevent concurrent runs mutating shared state
    default_args={
        "retries": 3,
        "retry_delay": timedelta(minutes=5),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(hours=2),
        "on_failure_callback": alert_slack,
    },
    tags=["finance", "daily", "orders"],
)
def orders_pipeline():
    ...

orders_pipeline()
```

### Parameter Rationale

| Parameter | Why It Matters |
|-----------|----------------|
| `catchup=False` | Prevents backlog flood on first deploy or resume after pause |
| `max_active_runs=1` | Essential when tasks mutate shared warehouse state or merge targets |
| `retries` + `retry_delay` | Handle transient failures; exponential backoff avoids thundering herd |
| `execution_timeout` | Prevents hanging workers from occupying slots indefinitely |
| `depends_on_past=True` | Rarely needed; only use for strict sequential partition dependency |
| `tags` | Essential for multi-team platform operations and filtering |

### Task Design Principles

```python
# ✅ GOOD: Thin orchestration, push compute to engine
@task
def trigger_spark_job(partition_date: str):
    EmrAddStepsOperator(...)  # or SparkSubmitOperator

# ❌ BAD: Heavy logic inside Airflow task
@task
def process_data():
    df = pd.read_csv("s3://...")   # Reads GB of data in worker
    df.groupby(...).agg(...)        # Worker becomes compute engine
    df.to_parquet(...)
```

### DAG Boundary Design
Design DAG boundaries based on:
- **Ownership**: One team per DAG or DAG group
- **Failure domain**: Blast radius should be contained
- **Deploy cadence**: Separate pipelines with different release cycles
- **Data product boundary**: One DAG per data product/domain
- **Backfill behavior**: Group tasks that always replay together

### Anti-Pattern: Cross-DAG Dependency Spaghetti
```python
# Use sparingly — creates operational coupling
ExternalTaskSensor(
    task_id="wait_for_upstream",
    external_dag_id="upstream_pipeline",
    external_task_id="final_task",
    timeout=3600,
    mode="reschedule",  # At minimum use reschedule mode
)
```

### Interview Answer (4–6 lines)
"I design DAGs to be thin orchestration manifests, not business logic containers. The goal is idempotent, partition-aware tasks that coordinate external compute — Spark jobs, dbt runs, warehouse procedures — rather than executing data processing inside Airflow workers. DAG boundaries should follow ownership, failure domains, and backfill cohorts. I avoid cross-DAG ExternalTaskSensor webs because they create operational coupling that's difficult to debug. Key parameters like `catchup=False` and `max_active_runs=1` prevent the most common production surprises."

---

## 3. Executors — Deep Dive & Selection

### One-liner
The executor determines where and how tasks run — from local processes to isolated Kubernetes pods — each with distinct isolation, latency, cost, and operational trade-offs.

### Why it matters
Executor choice is an architectural decision affecting scalability, isolation, startup latency, cost, and operational complexity. Choosing wrong leads to noisy-neighbor failures, wasted resources, or platform instability.

### Executor Comparison Matrix

| Executor | Parallelism | Isolation | Startup Latency | Best For | Prod Ready? |
|----------|-------------|-----------|-----------------|----------|-------------|
| **SequentialExecutor** | None (1 task at a time) | None | Near-zero | Local dev/testing | ❌ No |
| **LocalExecutor** | Multi-process (same node) | Process-level | Low | Small teams, single-node | ✅ Yes (small) |
| **CeleryExecutor** | Distributed worker pool | Worker-level | Low-Medium | High-throughput, mixed workloads | ✅ Yes |
| **KubernetesExecutor** | Per-task pod | Full pod isolation | 10–30s per task | Cloud-native, multi-tenant | ✅ Yes |
| **CeleryKubernetesExecutor** | Both queues | Both | Mixed | Steady-state Celery + burst K8s | ✅ Advanced |

### CeleryExecutor Deep Dive

**Architecture:**
```
Scheduler → Redis/RabbitMQ (broker) → Celery Workers → Metadata DB
```

**Pros:**
- Mature for distributed execution; battle-tested at large scale
- Fast task startup — workers are persistent, no cold-start
- Queue-based routing allows heterogeneous worker pools
- Good for steady-state workloads with predictable task sizes

**Cons:**
- Broker (Redis/RabbitMQ) + workers = additional operational components
- Worker dependency drift: different packages across workers cause subtle bugs
- Noisy-neighbor risk: heavy tasks can starve lightweight tasks on shared workers
- Less isolation — one bad task can affect co-located tasks

### KubernetesExecutor Deep Dive

**Architecture:**
```
Scheduler → K8s API → Pod spawned per task → Task runs → Pod torn down
```

**Pros:**
- Full pod isolation — one task's failure cannot affect another
- Per-task resource specifications (CPU, memory, GPU)
- Native elasticity — no persistent workers, elastic cost model
- Ideal for multi-tenant platforms with governance requirements
- Custom pod templates per task type

**Cons:**
- Pod startup adds 10–30 seconds latency — terrible for micro-tasks
- Higher K8s operational complexity
- More control-plane overhead for many small tasks
- Requires strong Kubernetes maturity

```python
# Pod template override per task
SparkSubmitOperator(
    task_id="spark_job",
    executor_config={
        "pod_override": k8s.V1Pod(
            spec=k8s.V1PodSpec(
                containers=[
                    k8s.V1Container(
                        name="base",
                        resources=k8s.V1ResourceRequirements(
                            requests={"memory": "8Gi", "cpu": "4"},
                        ),
                    )
                ]
            )
        )
    },
)
```

### Selection Decision Framework

```
Start with requirement:
  └─ Small team / PoC?               → LocalExecutor
  └─ High throughput, stable load?   → CeleryExecutor
  └─ Need isolation / cloud-native?  → KubernetesExecutor
  └─ Mixed workloads?                → CeleryKubernetesExecutor
     (steady-state Celery queue + burst K8s queue)
```

### Interview Answer (4–6 lines)
"Executor choice is an architectural decision, not a config detail. I use LocalExecutor for small-scale deployments, CeleryExecutor when I have high task throughput and stable workloads where fast startup matters, and KubernetesExecutor when I need strong isolation, per-task resource customization, or multi-tenant governance. The CeleryKubernetesExecutor hybrid handles environments where most tasks run on persistent workers but burst or sensitive tasks need pod isolation. The critical trade-off: Kubernetes gives you isolation and elasticity but adds 10–30s per-task startup overhead — which kills performance for small tasks that run in seconds."

---

## 4. TaskFlow API & Dynamic Task Mapping

### One-liner
TaskFlow API (Airflow 2+) is a Python-native DAG authoring style using decorators; dynamic task mapping enables variable fanout at runtime based on upstream results.

### Why it matters
TaskFlow reduces boilerplate and auto-wires XCom, while dynamic task mapping eliminates the need to know fanout size at DAG-parse time — enabling scalable parallel processing patterns.

### TaskFlow API Patterns

```python
from airflow.sdk import dag, task
from datetime import datetime

@dag(schedule="@daily", start_date=datetime(2024, 1, 1), catchup=False)
def orders_etl():

    @task
    def get_partitions() -> list[str]:
        return ["2024-01-01", "2024-01-02", "2024-01-03"]

    @task
    def extract(partition_date: str) -> str:
        # Returns S3 path — NOT the data
        return f"s3://raw/orders/dt={partition_date}/data.parquet"

    @task
    def transform(s3_path: str) -> str:
        # Triggers external processing, returns output path
        return s3_path.replace("raw", "processed")

    @task
    def load(s3_path: str):
        # Load into warehouse
        pass

    partitions = get_partitions()
    paths = extract.expand(partition_date=partitions)
    transformed = transform.expand(s3_path=paths)
    load.expand(s3_path=transformed)

orders_etl()
```

**In Airflow 3:** Import from `from airflow.sdk import dag, task`

### Dynamic Task Mapping Deep Dive

```python
# Pattern 1: expand() — map one input list
process.expand(partition=get_partitions())

# Pattern 2: expand_kwargs() — map multiple parameters together
process.expand_kwargs(
    [{"partition": "2024-01-01", "table": "orders"},
     {"partition": "2024-01-02", "table": "orders"}]
)

# Pattern 3: Cross-product mapping (use carefully)
process.expand(
    partition=["2024-01-01", "2024-01-02"],
    table=["orders", "returns"]  # 2x2 = 4 tasks
)
```

**Dynamic Mapping Risks:**

| Risk | Impact | Mitigation |
|------|--------|------------|
| Cardinality explosion | Thousands of TIs flood metadata DB | Cap fanout; aggregate small items |
| UI clutter | Hard to debug individual task failures | Group by TaskGroup for visualization |
| Downstream join bottleneck | Collector task waits for all mapped tasks | Design with partial failure tolerance |
| Scheduler overhead | Many TIs = more DB writes/reads | Profile DB under load |

### Traditional vs TaskFlow API

```python
# Traditional (still valid for provider operators)
extract_task = SparkSubmitOperator(
    task_id="spark_extract",
    application="s3://code/extract.py",
    dag=dag,
)

# TaskFlow (Python-native, auto-wires XCom)
@task
def extract() -> str:
    return "s3://raw/data/"

# Mixing: pass TaskFlow output to traditional operator
s3_path = extract()
load = S3ToRedshiftOperator(
    task_id="load",
    s3_key=s3_path,  # XCom auto-resolved
)
```

### Interview Answer (4–6 lines)
"TaskFlow API uses Python decorators to define tasks, automatically wiring XCom without explicit push/pull calls — it's cleaner for Python-native workflows. Dynamic task mapping with `expand()` allows variable fanout at runtime: tasks are created based on upstream results, not hard-coded at parse time. The key performance risks are cardinality explosion — thousands of mapped tasks can overload the metadata DB — and downstream join bottlenecks if the collector task is blocking. I use dynamic mapping for partition-based parallel loads but always cap the fanout and design for partial failures. For provider operators (Spark, S3, Redshift), I still use traditional operators and mix with TaskFlow."

---

## 5. Sensors, Deferrable Operators & Triggerer

### One-liner
Classic sensors block worker slots while polling; deferrable operators release the worker slot and hand off async waiting to the Triggerer — a critical scaling optimization.

### Why it matters
In a large Airflow deployment, sensors waiting for external events can consume all worker slots — blocking actual work. Deferrable operators solve this at scale. At 100+ concurrent waits, this is the difference between a functional and a paralyzed cluster.

### Sensor Modes Compared

```
Classic poke mode:    Worker slot OCCUPIED for entire wait (wastes resources)
Reschedule mode:      Worker slot freed between polls (better, still scheduler overhead)
Deferrable mode:      Task suspends → Triggerer watches async → Worker resumes on event only
```

```python
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

# ❌ BAD: Classic poke — holds worker slot the entire time
sensor = S3KeySensor(
    task_id="wait_for_file",
    bucket_name="my-bucket",
    bucket_key="data/{{ ds }}/file.parquet",
    poke_interval=60,
    timeout=3600,
    # mode="poke"  ← default, blocks worker
)

# ✅ BETTER: Reschedule — releases slot between polls
sensor = S3KeySensor(..., mode="reschedule")

# ✅ BEST: Deferrable — zero worker slot consumption while waiting
sensor = S3KeySensor(
    task_id="wait_for_file",
    bucket_name="my-bucket",
    bucket_key="data/{{ ds }}/file.parquet",
    deferrable=True,   # ← key flag
)
```

### How the Triggerer Works

```
Task enters "deferred" state
    └─ Task serializes its Trigger (async condition) to metadata DB
    └─ Worker slot RELEASED immediately
Triggerer process (separate, lightweight):
    └─ Runs async event loop (asyncio)
    └─ Polls triggers from DB
    └─ When condition met: sends "resume" event
Scheduler:
    └─ Receives resume event
    └─ Re-queues Task Instance to run
Worker:
    └─ Re-executes task from resume point
```

**Key requirement:** Triggerer must be running as a separate process. In Astronomer/managed Airflow: enabled by default.

### Scale Impact

| Scenario | Classic Sensor | Deferrable Sensor |
|----------|----------------|-------------------|
| 100 sensors waiting | 100 worker slots blocked | ~0 worker slots used |
| 1000 sensors | Platform may freeze | Lightweight Triggerer handles all |
| Worker restart | All waiting tasks fail | Deferral state preserved in DB |

### Writing Custom Deferrable Operators

```python
from airflow.triggers.base import BaseTrigger, TriggerEvent
from airflow.models import BaseOperator

class MyAsyncTrigger(BaseTrigger):
    def __init__(self, url: str):
        self.url = url

    def serialize(self):
        return ("my_module.MyAsyncTrigger", {"url": self.url})

    async def run(self):
        # Async polling logic
        while True:
            result = await check_condition(self.url)
            if result:
                yield TriggerEvent(result)
            await asyncio.sleep(30)

class MyDeferrableOperator(BaseOperator):
    def execute(self, context):
        self.defer(
            trigger=MyAsyncTrigger(url=self.url),
            method_name="execute_complete",
        )

    def execute_complete(self, context, event):
        # Called when trigger fires
        return event
```

### Interview Answer (4–6 lines)
"Classic sensors in poke mode hold a worker slot for the entire wait duration, which at scale means 100 sensors = 100 blocked workers, potentially starving real work. Deferrable operators solve this by suspending the task into a deferred state — serializing the async wait condition to the metadata DB — and releasing the worker slot immediately. The Triggerer process runs an asyncio event loop, watches all deferred tasks, and resumes them when conditions are met. This is architecturally significant: with 1000 concurrent waits, a classic sensor setup can paralyze the cluster while deferrable operators add near-zero overhead. I always use deferrable versions of sensors in production."

---

## 6. XCom, Connections, Variables & Secrets

### One-liner
XCom enables lightweight inter-task communication; connections and variables store config; secrets backends externalize credentials to vault systems like AWS SSM or HashiCorp Vault.

### Why it matters
Misuse of XCom bloats the metadata DB and degrades platform performance. Poor secrets management is a security vulnerability. Understanding the right storage tier for each type of data is essential for secure, scalable Airflow.

### XCom — What It Is and When NOT to Use It

```python
# ✅ GOOD: Pass small metadata — file paths, counts, IDs
@task
def extract() -> str:
    return "s3://bucket/raw/dt=2024-01-01/data.parquet"  # Path only

@task
def transform(s3_path: str):
    df = pd.read_parquet(s3_path)  # Read data inside task
    ...

# ❌ BAD: Pass actual data through XCom — metadata DB bomb
@task
def extract() -> pd.DataFrame:
    return pd.read_parquet("s3://...")  # Serialized DataFrame in DB row
```

**XCom Size Guidelines:**
- ✅ Acceptable: paths, IDs, counts, small JSON configs (< 48KB)
- ⚠️ Borderline: JSON objects (KB range) — check DB performance impact
- ❌ Never: DataFrames, file contents, large JSON arrays (MB+)

**Custom XCom Backend** (for larger payloads):
```python
# airflow.cfg
[core]
xcom_backend = airflow.providers.amazon.aws.xcom_backends.s3.S3XComBackend
# Stores XCom values in S3, keeps only reference in DB
```

### Connections vs Variables vs Secrets Backend

| | Connections | Variables | Secrets Backend |
|---|---|---|---|
| **Stores** | Host/port/login/password for external systems | Arbitrary key-value config | External vault (AWS SSM, HashiCorp Vault, GCP Secret Manager) |
| **Visible in UI** | Yes (masked) | Yes | No — fetched at runtime |
| **Security** | AES-128 encrypted in DB | AES-128 encrypted in DB | Never stored in Airflow DB |
| **Best for** | DB creds, API endpoints | Environment configs, feature flags | Production secrets, rotation-needed creds |

**Lookup order:** Secrets Backend → Metastore Variables → Environment Variables

```python
# Access in DAG code
from airflow.models import Variable
from airflow.hooks.base import BaseHook

# Variables
batch_size = Variable.get("batch_size", default_var=1000)

# Connections (Hook pattern)
conn = BaseHook.get_connection("my_postgres")
host = conn.host

# Secrets backend auto-fetched transparently
# airflow.cfg:
# [secrets]
# backend = airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend
# backend_kwargs = {"connections_prefix": "airflow/connections", "variables_prefix": "airflow/variables"}
```

### Interview Answer (4–6 lines)
"XCom should only carry lightweight metadata — file paths, row counts, task IDs — never DataFrames or large payloads, because XCom values are stored in the metadata database as serialized rows. For larger inter-task data, I write to S3 and pass only the path via XCom, or configure an S3-backed custom XCom backend. For credentials, I use Airflow connections for most cases but shift to a secrets backend (AWS Secrets Manager or HashiCorp Vault) in production so credentials are never stored in the Airflow database, enabling rotation and audit without redeployment. I never hardcode secrets in DAG code — they appear in version control and task logs."

---

## 7. Scheduling — Cron, Timetables, Assets & Event-Driven

### One-liner
Airflow supports three scheduling paradigms: time-based (cron/timetables), data-aware (assets/datasets), and event-driven — each with different latency, coupling, and operational characteristics.

### Why it matters
Schedule design determines pipeline latency, cost, and failure blast radius. Choosing the wrong scheduling paradigm creates either over-polling, unnecessary runs, or tight coupling between teams' pipelines.

### Scheduling Models

#### Time-Based (Cron)
```python
@dag(schedule="0 2 * * *")   # Daily at 2am
@dag(schedule="@hourly")      # Every hour
@dag(schedule="@daily")       # Midnight UTC
@dag(schedule=None)           # Manual trigger only
```

**Logical Date vs Execution Time (critical interview topic):**
```
Schedule: @daily (midnight UTC)
Logical date (data_interval_start): 2024-01-01 00:00:00 UTC
Actual execution starts: 2024-01-02 00:00:00 UTC (AFTER interval closes)
```
> Interview trap: Candidates confuse `logical_date` (the data interval being processed) with wall-clock execution time. A DAG scheduled for Jan 1 runs on Jan 2 — it processes Jan 1's data.

#### Asset-Aware Scheduling (Airflow 3 — formerly Datasets)

```python
from airflow.sdk import Asset

# Producer DAG declares what it produces
orders_asset = Asset("s3://bucket/orders/{{ ds }}/")

@dag(schedule="@daily")
def ingest_orders():
    @task(outlets=[orders_asset])  # Marks asset as updated on success
    def ingest():
        ...

# Consumer DAG triggers when asset is updated
@dag(schedule=[orders_asset])
def transform_orders():
    ...
```

**When to use Assets vs Cron:**
- **Assets**: Consumer should run exactly when upstream data is ready, not on a fixed schedule
- **Assets**: Decouples team schedules — upstream team can change their schedule without consumer changes
- **Cron**: When timing is the business requirement (e.g., "run at 2am before business opens")

#### Event-Driven with REST API Trigger
```python
# Trigger programmatically
airflow dags trigger my_dag --conf '{"partition": "2024-01-01"}'

# Or via REST API (CI/CD, upstream systems)
POST /api/v1/dags/{dag_id}/dagRuns
{"conf": {"partition": "2024-01-01"}}
```

### Timetables (Custom Schedules)
```python
from airflow.timetables.interval import CronDataIntervalTimetable

# Custom timetable for business day-aware scheduling
class BusinessDayTimetable(Timetable):
    def next_dagrun_info(self, last_automated_data_interval, restriction):
        # Skip weekends, holidays
        ...
```

### Interview Answer (4–6 lines)
"Airflow supports cron-based, asset-aware, and manual/API-triggered scheduling. The most important conceptual trap is the logical date vs execution time distinction: a daily DAG scheduled for Jan 1 actually runs after Jan 1 ends — it processes Jan 1's data interval. Asset-aware scheduling (formerly datasets, now Assets in Airflow 3) triggers a downstream DAG when an upstream DAG marks an asset as produced — this decouples producer and consumer schedules and avoids polling. I use cron when timing is the business requirement, assets when the consumer should react to data availability, and REST API triggers for event-driven or CI/CD-initiated runs."

---

## 8. Idempotency, Backfills & Replay Safety

### One-liner
Idempotent tasks produce the same result regardless of how many times they run; backfill is controlled replay of past intervals — both require deliberate design, not accidental correctness.

### Why it matters
Airflow's retry, backfill, and catchup features all assume tasks can safely re-execute. Non-idempotent tasks cause data duplication, corruption, or inconsistent state — the most dangerous production failure mode.

### Designing Idempotent Tasks

```python
# ❌ NON-IDEMPOTENT: Appends regardless of prior runs
@task
def load_orders(partition_date: str):
    df = spark.read.parquet(f"s3://raw/dt={partition_date}/")
    df.write.mode("append").parquet("s3://processed/orders/")  # Duplicates on retry!

# ✅ IDEMPOTENT: Overwrites the specific partition
@task
def load_orders(partition_date: str):
    df = spark.read.parquet(f"s3://raw/dt={partition_date}/")
    df.write.mode("overwrite").parquet(f"s3://processed/orders/dt={partition_date}/")

# ✅ IDEMPOTENT: Warehouse MERGE (upsert)
@task
def load_to_warehouse(partition_date: str):
    run_sql(f"""
        MERGE INTO orders_fact t
        USING staging_orders s ON t.order_id = s.order_id AND t.dt = '{partition_date}'
        WHEN MATCHED THEN UPDATE SET ...
        WHEN NOT MATCHED THEN INSERT ...
    """)
```

### Idempotency Patterns by Storage Type

| Storage | Pattern | Implementation |
|---------|---------|----------------|
| Object storage (S3) | Partition overwrite | `write.mode("overwrite")` to partition path |
| Delta Lake / Iceberg | MERGE or replace-where | `MERGE INTO` or `replaceWhere` condition |
| Data warehouse | MERGE/UPSERT | Warehouse-specific merge syntax |
| External API | Check-before-insert | Query existence before write |

### Backfill — Controlled Replay

```bash
# Safe backfill: runs all missed intervals between dates
airflow dags backfill orders_pipeline \
  --start-date 2024-01-01 \
  --end-date 2024-01-07 \
  --max-active-runs 2    # Cap parallelism to protect downstream
```

**Backfill safety checklist:**
- ✅ Tasks are idempotent (overwrite, not append)
- ✅ Downstream side effects are disabled or safe to re-trigger
- ✅ Pool/concurrency caps set to protect warehouse/API
- ✅ Run during off-peak hours for large backfills
- ✅ Data interval logic is correct (partition dates match)
- ✅ `catchup=False` on production DAGs (manual backfill when needed)

### Catchup vs Backfill

| | Catchup | Backfill |
|---|---|---|
| **When** | Auto-runs on DAG resume/deploy | Manual, controlled operation |
| **Control** | Boolean flag on DAG | CLI/API with explicit date range |
| **Risk** | Surprise run storms | Controlled; set concurrency caps |
| **Best practice** | `catchup=False` for most DAGs | Explicit backfill with monitoring |

### Interview Answer (4–6 lines)
"Idempotency means a task produces the same result regardless of how many times it runs — this is non-negotiable in Airflow because retries, backfills, and zombie recovery all assume safe re-execution. I implement idempotency through partition-based overwrites in object storage, MERGE operations in warehouses, and avoiding append-only writes. Backfill should be treated as a controlled replay, not just rerunning a DAG — I disable downstream side effects, set concurrency caps via pools to protect downstream systems, and run off-peak. The most dangerous mistake is `catchup=True` with non-idempotent tasks — it can corrupt entire datasets silently."

---

## 9. Scaling, Performance & Metadata DB Tuning

### One-liner
Airflow scaling is fundamentally a control-plane problem: the real bottlenecks are metadata DB pressure, scheduler parsing load, and poor DAG design — not worker count.

### Why it matters
Most engineers reach for "add more workers" when Airflow is slow. But workers are rarely the bottleneck. Understanding where Airflow actually breaks — and how to fix it — is the hallmark of platform-level thinking.

### Where Airflow Actually Bottlenecks

```
Performance problem tree:
├── Scheduler slow / high lag
│   ├── Heavy DAG file imports (top-level API calls, large libraries)
│   ├── Too many dynamically generated DAGs
│   ├── Large serialized DAG payloads
│   └── DB contention from too many TI state transitions
├── Tasks stuck in "queued"
│   ├── Executor capacity exhausted (add workers here)
│   ├── Pool exhausted (raise pool slot limit or add pools)
│   ├── Celery broker queue congestion
│   └── Kubernetes pod scheduling delays
├── Tasks running but slow
│   ├── External system bottleneck (warehouse, API, S3)
│   ├── Worker CPU/memory undersized
│   └── Task logic inefficiency
└── Platform-wide degradation
    ├── Metadata DB overloaded (VACUUM, indexing, connection pool)
    ├── Too many sensors in poke mode
    └── Log streaming to remote storage latency
```

### Diagnosing Bottleneck Stage

| Symptom | Root Cause | Fix |
|---------|-----------|-----|
| Tasks stuck `scheduled` | Scheduler/dependency evaluation | Fix DAG parsing; reduce complexity |
| Tasks stuck `queued` | Executor/worker capacity | Scale workers; check pool/queue |
| Tasks `running` but slow | External system / task logic | Optimize downstream system |
| Only some DAGs affected | Pool starvation / queue routing | Adjust pool limits and queue routing |
| Global slowdown | Metadata DB / scheduler | DB tuning, reduce parse load |

### High-Impact Tuning Techniques

#### Scheduler Optimization
```python
# airflow.cfg — key scheduler settings
[scheduler]
min_file_process_interval = 30      # How often to re-parse DAG files (seconds)
dag_dir_list_interval = 300         # How often to scan DAG folder for new files
max_tis_per_query = 512             # Batch TI queries (tune with DB capacity)
parsing_processes = 4               # Parallel DAG parsers
```

#### DAG File Optimization
```python
# ❌ BAD: Heavy top-level imports slow every parse cycle
import pandas as pd
import boto3
import sklearn

with DAG(...) as dag:
    ...

# ✅ GOOD: Lazy imports inside task functions
@task
def my_task():
    import pandas as pd  # Only imported when task runs
    ...
```

#### Pool-Based Resource Governance
```python
# Define pools for downstream system protection
# airflow pools set warehouse_pool 10
# airflow pools set external_api_pool 5

BashOperator(
    task_id="warehouse_load",
    bash_command="python load.py",
    pool="warehouse_pool",          # Limits concurrent warehouse queries
    queue="heavy",                  # Routes to dedicated worker queue
)
```

#### Metadata DB Maintenance
```sql
-- Regular VACUUM/ANALYZE for PostgreSQL
VACUUM ANALYZE task_instance;
VACUUM ANALYZE dag_run;

-- Archive old logs and DAG runs
DELETE FROM log WHERE dttm < NOW() - INTERVAL '90 days';
DELETE FROM dag_run WHERE execution_date < NOW() - INTERVAL '180 days';
```

#### DAG Count Impact
```
~100 DAGs:    Normal operation
~500 DAGs:    Monitor parse time; consider DAG serialization tuning
~1000+ DAGs:  DAG Processor isolation critical; strict parse budgets
```

### Interview Answer (4–6 lines)
"Scaling Airflow is primarily a control-plane optimization problem, not a worker scaling problem. The real bottlenecks are metadata DB pressure from excessive TI state transitions, scheduler parsing overhead from heavy DAG imports or excessive dynamic generation, and sensor saturation from classic poke-mode sensors. My tuning approach goes: first diagnose which stage tasks are stuck in (scheduled, queued, or running), then address that layer — reduce parse load, tune DB with proper indexing and VACUUM, use pools to cap downstream concurrency, and switch to deferrable operators. Adding workers is usually the last step, not the first. The rule is: optimize the control plane before scaling the data plane."

---

## 10. SLAs, Alerting & Observability

### One-liner
SLAs (Airflow 2) and Deadline Alerts (Airflow 3) define time contracts for DAG/task completion; callbacks and external integrations provide alerting when contracts are violated.

### Why it matters
SLAs are the operational contract between data pipelines and downstream consumers. Without proactive alerting, stakeholders discover failures from broken dashboards rather than from the data platform team.

### SLA Mechanism (Airflow 2 vs 3)

```python
# Airflow 2: SLA on task
from datetime import timedelta

with DAG("orders_pipeline", ...) as dag:
    load_task = BashOperator(
        task_id="load_to_warehouse",
        bash_command="python load.py",
        sla=timedelta(hours=2),         # Alert if not done within 2h of DAG start
        dag=dag,
    )

# DAG-level SLA miss callback (Airflow 2)
def sla_miss_callback(dag, task_list, blocking_task_list, slas, blocking_tis):
    send_slack_alert(f"SLA missed: {task_list}")

dag = DAG("orders_pipeline", sla_miss_callback=sla_miss_callback, ...)
```

```python
# Airflow 3: Deadline Alerts (more flexible)
from airflow.sdk import dag

@dag(
    schedule="0 2 * * *",
    # deadline replaces sla parameter — more flexible model
)
def orders_pipeline():
    ...
```

### Callback Patterns for Alerting

```python
def slack_failure_alert(context):
    dag_id = context['dag'].dag_id
    task_id = context['task'].task_id
    exec_date = context['execution_date']
    log_url = context['task_instance'].log_url
    
    message = f"❌ Task Failed: `{dag_id}.{task_id}`\nDate: {exec_date}\nLogs: {log_url}"
    send_to_slack(channel="#data-alerts", message=message)

# Apply at DAG level (all tasks inherit)
default_args = {
    "on_failure_callback": slack_failure_alert,
    "on_retry_callback": slack_retry_alert,
}

# Or at task level for critical tasks
critical_task = BashOperator(
    task_id="critical_load",
    on_failure_callback=pagerduty_alert,  # PD for critical; Slack for others
    on_success_callback=record_slo_metric,
)
```

### Observability Stack

```
DAG-level observability:
├── Airflow UI: Task state history, Gantt chart, dependency graph
├── Task logs: Remote storage (S3/GCS) for persistence
├── Metrics: StatsD → Prometheus → Grafana
└── OpenLineage integration for lineage tracking

Key metrics to monitor:
├── scheduler_heartbeat (scheduler alive)
├── dagbag_import_errors (broken DAG files)
├── executor_open_slots (worker capacity)
├── ti_with_status (task state distribution)
└── dag_processing_last_duration (parse performance)
```

### Interview Answer (4–6 lines)
"I separate SLA alerting (time-contract violations) from failure alerting (immediate task errors). Task callbacks — `on_failure_callback`, `on_retry_callback` — handle immediate failure notifications to Slack or PagerDuty. SLA miss callbacks fire when the time contract is violated, which is more subtle — a task might succeed but too late. In Airflow 3, SLAs are replaced with Deadline Alerts, which are more flexible and DAG-level. For platform observability, I export metrics via StatsD to Prometheus and build Grafana dashboards tracking scheduler heartbeat, executor open slots, and parse error rates — because the metadata DB and scheduler health predict reliability before tasks even fail."

---

## 11. Security, RBAC & Secrets Governance

### One-liner
Airflow security spans RBAC for UI access control, isolated connections per environment, and secrets backends that ensure credentials never live in the Airflow database.

### Why it matters
Data platforms process sensitive data and connect to production systems. A compromised Airflow instance with hardcoded credentials or poor RBAC can expose entire data warehouses.

### RBAC Model (Flask-AppBuilder)

```python
# Built-in roles
# Admin    → Full control
# Op       → Trigger/clear/manage DAGs
# User     → View DAGs, trigger runs
# Viewer   → Read-only
# Public   → No access (unauthenticated)

# Custom role assignment
airflow users create --role Op --username analyst@company.com

# DAG-level access (Airflow 2.x+)
# Using DAG-level permissions: can limit which users see which DAGs
```

### Secrets Governance Architecture

```
Production Secret Access Pattern:

DAG Code                    Airflow DB              AWS Secrets Manager
    │                           │                           │
    │ Variable.get("db_pass")   │                           │
    │──────────────────────────▶│                           │
    │                           │  Key not in DB →          │
    │                           │──────────────────────────▶│
    │                           │      Returns secret        │
    │◀──────────────────────────│◀──────────────────────────│
    │ Uses value (never stored) │                           │
```

```python
# Configure secrets backend (airflow.cfg)
[secrets]
backend = airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend
backend_kwargs = {
    "connections_prefix": "airflow/connections",
    "variables_prefix": "airflow/variables",
    "profile_name": null
}

# Now Variable.get("db_password") → fetches from SSM automatically
# Credentials rotate in SSM without redeploying Airflow
```

### Connection Security

```python
# ❌ NEVER: Hardcoded in DAG
conn_str = "postgresql://user:password@host/db"

# ✅ CORRECT: Named connection (encrypted in DB, or from secrets backend)
from airflow.hooks.base import BaseHook
conn = BaseHook.get_connection("prod_postgres")

# ✅ BEST: Secrets backend — credential rotation without Airflow redeploy
```

### Interview Answer (4–6 lines)
"Airflow security has three layers: RBAC for UI access (built-in roles from Admin to Viewer, plus DAG-level permissions), connection encryption in the metadata DB, and secrets backends for production. I always configure a secrets backend — AWS Secrets Manager or HashiCorp Vault — in production so credentials are never stored in the Airflow database. This enables credential rotation without redeployment and satisfies SOC2/compliance audit requirements. I never hardcode credentials in DAG code: they appear in version control, task logs, and the parsed DAG state."

---

## 12. Multi-Tenant Airflow Platform Design

### One-liner
A multi-tenant Airflow platform isolates teams via queues, pools, RBAC, and connection namespacing — treating the scheduler as a shared resource with explicit governance.

### Why it matters
When multiple teams share an Airflow instance, one team's poorly written DAG can destabilize the entire platform. Platform engineers must build guardrails, not just infrastructure.

### Multi-Tenant Architecture Patterns

```
Multi-Tenant Platform:

Team A DAGs          Team B DAGs          Team C DAGs
    │                    │                    │
    ▼                    ▼                    ▼
┌─────────────────────────────────────────────────────┐
│                  Airflow Scheduler                  │
│             (shared control plane)                  │
└─────────────────────────────────────────────────────┘
         │               │               │
         ▼               ▼               ▼
    Team A Queue    Team B Queue    Backfill Queue
    (workers A)     (workers B)     (shared pool)
```

**Implementation:**

```python
# 1. Queue routing by team/workload type
SparkSubmitOperator(
    task_id="heavy_spark",
    queue="team_a_heavy",          # Dedicated worker queue
    pool="team_a_warehouse",       # Dedicated resource pool
)

# 2. Pool limits per team/resource
# airflow pools set team_a_warehouse_pool 20
# airflow pools set team_b_warehouse_pool 10
# airflow pools set external_api_pool 5

# 3. DAG tagging convention (enables filtered views)
@dag(tags=["team-a", "finance", "daily"])

# 4. Connection namespacing
conn_id = "team_a_prod_postgres"  # vs "team_b_prod_postgres"
```

### Platform Guardrails

```python
# Standardized DAG template (enforce via cookiecutter/CI check)
DEFAULT_ARGS = {
    "owner": "team-a",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=4),   # Prevent runaway tasks
    "on_failure_callback": team_slack_alert,
    "sla": timedelta(hours=6),
}

# CI validation checks for DAG quality
def validate_dag(dag):
    assert dag.tags, "DAG must have team tags"
    assert dag.default_args.get("owner"), "DAG must have owner"
    assert not dag.catchup, "catchup must be False for production DAGs"
    for task in dag.tasks:
        assert task.pool, f"Task {task.task_id} must specify a pool"
```

### KubernetesExecutor for Strongest Isolation

```yaml
# Pod template per team — complete dependency isolation
apiVersion: v1
kind: Pod
metadata:
  name: airflow-worker
spec:
  containers:
    - name: base
      image: team-a/airflow-worker:latest  # Team-specific image
      resources:
        requests:
          memory: "4Gi"
          cpu: "2"
        limits:
          memory: "8Gi"
          cpu: "4"
      env:
        - name: TEAM_ID
          value: "team-a"
```

### Interview Answer (4–6 lines)
"For a multi-tenant Airflow platform, I separate isolation concerns into three layers: queue/pool isolation for resource governance, RBAC for access control, and optional KubernetesExecutor for full execution isolation. Each team gets dedicated pools (capping their impact on warehouse/API resources), dedicated queues (routing to their worker pool), and connection namespacing. I enforce platform guardrails via CI checks — every DAG must have owner tags, pool assignments, and `catchup=False`. For the strictest isolation requirements — especially when teams have different dependencies — KubernetesExecutor with team-specific pod templates is the right architecture, though it trades startup latency for isolation."

---

## 13. CI/CD, Testing & DAG Quality

### One-liner
Production-quality DAGs require unit tests for task logic, DAG integrity checks, import validation, and automated deployment pipelines — not just manual UI testing.

### Why it matters
Broken DAG imports crash the scheduler. Non-idempotent tasks corrupt data silently. Without automated testing and deployment, DAG changes are high-risk production deployments.

### Testing Layers

```python
# 1. DAG integrity test — catches import errors, cycle detection
def test_dag_loads():
    from airflow.models import DagBag
    dag_bag = DagBag(dag_folder="dags/", include_examples=False)
    assert len(dag_bag.import_errors) == 0, f"DAG import errors: {dag_bag.import_errors}"

# 2. DAG structure tests
def test_dag_structure():
    dag = dag_bag.get_dag("orders_pipeline")
    assert dag is not None
    assert dag.catchup == False
    assert dag.default_args["retries"] == 3
    task_ids = [t.task_id for t in dag.tasks]
    assert "extract" in task_ids
    assert "load" in task_ids

# 3. Unit test task logic (separate callable functions)
def extract_orders(partition_date: str) -> str:
    # Pure function — testable without Airflow
    return f"s3://bucket/dt={partition_date}/orders.parquet"

def test_extract_orders():
    result = extract_orders("2024-01-01")
    assert "2024-01-01" in result
    assert result.startswith("s3://")
```

### CLI Testing in Development

```bash
# Test task locally without triggering a full DAG run
airflow tasks test orders_pipeline extract 2024-01-01

# Validate DAG structure and imports
airflow dags list
airflow dags show orders_pipeline

# Backfill test range
airflow dags backfill orders_pipeline --start-date 2024-01-01 --end-date 2024-01-03 --dry-run

# Force re-serialize after DAG changes
airflow dags reserialize
```

### CI/CD Pipeline for DAGs

```yaml
# .github/workflows/airflow-ci.yml
name: Airflow DAG CI

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - name: Install dependencies
        run: pip install apache-airflow pytest

      - name: DAG integrity check
        run: python -c "from airflow.models import DagBag; db = DagBag(); assert not db.import_errors"

      - name: Run DAG unit tests
        run: pytest tests/dags/ -v

      - name: Lint DAG files
        run: flake8 dags/ --max-line-length 100

  deploy:
    needs: test
    runs-on: ubuntu-latest
    if: github.ref == 'refs/heads/main'
    steps:
      - name: Sync DAGs to S3 (Managed Airflow / MWAA)
        run: aws s3 sync dags/ s3://airflow-bucket/dags/ --delete
```

### Interview Answer (4–6 lines)
"DAG testing has two distinct layers: structural validation — DAG import integrity, task count, catchup flags — and logic testing of the actual callable functions. I keep task logic in pure Python functions separated from the Airflow operator wiring, so they can be unit-tested without spinning up an Airflow environment. The critical first gate in any CI pipeline is the DagBag import test: any Python error in a DAG file causes an import error that crashes scheduler parsing for that file. I use `airflow tasks test` for local development validation and integrate deployment via S3 sync (for MWAA) or Git-sync (for Kubernetes-based deployments)."

---

## 14. Airflow 3.x — Migration & Key Changes

### One-liner
Airflow 3 is a major architectural evolution: stable DAG authoring SDK, Assets replacing Datasets, API Server separation, and Deadline Alerts replacing SLAs — requiring deliberate migration from 2.x.

### Why it matters
Airflow 3 is the current production target. Interviews increasingly cover Airflow 3 changes. Understanding the migration path demonstrates architectural currency.

### Airflow 2.x vs 3.x Comparison

| Area | Airflow 2.x | Airflow 3.x |
|------|-------------|-------------|
| **DAG authoring import** | `from airflow import DAG` | `from airflow.sdk import dag, task` |
| **Datasets** | `Dataset` class | Renamed to **Assets** |
| **Webserver** | Combined web + API | Separate **API Server** (independent scaling) |
| **Scheduling model** | Cron + Datasets | Cron + **Assets** + event-aware |
| **SLA mechanism** | `sla` parameter on tasks | **Deadline Alerts** (DAG/task-level, more flexible) |
| **Provider packaging** | Many bundled in core | `apache-airflow-providers-standard` split |
| **Plugin system** | Python-based | React-based UI plugin system (3.1+) |
| **CLI** | `airflow` commands | Stronger API-centered model (`airflowctl`) |
| **Logical date** | `execution_date` | `logical_date` (rename, clearer semantics) |

### Migration Path

```python
# Airflow 2.x style (still works but deprecated path)
from airflow import DAG
from airflow.decorators import task
from airflow.datasets import Dataset

with DAG("my_dag", schedule=[Dataset("s3://bucket/data/")]) as dag:
    @task
    def process():
        ...

# Airflow 3.x stable API
from airflow.sdk import dag, task, Asset

@dag(schedule=[Asset("s3://bucket/data/")])
def my_dag():
    @task
    def process():
        ...

my_dag()
```

### Key Breaking Changes

```python
# execution_date → logical_date
# 2.x
context['execution_date']      # datetime

# 3.x
context['logical_date']        # Same value, new name

# API Server is now separate — update health checks and monitoring
# Previously: webserver port 8080
# Now: API server on separate port (8080), webserver on different port

# SLA callbacks deprecated
# 2.x
dag = DAG(..., sla_miss_callback=my_callback)
task = BashOperator(..., sla=timedelta(hours=2))

# 3.x
# Use Deadline Alerts — different configuration model
```

### Interview Answer (4–6 lines)
"Airflow 3 is a major version with several architectural changes I need to address. The stable DAG authoring API moves to `from airflow.sdk import dag, task`, replacing the 2.x `from airflow import DAG`. Datasets are renamed to Assets with an expanded scheduling model including conditional and combined asset triggers. The webserver and API server are now separate processes — enabling independent scaling and cleaner API governance. SLAs are replaced by Deadline Alerts, which are more flexible and can be set at DAG or task level. For migration, I identify usage of deprecated imports, `sla` parameters, `execution_date` references, and Dataset usage, updating them systematically with DAG-level testing between increments."

---

## 15. Airflow vs. Alternatives

### One-liner
Airflow excels at complex, cross-system batch orchestration with rich ecosystem maturity; alternatives like Dagster, Prefect, and Argo trade some complexity for better developer experience or platform-native integration.

### Why it matters
Choosing the wrong orchestrator is a 3-year commitment. Architects are expected to know the trade-offs, not just know one tool deeply.

### Comparison Matrix

| Tool | Strength | Weakness | Best For |
|------|----------|----------|----------|
| **Airflow** | Ecosystem maturity, broad operator library, battle-tested | Complex setup, DAG-code quality sensitivity, older paradigms | Enterprise batch orchestration, cross-system workflows |
| **Dagster** | Asset-centric model, strong dev experience, software-defined assets | Smaller ecosystem, newer | Data-product teams, asset lineage focus |
| **Prefect** | Simpler local dev, Pythonic API, dynamic flows | Less mature enterprise ops | Teams wanting less ops overhead |
| **Argo Workflows** | Kubernetes-native, GitOps-friendly | Steep K8s learning curve, less data-specific | K8s-native batch, ML pipelines |
| **dbt Cloud** | Native dbt scheduling, job chaining | dbt-only, no cross-system orchestration | Pure dbt pipelines |
| **Step Functions** | AWS-native, serverless | Vendor lock-in, limited local dev | AWS-only pipelines |
| **cron** | Simple, zero overhead | No dependencies, retries, observability | Trivial standalone jobs |

### Decision Framework

```
Choose Airflow when:
  ✅ Cross-system orchestration (Spark + dbt + APIs + warehouses)
  ✅ Complex dependency graphs
  ✅ Strong backfill/replay requirements
  ✅ Team already has Airflow expertise
  ✅ Rich provider ecosystem needed

Choose Dagster when:
  ✅ Asset-centric thinking (data products vs tasks)
  ✅ Strong lineage and observability are top priorities
  ✅ Greenfield project, team open to new paradigms

Choose Prefect when:
  ✅ Fast iteration speed is top priority
  ✅ Team wants simpler local development
  ✅ Dynamic workflows that don't fit DAG patterns

Do NOT use Airflow:
  ❌ Real-time streaming control loops
  ❌ Sub-second latency requirements
  ❌ Replacing Spark/Flink for data processing
  ❌ Simple 3-task pipelines (cron is sufficient)
```

### Interview Answer (4–6 lines)
"I choose Airflow when I need complex cross-system batch orchestration with a rich provider ecosystem, strong backfill capabilities, and enterprise-grade reliability. Dagster's asset-centric model is compelling for teams that think in data products rather than tasks — its software-defined assets provide excellent lineage and observability. Prefect offers a simpler development experience but less mature enterprise operations. For a cloud-native K8s environment, Argo Workflows is worth considering. My selection criteria are: operating model maturity, asset abstraction needs, team expertise, and whether the team needs broad ecosystem coverage (Airflow wins) or cutting-edge developer experience (Dagster/Prefect)."

---

## 16. Astronomer Cosmos — Airflow + dbt Integration

### One-liner
Astronomer Cosmos renders dbt projects as native Airflow DAGs — giving each dbt model its own task with full dependency resolution, retry, and observability without custom glue code.

### Why it matters
The most common Airflow + dbt integration pattern. Instead of a single `BashOperator` running `dbt run` (black box), Cosmos creates a task per dbt model — enabling model-level retries, partial reruns, and visibility into exactly which transformation failed.

### Without Cosmos vs With Cosmos

```python
# ❌ WITHOUT Cosmos: Single black box task
BashOperator(
    task_id="dbt_run",
    bash_command="dbt run --project-dir /dbt --target prod",
    # If ANY model fails, entire dbt run fails — no partial retry
)

# ✅ WITH Cosmos: One task per dbt model, full DAG
from cosmos import DbtDag, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import SnowflakeUserPasswordProfileMapping

profile_config = ProfileConfig(
    profile_name="default",
    target_name="prod",
    profile_mapping=SnowflakeUserPasswordProfileMapping(
        conn_id="snowflake_conn",
        profile_args={"database": "ANALYTICS", "schema": "DBT_PROD"},
    ),
)

orders_dbt_dag = DbtDag(
    dag_id="orders_dbt_pipeline",
    project_config=ProjectConfig("/usr/local/airflow/dbt/orders"),
    profile_config=profile_config,
    execution_config=ExecutionConfig(
        dbt_executable_path="/usr/local/airflow/dbt_venv/bin/dbt",
    ),
    schedule_interval="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    operator_args={
        "pool": "dbt_pool",
        "retries": 2,
    },
)
```

### Cosmos Execution Modes

| Mode | Description | Use Case |
|------|-------------|----------|
| `local` | Runs dbt locally in worker process | Simple deployments |
| `virtualenv` | dbt in isolated venv per task | Dependency isolation |
| `docker` | dbt in Docker container | Full environment isolation |
| `kubernetes` | dbt in K8s pod | Cloud-native isolation |

### What Cosmos Gives You

```
Without Cosmos (single BashOperator):
├── One task: "dbt_run"
├── On failure: re-run ALL models from scratch
├── Airflow UI: no visibility into which model failed
└── Retries: retry the entire dbt project

With Cosmos (one task per model):
├── 50 dbt models = 50 Airflow tasks
├── Dependencies auto-resolved from dbt DAG
├── On failure: retry only the failed model + downstream
├── Airflow UI: see exactly which model failed and its logs
├── Selective re-runs: clear only failed branch
└── Tags: run specific tags/selectors via Airflow UI
```

### Interview Answer (4–6 lines)
"Astronomer Cosmos is the production standard for Airflow + dbt integration. Without it, the typical pattern is a single BashOperator running `dbt run` — a black box where a single model failure fails the entire run with no visibility. Cosmos reads the dbt manifest and creates one Airflow task per dbt model, inheriting all dbt dependency relationships. This enables model-level retries, selective reruns from the Airflow UI, and full observability into which specific transformation failed. It supports multiple execution modes from local virtualenv to Kubernetes pods for different isolation requirements. I use Cosmos in any production environment where dbt runs within an Airflow-orchestrated pipeline."

---

## 17. Anti-Patterns, Interview Traps & System Design Scenarios

### Common Anti-Patterns

| Anti-Pattern | Why It's Bad | Correct Approach |
|-------------|-------------|------------------|
| Heavy compute in `PythonOperator` | Worker becomes compute engine; no scalability | Submit to Spark/dbt/warehouse; pass result path |
| Large payloads via XCom | Bloats metadata DB; degrades performance | Write to S3; pass path via XCom |
| Classic sensors in poke mode at scale | Blocks all worker slots | Use `deferrable=True` sensors |
| `depends_on_past=True` everywhere | Creates cascading blocked pipelines | Only use for genuine sequential partition dependency |
| Generating 1 task per file/row | Scheduler/DB explosion | Batch small items; use dynamic mapping with cardinality cap |
| Business logic in DAG files | Slows scheduler parsing; untestable | Move to importable modules or external systems |
| Cross-DAG ExternalTaskSensor webs | Brittle coupling; debugging nightmare | Use Assets/Datasets for loose coupling; or consolidate DAGs |
| `catchup=True` with non-idempotent tasks | Data corruption on deploy | `catchup=False`; explicit backfills; idempotent tasks |
| No pools for downstream protection | Airflow saturates warehouse/API | Pools per resource; concurrency caps |
| Streaming use case built on Airflow | Wrong tool; latency and overhead | Kafka + Flink/Spark Streaming; Airflow for reconciliation only |

### Interview Trick Questions & Model Answers

**"Can Airflow do real-time streaming?"**
> "Technically you can set `schedule='*/1 * * * *'` for minute-level frequency, but architecturally Airflow is the wrong tool for streaming. Each DAG run has scheduling overhead, the metadata DB is updated for every task state, and the minimum latency is minutes. For sub-minute latency, use Kafka + Flink or Spark Structured Streaming. Airflow's role in a streaming architecture is downstream batch: compaction, reconciliation, late data repair, and ML retraining triggered by batch readiness."

**"Should every database table have its own DAG task?"**
> "Not necessarily — it depends on the trade-off between retry isolation and scheduler overhead. With 10,000 tables, one task per table creates 10,000 TIs per run — each causing DB writes, state transitions, and log entries. The better approach is metadata-driven batching: group small tables into batch tasks, reserve individual tasks for large or high-priority tables, and use pools to cap warehouse concurrency. The goal is right-sized retry isolation, not maximum granularity."

**"How do you pass data between tasks?"**
> "Small metadata (paths, IDs, counts) via XCom. Real data via object storage — write to S3/GCS and pass the path. For larger structured results, write to a staging table in the warehouse and pass the table reference. Never pass DataFrames or file contents through XCom — it bloats the metadata DB and is a known anti-pattern."

**"Why is your DAG not running when you expect it to?"**
> "This is almost always a logical date vs execution time misunderstanding. Airflow schedules for a data interval, then triggers after the interval closes. A DAG with `schedule='@daily'` and `start_date=2024-01-01` will first run at 2024-01-02 00:00:00 — processing Jan 1's data. Also check `catchup`, `max_active_runs` limits, pool exhaustion, and scheduler health."

**"Would you use SubDAGs?"**
> "No — SubDAGs are deprecated and caused operational complexity: deadlocks, confusing state, poor observability. TaskGroups replace SubDAGs for visual organization without execution isolation implications. For actual execution isolation across teams, use separate DAGs or KubernetesExecutor with pod templates."

### System Design Scenarios

#### Scenario: "Design orchestration for 20,000 daily table loads"

```
Requirements gathering:
├── SLAs per table tier (critical vs standard)
├── Warehouse concurrency limits
├── Failure isolation requirements
└── Team ownership model

Architecture:
├── Metadata-driven dynamic DAG generation or task mapping
├── External compute does actual loads (not Airflow workers)
├── Pools per warehouse/resource class (cap at warehouse limit)
├── Priority queues: critical tables → dedicated workers
├── Batch micro-tables into grouped tasks (reduce TI explosion)
└── Alerting by domain, not per-table

Scale controls:
├── Limit mapped task cardinality per run
├── Rate-limit warehouse via pools
├── Separate backfill queue from production queue
└── Off-peak scheduling for non-SLA tables

Principal-level answer: "I optimize for bounded scheduler load and warehouse protection,
not maximum DAG purity."
```

#### Scenario: "DAG intermittently missing SLAs"

```
Diagnostic approach:
├── Which stage is slow: scheduled → queued → running?
│   ├── Scheduled: scheduler/dependency evaluation issue
│   ├── Queued: executor/worker/pool capacity
│   └── Running: external system or task logic
├── Is it consistent across all runs or intermittent?
│   ├── Intermittent: data skew, sensor waits, noisy-neighbor
│   └── Consistent: architectural issue
└── Is it one DAG or all DAGs?
    ├── One DAG: pool starvation, specific dependency, data volume skew
    └── All DAGs: metadata DB pressure, scheduler overload

Fixes:
├── Replace classic sensors with deferrable sensors
├── Add dedicated pool for SLA-critical pipeline
├── Move heavy compute out of PythonOperator
├── Add precomputed manifests (don't list S3 at runtime)
└── Investigate partition skew (one date has 10x data)
```

#### Scenario: "Near-real-time ingestion — use Airflow?"

```
Answer: Usually NOT as the core streaming engine.

Use Kafka/Kinesis + Flink/Spark Structured Streaming for:
├── Sub-minute latency
├── High-throughput event processing
└── Stateful stream processing

Use Airflow for downstream batch:
├── Periodic compaction (micro-batch to optimized format)
├── Reconciliation (late data detection and repair)
├── Downstream batch dependencies (reporting, ML)
└── Operational orchestration (reprocessing, maintenance)

"Airflow handles the batch lifecycle around streaming data;
it doesn't replace the stream processor."
```

### Quick Reference: Bottleneck Diagnosis

```
Task stuck in SCHEDULED  → Scheduler issue, DB contention, dependency cycle
Task stuck in QUEUED     → Executor capacity, pool exhausted, worker offline
Task RUNNING but slow    → External system, task logic, resource constraints
All DAGs slow            → Metadata DB overload, scheduler parse time
Only some DAGs slow      → Pool starvation, queue routing, noisy neighbor
Intermittent failures    → Transient external failures, data skew, sensor waits
```

### One-Line Interview Positioning Phrases

- *"I use Airflow to orchestrate, not to process."*
- *"At scale, scheduler throughput and metadata DB pressure dominate — not worker count."*
- *"I design DAGs around ownership, failure domains, and replayability."*
- *"I treat backfill as a controlled replay, not just rerunning the DAG."*
- *"I cap concurrency to protect downstream systems, not just Airflow workers."*
- *"I optimize for end-to-end cost of freshness, not freshness in isolation."*
- *"My first question is always: which stage is the task stuck in?"*

---

*Document complete. 17 topics. Senior/Architect/Staff level. Interview + production ready.*
