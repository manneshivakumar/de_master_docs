# Data Quality, Governance & Security — Master Reference
*Senior / Architect / Staff Engineer Level | Single Source of Truth*

---

## Table of Contents

1. [Data Quality Fundamentals](#1-data-quality-fundamentals)
2. [Quality Dimensions & Check Taxonomy](#2-quality-dimensions--check-taxonomy)
3. [Great Expectations — Framework Deep Dive](#3-great-expectations--framework-deep-dive)
4. [dbt Tests — Quality in Transformation](#4-dbt-tests--quality-in-transformation)
5. [Data Observability — Beyond Static Checks](#5-data-observability--beyond-static-checks)
6. [Data Contracts](#6-data-contracts)
7. [Data Mesh Architecture](#7-data-mesh-architecture)
8. [Data Governance Framework](#8-data-governance-framework)
9. [Data Lineage & Catalog](#9-data-lineage--catalog)
10. [Access Control — RBAC, ABAC & Column/Row Security](#10-access-control--rbac-abac--columnrow-security)
11. [Encryption, Tokenization & PII Protection](#11-encryption-tokenization--pii-protection)
12. [Compliance — GDPR, CCPA, HIPAA, SOC2](#12-compliance--gdpr-ccpa-hipaa-soc2)
13. [Unity Catalog & Platform Governance (Databricks)](#13-unity-catalog--platform-governance-databricks)
14. [Data Quality Anti-Patterns & Interview Scenarios](#14-data-quality-anti-patterns--interview-scenarios)

---

## 1. Data Quality Fundamentals

### One-liner
Data quality is fitness for decision-making and downstream operational use — measured across completeness, validity, uniqueness, consistency, timeliness, and accuracy — with observability providing the "why" when quality degrades.

### Why it matters
Bad data doesn't fail loudly — it silently corrupts dashboards, ML models, and financial reports. A senior data engineer must design quality as an architectural concern, not an afterthought.

### Quality vs Observability Distinction

| Concept | Question It Answers | How Implemented |
|---------|--------------------|-----------------| 
| **Data Quality** | "Is this dataset acceptable?" | Rules, tests, assertions, constraints |
| **Data Observability** | "Why did it degrade, where, and what is impacted?" | Anomaly detection, lineage, metrics, alerting |

> Senior-level framing: Don't conflate quality checks with observability. Quality gates block bad data; observability diagnoses system health over time.

### Quality Check Taxonomy

```
Quality check layers:

Syntactic quality (easy to automate):
├── Nullability: order_id IS NOT NULL
├── Type validity: amount is a number, not a string
├── Range: age BETWEEN 0 AND 150
├── Uniqueness: order_id has no duplicates
└── Referential integrity: customer_id exists in dim_customer

Semantic quality (requires business knowledge):
├── Metric consistency: revenue in orders = revenue in finance report
├── Business rule: closed orders have a closed_date
├── Cross-table reconciliation: sum of line items = order total
└── Domain meaning: status values follow correct state machine transitions
```

### Reliability Model (5-Stage)

```
Detection → Diagnosis → Containment → Recovery → Prevention

Detection:  Alert fires within 5 minutes of quality degradation
Diagnosis:  Root cause identified via lineage + correlated signals
Containment: Bad data quarantined; downstream consumption paused
Recovery:   Reprocessing triggered; consumers notified when clean
Prevention: Root cause addressed; contract or check added upstream
```

### Design Principles

- **Test at multiple layers**: ingestion, transformation, serving, and KPI layer
- **Shift left**: validate before landing, before publish, before consumers are affected
- **Tier checks by criticality**: blocking for financial/regulatory data; warnings for exploratory data
- **Risk-based coverage**: invest most in high-fanout upstream assets, not uniform coverage
- **Ownership**: every alert must have a named owner or it becomes noise
- **SLOs, not just alerts**: define freshness SLO, completeness SLO, reconciliation SLO

### Interview Answer (4–6 lines)
"I separate data quality (fitness for use) from observability (ability to diagnose health). Quality checks answer 'is this acceptable?' while observability answers 'why did it degrade, where, and what's affected?' I design checks at multiple layers — ingestion, transformation, and serving — with tiered severity: blocking checks for financial/regulatory data, warnings for non-critical paths. The architecture principle I follow is shift-left: catch bad data before it reaches consumers, not after. Every quality alert must have a named owner — otherwise it becomes noise the platform ignores."

---

## 2. Quality Dimensions & Check Taxonomy

### One-liner
The eight quality dimensions — completeness, validity, uniqueness, consistency, timeliness, accuracy, integrity, and reasonableness — provide a structured vocabulary for designing comprehensive quality checks.

### Why it matters
Without a taxonomy, quality coverage is ad hoc. Knowing the eight dimensions lets you systematically identify gaps and design checks that cover both known and novel failure modes.

### Eight Quality Dimensions

| Dimension | Definition | Example Check |
|-----------|-----------|---------------|
| **Completeness** | Expected data is present | `order_id IS NOT NULL`; row count within expected range |
| **Validity** | Data conforms to format/range rules | Email matches regex; age between 0–150; status in allowed values |
| **Uniqueness** | No unintended duplicates | `GROUP BY order_id HAVING COUNT(*) > 1` finds 0 rows |
| **Consistency** | Data agrees across systems/tables | Sum of line items = order total; counts reconcile across stages |
| **Timeliness** | Data is fresh enough for use | Max event timestamp within last 2 hours of expected load |
| **Accuracy** | Data reflects real-world truth | Sampled records match source system |
| **Integrity** | Referential relationships are valid | All foreign keys resolve to parent table |
| **Reasonableness** | Values are statistically plausible | Daily order count within ±30% of 30-day average |

### SQL Quality Check Patterns

```sql
-- Completeness
SELECT COUNT(*) as null_order_ids
FROM orders
WHERE order_id IS NULL;

-- Uniqueness
SELECT order_id, COUNT(*) as cnt
FROM orders
GROUP BY order_id
HAVING COUNT(*) > 1;  -- Should return 0 rows

-- Referential Integrity
SELECT o.customer_id
FROM orders o
LEFT JOIN customers c ON o.customer_id = c.customer_id
WHERE c.customer_id IS NULL;  -- Orphaned orders

-- Timeliness / Freshness
SELECT
    MAX(event_ts) AS latest_event,
    CURRENT_TIMESTAMP - MAX(event_ts) AS lag_duration
FROM fact_events;

-- Cross-stage Reconciliation
SELECT
    (SELECT COUNT(*) FROM raw_orders WHERE dt = CURRENT_DATE) AS raw_count,
    (SELECT COUNT(*) FROM silver_orders WHERE dt = CURRENT_DATE) AS silver_count;
-- Expected: silver_count = raw_count (minus legitimate exclusions)

-- Distribution Drift Detection
SELECT
    status,
    COUNT(*) AS cnt,
    COUNT(*) * 100.0 / SUM(COUNT(*)) OVER () AS pct
FROM orders
WHERE order_date >= CURRENT_DATE - INTERVAL '7 days'
GROUP BY status;
-- Compare to baseline distribution; flag >20% shift
```

### Warn vs Fail Thresholds

```yaml
# Quality check thresholds
checks:
  - name: order_id_null_rate
    type: not_null
    column: order_id
    thresholds:
      warn: 0.001   # Warn if null rate > 0.1%
      fail: 0.01    # Fail pipeline if null rate > 1%
      
  - name: daily_row_count
    type: row_count_within_range
    thresholds:
      warn: "< (avg_7d * 0.7) OR > (avg_7d * 1.5)"   # ±30-50% of rolling avg
      fail: "< (avg_7d * 0.5) OR > (avg_7d * 2.0)"   # ±50-100% of rolling avg
```

### Interview Answer (4–6 lines)
"I structure quality checks across eight dimensions: completeness (nullability, row count), validity (format, range, accepted values), uniqueness (deduplication), consistency (cross-table reconciliation), timeliness (freshness lag), accuracy (source validation), integrity (referential checks), and reasonableness (statistical drift detection). The most commonly missed dimensions are consistency — does the order total reconcile across the pipeline stages? — and reasonableness — is the row count statistically plausible versus historical patterns? I use tiered thresholds: warn at moderate deviation (alert but don't block), fail at severe deviation (block publication). Static thresholds rot as business grows; I prefer rolling baselines for volume and distribution checks."

---

## 3. Great Expectations — Framework Deep Dive

### One-liner
Great Expectations (GX) is an open-source Python framework for defining, validating, and documenting data quality expectations as code — enabling reusable, version-controlled quality checks integrated into data pipelines.

### Why it matters
GX provides a structured way to define quality expectations declaratively, connect them to any data source (SQL, Spark, Pandas, S3), and generate documentation — making quality a reproducible, auditable process rather than ad hoc SQL queries.

### GX Core Concepts

```python
import great_expectations as gx

# Initialize DataContext (GX project)
context = gx.get_context()

# 1. Connect to data source
datasource = context.data_sources.add_spark(
    name="orders_spark",
    spark_config={},
)
asset = datasource.add_dataframe_asset(name="orders_df")
batch_def = asset.add_batch_definition_whole_dataframe("orders_batch")

# 2. Define Expectation Suite (collection of checks)
suite = context.suites.add(
    gx.ExpectationSuite(name="orders_quality_suite")
)

# 3. Add Expectations
suite.add_expectation(
    gx.expectations.ExpectColumnValuesToNotBeNull(column="order_id")
)
suite.add_expectation(
    gx.expectations.ExpectColumnValuesToBeUnique(column="order_id")
)
suite.add_expectation(
    gx.expectations.ExpectTableRowCountToBeBetween(
        min_value=10_000,
        max_value=500_000,
    )
)
suite.add_expectation(
    gx.expectations.ExpectColumnValuesToBeBetween(
        column="total_amount",
        min_value=0,
        max_value=100_000,
    )
)
suite.add_expectation(
    gx.expectations.ExpectColumnValuesToBeInSet(
        column="status",
        value_set=["pending", "confirmed", "shipped", "delivered", "cancelled"],
    )
)

# 4. Create Validation Definition and run
validation_def = context.validation_definitions.add(
    gx.ValidationDefinition(
        name="orders_validation",
        data=batch_def,
        suite=suite,
    )
)

results = validation_def.run()
print(f"Validation {'PASSED' if results.success else 'FAILED'}")
print(f"Success rate: {results.statistics['success_percent']:.1f}%")
```

### GX in Airflow Pipeline (Gate Pattern)

```python
from airflow.decorators import task, dag
from great_expectations.core.batch import BatchRequest
import great_expectations as gx

@dag(schedule="@daily", catchup=False)
def orders_pipeline():

    @task
    def extract_and_validate():
        context = gx.get_context()
        
        # Run validation as quality gate
        results = context.run_checkpoint("orders_checkpoint")
        
        if not results["success"]:
            # Get failed expectations
            failures = [
                f"{res['expectation_config']['expectation_type']}: {res['result']}"
                for res in results["run_results"].values()
                if not res["success"]
            ]
            raise ValueError(f"Data quality gate failed:\n" + "\n".join(failures))
        
        return "s3://bucket/orders/validated/"
    
    @task
    def transform(validated_path: str):
        # Only runs if validation passed
        ...
    
    transform(extract_and_validate())
```

### Key GX Expectations by Dimension

```python
# Completeness
gx.expectations.ExpectColumnValuesToNotBeNull(column="order_id")
gx.expectations.ExpectTableRowCountToBeGreaterThan(value=0)

# Validity
gx.expectations.ExpectColumnValuesToMatchRegex(column="email", regex=r"^[^@]+@[^@]+\.[^@]+$")
gx.expectations.ExpectColumnValuesToBeBetween(column="age", min_value=0, max_value=150)

# Uniqueness
gx.expectations.ExpectColumnValuesToBeUnique(column="order_id")
gx.expectations.ExpectCompoundColumnsToBeUnique(column_list=["order_id", "line_id"])

# Referential Integrity (multi-table)
gx.expectations.ExpectColumnValuesToBeInSet(column="status",
    value_set=["pending", "active", "closed"])

# Volume / Reasonableness
gx.expectations.ExpectTableRowCountToBeBetween(min_value=100_000, max_value=2_000_000)
```

### Interview Answer (4–6 lines)
"Great Expectations defines quality expectations as code — version-controlled, reusable, and executable against any data source. I use it as a pipeline gate: after extraction, before transformation, and before publication to consumers. The three key patterns are: Expectation Suites (collection of checks), Checkpoints (suites + data sources, executed as a pipeline step), and Data Docs (auto-generated HTML documentation of results). For blocking quality gates, I integrate GX into Airflow with a task that raises an exception on failure, preventing downstream tasks from running on bad data. For monitoring (non-blocking), I publish GX results to observability dashboards alongside pipeline metrics."

---

## 4. dbt Tests — Quality in Transformation

### One-liner
dbt provides schema tests (generic, declarative) and data tests (custom SQL assertions) that run at transformation time — making quality checks a first-class part of the transformation layer.

### Why it matters
dbt tests execute at the moment of transformation, catching quality issues before data reaches the serving layer. They're version-controlled alongside model code, enabling quality-as-code.

### Generic (Schema) Tests

```yaml
# models/schema.yml
models:
  - name: fact_orders
    description: "Order line item fact table"
    columns:
      - name: order_id
        tests:
          - not_null
          - unique  # Grain enforcement

      - name: customer_id
        tests:
          - not_null
          - relationships:
              to: ref('dim_customer')
              field: customer_sk  # Referential integrity

      - name: status
        tests:
          - accepted_values:
              values: ['pending', 'confirmed', 'shipped', 'delivered', 'cancelled']

      - name: total_amount
        tests:
          - not_null
          - dbt_utils.accepted_range:
              min_value: 0
              inclusive: true

    tests:
      - dbt_utils.unique_combination_of_columns:
          combination_of_columns:
            - order_id
            - line_id  # Compound grain test
```

### Custom (Singular) Tests

```sql
-- tests/assert_orders_reconcile_with_payments.sql
-- Fails if order total doesn't match payment total within 1%

WITH order_totals AS (
    SELECT order_id, SUM(total_amount) AS order_total
    FROM {{ ref('fact_orders') }}
    GROUP BY order_id
),
payment_totals AS (
    SELECT order_id, SUM(payment_amount) AS payment_total
    FROM {{ ref('fact_payments') }}
    GROUP BY order_id
)
SELECT
    o.order_id,
    o.order_total,
    p.payment_total,
    ABS(o.order_total - p.payment_total) AS discrepancy
FROM order_totals o
JOIN payment_totals p ON o.order_id = p.order_id
WHERE ABS(o.order_total - p.payment_total) / NULLIF(o.order_total, 0) > 0.01
-- Returns rows if discrepancy > 1% → test fails
```

### dbt Macros for Reusable Checks

```sql
-- macros/test_freshness_by_partition.sql
{% macro test_freshness_by_partition(model, column_name, max_lag_hours=2) %}
    SELECT COUNT(*) AS stale_count
    FROM {{ model }}
    WHERE {{ column_name }} < CURRENT_TIMESTAMP - INTERVAL '{{ max_lag_hours }} hours'
    AND dt = CURRENT_DATE
{% endmacro %}
```

### Test Severity & Thresholds

```yaml
# dbt v1.6+ test severity
- name: order_id
  tests:
    - not_null:
        severity: error     # Blocks pipeline
    - unique:
        severity: warn      # Flags but continues

# Threshold-based test
- name: daily_order_count
  tests:
    - dbt_utils.accepted_range:
        min_value: 1000
        max_value: 50000
        severity: warn
        config:
          warn_if: ">= 1"   # Warn if 1+ rows fail
          error_if: ">= 100"  # Error if 100+ rows fail
```

### Interview Answer (4–6 lines)
"dbt tests are quality-as-code: generic tests (not_null, unique, relationships, accepted_values) enforce structural invariants at the column level, while singular tests contain custom SQL assertions for business-rule validation and cross-table reconciliation. I use the compound grain test (`dbt_utils.unique_combination_of_columns`) on every fact table to prevent silent grain violations. Test severity is tiered: blocking errors for financial and regulatory checks, warnings for distribution drift and soft rules. dbt's test execution model runs checks as SQL queries against the materialized models, so they work across any SQL warehouse without a separate testing framework. I add freshness tests on sources and reconciliation singular tests between transformation stages for end-to-end coverage."

---

## 5. Data Observability — Beyond Static Checks

### One-liner
Data observability provides continuous visibility into pipeline health through five signals — freshness, volume, schema, distribution, and lineage — enabling proactive detection of quality degradation before consumers notice.

### Why it matters
Static rule-based checks catch known failure modes. Observability catches unknown unknowns: subtle distribution shifts, schema drift, upstream data anomalies, and novel failure patterns that static thresholds miss.

### Five Pillars of Data Observability

```
1. FRESHNESS
   "Is data arriving on time?"
   - Monitor: max(event_timestamp) per table
   - Alert: lag > SLA threshold (e.g., > 2 hours for hourly pipeline)

2. VOLUME
   "Is the expected amount of data present?"
   - Monitor: row count per table per partition
   - Alert: count drops 50% from rolling 7-day average

3. SCHEMA
   "Has the structure changed unexpectedly?"
   - Monitor: column count, column types, nullable vs not-null
   - Alert: new column added, column type changed, column dropped

4. DISTRIBUTION
   "Are value distributions normal?"
   - Monitor: null rate, cardinality, statistical moments per column
   - Alert: null rate increased from 0% to 5% for order_id

5. LINEAGE
   "What upstream/downstream is affected?"
   - Monitor: DAG of table dependencies
   - Alert: upstream table freshness affects all downstream consumers
```

### Anomaly Detection Patterns

```sql
-- Volume anomaly: compare today vs rolling baseline
WITH daily_counts AS (
    SELECT
        dt,
        COUNT(*) AS row_count
    FROM fact_orders
    GROUP BY dt
),
rolling_stats AS (
    SELECT
        dt,
        row_count,
        AVG(row_count) OVER (ORDER BY dt ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS avg_7d,
        STDDEV(row_count) OVER (ORDER BY dt ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS std_7d
    FROM daily_counts
)
SELECT
    dt,
    row_count,
    avg_7d,
    (row_count - avg_7d) / NULLIF(std_7d, 0) AS z_score
FROM rolling_stats
WHERE ABS((row_count - avg_7d) / NULLIF(std_7d, 0)) > 3  -- 3-sigma anomaly
ORDER BY dt DESC;
```

### Observability Platform Architecture

```
Signals collected:
├── Pipeline metrics (Airflow/Spark): runtime, row counts, errors
├── Table metadata (Glue/Hive catalog): schema changes, partition additions
├── Query patterns (Athena/Redshift): freshness from last query, scan patterns
└── Custom probes: scheduled SQL checks every 15 min

Correlated alerting (reduce noise):
├── Freshness anomaly + upstream job failure → root cause: upstream
├── Volume drop + no schema change → suspicious: data issue
├── Distribution shift + new code deployed → likely: code change
└── All signals normal + user reports error → investigate business rules

Tooling options:
├── Open source: Elementary (dbt-native), OpenLineage + Marquez
├── Managed: Monte Carlo, Anomalo, DataFold, Bigeye
└── Cloud-native: AWS CloudWatch metrics, Azure Monitor, GCP DQ checks
```

### Elementary (dbt-Native Observability)

```yaml
# packages.yml — add Elementary
packages:
  - package: elementary-data/elementary
    version: 0.13.0

# dbt_project.yml — enable Elementary
models:
  elementary:
    +schema: elementary

# Models now automatically get:
# - Row count monitoring
# - Schema change detection
# - Column-level anomaly detection
# - dbt test result history
```

### Interview Answer (4–6 lines)
"Data observability goes beyond static checks to monitor five continuous signals: freshness (is data arriving on time?), volume (are expected row counts present?), schema (has structure changed?), distribution (are value distributions normal?), and lineage (what's the downstream impact?). Static rule-based checks miss novel failures — a distribution shift in the status column that doesn't violate any explicit rule but indicates a business process change. I correlate signals before alerting: a volume drop alone might be seasonal; a volume drop + upstream job failure + downstream report complaint is a confirmed incident. For dbt-centric stacks, Elementary provides native observability on top of dbt without a separate platform. For enterprise scale, Monte Carlo or Anomalo provide automated anomaly detection with lineage integration."

---

## 6. Data Contracts

### One-liner
A data contract is a formal, versioned agreement between a data producer and consumer specifying schema, SLAs, quality rules, semantics, and change governance — the foundation for reliable cross-team data sharing.

### Why it matters
Without contracts, a producer can add, rename, or drop columns and silently break dozens of downstream consumers. Contracts shift quality left and make breaking changes governed, notified, and versioned.

### Data Contract Structure (ODCS Standard)

```yaml
# data-contract.yaml — Orders domain (Open Data Contract Standard)
apiVersion: v2.3.0
kind: DataContract
id: urn:datacontract:orders:order-events:v1
info:
  title: Order Events
  version: 1.2.0
  description: "Streaming events for all order lifecycle transitions"
  owner: orders-platform-team
  contact:
    slack: "#orders-platform"
    email: orders-platform@company.com

servers:
  production:
    type: kafka
    host: kafka.company.com:9092
    topic: orders.order-events.v1
    format: avro
  analytics:
    type: s3
    location: s3://data-lake/orders/order_events_v1/
    format: parquet
    partition_by: ["dt"]

schema:
  fields:
    - name: order_id
      type: string
      nullable: false
      pii: false
      description: "Globally unique order identifier (UUID v4)"
    - name: customer_id
      type: string
      nullable: false
      pii: true
      classification: internal
    - name: event_type
      type: string
      nullable: false
      enum: [CREATED, CONFIRMED, SHIPPED, DELIVERED, CANCELLED, REFUNDED]
    - name: event_timestamp
      type: timestamp
      nullable: false
    - name: order_total_usd
      type: double
      nullable: true  # Not available at CREATED state

quality:
  checks:
    - "row_count > 0"
    - "freshness(event_timestamp) < 1h"
    - "missing_count(order_id) = 0"
    - "duplicate_count(order_id, event_type, event_timestamp) = 0"
    - "invalid_count(event_type) = 0"

sla:
  freshness: "PT1H"          # Max 1-hour lag
  completeness: "99.9%"
  uptime: "99.5%"
  breaking_change_notice: "14 days"  # Lead time for breaking changes

changelog:
  - version: 1.2.0
    date: 2025-01-15
    changes: "Added order_total_usd field (nullable, backward compatible)"
  - version: 1.0.0
    date: 2024-03-01
    changes: "Initial release"
```

### Contract Enforcement in CI/CD

```python
# data_contract_validator.py — run in producer pipeline CI
from datacontract.cli import DataContract

def validate_schema_compliance():
    """Block deployment if schema violates contract."""
    contract = DataContract(data_contract_file="data-contract.yaml")
    run = contract.test()
    
    if run.result != "passed":
        failed_checks = [c for c in run.checks if not c.passed]
        raise Exception(
            f"Data contract validation FAILED:\n" +
            "\n".join(f"  - {c.name}: {c.reason}" for c in failed_checks)
        )
    
    print("✅ Data contract validation passed — safe to deploy")

# Consumer-side: schema compatibility check on every ingestion
def check_backward_compatibility(new_schema, contract_schema):
    """Ensure new schema is backward compatible with contract."""
    contract_columns = {f['name']: f for f in contract_schema['fields']}
    
    for column in contract_schema['fields']:
        if column['nullable'] == False:
            # Required columns must be present
            assert column['name'] in [c['name'] for c in new_schema], \
                f"Required column '{column['name']}' missing from new schema"
```

### Contract Change Governance

```
Breaking change process:
1. Producer files a "breaking change request" (PR in contract repo)
2. All registered consumers notified (Slack + email)
3. 14-day deprecation window (or contractual period)
4. Dual-publish period: old version + new version simultaneously
5. Consumers migrate; producer deprecates old version
6. Contract version bumped: 1.x → 2.0

Non-breaking change process:
1. Add nullable column → immediate deploy
2. Expand enum values → immediate deploy
3. Update documentation → immediate deploy
```

### Interview Answer (4–6 lines)
"A data contract is a formal versioned agreement between producer and consumer specifying schema, quality rules, freshness SLAs, and change governance. Without contracts, a producer can rename a column and silently break 20 downstream consumers — there's no mechanism to prevent or notify. I implement contracts as YAML files in version control (ODCS format), enforced in the producer's CI/CD pipeline: schema validation runs before deployment, and breaking changes require a deprecation window with consumer notification. The critical contract elements are: schema with types and nullability, SLA (freshness, completeness, uptime), quality checks, ownership/contact, and a changelog with semantic versioning. Contracts shift quality left — problems are caught at producer deploy time, not at consumer query time."

---

## 7. Data Mesh Architecture

### One-liner
Data Mesh is an organizational paradigm that decentralizes data ownership to business domains — treating data as a product, with each domain responsible for its own data pipelines, quality, and serving.

### Why it matters
Centralized data platforms become bottlenecks as organizations scale. Data Mesh distributes ownership to the teams with domain expertise, while federated governance ensures cross-domain interoperability.

### Four Foundational Principles (Zhamak Dehghani)

```
1. DOMAIN OWNERSHIP
   ├── Each business domain (Orders, Customers, Payments) owns its data end-to-end
   ├── Domain teams: ingestion, transformation, quality, serving
   └── Analogy: microservices for data — Conway's Law applied to data architecture

2. DATA AS A PRODUCT
   ├── Data is a first-class product with an owner, SLA, versioning, and consumers
   ├── DATSINAV properties: Discoverable, Addressable, Trustworthy, Self-describing,
   │   Interoperable, Natively accessible, Valuable standalone
   └── Contrast: "data as a side effect" = tables as byproducts of operational systems

3. SELF-SERVE DATA INFRASTRUCTURE
   ├── Platform team provides: compute, storage, catalog, CI/CD, monitoring templates
   ├── Domain teams use the platform like a cloud service
   └── Golden paths: pre-built templates for data product creation

4. FEDERATED COMPUTATIONAL GOVERNANCE
   ├── Global: security policies, PII handling, quality standards, interoperability
   ├── Local: domain teams choose tech stack, transformation logic, serving interface
   └── Governance automated via policy-as-code, not manual approval tickets
```

### Data Mesh vs Centralized Platform

| Aspect | Centralized Platform | Data Mesh |
|--------|---------------------|-----------|
| **Ownership** | Central DE team | Domain teams |
| **Scaling** | Linear (team grows with data) | Distributed (domain teams grow independently) |
| **Domain expertise** | Often lacks domain context | Built-in (domain engineers) |
| **Bottleneck** | Single team is the bottleneck | Bottleneck distributed |
| **Governance** | Centralized, consistent | Federated, potentially inconsistent |
| **Interoperability** | Easier (single catalog) | Requires data contracts + standards |
| **When to use** | Small-medium org; < 5 domains | Large org; > 5 distinct domains; domain expertise critical |

### Data Product Interface Contract

```
Data product = domain-owned, published dataset with:
├── Stable URI: prod://orders/v1/order_events
├── Schema contract (YAML)
├── Quality SLA (freshness, completeness, uptime)
├── Serving interface (S3/Kafka/REST/Table)
└── Owner + support channel

Platform provides:
├── Catalog registration (DataHub, Unity Catalog)
├── Quality monitoring templates
├── Access management (Lake Formation / Unity)
└── CI/CD pipeline templates

Domain provides:
├── Business logic
├── Schema definition
├── Quality rules
└── Consumer documentation
```

### Interview Answer (4–6 lines)
"Data Mesh addresses the central platform bottleneck by distributing ownership to business domains — the Orders team owns orders data end-to-end, the Customers team owns customer data. Each domain publishes data products with contracts, quality SLAs, and stable interfaces. The platform team provides self-serve infrastructure: compute, storage, catalog, and monitoring templates that domain teams use without needing infrastructure expertise. Federated governance ensures global standards (PII handling, encryption, interoperability) while local teams decide on business logic and technology. The critical success factor is the self-serve platform — without it, domain teams spend more time on infrastructure than on domain problems. Data contracts are the technical glue that makes cross-domain data sharing reliable."

---

## 8. Data Governance Framework

### One-liner
Data governance is an operating model — not a tool — encompassing ownership, classification, access control, quality, lineage, retention, and audit accountability across the full data lifecycle.

### Why it matters
Uncontrolled data platforms violate compliance regulations, generate inconsistent metrics, expose PII, and become unmaintainable. Governance embedded in platform architecture prevents these outcomes at scale.

### Governance Components

```
Governance operating model:

METADATA PLANE:
├── Data Catalog (DataHub, Dataplex, Unity Catalog, Alation)
├── Business Glossary (shared definitions of "customer", "revenue")
├── Lineage (OpenLineage, Apache Atlas)
└── Ownership registry (who owns each dataset)

CONTROL PLANE:
├── IAM / RBAC / ABAC (access control)
├── Column masking / row-level security
├── Schema registry (Confluent, Glue Schema Registry)
├── Retention / legal hold policies
└── Approval workflows (access requests with business justification)

DATA PLANE:
├── Actual data: S3, warehouses, lakes
├── Quality gates (GX, dbt tests, Soda)
└── Audit logs (CloudTrail, query audit, access logs)
```

### Data Classification Framework

```
Sensitivity tiers:
├── Public:     Marketing content, published reports → No special controls
├── Internal:   Business metrics, non-PII data → Authentication + basic RBAC
├── Confidential: Customer PII, financial records → RBAC + encryption + audit
└── Restricted: PHI, PCI, trade secrets → Column masking + tokenization + strict RBAC

PII taxonomy:
├── Direct identifiers: name, email, phone, SSN, DOB, passport
├── Quasi-identifiers: ZIP code, age, gender, occupation (re-identifiable when combined)
└── Sensitive attributes: health conditions, financial status, political views

Classification implementation:
├── Manual tagging by data stewards (accurate, low scale)
├── Automated detection (regex + ML on column names + samples)
└── Best: automated bootstrap + steward validation
```

### Governance Maturity Model

```
Level 1 — Ad Hoc:
├── No formal ownership
├── Access via individual IAM permissions
└── Quality checked manually when reports break

Level 2 — Reactive:
├── Some datasets have owners
├── Basic role-based access
└── Quality rules exist but not systematically enforced

Level 3 — Proactive:
├── All production datasets have registered owners
├── RBAC with role hierarchy
├── Systematic quality gates in pipelines
└── Basic lineage tracking

Level 4 — Managed:
├── Policy-as-code enforced in CI/CD
├── Data contracts for cross-team sharing
├── Automated PII detection and masking
├── Complete lineage with impact analysis
└── SLOs defined and measured

Level 5 — Optimized:
├── Data mesh with federated governance
├── Active metadata triggering automated actions
├── Self-service with governed access
└── Continuous compliance monitoring
```

### Policy-as-Code Governance

```python
# governance_checks.py — enforced in CI/CD for every new dataset
def validate_dataset_governance(dataset_config: dict) -> None:
    """Block deployment if governance requirements not met."""
    
    required_fields = ['owner', 'classification', 'retention_days', 
                       'pii_columns', 'data_domain']
    
    for field in required_fields:
        assert field in dataset_config, \
            f"Dataset missing required governance field: '{field}'"
    
    # PII columns must have masking policy
    if dataset_config['pii_columns']:
        assert 'masking_policy' in dataset_config, \
            "PII columns require a masking policy definition"
    
    # Restricted data requires explicit approval
    if dataset_config['classification'] == 'restricted':
        assert dataset_config.get('approved_by'), \
            "Restricted classification requires explicit security team approval"
    
    print("✅ Governance validation passed")
```

### Interview Answer (4–6 lines)
"Data governance is an operating model, not a tool deployment. It encompasses ownership (who is accountable for each dataset), classification (sensitivity tiers from Public to Restricted), access control (RBAC + column/row policies), quality (SLOs and gates), lineage (upstream/downstream traceability), and retention (lifecycle policies). I implement governance as policy-as-code: governance requirements are validated in CI/CD pipelines, so new datasets can't be deployed without owner, classification, and PII documentation. Centralized governance works for small organizations; at scale, federated governance where each domain owns their standards execution against global platform policies scales better. The principle I follow: make the compliant path the easiest path — if governance is friction, teams route around it."

---

## 9. Data Lineage & Catalog

### One-liner
Data lineage tracks the complete provenance of data — from source to consumption — enabling impact analysis, root cause diagnosis, compliance auditing, and trust in derived metrics.

### Why it matters
When a report shows wrong numbers, lineage is what tells you which upstream transformation introduced the error and which downstream reports are also affected. Without lineage, incident response is guesswork.

### Lineage Types

| Type | Captures | Tools |
|------|---------|-------|
| **Table/dataset lineage** | Which tables were read/written | Airflow, dbt, OpenLineage |
| **Column lineage** | Which source columns feed which target columns | dbt, Datahub, Alation |
| **Process lineage** | Which jobs/pipelines produced the data | OpenLineage, Apache Atlas |
| **Business lineage** | How metrics are derived from data | dbt semantic layer, data contracts |

### OpenLineage Standard

```python
# OpenLineage: standard format for lineage events
# Supported by: Airflow, Spark, dbt, Flink, many others

from openlineage.client import OpenLineageClient
from openlineage.client.run import RunEvent, RunState, Run, Job, Dataset

client = OpenLineageClient.from_environment()

# Emit lineage when job starts
client.emit(RunEvent(
    eventType=RunState.START,
    run=Run(runId="abc-123"),
    job=Job(namespace="airflow", name="orders_pipeline.transform"),
    inputs=[Dataset(namespace="s3://lake", name="silver.orders")],
    outputs=[Dataset(namespace="s3://lake", name="gold.fact_orders")],
))
```

### dbt Lineage (Automatic)

```
dbt automatically generates:
├── DAG visualization in dbt Docs
├── Column-level lineage from SQL parsing
├── Source-to-mart complete dependency graph
└── Exposure tracking: which BI tools consume each model

Generated artifact: target/manifest.json
├── Contains complete graph of all model dependencies
└── Used by DataHub, Monte Carlo, and other tools for lineage
```

### Data Catalog Implementation

```yaml
# DataHub dataset metadata registration
{
  "urn": "urn:li:dataset:(urn:li:dataPlatform:s3,gold.fact_orders,PROD)",
  "aspects": {
    "datasetProperties": {
      "customProperties": {
        "domain": "orders",
        "owner": "orders-platform-team",
        "classification": "internal",
        "sla_freshness_hours": "2"
      },
      "description": "Order line item fact table. Grain: one row per order+line."
    },
    "ownership": {
      "owners": [{
        "owner": "urn:li:corpuser:orders-team",
        "type": "DATAOWNER"
      }]
    },
    "glossaryTerms": [{
      "urn": "urn:li:glossaryTerm:Revenue",
      "context": "Revenue is gross revenue before returns"
    }]
  }
}
```

### Interview Answer (4–6 lines)
"Lineage is the foundation of incident response — when a dashboard shows wrong numbers, lineage tells me which upstream transformation introduced the error and which downstream reports are also affected. I implement lineage at three levels: table lineage (which tables are read/written by each job), column lineage (which source columns feed which target columns), and business lineage (how business metrics are derived). OpenLineage is the open standard I prefer — it's supported natively by Airflow, dbt, and Spark, and integrates with DataHub and Marquez for visualization. For dbt pipelines, lineage is automatic from the model graph. The key architectural requirement is that lineage metadata must be captured at runtime, not reconstructed from code analysis, because runtime captures actual data flows including dynamic queries."

---

## 10. Access Control — RBAC, ABAC & Column/Row Security

### One-liner
RBAC assigns privileges to roles assigned to users; ABAC enables dynamic access based on data attributes and user properties; column masking and row-level security enforce fine-grained data access at query time.

### Why it matters
Access control is the first line of defense for data privacy and compliance. Understanding the difference between RBAC and ABAC, and when each is appropriate, is an architect-level interview requirement.

### RBAC Implementation

```sql
-- Snowflake RBAC hierarchy
CREATE ROLE analyst;
CREATE ROLE senior_analyst;
CREATE ROLE data_engineer;

-- Role inheritance (senior_analyst inherits analyst privileges)
GRANT ROLE analyst TO ROLE senior_analyst;
GRANT ROLE senior_analyst TO ROLE data_engineer;

-- Grant object privileges
GRANT USAGE ON DATABASE analytics_db TO ROLE analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics_db.reporting TO ROLE analyst;

-- PII tables: senior analysts only
GRANT SELECT ON TABLE analytics_db.secure.customer_pii TO ROLE senior_analyst;

-- Assign roles to users
GRANT ROLE analyst TO USER jane.doe@company.com;
GRANT ROLE data_engineer TO USER airflow_service;

-- Databricks Unity Catalog equivalent
GRANT USAGE ON CATALOG production TO `data-team@company.com`;
GRANT SELECT ON TABLE production.gold.fact_orders TO `analyst-role`;
```

### Column Masking (PII Protection)

```sql
-- Snowflake: dynamic column masking policy
CREATE MASKING POLICY email_mask AS (val STRING) RETURNS STRING ->
    CASE
        WHEN CURRENT_ROLE() IN ('PRIVILEGED_ANALYST', 'DATA_ADMIN') THEN val
        WHEN CURRENT_ROLE() = 'ANALYST' THEN '***@' || SPLIT_PART(val, '@', 2)
        ELSE '***MASKED***'
    END;

-- Apply to column
ALTER TABLE customers MODIFY COLUMN email SET MASKING POLICY email_mask;

-- Now:
-- PRIVILEGED_ANALYST sees: alice@company.com
-- ANALYST sees:            ***@company.com
-- PUBLIC sees:             ***MASKED***
```

### Row-Level Security

```sql
-- Redshift row-level security
CREATE RLS POLICY region_filter
    USING (region = CURRENT_USER_REGION());

ATTACH RLS POLICY region_filter ON fact_orders TO ROLE regional_analyst;
-- Each analyst only sees rows matching their region

-- Databricks Unity Catalog row filters (similar pattern)
CREATE ROW FILTER orders_region_filter ON fact_orders
    AS (region) -> region = CURRENT_USER()::region_attribute;
```

### RBAC vs ABAC

| | RBAC | ABAC |
|---|---|---|
| **Policy definition** | Role → Permissions | (User attribute) + (Resource attribute) + (Environment) → Access |
| **Scalability** | Good for stable coarse-grained access | Better for dynamic, fine-grained access |
| **Example** | `GRANT SELECT ON orders TO analyst_role` | Allow access IF user.department = data.domain AND data.sensitivity < user.clearance_level |
| **Complexity** | Simple to implement | More complex policy engine |
| **When** | Stable role hierarchy, coarse grain | Multi-tenant, dynamic sensitivity, geopolitical restrictions |
| **AWS equivalent** | IAM roles | Lake Formation LF-Tags (ABAC) |

### Interview Answer (4–6 lines)
"RBAC assigns permissions to roles which are assigned to users — it's the right choice for stable, coarse-grained access patterns where role hierarchy is well-defined. ABAC is better when access policy is dynamic: a finance analyst can see financial data but not HR data, and that logic is captured as attributes on both user and resource rather than hardcoding every role combination. In practice I use hybrid RBAC+ABAC: roles for coarse access, attribute-based policies for fine-grained column/row control. Column masking at the SQL layer is critical for PII: different roles see the same column with different masking applied transparently, so queries don't need to change. Row-level security filters table contents per-user, enabling shared tables with different data visible to each team."

---

## 11. Encryption, Tokenization & PII Protection

### One-liner
Encryption protects data at rest and in transit; tokenization replaces sensitive values with opaque tokens for analytics use; pseudonymization reversibly obscures identifiers for compliant processing.

### Why it matters
GDPR Article 25 requires "data protection by design and by default." Architects must understand encryption hierarchy, tokenization patterns, and the difference between pseudonymization (reversible) and anonymization (irreversible).

### Encryption Architecture

```
Encryption hierarchy:

At Rest:
├── S3 SSE-S3: AWS-managed, no control over key rotation
├── S3 SSE-KMS: AWS KMS manages keys; you control rotation, policy, audit
├── S3 SSE-C: Customer-managed keys; you manage outside AWS (rare)
└── Best for data platform: SSE-KMS with CMK per data domain

At Transit:
├── TLS 1.2/1.3 for all API calls (enforced by AWS SDK by default)
└── VPC endpoints for S3/Glue/Athena (traffic stays in AWS network)

Envelope Encryption Pattern (KMS):
├── KMS generates a data encryption key (DEK) — used once per file/object
├── DEK encrypts the actual data locally (fast, symmetric)
├── KMS-encrypted DEK stored alongside encrypted data
└── Decryption: call KMS to decrypt DEK → use DEK to decrypt data
```

### Tokenization Implementation

```python
class TokenizationService:
    """Replace PII values with stable, opaque tokens for analytics."""
    
    def __init__(self, vault_client):
        self.vault = vault_client  # HashiCorp Vault or custom token vault
    
    def tokenize(self, pii_value: str, field_type: str) -> str:
        """Generate deterministic token for consistent join capabilities."""
        import hmac, hashlib
        
        token = hmac.new(
            self.vault.get_secret("tokenization_key"),
            f"{field_type}:{pii_value}".encode(),
            hashlib.sha256
        ).hexdigest()[:16]
        
        # Store mapping in vault for detokenization (authorized access only)
        self.vault.store(token, pii_value, field_type)
        return f"TOK_{token}"
    
    def detokenize(self, token: str) -> str:
        """Recover original value — authorized users only."""
        return self.vault.retrieve(token)

# Analytics layer uses tokens:
# customer_token = TOK_abc123def456
# Joins work: fact_orders.customer_token = dim_customer.customer_token
# No PII exposed in analytics queries
```

### PII Protection Patterns

```python
# PySpark PII masking in transformation layer
from pyspark.sql import functions as F

def apply_pii_masking(df, rules):
    """Apply masking rules to PII columns based on classification."""
    for col_name, rule in rules.items():
        if rule == 'hash':
            df = df.withColumn(col_name, F.sha2(F.col(col_name), 256))
        elif rule == 'mask_email':
            df = df.withColumn(col_name,
                F.concat(F.lit("***@"), F.split(F.col(col_name), "@")[1]))
        elif rule == 'tokenize':
            df = df.withColumn(col_name, tokenize_udf(F.col(col_name)))
        elif rule == 'nullify':
            df = df.withColumn(col_name, F.lit(None))
    return df

# Apply masking rules
pii_rules = {
    'email': 'mask_email',
    'ssn': 'hash',
    'phone': 'tokenize',
    'dob': 'nullify',   # Not needed for analytics
}
```

### GDPR Erasure Implementation

```python
# GDPR Right to Erasure (Article 17)
def process_erasure_request(customer_id: str) -> None:
    """Implement GDPR right to erasure across all data layers."""
    
    # 1. Delete from operational systems (synchronous)
    delete_from_crm(customer_id)
    delete_from_warehouse(customer_id)
    
    # 2. Anonymize analytics data (can't delete from immutable lake)
    # Replace PII columns with NULL or anonymized values
    spark.sql(f"""
        UPDATE silver.customers
        SET email = NULL, phone = NULL, name = 'ANONYMIZED'
        WHERE customer_id = '{customer_id}'
    """)
    
    # 3. Log erasure for compliance audit (keep record of the event, not the data)
    log_erasure_event(customer_id, timestamp=now(), requestor="GDPR-system")
    
    # 4. Update data catalog — mark customer_id as erased
    catalog.tag_entity(customer_id, "gdpr_erased", timestamp=now())
```

### Interview Answer (4–6 lines)
"Encryption strategy for a data platform uses KMS envelope encryption: AWS KMS generates a data encryption key (DEK) for each object, which encrypts the actual data locally, and the encrypted DEK is stored alongside the data. I use separate CMKs per data domain — a compromised orders key doesn't expose customer PII. For analytics, tokenization replaces PII with stable opaque tokens that support joins without exposing real values — the token vault is accessible only to authorized systems. The critical GDPR design decision is handling erasure requests on immutable lake storage: you can't delete Parquet files from an append-only raw zone, so the pattern is anonymize-in-place in curated layers plus audit logging that the erasure occurred. I separate anonymization (irreversible) from pseudonymization (reversible with key) — they have different GDPR compliance implications."

---

## 12. Compliance — GDPR, CCPA, HIPAA, SOC2

### One-liner
Data compliance frameworks (GDPR, CCPA, HIPAA, SOC2) impose specific technical controls — data inventory, consent management, erasure, breach notification, access controls — that must be designed into the platform architecture, not retrofitted.

### Why it matters
Compliance violations result in fines (GDPR: up to 4% of global annual revenue), reputational damage, and regulatory investigations. Senior engineers must understand the technical requirements, not just the business implications.

### Compliance Framework Technical Requirements

| Framework | Scope | Key Technical Requirements |
|-----------|-------|---------------------------|
| **GDPR** (EU) | EU residents' personal data | Consent tracking, right to access, right to erasure, data minimization, 72h breach notification, DPA agreements |
| **CCPA/CPRA** (CA) | California residents' personal data | Right to know, right to delete, opt-out of sale, data inventory |
| **HIPAA** (US) | Protected health information (PHI) | Access controls, audit logs, encryption, BAA agreements, minimum necessary standard |
| **PCI-DSS** | Payment card data | Tokenization of PANs, network segmentation, access control, audit logging, quarterly scanning |
| **SOC 2** | Cloud/SaaS security | Trust Service Criteria: Security, Availability, Processing Integrity, Confidentiality, Privacy |

### GDPR Technical Controls Checklist

```
GDPR Technical Implementation:

Data Inventory:
├── ✅ All PII data mapped in catalog with classification
├── ✅ Purpose of processing documented per dataset
└── ✅ Data residency tracked (EU data stays in EU regions)

Access Controls:
├── ✅ Minimum necessary data access principle
├── ✅ PII columns masked for non-privileged roles
└── ✅ Access logs retained for audit

Consent & Rights:
├── ✅ Consent records stored with timestamp + version
├── ✅ Right to erasure pipeline: anonymize-in-place + audit log
├── ✅ Right to access: self-service export of personal data
└── ✅ Data portability: JSON/CSV export format

Breach Response:
├── ✅ Breach detection: anomalous access alerting
├── ✅ 72-hour notification procedure documented
└── ✅ Impact scope assessment via lineage (which consumers saw affected data)

Data Minimization:
├── ✅ Retention policies enforced (S3 Lifecycle + scheduled deletion jobs)
├── ✅ Purpose limitation: data not used beyond stated purpose
└── ✅ PII stripped from non-production environments (dev/staging use synthetic data)
```

### Data Residency Architecture

```python
# Multi-region data residency compliance
EU_REGIONS = ['eu-west-1', 'eu-central-1']
US_REGIONS = ['us-east-1', 'us-west-2']

def route_to_compliant_region(customer_jurisdiction: str, data_type: str) -> str:
    """Route data storage to compliant region based on jurisdiction."""
    if customer_jurisdiction == 'EU' and data_type == 'PII':
        return EU_REGIONS[0]  # Must stay in EU per GDPR
    elif customer_jurisdiction == 'US':
        return US_REGIONS[0]
    else:
        raise ValueError(f"No compliant region for {customer_jurisdiction}/{data_type}")
```

### Interview Answer (4–6 lines)
"GDPR compliance requires four technical capabilities in the data platform: inventory (know where all PII is, purpose, and residency), access controls (minimum necessary access, column masking for non-privileged users), rights fulfillment (erasure pipeline that anonymizes-in-place for immutable lake data plus audit logging, and access/portability exports), and breach response (anomalous access detection + 72-hour notification procedure). The hardest GDPR problem in data engineering is erasure on append-only storage: you cannot delete from an immutable raw zone, so the architecture requires anonymization-in-place at curated layers and separation of raw from serving layers. I also ensure non-production environments use synthetic data or anonymized copies — a common compliance oversight that creates unnecessary PII exposure in dev environments."

---

## 13. Unity Catalog & Platform Governance (Databricks)

### One-liner
Unity Catalog is Databricks' centralized governance layer providing a three-level namespace (catalog.schema.table), unified RBAC across workspaces, fine-grained column/row access control, and built-in lineage.

### Why it matters
For Databricks-centric architectures, Unity Catalog is the governance foundation. Understanding its hierarchy, permission model, and integration with Delta Sharing is essential for architect-level interviews.

### Unity Catalog Architecture

```
Unity Catalog Hierarchy:
Metastore (region-level, one per organization)
    └── Catalog (e.g., prod, dev, staging)
            └── Schema (e.g., orders, customers, finance)
                    └── Table / View / Volume / Model
                            └── Column-level policies

Permission inheritance:
├── Grant on Catalog → inherited by all Schemas and Tables
├── Grant on Schema → inherited by all Tables
└── Grant on Table → specific table only
```

### Unity Catalog Permissions

```sql
-- Create catalog hierarchy
CREATE CATALOG production;
CREATE SCHEMA production.orders;
CREATE TABLE production.orders.fact_orders (...);

-- Grant access at different levels
GRANT USAGE ON CATALOG production TO `data-team@company.com`;
GRANT USAGE ON SCHEMA production.orders TO `analyst-role`;
GRANT SELECT ON TABLE production.orders.fact_orders TO `analyst-role`;

-- Grant with specific column access (exclude PII)
GRANT SELECT (order_id, order_date, total_amount, status)
    ON TABLE production.orders.fact_orders TO `junior-analyst-role`;
-- junior analysts can't see customer_id or address columns

-- Row-level filtering
CREATE ROW FILTER orders_region_filter ON production.orders.fact_orders
    AS (region) -> region = session_user_attribute('region');

-- Apply filter
ALTER TABLE production.orders.fact_orders
    SET ROW FILTER orders_region_filter ON (region);

-- System tables for audit
SELECT * FROM system.access.audit LIMIT 100;
SELECT * FROM system.lineage.table_lineage LIMIT 100;
```

### Delta Sharing

```python
# Delta Sharing: secure cross-organization data sharing
# Provider side (sharing data)

from delta_sharing import SharingClient, Share

# Create share and grant to external recipient
spark.sql("""
    CREATE SHARE orders_share;
    ADD TABLE production.orders.fact_orders TO SHARE orders_share;
    CREATE RECIPIENT external_partner;
    GRANT SELECT ON SHARE orders_share TO RECIPIENT external_partner;
""")

# Generate credentials for recipient
credentials = spark.sql("ALTER RECIPIENT external_partner ROTATE TOKEN").collect()[0]

# Recipient side (consuming shared data)
profile_url = "https://sharing.databricks.com/delta-sharing/abcdef123456"
client = SharingClient(profile_url)
shared_df = spark.read.format("deltaSharing").load("orders_share.orders.fact_orders")
```

### Interview Answer (4–6 lines)
"Unity Catalog centralizes governance across all Databricks workspaces in a three-level hierarchy: Catalog → Schema → Table/View/Volume. The permission model uses standard SQL GRANT/REVOKE syntax with inheritance — granting on a catalog propagates to all schemas and tables. Fine-grained controls include column-level grants (only specific columns visible to a role) and row filters (each user sees only their data subset). Unity Catalog's built-in lineage automatically tracks table dependencies across notebooks, jobs, and Delta Live Tables without instrumentation. For cross-organizational sharing, Delta Sharing enables secure read-only data sharing to external partners without copying data — the recipient gets credentials to query your Delta tables via a standard protocol. I integrate Unity Catalog with Lake Formation for multi-cloud governance in hybrid AWS+Databricks architectures."

---

## 14. Data Quality Anti-Patterns & Interview Scenarios

### Common Anti-Patterns

| Anti-Pattern | Why It's Bad | Correct Approach |
|-------------|-------------|------------------|
| Quality as an afterthought | Bad data reaches consumers; trust lost | Design quality gates before first pipeline deployment |
| Static thresholds everywhere | Thresholds rot as business grows; false alarms | Rolling baselines for volume/distribution; static for constraints |
| Fail entire pipeline on every check | Blocks critical paths for minor issues | Tiered severity: blocking vs warning |
| No quality on the raw zone | Source issues discovered downstream, late | Validate at ingestion; quarantine bad records early |
| Alert without owner | Noise; alerts ignored | Every alert has a named owner + escalation path |
| Single-signal alerting | Too many false positives | Correlate freshness + volume + lineage signals |
| Test coverage on serving only | Issues from upstream layers undetected | Test at every layer: ingestion → transformation → serving |
| Data quality team owns all checks | Doesn't scale; lacks domain knowledge | Platform provides tooling; domains own semantic checks |
| Hardcoded PII column lists | Miss new columns as schemas evolve | Automated PII detection + catalog-driven masking |
| No erasure path for GDPR | Compliance violation when erasure requested | Design anonymization-in-place from day 1 |

### System Design: Quality Platform for Petabyte Lake

```
Design request: Quality platform for 500TB daily data, 200 tables, 10 domains

Requirements:
├── Near-real-time detection (alert within 30 min of quality issue)
├── No single team owns all checks
├── Compliance: GDPR + SOC2
└── Cost: < $10K/month additional infra

Architecture:

Layer 1: Ingestion gates (per-source, shift-left)
├── Schema validation at landing (AWS Glue Schema Registry)
├── Row count + format checks per partition
└── DMS/Kafka connector health monitoring

Layer 2: Transformation quality (dbt tests)
├── Generic tests: not_null, unique, relationships, accepted_values
├── Custom tests: cross-table reconciliation per domain
└── Severity: error for financial; warn for exploratory

Layer 3: Serving SLOs (observability)
├── Freshness SLO: max lag per table tier
├── Volume anomaly: 3-sigma rolling detection
└── Distribution drift: daily cardinality + null rate checks

Layer 4: Continuous monitoring (Elementary/Monte Carlo)
├── Schema change detection → alerts to table owners
├── Lineage impact: when upstream degrades, propagate to consumers
└── Incident management: Slack alerts with owner routing

Governance integration:
├── All checks linked to data catalog entries
├── Quality scores on catalog (% checks passing per table)
├── Compliance: PII column checks + erasure validation automated
└── SLO dashboards: per-domain, per-tier freshness + quality
```

### Interview Quick Answers

**"How do you prevent bad data from reaching dashboards?"**
> "I implement a publish gate: before any table is promoted to the gold/serving layer, it must pass a set of pre-defined quality checks. Non-blocking checks (volume anomalies, distribution drift) generate alerts; blocking checks (null violation on primary key, grain test failure) prevent the table from publishing. The consumers see the previous version until the new data passes the gate. I also use dbt's `on-run-end` hooks to route quality failures to Slack with the table owner tagged — resolution has a clear owner."

**"A dashboard shows revenue that's 20% lower than expected — how do you investigate?"**
> "Structured approach using observability: first check freshness — is the source data current? Then check volume — did row count drop? Then check lineage — which transformation stage introduced the discrepancy? I'd run reconciliation SQL at each layer: source count → bronze count → silver count → gold count → compare to dashboard metric. The drop-off point identifies the failing stage. Then check data quality alerts for that period: was there a schema change, a CDC lag, or a failed pipeline run that partially loaded data? Lineage maps which specific transformation or upstream table change caused the issue."

### One-Line Interview Positioning Phrases

- *"Data quality is fitness for decision-making, not just valid rows."*
- *"Shift quality left: catch bad data before it reaches consumers, not after."*
- *"Every alert without an owner is noise."*
- *"Observability answers 'why' — quality checks answer 'is it acceptable?'"*
- *"Data governance is an operating model, not a tool deployment."*
- *"Contracts make producer-consumer dependencies explicit and governed."*
- *"Make the compliant path the easiest path."*
- *"GDPR erasure on immutable storage means anonymize-in-place, not delete."*

---

*Document complete. 14 topics. Senior/Architect/Staff level. Interview + production ready.*
