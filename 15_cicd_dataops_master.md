# CI/CD & DataOps — Senior/Principal/Architect Data Engineer Master Reference

---

## How to Use This Document

Each topic follows the 7-section template:
1. **One-liner** — what it is in one sentence
2. **Why it matters** — interview + production relevance
3. **Core Concepts** — the mental model
4. **Deep Dive** — internals, mechanics, edge cases
5. **Example / Use Case** — concrete code or scenario
6. **Best Practices** — what senior engineers do
7. **Interview Answer** — 4–6 line answer for verbal interviews

---

## Critical Framing: Data CI/CD ≠ App CI/CD

This is the first differentiation point in every senior interview. State it immediately.

**What you deploy in a data platform (not just code):**
- Application code and libraries
- Infrastructure (compute clusters, buckets, topics, IAM policies)
- Schemas and table definitions
- Orchestration DAG/workflow definitions
- Data quality rules and expectations
- Access policies and row/column-level security
- Semantic contracts (SLAs, nullability, cardinality expectations)

**Why it's harder:**
- Data systems are **stateful** — a bad deployment can corrupt data, not just binary artifacts
- **Rollback is a data repair exercise**, not just a binary reversal
- Downstream consumers are silently affected when upstream schemas or semantics change
- **Two deployment planes**: control plane (code/config/infra) and data plane (tables/files/schemas/checkpoints)

---

## Topic 1: CI/CD Fundamentals for Data Engineering

### One-liner
Data CI/CD is the practice of automatically validating, packaging, and promoting data pipeline artifacts — code, schemas, infra, quality rules, and contracts — across environments with controlled release gates and observability.

### Why it matters
Without CI/CD discipline, data platforms become fragile: deployments are manual and error-prone, production breaks are discovered by consumers (not the team), rollbacks corrupt downstream datasets, and velocity slows as the platform grows. This is a core architectural competency, not a tooling checkbox.

### Core Concepts

**Three-phase model:**

| Phase | What Happens | Goal |
|-------|-------------|------|
| Continuous Integration | Build, lint, test, scan every commit | Catch defects before merge |
| Continuous Delivery | Package immutable artifact, run staged tests, deploy to non-prod | Maintain releasable state always |
| Continuous Deployment | Automated prod release after all gates pass | Zero-friction production delivery |

**Data-specific CI gates (beyond standard app CI):**
- SQL syntax and semantics validation
- Schema contract compatibility check
- DAG/workflow parse and cycle detection
- Data quality rule syntax validation
- Lineage impact analysis (what downstream assets are affected?)
- Security/policy scan on IAM and table access definitions

**Data-specific CD gates:**
- Schema migration execution in pre-prod
- Smoke test on representative sample data
- Data quality assertion pass rate
- Freshness check on critical sources
- Output diff against baseline (for critical pipelines)

**Two deployment planes:**
```
Control Plane                          Data Plane
─────────────────────────────────      ──────────────────────────────
Code (jobs, transformations)           Table schemas
Infrastructure (clusters, buckets)     Partition data
IAM / access policies                  Stream checkpoints
DAG definitions                        Materialized view state
Data quality rules                     CDC offsets
Metadata / catalog entries             Index / statistics state
```

Senior insight: Control plane changes are usually safe to roll back by reverting code. Data plane changes require data repair, not just code reversal.

### Deep Dive

**CI pipeline stages (in order):**
```
Commit → Pre-commit hooks → Push → CI triggered
  1. Lint (Python/SQL/YAML)
  2. Static analysis (type checks, complexity, security)
  3. Unit tests (transformation logic, business rules)
  4. DAG validation (Airflow parse, dbt compile)
  5. Schema contract check (compatible with target table?)
  6. Vulnerability scan (dependencies, container images)
  7. Secret scan (no credentials in code)
  8. Build immutable artifact (tag with version + commit SHA)
  9. Publish to artifact registry
```

**CD pipeline stages:**
```
Artifact approved → CD triggered
  1. Infrastructure plan (Terraform plan, review for destructive changes)
  2. Infrastructure apply (create/update non-destructive resources)
  3. Schema migration (additive changes first)
  4. Deploy jobs/DAGs
  5. Smoke tests (run pipeline on sample data, verify output)
  6. Data quality gate (run critical assertions, block on failure)
  7. Promote to next environment (Dev → QA → Staging → Prod)
  8. Prod deployment with canary/progressive rollout
  9. Runtime observability confirmation
```

**Artifact immutability principle:**
- Build once in CI; promote the SAME artifact across all environments
- Inject environment-specific configuration at deploy/runtime, not at build time
- Never deploy `latest` in production; always deploy a specific version tag
- Artifact registry (ECR, JFrog, Nexus) stores versioned images/packages

### Example / Use Case

**GitHub Actions workflow for data pipeline CI:**
```yaml
name: Data Pipeline CI

on:
  pull_request:
    branches: [main]

jobs:
  lint-and-validate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      
      - name: Python lint
        run: |
          pip install flake8 black isort
          flake8 src/
          black --check src/
          isort --check-only src/

      - name: SQL validation (sqlfluff)
        run: |
          pip install sqlfluff
          sqlfluff lint dbt/models/ --dialect spark

      - name: dbt compile and parse
        run: |
          dbt deps
          dbt compile --profiles-dir ci_profiles/
          dbt test --select tag:schema_contracts --profiles-dir ci_profiles/

      - name: DAG validation (Airflow)
        run: |
          python -m pytest tests/dags/ -v

      - name: Security scan
        run: |
          pip install bandit pip-audit
          bandit -r src/
          pip-audit

  unit-tests:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Run unit tests
        run: pytest tests/unit/ -v --cov=src/ --cov-report=xml

  build-artifact:
    needs: [lint-and-validate, unit-tests]
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - name: Build and push Docker image
        run: |
          VERSION="${{ github.sha }}"
          docker build -t myrepo/data-pipeline:${VERSION} .
          docker push myrepo/data-pipeline:${VERSION}
          echo "artifact_version=${VERSION}" >> $GITHUB_OUTPUT
```

**CD pipeline for staging deployment:**
```yaml
name: Deploy to Staging

on:
  push:
    branches: [main]

jobs:
  infra-plan:
    runs-on: ubuntu-latest
    steps:
      - name: Terraform plan
        run: |
          terraform init
          terraform plan -out=tfplan
          # Human review for destructive changes before apply

  deploy-and-test:
    needs: infra-plan
    steps:
      - name: Apply infrastructure
        run: terraform apply tfplan

      - name: Deploy jobs
        run: |
          kubectl apply -f k8s/staging/
          kubectl rollout status deploy/data-pipeline-runner

      - name: Schema migration
        run: |
          python schema_migrator.py --env staging --dry-run
          python schema_migrator.py --env staging

      - name: Data quality gate
        run: |
          dbt test --select tag:critical --profiles-dir staging_profiles/
          # Block release if critical tests fail
```

### Best Practices

- Enforce pre-commit hooks for fast feedback (lint, secret scan) before CI even starts
- Separate CI pipelines for: application code, infrastructure (IaC), SQL/dbt models, data quality rules
- Build immutable artifacts tagged with commit SHA and semantic version
- Gate prod release on: passing tests + security scan + schema contract check + smoke test
- Store environment-specific config in Secrets Manager / Parameter Store, not in code or CI variables
- Run lineage impact analysis as part of CI for changes to shared/critical tables

### Interview Answer

"CI/CD for data is fundamentally harder than application CI/CD because data systems are stateful and side-effect heavy. A bad deployment can corrupt datasets — not just crash a service — and rollback is a data repair exercise, not just a binary reversal. My CI pipeline validates code, SQL syntax, DAG parse, schema contract compatibility, and security; it builds an immutable artifact tagged with a commit SHA. The CD pipeline promotes that same artifact through environments, executing schema migrations, smoke tests, and data quality gates at each stage. The critical architectural insight is that there are two deployment planes: the control plane (code, infra, policies) which can be reverted by redeploying a prior artifact, and the data plane (tables, schemas, checkpoints) which requires data repair if corrupted. Lineage awareness is part of deployment risk management — I want to know the downstream blast radius before a production release."

---

## Topic 2: Artifact Immutability and Environment Promotion

### One-liner
Immutable artifacts are built once in CI and promoted unchanged through environments — environment-specific behavior is injected at deploy time as configuration, never rebuilt per environment.

### Why it matters
Rebuilding artifacts per environment is a reproducibility trap: different dependency resolution, different build time, potentially different behavior. The "it worked in staging" problem often traces to artifact rebuilds. Immutability is a senior-level reliability principle.

### Core Concepts

**Immutability principle:**
- `docker build` produces a tagged image with commit SHA
- Same image: pushed to dev registry → promoted to staging → promoted to prod
- What changes per environment: configuration (connection strings, cluster sizes, feature flags), not the artifact itself
- The artifact is the unit of promotion, not a rebuild trigger

**Environment-specific config injection patterns:**

| Pattern | How | Good For |
|---------|-----|---------|
| Environment variables | Injected at container start | Simple key-value config |
| Secrets manager | Fetched at runtime | Credentials, API keys |
| Config maps (Kubernetes) | Mounted as files or env vars | Structured config files |
| Feature flags | Runtime evaluation | Progressive rollouts |
| Parameter files | Environment-specific overrides | Complex config hierarchies |

**Version tagging strategy:**
```bash
# Tag format: semver + git SHA
VERSION="1.4.2-$(git rev-parse --short HEAD)"
# Example: 1.4.2-a3f9d12

# Immutable: same digest promoted through environments
# Production deployment pinned to a specific tag, never `latest`
```

### Deep Dive

**Environment parity principle:**
- All environments should run the same artifact with the same runtime behavior
- What legitimately differs: data scale (prod has 100x more data), cluster sizing (prod has larger compute), data sources (prod reads prod databases)
- What should NOT differ: code behavior, transformation logic, data quality rules

**Configuration hierarchy:**
```yaml
# base_config.yaml (committed to repo, no secrets)
spark:
  app_name: "order_pipeline"
  log_level: "INFO"
pipeline:
  batch_size: 10000
  retry_attempts: 3

# staging_config.yaml (overrides)
spark:
  master: "yarn"
  executor_memory: "4g"
pipeline:
  source_table: "staging.orders"
  target_table: "staging.fact_orders"

# prod_config.yaml (overrides)
spark:
  master: "yarn"
  executor_memory: "16g"
pipeline:
  source_table: "prod.orders"
  target_table: "prod.fact_orders"
```

**Promotion workflow:**
```
Feature branch → CI builds artifact v1.4.2-a3f9d12
                → Run unit tests, schema checks, security scan
                → Tag artifact as release candidate

PR merged to main → Promote artifact to staging
                  → Run integration tests against staging data
                  → Run data quality gates
                  → Manual approval for prod (critical changes)

Approval granted → Promote same artifact to prod
                 → Canary deployment (10% traffic first)
                 → Monitor error rate and quality checks
                 → Full rollout or rollback trigger
```

### Example / Use Case

```python
# Configuration-driven job — behavior determined by config, not code
import yaml
import os

def load_config():
    env = os.environ.get('ENVIRONMENT', 'dev')
    with open('base_config.yaml') as f:
        config = yaml.safe_load(f)
    
    env_config_path = f'{env}_config.yaml'
    if os.path.exists(env_config_path):
        with open(env_config_path) as f:
            env_overrides = yaml.safe_load(f)
        config = deep_merge(config, env_overrides)
    
    # Secrets always from environment variables / secrets manager, never from config files
    config['db_password'] = os.environ['DB_PASSWORD']  # injected by secrets manager
    return config

# Same Docker image runs in dev, staging, prod
# Only environment variables and mounted config files differ
```

**Dockerfile: immutable, no env-specific logic:**
```dockerfile
FROM python:3.11-slim

# Install dependencies at build time (pinned versions)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ /app/src/
COPY base_config.yaml /app/

WORKDIR /app
ENTRYPOINT ["python", "-m", "src.main"]
# Environment-specific config mounted at runtime
```

### Best Practices

- Never build different Docker images for different environments
- Pin all dependency versions in requirements.txt/pyproject.toml/pom.xml — reproducible builds
- Store artifact tags in deployment manifests with git commit SHA for full traceability
- Never use `latest` tag in production — only specific version tags
- Use a secrets manager for all credentials — never pass as plain environment variables via CI config
- Document which config values are environment-specific in README/runbook

### Interview Answer

"Immutable artifacts are built once in CI and promoted — not rebuilt — through environments. The artifact tag includes a semantic version and commit SHA so every deployment is fully traceable to a specific code state. Environment-specific behavior is injected as runtime configuration: different source/target table names, cluster sizing, feature flags — but never different code logic. This is critical for reproducibility: the 'it worked in staging' problem usually traces to a rebuild that resolved dependencies differently or included a code change that wasn't in the tested version. In production I pin all deployments to specific artifact versions and store them in an artifact registry. The operational discipline is: the CD pipeline promotes artifacts, it doesn't rebuild them."

---

## Topic 3: DataOps Testing Pyramid

### One-liner
The DataOps testing pyramid is a layered quality strategy for data pipelines — from fast unit tests at the base through contract tests, integration tests, end-to-end validation, and runtime monitoring at the top.

### Why it matters
"We use dbt tests" is not a testing strategy — it's one layer of a multi-layer quality framework. Senior engineers design testing to catch different failure modes at different stages: business logic bugs, schema drift, data distribution anomalies, operational failures, and downstream consumer breakage.

### Core Concepts

**DataOps testing pyramid (bottom to top):**

```
                    ┌─────────────────────────────────┐
              5.    │   Runtime Monitoring            │  ← Production: anomaly detection, freshness,
                    │   (Data Observability)          │    SLA alerts, volume drift
                    ├─────────────────────────────────┤
              4.    │   End-to-End / Staging Tests    │  ← Full pipeline on prod-like data
                    ├─────────────────────────────────┤
              3.    │   Integration Tests             │  ← Components together, realistic data
                    ├─────────────────────────────────┤
              2.    │   Contract / Schema Tests       │  ← Schema compatibility, nullability,
                    │                                 │    cardinality, freshness expectations
                    ├─────────────────────────────────┤
              1.    │   Unit Tests                    │  ← Transformation logic, business rules,
                    │                                 │    pure function behavior
                    └─────────────────────────────────┘
    ← Fastest, cheapest, most of them                   Slowest, most expensive, fewest →
```

**Layer descriptions:**

| Layer | What It Tests | When | Tools |
|-------|-------------|------|-------|
| Unit | Transformation logic, business rules, SQL semantics | Every commit | pytest, dbt test, Spark unit tests |
| Contract | Schema compatibility, nullability, uniqueness, row count ranges | PR merge | dbt tests, Great Expectations, Soda |
| Integration | Components together, data flows across steps | Pre-merge/nightly | pytest + Spark on sample data |
| End-to-End | Full pipeline correctness on staging environment | Pre-prod release | Full pipeline run + assertions |
| Runtime monitoring | Production anomaly detection, freshness, drift | Continuous | Monte Carlo, Soda, DataDog, custom |

**What to test beyond happy path:**
- Late-arriving data (out-of-order events, delayed source feeds)
- Duplicate events (idempotency — does pipeline handle re-runs safely?)
- Schema drift (new column in source — does pipeline break or handle gracefully?)
- Partial upstream outage (source missing partitions — does pipeline fail cleanly?)
- Null injection (nulls in required fields — detected and quarantined?)
- Volume anomalies (10% of expected rows — trigger alert?)

### Deep Dive

**Unit tests for data transformations:**
```python
# Test business logic in isolation with synthetic data
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from src.transformations import calculate_revenue_tier

@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[2]").appName("unit_tests").getOrCreate()

def test_revenue_tier_calculation(spark):
    # Create synthetic test data
    schema = StructType([
        StructField("customer_id", StringType()),
        StructField("monthly_spend", DoubleType())
    ])
    data = [
        ("C001", 50.0),    # bronze
        ("C002", 500.0),   # silver
        ("C003", 5000.0),  # gold
        ("C004", None),    # null spend - edge case
    ]
    df = spark.createDataFrame(data, schema)
    
    result = calculate_revenue_tier(df)
    result_dict = {row.customer_id: row.revenue_tier for row in result.collect()}
    
    assert result_dict["C001"] == "bronze"
    assert result_dict["C002"] == "silver"
    assert result_dict["C003"] == "gold"
    assert result_dict["C004"] is None  # null handling validated
```

**Contract tests with dbt:**
```yaml
# dbt/models/schema.yml - data contract definitions
models:
  - name: fact_orders
    config:
      contract:
        enforced: true
    columns:
      - name: order_id
        data_type: string
        constraints:
          - type: not_null
          - type: unique
        tests:
          - not_null
          - unique
      
      - name: customer_id
        data_type: string
        tests:
          - not_null
          - relationships:
              to: ref('dim_customer')
              field: customer_id
      
      - name: amount
        data_type: numeric
        tests:
          - not_null
          - dbt_utils.accepted_range:
              min_value: 0
              max_value: 1000000  # sanity check: no orders > $1M
    
    tests:
      - dbt_utils.recency:
          datepart: hour
          field: order_ts
          interval: 6   # data should be no older than 6 hours
```

**Integration test with representative data:**
```python
# Integration test: full pipeline step with sample production-like data
def test_cdc_merge_pipeline(spark, delta_test_table):
    """Test that CDC MERGE handles inserts, updates, deletes correctly."""
    
    # Setup: initial state
    initial_data = [("O001", "C001", 100.0, "active")]
    schema = ["order_id", "customer_id", "amount", "status"]
    spark.createDataFrame(initial_data, schema).write \
        .format("delta").mode("overwrite").save(delta_test_table)
    
    # Act: apply CDC changes
    cdc_events = [
        ("O001", "C001", 150.0, "active", "UPDATE"),  # price change
        ("O002", "C002", 200.0, "active", "INSERT"),   # new order
        ("O003", "C003", 50.0, "cancelled", "DELETE"), # cancellation
    ]
    cdc_df = spark.createDataFrame(cdc_events, schema + ["_operation"])
    
    apply_cdc_merge(spark, cdc_df, delta_test_table)
    
    # Assert
    result = spark.read.format("delta").load(delta_test_table)
    assert result.count() == 2  # O001 updated, O002 inserted, O003 deleted
    
    updated_order = result.filter("order_id = 'O001'").first()
    assert updated_order.amount == 150.0  # update applied
    
    deleted_order = result.filter("order_id = 'O003'").collect()
    assert len(deleted_order) == 0  # delete applied
```

**Runtime monitoring (Great Expectations):**
```python
import great_expectations as ge

# Define expectation suite for production monitoring
suite = ge.ExpectationSuite("fact_orders_production")

# Volume checks
suite.add_expectation({"expectation_type": "expect_table_row_count_to_be_between",
                        "kwargs": {"min_value": 10000, "max_value": 5000000}})

# Column completeness
suite.add_expectation({"expectation_type": "expect_column_values_to_not_be_null",
                        "kwargs": {"column": "order_id"}})

# Business rule
suite.add_expectation({"expectation_type": "expect_column_values_to_be_between",
                        "kwargs": {"column": "amount", "min_value": 0, "max_value": 100000}})
```

### Best Practices

- Write unit tests for every transformation function; they run in seconds and catch regressions immediately
- Define contract tests (schema, nullability, uniqueness, referential integrity) and run them in CI
- Build integration tests against realistic sample datasets (10K–100K rows from prod, anonymized if needed)
- Test failure modes, not just happy paths: null injection, duplicate events, schema drift, partial outages
- Reserve end-to-end staging tests for pre-prod release gates — too slow for every PR
- Use runtime monitoring (Great Expectations / Soda / Monte Carlo) as the production safety net, not as a substitute for pre-prod testing

### Interview Answer

"Testing strategy for data pipelines should be a pyramid: many fast unit tests at the base testing transformation logic and business rules, contract tests validating schema compatibility and data expectations, integration tests running pipeline components together with realistic sample data, end-to-end validation in a staging environment before prod release, and runtime monitoring as the production safety net. The failure modes I explicitly test beyond the happy path are: duplicate events (idempotency), late-arriving data, schema drift from upstream, null injection in required fields, and partial upstream outages. The senior trap to avoid is 'we use dbt tests' as the complete answer — dbt schema tests are valuable but they're one layer of a multi-layer framework. The shift-left principle applies: catching a schema incompatibility in CI is 100x cheaper than discovering corrupted downstream data in production."

---

## Topic 4: Schema Evolution in CI/CD

### One-liner
Schema evolution in CI/CD requires classifying changes by compatibility, enforcing contracts at the ingestion boundary, communicating breaking changes to consumers, and managing migration windows — not silently propagating changes.

### Why it matters
Schema changes are deployments. They affect multiple consumers, potentially break downstream pipelines, and can corrupt datasets if applied without coordination. Senior engineers treat schema changes as semantic contract events requiring explicit governance.

### Core Concepts

**Change classification:**

| Change Type | Safety | Action Required |
|------------|--------|----------------|
| Add nullable column | Safe (backward compatible) | Deploy with notification to consumers |
| Add NOT NULL column | Unsafe | Requires default value or coordinated migration |
| Remove column | Risky | Deprecation window + consumer migration |
| Rename column | Risky | Dual-publish during migration + consumer coordination |
| Change type (widening) | Generally safe | Validate all consumers handle new type |
| Change type (narrowing) | Unsafe | Migration window + data truncation risk |
| Change partition column | Very risky | Full table rewrite or dual-layout migration |
| Change business semantics | Subtle risk | Contract version bump + consumer notification |

**Migration strategies:**

| Strategy | When | How |
|---------|------|-----|
| Expand-then-contract | Removing/renaming columns | Add new → consumers migrate → remove old |
| Dual-publish | Table/topic migration | Write to both old and new simultaneously |
| Versioned topics | Breaking Kafka schema changes | New topic with new version, consumers opt-in |
| Blue-green tables | Large structural changes | Build new table, validate, atomic pointer swap |

### Deep Dive

**Schema contract in CI pipeline:**
```python
# CI check: validate incoming schema against registered contract
def validate_schema_compatibility(incoming_df, target_table_path):
    """
    Run in CI before deploying pipeline changes.
    Detects breaking schema changes before they hit production.
    """
    from delta.tables import DeltaTable
    
    target_schema = DeltaTable.forPath(spark, target_table_path).toDF().schema
    incoming_schema = incoming_df.schema
    
    issues = []
    
    # Check for removed columns (breaking for consumers reading those columns)
    removed = set(f.name for f in target_schema) - set(f.name for f in incoming_schema)
    if removed:
        issues.append(f"BREAKING: Columns removed: {removed}")
    
    # Check for type changes
    for field in incoming_schema:
        if field.name in target_schema.fieldNames():
            target_type = target_schema[field.name].dataType
            if field.dataType != target_type:
                issues.append(f"TYPE_CHANGE: {field.name}: {target_type} → {field.dataType}")
    
    # New columns are additive — safe, just inform
    new_cols = set(f.name for f in incoming_schema) - set(f.name for f in target_schema)
    if new_cols:
        print(f"INFO: New columns (additive, safe): {new_cols}")
    
    if issues:
        raise SchemaContractViolation(f"Schema contract violations:\n" + "\n".join(issues))
    
    return True
```

**Expand-then-contract migration (safe column rename):**
```sql
-- Phase 1: Add new column alongside old one
ALTER TABLE orders ADD COLUMN customer_identifier STRING;

-- Phase 2: Backfill new column from old
UPDATE orders SET customer_identifier = cust_id WHERE customer_identifier IS NULL;

-- Phase 3: Deploy producers to write to both columns
-- ... coordinate consumer migration to use new column name ...

-- Phase 4 (after all consumers migrated): remove old column
ALTER TABLE orders DROP COLUMN cust_id;
```

**Versioned Kafka topics for breaking schema changes:**
```
orders-v1                 # current consumers
orders-v2                 # new schema, new consumers

# Migration window:
# - Producer writes to BOTH v1 and v2
# - New consumers use v2 
# - Old consumers migrate from v1 to v2
# - After all consumers migrated: stop writing to v1

# Never just: rename topic or change schema in place
```

**dbt contract enforcement:**
```yaml
# dbt/models/marts/schema.yml
models:
  - name: fact_sales
    config:
      contract:
        enforced: true  # dbt will fail if output schema doesn't match declaration
    columns:
      - name: sale_id
        data_type: bigint
      - name: sale_amount
        data_type: numeric(18,2)
      - name: region
        data_type: string
```

### Best Practices

- Classify every schema change by compatibility before deploying
- Run schema compatibility checks in CI — block merge on breaking changes without coordination
- Follow expand-then-contract for renames and removals: add new → migrate consumers → remove old
- Use semantic versioning for data contracts; major version bump = breaking change
- Maintain a schema change log with: change type, date, affected consumers, migration window
- For Kafka: never change schema of an existing topic; version topics for breaking changes

### Interview Answer

"Schema evolution is a deployment event, not a database admin task. Every schema change must be classified by compatibility: additive changes (new nullable columns) are safe to deploy with consumer notification; removals, renames, and type changes are breaking and require a coordinated migration. My standard approach for breaking changes is expand-then-contract: add the new structure, coordinate consumer migration during a defined window, then remove the old structure after all consumers have migrated. I enforce schema contract checks in CI so breaking changes are caught before merge, not after production deployment. For Kafka-based systems, I version topics for breaking schema changes — never mutate an existing topic's schema — and use dual-publish during the migration window. The senior principle is that schema changes are a cross-team coordination event and should be planned and communicated, not silently applied."

---

## Topic 5: Progressive Delivery for Data Pipelines

### One-liner
Progressive delivery applies canary releases, shadow runs, and output diffing to data pipelines — deploying changes to a subset of data first, comparing outputs before full rollout, and enabling safe rollback or roll-forward decisions.

### Why it matters
Big-bang production deployments of data pipelines are high-risk: a single bad deployment can corrupt an entire fact table. Progressive delivery techniques reduce blast radius and provide comparison data to validate pipeline changes before full rollout — concepts borrowed from software deployment but adapted for stateful data systems.

### Core Concepts

**Progressive delivery patterns for data:**

| Pattern | How | Best For |
|---------|-----|---------|
| Canary partitions | Deploy to most recent 1–7 days of data | Validating pipeline logic on recent real data |
| Shadow run | Run new pipeline alongside existing, write to separate target | High-risk logic changes, validate without affecting prod |
| Output diffing | Compare new pipeline output vs baseline | Algorithm changes, refactoring, performance optimizations |
| Feature flags | Toggle new pipeline logic on/off at runtime | Staged rollout with easy rollback without deployment |
| Blue-green tables | Build new table, validate, atomic pointer swap | Large structural changes, safe zero-downtime migration |

**Canary partition deployment:**
```python
# Deploy new pipeline logic to most recent partition first
# If successful: roll out to full historical range
# If failed: reprocess only the canary partition

# Step 1: Run new pipeline on last 7 days only
new_pipeline.run(
    start_date="2026-04-08",
    end_date="2026-04-14",
    target_table="fact_orders_canary"  # separate target
)

# Step 2: Compare canary output vs existing production
compare_outputs(
    baseline="fact_orders",
    canary="fact_orders_canary",
    date_range=("2026-04-08", "2026-04-14"),
    metrics=["row_count", "revenue_sum", "null_rate", "unique_customers"]
)

# Step 3a: If diff is within tolerance → full rollout
# Step 3b: If diff is outside tolerance → investigate and fix before proceeding
```

**Shadow run pattern:**
```python
# Shadow run: new pipeline writes to shadow target
# No downstream consumers read shadow target
# Compare shadow vs production metrics

class ShadowPipeline:
    def run(self, df, is_shadow=False):
        result = self.transform(df)
        
        if is_shadow:
            result.write.format("delta") \
                .mode("overwrite") \
                .option("userMetadata", "shadow_run") \
                .save(f"s3://bucket/shadow/{self.name}/")
        else:
            result.write.format("delta").mode("overwrite").save(self.production_path)
        
        return result

# Run both in parallel during validation period
prod_result = ProductionPipeline().run(df, is_shadow=False)
shadow_result = NewPipelineVersion().run(df, is_shadow=True)

# Automated comparison
diff_report = compare_dataframes(prod_result, shadow_result, key="order_id")
if diff_report.row_count_diff_pct > 0.01:  # > 1% row count difference
    alert_on_call("Shadow run diff exceeds threshold")
```

**Output diffing framework:**
```python
def compare_pipeline_outputs(baseline_df, candidate_df, key_col: str, 
                              numeric_cols: list, tolerance: float = 0.001):
    """
    Compare two pipeline outputs, flag discrepancies above tolerance.
    Used in progressive delivery to validate changes before full rollout.
    """
    # Row count comparison
    baseline_count = baseline_df.count()
    candidate_count = candidate_df.count()
    count_diff_pct = abs(baseline_count - candidate_count) / max(baseline_count, 1)
    
    # Missing/extra rows
    missing_keys = baseline_df.select(key_col) \
        .subtract(candidate_df.select(key_col)).count()
    extra_keys = candidate_df.select(key_col) \
        .subtract(baseline_df.select(key_col)).count()
    
    # Numeric metric comparison
    metric_diffs = {}
    for col in numeric_cols:
        baseline_sum = baseline_df.agg({col: "sum"}).collect()[0][0] or 0
        candidate_sum = candidate_df.agg({col: "sum"}).collect()[0][0] or 0
        diff_pct = abs(baseline_sum - candidate_sum) / max(abs(baseline_sum), 1)
        metric_diffs[col] = {"baseline": baseline_sum, "candidate": candidate_sum, "diff_pct": diff_pct}
    
    violations = {col: diff for col, diff in metric_diffs.items() 
                  if diff["diff_pct"] > tolerance}
    
    return {
        "row_count_diff_pct": count_diff_pct,
        "missing_keys": missing_keys,
        "extra_keys": extra_keys,
        "metric_violations": violations,
        "passed": count_diff_pct < tolerance and len(violations) == 0
    }
```

### Best Practices

- Default to canary partition deployments for any non-trivial pipeline change
- Use shadow runs for algorithm changes, new ML models, or significant refactors where correctness is uncertain
- Automate output diffing with numeric tolerance — not all diffs are bugs (rounding, timestamp precision)
- Define rollout criteria explicitly before deploying: what diff % triggers investigation vs automatic rollout?
- For streaming pipelines, blue-green topic/table approach is safer than gradual rollout (hard to split streaming traffic)
- Build diff reporting into the deployment pipeline — make comparison automatic, not manual

### Interview Answer

"Progressive delivery for data pipelines means deploying changes to a subset of data first, validating output quality, and expanding the rollout only after the comparison passes. I use three main patterns: canary partitions (run new pipeline on the last 7 days, compare against production, then expand), shadow runs (new pipeline writes to a separate target in parallel with production, compare metrics before switching), and output diffing (automated comparison of key business metrics between versions with configurable tolerance). The key insight is that data pipelines are stateful — a bad deployment doesn't just crash a service, it corrupts downstream tables — so progressive delivery isn't just nice to have for critical pipelines. For streaming systems, I prefer blue-green table approaches (build new table, validate, atomic pointer swap) because gradually splitting streaming traffic is complex and error-prone. I build diff comparison into the CD pipeline itself so it's automated, not a manual check that gets skipped under deadline pressure."

---

## Topic 6: GitOps for Data Platforms

### One-liner
GitOps for data platforms treats Git as the authoritative source of desired state — infrastructure, policies, schemas, and quality rules are all declared in version-controlled files, and automation reconciles actual platform state to match.

### Why it matters
Manual platform changes create drift between documented state and actual state, make auditing impossible, and breed "only Alice knows how to change the IAM policy" problems. GitOps eliminates drift through declarative version-controlled state and automated reconciliation.

### Core Concepts

**GitOps principles:**
1. **Declarative**: desired state is expressed as code, not imperative commands
2. **Versioned**: all state changes are Git commits — auditable, reversible
3. **Immutable artifacts**: the reconciliation agent applies from Git state, not manual changes
4. **Continuously reconciled**: automation detects and corrects drift from desired state

**What to manage via GitOps in a data platform:**
- Infrastructure (Terraform, Pulumi, CloudFormation)
- IAM roles and policies
- Schema definitions
- Data quality expectation suites
- Catalog metadata (ownership, tags, classifications)
- Orchestration DAG/workflow definitions
- Monitoring and alerting rules
- Access policies (row-level security, column masking)

**What GitOps is weak for:**
- Ad hoc data fixes and investigations (manual access still needed)
- Emergency incident response (Git PR cycle too slow)
- Data backfills (operational, not declarative)

### Deep Dive

**Terraform for data infrastructure:**
```hcl
# infra/snowflake.tf — Snowflake resources as code
resource "snowflake_warehouse" "etl_wh" {
  name             = "ETL_WH"
  warehouse_size   = "x-large"
  auto_suspend     = 60
  auto_resume      = true
  initially_suspended = true
  
  resource_monitor = snowflake_resource_monitor.etl_budget.name
}

resource "snowflake_resource_monitor" "etl_budget" {
  name         = "ETL_BUDGET"
  credit_quota = 500
  frequency    = "MONTHLY"
  
  notify_triggers    = [75, 90]
  suspend_triggers   = [100]
}

# IAM for data access
resource "aws_iam_role" "data_pipeline_role" {
  name = "data-pipeline-execution-role"
  
  assume_role_policy = jsonencode({
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "s3_access" {
  role = aws_iam_role.data_pipeline_role.id
  policy = jsonencode({
    Statement = [{
      Effect   = "Allow"
      Action   = ["s3:GetObject", "s3:PutObject"]
      Resource = ["arn:aws:s3:::data-lake-prod/processed/*"]
    }]
  })
}
```

**Schema as code (dbt/SQL):**
```sql
-- schema_migrations/V3__add_channel_column.sql
-- Flyway/Liquibase managed schema migration
-- Run automatically in CD pipeline

ALTER TABLE fact_orders 
  ADD COLUMN IF NOT EXISTS channel STRING 
  COMMENT 'Sales channel: web, mobile, store, api';

-- Migration is idempotent (IF NOT EXISTS) — safe to retry
```

**Data quality rules as code (Great Expectations):**
```python
# tests/expectations/fact_orders_suite.py — version controlled
FACT_ORDERS_SUITE = {
    "expectations": [
        {
            "expectation_type": "expect_column_values_to_not_be_null",
            "kwargs": {"column": "order_id"}
        },
        {
            "expectation_type": "expect_table_row_count_to_be_between",
            "kwargs": {"min_value": 50000, "max_value": 5000000}
        },
        {
            "expectation_type": "expect_column_values_to_be_between",
            "kwargs": {"column": "amount", "min_value": 0, "max_value": 100000}
        }
    ]
}
# Changes to expectations go through code review — not ad hoc portal clicks
```

**Drift detection and reconciliation:**
```bash
# CI check: detect infrastructure drift before proposing changes
terraform plan -detailed-exitcode
# Exit code 0: no changes (in sync)
# Exit code 1: error
# Exit code 2: changes present (potential drift or legitimate new change)

# Automated reconciliation (ArgoCD / Flux for K8s)
# Checks desired state in Git vs actual K8s cluster state
# Applies differences automatically or via approval workflow
```

### Best Practices

- Require pull request + review for all platform state changes — no direct console modifications in prod
- Implement drift detection in CI: run `terraform plan` and alert on unexpected changes
- Separate state files by environment and by domain/team to minimize blast radius of state corruption
- Store Terraform state remotely (S3 + DynamoDB lock) — never local state in production
- Automate reconciliation for low-risk resources; require human approval for destructive changes
- Maintain a "break glass" procedure for emergency access that bypasses GitOps, with mandatory audit entry afterward

### Interview Answer

"GitOps for data platforms means infrastructure, IAM policies, schemas, quality rules, and orchestration definitions all live in Git as the authoritative source of truth, with automation reconciling actual platform state to match. Every change goes through a pull request — which gives you automated validation, peer review, and a complete audit trail for compliance. The operational benefit is eliminating drift: without GitOps, manual console changes accumulate and over time nobody knows what the actual state is or why. In practice I use Terraform for infrastructure resources, schema migration tools like Flyway or dbt for table definitions, and version-controlled expectation suites for data quality rules. The honest limitation is that GitOps is weak for ad hoc data repairs and emergency response — those need a break-glass procedure with manual access and mandatory audit entry afterward, not a PR cycle."

---

## Topic 7: Rollback vs Roll-Forward for Data Pipelines

### One-liner
For data pipelines, roll-forward with targeted data repair is usually safer than rollback — because data mutations propagated to downstream consumers cannot simply be undone by reverting code.

### Why it matters
"Just roll back the deployment" is the wrong answer for data systems in interviews. It demonstrates that the candidate treats data pipelines like stateless microservices. Data corruption has state consequences that persist even after code reversal. Senior engineers distinguish the code rollback from the data repair, and understand when each is appropriate.

### Core Concepts

**Why rollback is harder for data:**
- Data already written to downstream tables, snapshots, marts
- Consumers may have already read corrupted data and taken action
- Streaming checkpoints capture offset positions — reverting code doesn't restore old checkpoint
- CDC events already propagated to downstream CDC consumers
- Reports and dashboards may have cached or exported bad data

**Rollback vs Roll-forward decision:**

| Situation | Preferred Approach |
|-----------|-------------------|
| Bad code, no data written yet | Rollback code, redeploy previous version |
| Bad code, data written to staging only | Rollback code + drop/truncate staging tables |
| Bad code, data written to production (recent partitions only) | Roll-forward: fix code + reprocess affected partitions |
| Bad code, widely propagated data corruption | Roll-forward: prioritize consumer communication + targeted repair per affected dataset |
| Streaming checkpoint incompatibility | Roll-forward with new serialization version or checkpoint reset |

**Data repair strategy (roll-forward):**
1. Stop further downstream runs from consuming corrupted data
2. Identify scope: which partitions/tables are affected?
3. Check if time travel (Delta/Iceberg) can restore the pre-corruption state
4. Deploy fixed code
5. Reprocess affected partitions (idempotent MERGE handles re-runs safely)
6. Validate repaired data against expected contracts
7. Notify downstream consumers with impact scope and resolution timeline

### Deep Dive

**Incident response playbook:**
```
T+0: Alert fires / bad data detected
T+5: Identify affected pipelines and downstream consumers (lineage map)
T+10: Stop downstream pipelines consuming corrupted data
       Gate: downstream jobs should check data quality assertion on upstream before running
T+15: Assess scope:
       - Which partitions are affected?
       - Is time travel available (Delta/Iceberg) to restore?
       - Which downstream tables propagated the bad data?
T+30: Data repair plan:
       - If time travel available: restore to pre-corruption snapshot, reprocess
       - If not available: identify source data, reprocess from source
T+60: Deploy fixed code + reprocess affected partitions
T+90: Validate: run data quality suite on repaired data
T+120: Resume downstream pipelines
T+240: Post-incident: notify consumers, document scope and resolution
```

**Time travel for data recovery:**
```python
# Delta: restore table to pre-corruption version
from delta.tables import DeltaTable
delta_table = DeltaTable.forPath(spark, "s3://bucket/delta/fact_orders/")

# Find the last clean version
spark.sql("DESCRIBE HISTORY delta.`s3://bucket/delta/fact_orders/`") \
  .select("version", "timestamp", "operation") \
  .show(20)

# Restore to last clean version
delta_table.restoreToVersion(42)  # version before bad deployment

# Then re-run the corrected pipeline for affected date range
corrected_pipeline.run(start_date="2026-04-10", end_date="2026-04-14")
```

**Idempotent reprocessing design:**
```python
# Pipeline designed for safe reprocessing (roll-forward prerequisite)
def process_partition(spark, partition_date):
    """
    Idempotent: safe to run multiple times for the same partition.
    Uses MERGE to avoid duplicates, DELETE+INSERT for full partition refresh.
    """
    raw_df = read_raw_data(spark, partition_date)
    transformed_df = apply_transformations(raw_df)
    
    delta_table = DeltaTable.forPath(spark, target_path)
    delta_table.alias("target").merge(
        transformed_df.alias("source"),
        f"target.order_id = source.order_id AND target.order_date = '{partition_date}'"
    ).whenMatchedUpdateAll() \
     .whenNotMatchedInsertAll() \
     .execute()
    # Re-running this for the same partition is safe — MERGE is idempotent
```

### Best Practices

- Design all pipelines as idempotent from day one — MERGE, not INSERT, for stateful writes
- Always check lineage blast radius before deciding repair strategy — know which consumers are affected
- Use time travel (Delta restoreToVersion, Iceberg snapshot revert) as the first data recovery tool
- Maintain a data incident runbook with: detection → containment → repair → validation → communication steps
- Build downstream pipeline quality gates: consumers check upstream data quality assertions before running
- Prefer roll-forward for production incidents — fix and reprocess — over rollback that leaves data in an ambiguous state

### Interview Answer

"For data pipelines, rollback is often the wrong first instinct. Reverting code doesn't undo data already written to downstream tables, doesn't restore streaming checkpoints, and doesn't un-propagate CDC events to consumers. My approach distinguishes code rollback from data repair. If bad data hasn't reached production, I revert code and redeploy. If data is already in production tables, I roll forward: stop downstream consumers from ingesting more corrupted data, assess the blast radius via lineage, use time travel (Delta restoreToVersion or Iceberg snapshot restore) to recover to the pre-corruption state if available, deploy the fixed code, then reprocess affected partitions using idempotent MERGE logic. Idempotency is the prerequisite that makes roll-forward safe — every pipeline that writes to production tables must handle reprocessing gracefully. The incident response always includes consumer communication with scope and resolution timeline, not just silent technical fix."

---

## Topic 8: Backfill Management in CI/CD

### One-liner
Backfills are operationally distinct from standard deployments — they require separate controls for replay safety, partition scoping, concurrency limits, checkpoint management, and cost guardrails.

### Why it matters
Backfills that run without controls can overwhelm downstream systems, generate massive compute bills, create duplicate data, and take down production pipelines. Treating them as "just run the pipeline again" is a junior-level mistake.

### Core Concepts

**Why backfills need separate controls:**
- Run time: backfilling 2 years of daily partitions takes 730× longer than a daily run
- Cost: unguarded backfill on a large warehouse = unexpected $10K–$100K compute bill
- Concurrency: 100 parallel partition jobs can overwhelm source systems and downstream queues
- Data integrity: retrying without idempotency creates duplicate records
- Streaming: replaying from an old offset can overwhelm consumers with catch-up traffic

**Backfill types:**
| Type | When | Key Concern |
|------|------|------------|
| Historical load | Initial data migration | Volume, cost, source system impact |
| Logic fix | Pipeline bug discovered late | Idempotency, downstream consumer notification |
| Schema migration | New derived column needed | Correct ordering, not breaking live pipeline |
| Late-arriving data | Partition correction | Partition overwrite scope, not full table |

### Deep Dive

**Controlled backfill execution:**
```python
import time
from datetime import date, timedelta
from typing import Iterator

def backfill_with_controls(
    pipeline_fn,
    start_date: date,
    end_date: date,
    max_concurrent: int = 3,
    delay_between_batches_sec: int = 30,
    dry_run: bool = False
) -> dict:
    """
    Execute a backfill with concurrency control, cost guards, and progress tracking.
    """
    all_dates = list(generate_date_range(start_date, end_date))
    total = len(all_dates)
    processed = 0
    failed = []
    
    print(f"Backfill plan: {total} partitions, {start_date} to {end_date}")
    if dry_run:
        print(f"DRY RUN: would process dates: {all_dates[:5]}... (showing first 5)")
        return {"would_process": total}
    
    # Process in batches with concurrency limit
    for batch in batched(all_dates, max_concurrent):
        results = parallel_execute(pipeline_fn, batch)
        
        for partition_date, result in results:
            if result.success:
                processed += 1
                print(f"✓ {partition_date} ({processed}/{total})")
            else:
                failed.append((partition_date, result.error))
                print(f"✗ {partition_date}: {result.error}")
        
        # Pause between batches to avoid overwhelming downstream
        if processed < total:
            print(f"Sleeping {delay_between_batches_sec}s before next batch...")
            time.sleep(delay_between_batches_sec)
    
    return {
        "total": total,
        "processed": processed,
        "failed": failed,
        "success_rate": processed / total
    }
```

**Airflow backfill with scope control:**
```bash
# Backfill specific date range (not all historical data)
airflow dags backfill \
  --start-date 2026-03-01 \
  --end-date 2026-03-31 \
  --max-active-runs 3 \
  my_pipeline_dag

# Dry run first — see what would execute
airflow dags backfill \
  --start-date 2026-03-01 \
  --end-date 2026-03-31 \
  --dry-run \
  my_pipeline_dag
```

**Idempotency as backfill prerequisite:**
```sql
-- Partition overwrite (not full table overwrite)
-- Safe to rerun for specific partitions only

INSERT OVERWRITE TABLE fact_orders PARTITION (order_date = '2026-03-15')
SELECT order_id, customer_id, amount, region
FROM stg_orders
WHERE order_date = '2026-03-15';

-- Or Delta dynamic partition overwrite
SET spark.sql.sources.partitionOverwriteMode = dynamic;
INSERT OVERWRITE fact_orders
SELECT * FROM stg_orders WHERE order_date = '2026-03-15';
-- Only overwrites the 2026-03-15 partition, leaves all others untouched
```

**Cost guard for backfills:**
```python
# Estimate cost before running large backfill
def estimate_backfill_cost(partition_count: int, avg_cost_per_partition_credits: float):
    """
    Estimate Snowflake credits for backfill before running.
    """
    estimated_credits = partition_count * avg_cost_per_partition_credits
    credit_price_usd = 3.5  # approximate
    
    print(f"Backfill estimate:")
    print(f"  Partitions: {partition_count}")
    print(f"  Estimated credits: {estimated_credits:.1f}")
    print(f"  Estimated cost: ${estimated_credits * credit_price_usd:.0f}")
    
    if estimated_credits > 500:
        confirm = input("Cost exceeds $1,750. Confirm? (yes/no): ")
        if confirm.lower() != "yes":
            raise BackfillAborted("User cancelled due to estimated cost")
```

### Best Practices

- Always dry-run before backfill — validate scope before executing
- Set concurrency limits: running 50 parallel partitions usually overwhelms source systems and downstream queues
- Add delays between batches to rate-limit impact on shared resources
- Estimate and communicate cost before large backfills — unguarded historical reprocessing is a common unexpected cost event
- Verify idempotency before backfilling: test that reprocessing a partition produces the same result
- Notify downstream consumers before backfilling — their freshness monitoring will fire unexpectedly otherwise
- Design backfill as separate, parameterized pipeline invocation — not a code change to the production pipeline

### Interview Answer

"Backfills are operationally distinct from standard pipeline runs and deserve explicit controls. The three main risks are: cost (backfilling 2 years of daily partitions can generate a massive compute bill without guardrails), concurrency (running too many partitions in parallel can overwhelm source systems and downstream consumers), and data integrity (retrying without idempotency creates duplicates). My backfill framework includes: dry-run validation to verify scope before execution, concurrency limits with configurable parallelism, delays between batches to rate-limit downstream impact, cost estimation and confirmation for large backfills, and pre-notification to downstream consumers so their freshness alerts don't fire unexpectedly. The prerequisite for any backfill is verified idempotency — I confirm that reprocessing a partition produces the same result as the original run before running at scale. I also keep backfill execution separate from the production pipeline code path — not a hard-coded date range change, but a separate parameterized invocation."

---

## Topic 9: Observability for Data Pipelines

### One-liner
Data platform observability covers pipeline health, data quality, freshness, cost, lineage, and business KPI drift — and the goal is reducing MTTR while using contracts and shift-left testing to reduce the change failure rate.

### Why it matters
Monitoring tells you a pipeline failed. Observability tells you why, how bad it is, which consumers are affected, and what changed. Senior engineers design for observability from the start — not as a post-deployment afterthought.

### Core Concepts

**Three pillars of data observability:**
- **Data health**: freshness (when was data last updated?), volume (expected row count?), quality (assertion pass rates?)
- **Pipeline health**: run success rate, latency, retry rate, resource utilization
- **Business health**: KPI drift (revenue metrics changed unexpectedly?), SLA attainment

**Key metrics to track per pipeline:**
- Last successful run timestamp (freshness)
- Run duration (P50, P95, P99)
- Row count change % vs previous run (volume drift)
- Data quality assertion pass rate
- Retry count per run
- Compute cost per run
- Downstream consumer SLA impact

**Observability stack components:**

| Layer | What | Tools |
|-------|------|-------|
| Logs | Run output, errors, step timing | CloudWatch, DataDog, Splunk |
| Metrics | Duration, row counts, quality scores | Grafana, DataDog, Prometheus |
| Traces | End-to-end lineage, step dependencies | OpenLineage, Marquez, OpenTelemetry |
| Alerts | Threshold and anomaly triggers | PagerDuty, OpsGenie, Slack |
| Data quality | Assertion results, drift detection | Great Expectations, Soda, Monte Carlo |

### Deep Dive

**Freshness monitoring pattern:**
```python
# Check pipeline freshness at the start of each downstream run
def check_upstream_freshness(spark, upstream_table: str, max_age_hours: int) -> bool:
    """
    Gate downstream pipeline on upstream data freshness.
    Prevents running on stale data and propagating staleness downstream.
    """
    from pyspark.sql.functions import max as spark_max, col
    from datetime import datetime, timedelta, timezone
    
    result = spark.table(upstream_table).agg(
        spark_max("_updated_at").alias("last_updated")
    ).collect()[0]
    
    last_updated = result["last_updated"]
    if last_updated is None:
        raise DataFreshnessError(f"{upstream_table} has no data (null last_updated)")
    
    age_hours = (datetime.now(timezone.utc) - last_updated).total_seconds() / 3600
    
    if age_hours > max_age_hours:
        raise DataFreshnessError(
            f"{upstream_table} is {age_hours:.1f}h old (max allowed: {max_age_hours}h)"
        )
    
    return True  # Upstream is fresh, proceed
```

**OpenLineage integration (lineage events):**
```python
# Emit OpenLineage events from Spark job
# Enables lineage tracking in DataHub/Marquez
from openlineage.client import OpenLineageClient
from openlineage.client.run import RunEvent, RunState, Run, Job
from openlineage.client.facet import SqlJobFacet, DataSourceDatasetFacet

client = OpenLineageClient.from_environment()

# Start event
client.emit(RunEvent(
    eventType=RunState.START,
    run=Run(runId="unique-run-id"),
    job=Job(namespace="finance", name="daily_revenue_calc"),
    inputs=[{"namespace": "s3://prod", "name": "fact_orders"}],
    outputs=[{"namespace": "s3://prod", "name": "daily_revenue"}]
))
```

**DORA metrics adapted for data:**
```python
# Data platform equivalent DORA metrics
metrics = {
    # Deployment Frequency
    "deployment_frequency": "Number of successful pipeline deploys per day/week",
    
    # Lead Time for Changes
    "lead_time": "Time from commit to production deployment (hours)",
    
    # Change Failure Rate
    "change_failure_rate": "% of deployments that cause a data incident or quality failure",
    
    # MTTR (Mean Time to Recovery)
    "mttr": "Average time from data incident detection to resolution",
    
    # Data-specific additions
    "freshness_sla_attainment": "% of tables meeting their freshness SLA",
    "data_quality_pass_rate": "% of quality assertions passing in production",
    "pipeline_success_rate": "% of scheduled pipeline runs completing successfully",
    "cost_per_successful_run": "Average compute cost per pipeline execution"
}
```

### Best Practices

- Instrument every pipeline with: start/end timestamps, row counts, quality assertion results, cost
- Build freshness gates into downstream pipelines — don't blindly trust upstream data is current
- Alert on anomalies, not just failures: unexpected volume drop, quality regression, cost spike
- Track lineage so incident impact analysis takes seconds, not hours of manual investigation
- Review MTTR and change failure rate monthly — they reveal whether your CI/CD and testing strategy is effective
- Design observability as part of pipeline development, not as a monitoring-team afterthought

### Interview Answer

"I design data platform observability around three pillars: data health (freshness, volume, quality), pipeline health (run success rate, latency, cost), and business health (KPI drift detection). The goal is reducing MTTR when incidents occur while using shift-left testing and contracts to reduce the change failure rate in the first place. In practice, every pipeline emits structured metadata — start/end timestamps, row counts, quality assertion results, compute cost — to a central observability system. Downstream pipelines include freshness gates: they check that upstream data meets a maximum age threshold before running, so staleness doesn't silently propagate. I use lineage (OpenLineage, DataHub) as part of incident response — when a table is found corrupted, lineage immediately shows which downstream tables are at risk and which consumers need notification. The senior framing is: monitoring detects failures; observability explains them."

---

## Quick Reference — CI/CD Decision Frameworks

### How stateful is the change?
```
Code change only → standard app rollback if needed
Schema additive change → safe deploy with consumer notification
Schema breaking change → expand-then-contract, migration window required
Data pipeline logic change → progressive delivery (canary partitions / shadow run)
Streaming job state migration → careful checkpoint planning, test serialization compatibility
Backfill → separate controls: dry-run, cost estimate, concurrency limit, idempotency verification
```

### Which release safety pattern?
```
Low-risk transformation refactor → canary partitions on recent data
High-risk algorithm change → shadow run + output diff
Large structural change → blue-green tables
Feature toggle needed → feature flags in config, not code branches
Critical pipeline → all of the above in sequence
```

### Testing pyramid level for failure mode
```
Business logic bug → unit test
Schema incompatibility → contract test in CI
Data distribution anomaly → integration test + runtime monitoring
Operational failure (late data, outage) → integration test + runtime alerting
Consumer SLA breach → end-to-end test + SLA monitoring
```

---

## Rapid-Fire Q&A

**Q: How is data CI/CD different from app CI/CD?**
A: Data is stateful. Rollback is a data repair exercise. Deploying to production can corrupt tables, not just crash services. Two planes: control (code/infra) and data (tables/schemas/checkpoints).

**Q: What's an immutable artifact?**
A: Built once in CI, tagged with version + commit SHA, promoted unchanged through environments. Config is injected at deploy time, not baked into the artifact.

**Q: Rollback or roll-forward for corrupted data?**
A: Usually roll-forward. Revert code doesn't undo data already propagated. Stop consumers, assess blast radius, use time travel to restore if possible, deploy fix, reprocess idempotently.

**Q: What breaks first without proper data CI/CD?**
A: Schema drift propagating silently, manual deployments creating untraceable changes, rollback attempts that leave data in ambiguous state, runaway backfills with no cost controls.

**Q: How do you safely deploy a breaking schema change?**
A: Expand-then-contract: add new structure, coordinate consumer migration window, remove old structure after all consumers migrated. Never apply in-place to a live table with active consumers.

**Q: What's your DataOps testing philosophy?**
A: Testing pyramid: unit (transformation logic) → contract (schema/expectations) → integration (components together, realistic data) → E2E (staging) → runtime monitoring (production). Test failure modes, not just happy paths.

**Q: How do you control backfill risk?**
A: Dry-run first. Cost estimation + confirmation. Concurrency limits. Delay between batches. Verify idempotency before starting. Notify downstream consumers.

**Q: What metrics measure data platform DevOps maturity?**
A: Deployment frequency, lead time, change failure rate, MTTR (DORA) + data-specific: freshness SLA attainment, quality assertion pass rate, pipeline success rate, cost per run.
