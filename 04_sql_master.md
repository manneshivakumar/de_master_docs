# SQL for Data Engineering — Master Reference
*Senior / Architect / Staff Engineer Level | Single Source of Truth*

---

## Table of Contents

1. [SQL Execution Model & Query Processing Order](#1-sql-execution-model--query-processing-order)
2. [JOIN Types — Deep Dive & Traps](#2-join-types--deep-dive--traps)
3. [Window Functions — Complete Reference](#3-window-functions--complete-reference)
4. [Ranking Functions — ROW_NUMBER, RANK, DENSE_RANK](#4-ranking-functions--row_number-rank-dense_rank)
5. [Aggregation Patterns & GROUP BY](#5-aggregation-patterns--group-by)
6. [NULL Semantics & Traps](#6-null-semantics--traps)
7. [Deduplication Patterns](#7-deduplication-patterns)
8. [Semi-Joins & Anti-Joins — EXISTS, NOT EXISTS, IN, NOT IN](#8-semi-joins--anti-joins--exists-not-exists-in-not-in)
9. [CTEs vs Subqueries vs Temp Tables](#9-ctes-vs-subqueries-vs-temp-tables)
10. [MERGE / UPSERT — Idempotent Load Patterns](#10-merge--upsert--idempotent-load-patterns)
11. [Sessionization & Gaps-and-Islands](#11-sessionization--gaps-and-islands)
12. [Query Performance & Optimization](#12-query-performance--optimization)
13. [Indexes, Partitions & Storage Layout](#13-indexes-partitions--storage-layout)
14. [Transactions, ACID & Isolation Levels](#14-transactions-acid--isolation-levels)
15. [Views & Materialized Views](#15-views--materialized-views)
16. [SQL Anti-Patterns & Interview Traps](#16-sql-anti-patterns--interview-traps)

---

## 1. SQL Execution Model & Query Processing Order

### One-liner
SQL executes in a different order than it is written — FROM first, SELECT near last — which explains most of the confusion around aliases, aggregations, and filter placement.

### Why it matters
Understanding execution order is the foundation for all SQL debugging. It explains why `WHERE COUNT(*) > 1` fails, why aliases work in ORDER BY but not WHERE, and how query planners can optimize.

### Logical Execution Order

```
FROM → JOIN → WHERE → GROUP BY → HAVING → SELECT → DISTINCT → ORDER BY → LIMIT
```

### Critical Implications

```sql
-- 1. Aliases defined in SELECT are NOT available in WHERE
-- (WHERE runs before SELECT)
SELECT salary * 2 AS doubled
FROM employees
WHERE doubled > 100000;  -- ❌ ERROR: 'doubled' not yet defined

-- CORRECT
WHERE salary * 2 > 100000;  -- ✅ Repeat the expression

-- 2. Aggregate functions NOT available in WHERE
SELECT dept_id, COUNT(*) FROM employees
WHERE COUNT(*) > 5          -- ❌ ERROR: aggregate at WHERE time
GROUP BY dept_id;

-- CORRECT
GROUP BY dept_id HAVING COUNT(*) > 5;  -- ✅ HAVING runs after GROUP BY

-- 3. Aliases ARE available in ORDER BY (ORDER BY runs after SELECT)
SELECT salary * 2 AS doubled FROM employees ORDER BY doubled DESC;  -- ✅ Works

-- 4. DISTINCT runs after SELECT, before ORDER BY
SELECT DISTINCT department FROM employees ORDER BY department;  -- ✅

-- 5. LIMIT runs last — optimizer may not short-circuit early
-- Don't assume LIMIT 10 means "stop reading after 10 rows from source"
```

### Physical vs Logical Execution

```
Logical order (as processed by engine):
FROM → WHERE → GROUP BY → HAVING → SELECT → ORDER BY → LIMIT

Physical order (optimizer may reorder for performance):
- Push predicates to storage layer (predicate pushdown)
- Reorder joins by cardinality
- Partial aggregation before shuffle (map-side aggregation)
- Index access instead of full scan

Optimizer rewrites queries logically — the logical order above
remains semantically correct even if physical execution differs.
```

### Query Planning Pipeline

```
SQL Text
  → Parser (syntax tree)
  → Analyzer/Binder (resolve tables, columns, types, privileges)
  → Logical Optimizer (predicate pushdown, join reorder, subquery flattening)
  → Physical Optimizer (choose join algorithm, access path, parallelism)
  → Execution Engine (vectorized/distributed execution)
```

### Interview Answer (4–6 lines)
"SQL logical execution order is: FROM, JOIN, WHERE, GROUP BY, HAVING, SELECT, DISTINCT, ORDER BY, LIMIT. This explains three common SQL traps: aggregate functions can't be used in WHERE (they don't exist yet at WHERE time — use HAVING), SELECT aliases can't be used in WHERE (same reason), but can be used in ORDER BY (which runs after SELECT). The physical execution order may differ after optimizer rewrites — predicates get pushed to storage, joins get reordered by cardinality, and partial aggregation happens before shuffle. Understanding this separation between logical semantics and physical optimization is what distinguishes senior SQL practitioners."

---

## 2. JOIN Types — Deep Dive & Traps

### One-liner
JOINs combine rows from two tables — the key is understanding which rows survive (inner vs outer), how NULLs are handled, and when filters convert outer joins to inner joins.

### Why it matters
Join semantics errors silently corrupt query results. The most common production bug is a filter on the NULL-producing side of a LEFT JOIN in the WHERE clause that converts it to an INNER JOIN.

### Join Type Reference

| Join Type | Returns | NULL Side | Use Case |
|-----------|---------|-----------|----------|
| **INNER JOIN** | Only matching rows from both sides | None | Both sides must exist |
| **LEFT JOIN** | All left rows + matched right rows | Right side NULL when no match | Preserve left table; flag missing on right |
| **RIGHT JOIN** | All right rows + matched left rows | Left side NULL when no match | Rare — rewrite as LEFT JOIN for clarity |
| **FULL OUTER JOIN** | All rows from both sides | Either side NULL when no match | Gap analysis, reconciliation, symmetry |
| **CROSS JOIN** | Cartesian product | None | Date grid, dimension combination generation |
| **SELF JOIN** | Table joined to itself | N/A | Hierarchy traversal, compare rows within same table |

### Critical LEFT JOIN Trap

```sql
-- ❌ WRONG: WHERE filter on right table converts LEFT JOIN to INNER JOIN
SELECT c.customer_id, c.name, o.amount
FROM customers c
LEFT JOIN orders o ON c.id = o.customer_id
WHERE o.amount > 100;   -- Customers with no orders are now EXCLUDED
                        -- NULL.amount > 100 is NULL (not TRUE), so NULL rows filtered out

-- ✅ CORRECT: Move right-side filter into ON clause to preserve LEFT JOIN semantics
SELECT c.customer_id, c.name, o.amount
FROM customers c
LEFT JOIN orders o ON c.id = o.customer_id AND o.amount > 100;
-- Customers with no qualifying orders remain; o.amount = NULL for them

-- ✅ ALTERNATIVE: Use WHERE IS NULL to find customers with no large orders
SELECT c.customer_id, c.name
FROM customers c
LEFT JOIN orders o ON c.id = o.customer_id AND o.amount > 100
WHERE o.customer_id IS NULL;  -- Customers who have NO orders > $100
```

### Join Row Multiplication (Many-to-Many Trap)

```sql
-- If orders has DUPLICATE customer_ids (many orders per customer)
-- AND customers is joined 1:many
-- Result will have MORE rows than customers table

SELECT c.customer_id, o.order_id, COUNT(*)
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id
GROUP BY c.customer_id, o.order_id;

-- To count orders per customer correctly:
SELECT c.customer_id, COUNT(DISTINCT o.order_id) AS order_count
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id
GROUP BY c.customer_id;
```

### Join Algorithms (When They Appear)

```
Nested Loop Join:
├── Outer row → probe inner table (via index or scan)
├── Best when: outer input small AND inner has selective index
└── Worst when: large tables, no index — O(n×m)

Hash Join:
├── Build phase: smaller table into hash table in memory
├── Probe phase: larger table probes hash table
├── Best for: large equi-joins without useful indexes
└── Risk: memory pressure → spill to disk → 10x slower

Merge Join:
├── Both inputs sorted on join key
├── Merge in single pass
├── Best when: inputs are already sorted (sorted outputs of prior operations)
└── Cost: requires pre-sort if not already sorted

Broadcast Join (distributed engines):
├── Small table broadcast to all partitions of large table
├── Eliminates shuffle (most expensive operation)
└── Threshold: typically < 10-100MB for broadcast
```

### FULL OUTER JOIN for Reconciliation

```sql
-- Compare two systems — find records in A but not B, and B but not A
SELECT
    COALESCE(a.order_id, b.order_id) AS order_id,
    a.amount AS system_a_amount,
    b.amount AS system_b_amount,
    CASE
        WHEN a.order_id IS NULL THEN 'only_in_B'
        WHEN b.order_id IS NULL THEN 'only_in_A'
        WHEN a.amount <> b.amount THEN 'amount_mismatch'
        ELSE 'match'
    END AS reconciliation_status
FROM system_a a
FULL OUTER JOIN system_b b ON a.order_id = b.order_id
WHERE a.order_id IS NULL OR b.order_id IS NULL OR a.amount <> b.amount;
```

### Interview Answer (4–6 lines)
"The most dangerous join trap in production is a filter on the NULL-producing side of a LEFT JOIN in the WHERE clause — it silently converts the outer join to an inner join, excluding rows that should be preserved. The fix is to move the filter into the ON clause. The second common trap is many-to-many joins causing silent row multiplication: if both sides have duplicate join keys, result cardinality can explode. I always verify output row count against expectations before trusting join results. For performance, broadcast joins are the most impactful optimization for distributed engines — they eliminate the shuffle entirely when one side fits in memory."

---

## 3. Window Functions — Complete Reference

### One-liner
Window functions compute aggregations over a related set of rows without collapsing the result set — every input row is preserved with the aggregate added alongside it.

### Why it matters
Window functions enable a class of analytics computations — running totals, period-over-period comparison, sessionization, top-N per group, moving averages — that are impossible or extremely expensive with GROUP BY alone.

### Window Function Syntax

```sql
FUNCTION() OVER (
    PARTITION BY col1, col2   -- Reset window per group (like GROUP BY but keeps all rows)
    ORDER BY col3 DESC        -- Ordering within each window
    ROWS BETWEEN              -- Frame definition (ROWS or RANGE)
        UNBOUNDED PRECEDING
        AND
        CURRENT ROW
)
```

### Frame Types: ROWS vs RANGE

```sql
-- ROWS BETWEEN: physical row offsets — DETERMINISTIC, always preferred
SUM(amount) OVER (
    ORDER BY order_date
    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW  -- Last 7 rows regardless of date ties
)

-- RANGE BETWEEN: logical value range — includes all rows with same ORDER BY value
SUM(amount) OVER (
    ORDER BY order_date
    RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW  -- All rows in date range
)

-- Trap: RANGE with ties is NON-DETERMINISTIC
-- If two rows have the same order_date, RANGE includes both; ROWS is sequential
-- ✅ Use ROWS BETWEEN for deterministic results
```

### Core Window Function Patterns

```sql
-- 1. Running Total (Cumulative Sum)
SELECT
    order_date,
    customer_id,
    amount,
    SUM(amount) OVER (
        PARTITION BY customer_id
        ORDER BY order_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_amount
FROM orders;

-- 2. Moving Average (7-day)
SELECT
    date,
    daily_revenue,
    AVG(daily_revenue) OVER (
        ORDER BY date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW  -- 7 rows including current
    ) AS moving_7day_avg
FROM daily_sales;

-- 3. Period-over-Period Comparison (LAG)
SELECT
    month,
    revenue,
    LAG(revenue, 1) OVER (ORDER BY month) AS prev_month_revenue,
    revenue - LAG(revenue, 1) OVER (ORDER BY month) AS mom_delta,
    (revenue - LAG(revenue, 1) OVER (ORDER BY month)) /
        NULLIF(LAG(revenue, 1) OVER (ORDER BY month), 0) * 100 AS mom_pct_change
FROM monthly_revenue;

-- 4. Top-N Per Group
SELECT * FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY department
            ORDER BY salary DESC
        ) AS salary_rank
    FROM employees
) t
WHERE salary_rank <= 3;  -- Top 3 earners per department

-- 5. Window Aggregate vs GROUP BY
-- GROUP BY: collapses rows (one output row per group)
SELECT department, AVG(salary) FROM employees GROUP BY department;

-- Window function: adds column without collapsing
SELECT department, employee_name, salary,
    AVG(salary) OVER (PARTITION BY department) AS dept_avg_salary,
    salary - AVG(salary) OVER (PARTITION BY department) AS salary_vs_avg
FROM employees;

-- 6. FIRST_VALUE / LAST_VALUE
SELECT
    order_id,
    order_date,
    FIRST_VALUE(order_date) OVER (PARTITION BY customer_id ORDER BY order_date) AS first_order_date,
    LAST_VALUE(order_date) OVER (
        PARTITION BY customer_id ORDER BY order_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING  -- Frame matters for LAST_VALUE!
    ) AS last_order_date
FROM orders;
-- LAST_VALUE gotcha: without explicit frame, LAST_VALUE returns current row by default
```

### NTILE — Percentile Buckets

```sql
-- Divide rows into 4 equal quartiles
SELECT
    customer_id,
    total_revenue,
    NTILE(4) OVER (ORDER BY total_revenue DESC) AS revenue_quartile,
    NTILE(100) OVER (ORDER BY total_revenue DESC) AS revenue_percentile
FROM customer_revenue;
```

### Interview Answer (4–6 lines)
"Window functions are essential for analytics workloads because they add computed values alongside each row without collapsing the result set. I use them for: running totals, moving averages, period-over-period comparisons with LAG/LEAD, top-N per group with ROW_NUMBER, and sessionization. The critical frame detail: always use `ROWS BETWEEN` not `RANGE BETWEEN` for deterministic results — `RANGE` includes all rows with the same ORDER BY value which behaves unexpectedly with ties. The `LAST_VALUE` trap is another gotcha: without `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`, it returns the current row's value, not the last row in the partition. Window functions imply a sort — expensive on large unpartitioned datasets, so I ensure PARTITION BY columns are indexed or the data is pre-sorted."

---

## 4. Ranking Functions — ROW_NUMBER, RANK, DENSE_RANK

### One-liner
ROW_NUMBER gives unique sequential numbers regardless of ties; RANK gives the same rank to ties but skips subsequent numbers; DENSE_RANK gives the same rank to ties without gaps — use DENSE_RANK for Nth-highest problems.

### Why it matters
Choosing the wrong ranking function produces incorrect results for Nth-highest queries. This is one of the most frequent SQL interview coding questions.

### Behavior Comparison

```sql
-- Input: scores [100, 90, 90, 80]
SELECT score,
    ROW_NUMBER() OVER (ORDER BY score DESC) AS row_num,    -- 1, 2, 3, 4
    RANK()       OVER (ORDER BY score DESC) AS rnk,        -- 1, 2, 2, 4 (gap at 3)
    DENSE_RANK() OVER (ORDER BY score DESC) AS dense_rnk   -- 1, 2, 2, 3 (no gap)
FROM scores;
```

| Function | Ties | Gap After Tie | Use Case |
|----------|------|---------------|----------|
| **ROW_NUMBER** | Unique always (arbitrary tiebreak) | N/A | Deduplication, pagination, unique row identifier |
| **RANK** | Same rank for ties | Yes — skips numbers | Competitive standings (gold/silver gap) |
| **DENSE_RANK** | Same rank for ties | No gap | Nth-highest value, sequential tier assignment |

### Nth-Highest Salary — Classic Interview Problem

```sql
-- ✅ CORRECT: Use DENSE_RANK for Nth-highest
SELECT salary FROM (
    SELECT salary, DENSE_RANK() OVER (ORDER BY salary DESC) AS rnk
    FROM employees
) t
WHERE rnk = 3;  -- 3rd highest salary
-- DENSE_RANK handles ties: if two employees tie at 2nd, 3rd is still the next distinct value

-- ❌ WRONG: ROW_NUMBER would give wrong answer if there are ties
SELECT salary FROM (
    SELECT salary, ROW_NUMBER() OVER (ORDER BY salary DESC) AS rn
    FROM employees
) t
WHERE rn = 3;
-- If row 2 and 3 have the SAME salary, ROW_NUMBER arbitrarily picks one as "row 3"
-- DENSE_RANK would correctly show the 3rd distinct salary value
```

### Top-N per Group with ROW_NUMBER

```sql
-- ROW_NUMBER is correct here: we want EXACTLY N rows per group
SELECT * FROM (
    SELECT
        employee_id, department, salary,
        ROW_NUMBER() OVER (
            PARTITION BY department
            ORDER BY salary DESC,
                     employee_id ASC  -- Deterministic tiebreaker!
        ) AS rn
    FROM employees
) t
WHERE rn <= 3;
-- Always add a deterministic tiebreaker column to avoid non-deterministic results
```

### Interview Answer (4–6 lines)
"ROW_NUMBER, RANK, and DENSE_RANK differ only in how they handle ties. ROW_NUMBER gives unique sequential numbers always — use it for deduplication and pagination where you need exactly one row per rank. RANK shares the same number for ties but skips the next number, so two rows tied at 2nd place are both ranked 2, then the next row is 4 — reflecting competitive standings. DENSE_RANK shares ranks without gaps — the row after two tied 2nd places is 3rd. For Nth-highest-value problems, always use DENSE_RANK: if two employees tie at 2nd, ROW_NUMBER arbitrarily picks one as 3rd and returns the wrong salary; DENSE_RANK returns the correct 3rd distinct value. Always add a deterministic tiebreaker in ROW_NUMBER's ORDER BY to guarantee reproducible results."

---

## 5. Aggregation Patterns & GROUP BY

### One-liner
GROUP BY collapses rows into groups for aggregation; HAVING filters on aggregate results; understanding measure additivity and conditional aggregation enables complex reporting without subqueries.

### Why it matters
Aggregation correctness — especially measure additivity, grain management, and the WHERE vs HAVING distinction — is the foundation of accurate analytical SQL.

### WHERE vs HAVING

```sql
-- WHERE: filters rows BEFORE aggregation (faster — reduces rows in GROUP BY)
SELECT department, COUNT(*)
FROM employees
WHERE active = TRUE      -- ✅ Filter on non-aggregate column → use WHERE
GROUP BY department;

-- HAVING: filters groups AFTER aggregation (needed for aggregate conditions)
SELECT department, COUNT(*) AS emp_count
FROM employees
GROUP BY department
HAVING COUNT(*) > 10     -- ✅ Filter on aggregate → use HAVING

-- ❌ COMMON MISTAKE: expensive HAVING where WHERE would work
SELECT department, COUNT(*)
FROM employees
GROUP BY department
HAVING active = TRUE;    -- ❌ Wrong: active applies at row level, use WHERE
```

### Conditional Aggregation (CASE WHEN + Aggregate)

```sql
-- Pivot-style aggregation without PIVOT syntax
SELECT
    order_date,
    COUNT(*)                                                         AS total_orders,
    SUM(CASE WHEN status = 'delivered' THEN 1 ELSE 0 END)          AS delivered_orders,
    SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END)          AS cancelled_orders,
    SUM(CASE WHEN status = 'delivered' THEN amount ELSE 0 END)     AS delivered_revenue,
    AVG(CASE WHEN status = 'delivered' THEN amount ELSE NULL END)  AS avg_delivered_amount
    -- NULL in AVG excludes the row from average calculation (correct behavior)
FROM orders
GROUP BY order_date;

-- Safer: FILTER clause (cleaner in PostgreSQL and modern SQL dialects)
SELECT
    order_date,
    COUNT(*) FILTER (WHERE status = 'delivered') AS delivered_orders,
    SUM(amount) FILTER (WHERE status = 'delivered') AS delivered_revenue
FROM orders
GROUP BY order_date;
```

### ROLLUP, CUBE, GROUPING SETS

```sql
-- ROLLUP: hierarchical subtotals (department → overall)
SELECT
    department,
    job_level,
    SUM(salary) AS total_salary
FROM employees
GROUP BY ROLLUP(department, job_level);
-- Produces: detail rows + department subtotals + grand total

-- CUBE: all combinations of subtotals
GROUP BY CUBE(department, job_level, region);

-- GROUPING SETS: explicit control over which groupings to compute
GROUP BY GROUPING SETS (
    (department, job_level),  -- Regular detail
    (department),              -- Department subtotals
    ()                         -- Grand total
);

-- GROUPING() function: distinguish NULL from "all values" in ROLLUP output
SELECT
    GROUPING(department) AS is_dept_rollup,
    COALESCE(department, 'ALL') AS department,
    SUM(salary)
FROM employees
GROUP BY ROLLUP(department);
```

### COUNT(*) vs COUNT(column) vs COUNT(DISTINCT)

```sql
COUNT(*)           -- Counts all rows including NULLs
COUNT(column)      -- Counts non-NULL values only
COUNT(DISTINCT col)-- Counts unique non-NULL values
-- ✅ Critical for data quality: COUNT(*) vs COUNT(order_id) shows null rate

-- Approximate distinct for large datasets
APPROX_COUNT_DISTINCT(user_id)  -- HyperLogLog; ±2% error, much faster
```

### Interview Answer (4–6 lines)
"The WHERE vs HAVING distinction maps directly to the execution order: WHERE filters rows before aggregation (reduces the work GROUP BY must do), HAVING filters groups after aggregation (can only reference aggregate results). A common anti-pattern is putting row-level conditions in HAVING — they work but waste resources by processing excluded rows. Conditional aggregation with `CASE WHEN` inside aggregate functions is the right pattern for pivot-style analysis without PIVOT syntax. I also use the `FILTER` clause in PostgreSQL as cleaner syntax. For very large cardinality distinct counts, `APPROX_COUNT_DISTINCT` is the right trade-off — 2% error is acceptable for most analytics, and it's orders of magnitude faster than exact distinct."

---

## 6. NULL Semantics & Traps

### One-liner
NULL means "unknown" — not zero, not empty — and three-valued logic (TRUE/FALSE/UNKNOWN) means most comparisons with NULL produce UNKNOWN, with critical implications for WHERE, NOT IN, and aggregate functions.

### Why it matters
NULL semantics trip up experienced engineers because SQL three-valued logic is non-intuitive. The `NOT IN` + NULL trap is a classic bug that silently returns zero rows.

### Three-Valued Logic

```sql
-- NULL is UNKNOWN, not FALSE
-- Any arithmetic with NULL produces NULL
NULL + 5 = NULL
NULL = NULL → UNKNOWN (not TRUE!)
NULL <> NULL → UNKNOWN (not TRUE!)

-- WHERE clause: only rows where condition is TRUE pass through
-- UNKNOWN rows are excluded — behaves like FALSE for filtering
```

### NULL Comparison Traps

```sql
-- ❌ WRONG: NULL = NULL is UNKNOWN, not TRUE
SELECT * FROM orders WHERE cancelled_date = NULL;  -- Returns 0 rows always

-- ✅ CORRECT: Use IS NULL / IS NOT NULL
SELECT * FROM orders WHERE cancelled_date IS NULL;

-- ❌ WRONG: NOT IN with NULL in subquery returns 0 rows
-- If subquery returns {1, 2, NULL}:
-- customer_id NOT IN (1, 2, NULL)
-- = customer_id <> 1 AND customer_id <> 2 AND customer_id <> NULL
-- = TRUE AND TRUE AND UNKNOWN = UNKNOWN → row excluded!
SELECT customer_id FROM customers
WHERE customer_id NOT IN (
    SELECT customer_id FROM blocked_customers  -- If ANY row has NULL customer_id, returns 0!
);

-- ✅ CORRECT: Use NOT EXISTS (ignores NULLs)
SELECT customer_id FROM customers c
WHERE NOT EXISTS (
    SELECT 1 FROM blocked_customers b
    WHERE b.customer_id = c.customer_id  -- NULL rows in b simply don't match
);
```

### NULL in Aggregate Functions

```sql
-- COUNT(*) counts all rows; COUNT(column) skips NULLs
SELECT
    COUNT(*)                AS total_rows,        -- 100
    COUNT(discount_amount)  AS non_null_discounts, -- 75 (25 NULLs)
    AVG(discount_amount)    AS avg_discount,       -- Average of 75 non-null values, not 100
    SUM(discount_amount)    AS sum_discount        -- Treats NULLs as 0 effectively
FROM orders;

-- COALESCE for NULL-safe operations
SELECT COALESCE(discount_amount, 0) AS discount  -- Replace NULL with 0
FROM orders;

SELECT COALESCE(col1, col2, col3, 'default')     -- First non-NULL value
FROM table;

-- NULLIF for divide-by-zero safety
SELECT revenue / NULLIF(quantity, 0) AS unit_price
-- If quantity = 0, NULLIF returns NULL → division produces NULL not error
```

### GROUP BY and NULL

```sql
-- NULLs group together in GROUP BY (all NULLs in one group)
SELECT region, COUNT(*)
FROM orders
GROUP BY region;
-- region = NULL forms its own group: (NULL, 47)
```

### Interview Answer (4–6 lines)
"NULL in SQL means unknown, not empty or zero, and SQL uses three-valued logic: TRUE, FALSE, and UNKNOWN. Any comparison with NULL produces UNKNOWN, which means filtered rows where the condition result is UNKNOWN. The most dangerous NULL trap is `NOT IN` with a subquery that can return NULL — if any value in the subquery is NULL, `NOT IN` returns UNKNOWN for every row, and the entire query returns empty. I always use `NOT EXISTS` for anti-joins instead of `NOT IN`. Similarly, `COUNT(column)` vs `COUNT(*)` is a common data quality trap: they differ by the null rate. `AVG(column)` ignores NULLs, which can be misleading — sometimes you want to treat NULLs as 0 using `AVG(COALESCE(column, 0))`."

---

## 7. Deduplication Patterns

### One-liner
Deduplication requires choosing between DISTINCT (simple), GROUP BY (aggregate), ROW_NUMBER (row-level with business key + ordering), and MERGE-based idempotent loads — each suited to different scenarios.

### Why it matters
Deduplication is one of the most common operations in data pipelines — handling CDC retries, staging table reloads, and source system duplicates. The pattern matters for correctness and performance.

### Four Deduplication Patterns

```sql
-- PATTERN 1: DISTINCT — simple column-based dedup
SELECT DISTINCT order_id, customer_id, amount FROM staging;
-- ⚠️ Deduplicates entire row — works only if all columns should be identical

-- PATTERN 2: GROUP BY — aggregate-based dedup
SELECT order_id, MAX(event_ts) AS latest_ts, MAX(amount) AS amount
FROM staging
GROUP BY order_id;
-- Works when you need aggregated values from duplicates

-- PATTERN 3: ROW_NUMBER — row-level dedup, keep specific version
WITH ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY order_id              -- Business key
               ORDER BY event_ts DESC,             -- Latest event first
                        ingestion_ts DESC,         -- Secondary tiebreaker
                        event_id DESC              -- Deterministic final tiebreaker
           ) AS rn
    FROM staging_orders
)
SELECT * EXCEPT(rn)
FROM ranked
WHERE rn = 1;
-- ✅ Best for CDC dedup: keeps latest version, deterministic, preserves all columns

-- PATTERN 4: DELETE + KEEP via CTE (in-table dedup)
WITH to_delete AS (
    SELECT ctid,  -- PostgreSQL physical row ID
           ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY created_at DESC) AS rn
    FROM orders
)
DELETE FROM orders
WHERE ctid IN (SELECT ctid FROM to_delete WHERE rn > 1);
```

### CDC Deduplication with Ordering

```sql
-- CDC events: deduplicate before merging into target
-- Key challenge: at-least-once delivery means duplicates are expected

WITH deduped_source AS (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY primary_key
                   ORDER BY lsn DESC,        -- Log sequence number — authoritative ordering
                            event_ts DESC    -- Fallback
               ) AS rn
        FROM cdc_events_staging
        WHERE batch_id = @current_batch
    )
    WHERE rn = 1
)
MERGE INTO target t
USING deduped_source s ON t.primary_key = s.primary_key
WHEN MATCHED AND s.op = 'D' THEN DELETE
WHEN MATCHED AND s.op IN ('U', 'R') THEN UPDATE SET ...
WHEN NOT MATCHED AND s.op IN ('I', 'R') THEN INSERT ...;
```

### Interview Answer (4–6 lines)
"Deduplication pattern depends on what 'latest' means and what columns to keep. For simple cases, DISTINCT works but only deduplicates entire rows. For CDC data with event ordering, ROW_NUMBER with a business key PARTITION BY and LSN ORDER BY is the correct pattern — it keeps the authoritative latest event per key deterministically. I always add a secondary tiebreaker column to ROW_NUMBER's ORDER BY to guarantee reproducible results when multiple events have the same timestamp. For in-table deduplication in a warehouse, a DELETE + keep-with-CTE pattern avoids full-table rewrites. The key principle: use LSN (log sequence number) for CDC ordering, not wall-clock timestamps — network delays make timestamps unreliable for ordering."

---

## 8. Semi-Joins & Anti-Joins — EXISTS, NOT EXISTS, IN, NOT IN

### One-liner
Semi-joins test existence (IN, EXISTS) without including right-table columns; anti-joins test non-existence (NOT IN, NOT EXISTS) — NOT EXISTS is always safer than NOT IN due to NULL semantics.

### Why it matters
EXISTS vs IN vs JOIN produce different results when duplicates or NULLs exist on the right side. Using the wrong pattern produces silent incorrect results.

### EXISTS vs IN vs JOIN

```sql
-- Check if customer has placed any orders (three equivalent patterns)

-- EXISTS (semi-join): stops at first match, no duplicates in result
SELECT c.customer_id, c.name
FROM customers c
WHERE EXISTS (
    SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id
);

-- IN with subquery (semi-join): correct but can have performance differences
SELECT c.customer_id, c.name
FROM customers c
WHERE c.customer_id IN (SELECT DISTINCT customer_id FROM orders);
-- DISTINCT prevents row multiplication from duplicate customer_ids in orders

-- JOIN: may duplicate customer rows if orders has multiple rows per customer
SELECT DISTINCT c.customer_id, c.name
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id;
-- Need DISTINCT or GROUP BY to avoid duplicates
```

### Anti-Join Patterns

```sql
-- Find customers who have NEVER placed an order

-- ✅ BEST: NOT EXISTS — safe with NULLs
SELECT c.customer_id, c.name
FROM customers c
WHERE NOT EXISTS (
    SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id
);
-- NULL customer_id in orders simply doesn't match — row not excluded

-- ❌ DANGEROUS: NOT IN — fails if subquery can return NULL
SELECT c.customer_id FROM customers
WHERE customer_id NOT IN (SELECT customer_id FROM orders);
-- If ANY order has customer_id IS NULL: returns 0 rows!
-- customer_id NOT IN (1, 2, NULL) → ... AND customer_id <> NULL → UNKNOWN → excluded

-- ✅ ALTERNATIVE: LEFT JOIN IS NULL
SELECT c.customer_id, c.name
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id
WHERE o.customer_id IS NULL;
-- Slightly more verbose; need to ensure no extra predicates corrupt the LEFT JOIN
```

### Performance: EXISTS vs IN vs JOIN

```sql
-- EXISTS: short-circuits at first match (efficient for large subqueries)
-- IN with subquery: materialized first, then checked (engine-dependent)
-- JOIN: may be more amenable to optimizer rewrites

-- Modern optimizers (Spark, Redshift, Snowflake) often transform EXISTS/IN → JOIN internally
-- Profile on your specific engine — don't assume one is always faster

-- For large tables: NOT EXISTS with a good index on the join column is usually fastest
-- For small right-side tables: IN with a list literal is often fine

-- ✅ When the subquery IS a literal list (not correlated):
WHERE customer_id IN ('A001', 'A002', 'A003')  -- OK — not a subquery
```

### Interview Answer (4–6 lines)
"Semi-joins test existence without pulling right-table columns into the result, making them correct when you don't want to multiply rows. EXISTS and IN are semantically similar for most cases — EXISTS stops at first match (short-circuits), while IN materializes the subquery first. NOT EXISTS is always safer than NOT IN for anti-joins: if the subquery can return NULL, NOT IN returns empty results because `x NOT IN (1, 2, NULL)` evaluates to UNKNOWN for every row. I default to NOT EXISTS for anti-joins. EXISTS also handles correlated subqueries (referencing the outer query) correctly. In distributed engines like Spark, EXISTS/IN/JOIN are often rewritten to the same physical plan by the optimizer — profile on your actual engine before assuming one is faster."

---

## 9. CTEs vs Subqueries vs Temp Tables

### One-liner
CTEs improve readability and enable recursion; subqueries are inline and engine-optimizable; temp tables materialize data for reuse — each has different performance implications depending on the engine.

### Why it matters
Choosing between CTE, subquery, and temp table affects query readability, optimization, and performance. CTEs are NOT always optimization-free — some engines treat them as optimization fences.

### Comparison

```sql
-- SUBQUERY (inline, engine can optimize)
SELECT *
FROM (
    SELECT order_id, customer_id, SUM(amount) AS total
    FROM order_lines
    GROUP BY order_id, customer_id
) AS order_totals
WHERE total > 1000;

-- CTE (named, readable, same execution in most engines)
WITH order_totals AS (
    SELECT order_id, customer_id, SUM(amount) AS total
    FROM order_lines
    GROUP BY order_id, customer_id
)
SELECT * FROM order_totals WHERE total > 1000;

-- TEMP TABLE (materialized to disk/memory, explicit lifecycle)
CREATE TEMP TABLE order_totals AS
SELECT order_id, customer_id, SUM(amount) AS total
FROM order_lines
GROUP BY order_id, customer_id;

SELECT * FROM order_totals WHERE total > 1000;
DROP TABLE order_totals;
```

### When CTEs are NOT Free (Optimization Fence)

```sql
-- PostgreSQL and some other engines: CTEs may be evaluated once and materialized
-- This PREVENTS the optimizer from pushing predicates into the CTE

-- Potential issue: CTE computed for all rows, then filtered — can be slower
WITH all_orders AS (
    SELECT * FROM orders  -- Scans ALL orders
)
SELECT * FROM all_orders WHERE customer_id = 'ABC';

-- Vs subquery: optimizer can push customer_id filter into the scan
SELECT * FROM (SELECT * FROM orders) AS o WHERE customer_id = 'ABC';
-- → May result in: SELECT * FROM orders WHERE customer_id = 'ABC' (predicate pushed in)

-- PostgreSQL 12+: CTEs are inlined by default unless materialized explicitly
-- To force materialization: WITH cte AS MATERIALIZED (...)
-- To force inlining: WITH cte AS NOT MATERIALIZED (...)
```

### Recursive CTEs

```sql
-- Recursive CTE: traverse hierarchy (org chart, BOM, file system)
WITH RECURSIVE org_hierarchy AS (
    -- Base case: start with root nodes
    SELECT employee_id, name, manager_id, 0 AS depth
    FROM employees
    WHERE manager_id IS NULL  -- CEO/root

    UNION ALL

    -- Recursive case: children of each parent
    SELECT e.employee_id, e.name, e.manager_id, oh.depth + 1
    FROM employees e
    INNER JOIN org_hierarchy oh ON e.manager_id = oh.employee_id
)
SELECT employee_id, name, depth FROM org_hierarchy ORDER BY depth, employee_id;
```

### When to Use Each

| Pattern | Use When | Avoid When |
|---------|---------|------------|
| **CTE** | Readability, code reuse in same query, recursive queries | Engine treats as optimization fence (profile first) |
| **Subquery** | Single use, engine can push predicates | Complex nested logic (readability suffers) |
| **Temp Table** | Reused multiple times in same session, complex multi-step pipeline | Short simple queries (overhead not worth it) |

### Interview Answer (4–6 lines)
"CTEs improve readability and enable recursive queries, but they are NOT always a performance-free abstraction. Some engines (historically PostgreSQL pre-v12) treat CTEs as materialization fences — the CTE is evaluated once before predicates are applied, preventing optimizer predicate pushdown. In those cases, a subquery or temp table may be faster. I use CTEs for readability and when I need recursive traversal. I use temp tables when an intermediate result set is referenced multiple times in the same pipeline — materializing it once avoids repeated recomputation. I always profile on the target engine before assuming CTE semantics."

---

## 10. MERGE / UPSERT — Idempotent Load Patterns

### One-liner
MERGE (UPSERT) combines INSERT and UPDATE in one atomic statement — the foundation for idempotent incremental loads, CDC application, and SCD Type 2 updates.

### Why it matters
Idempotency is non-negotiable in data pipelines — every load must produce the same result whether run once or ten times. MERGE is the primary SQL mechanism for achieving idempotent incremental loads.

### MERGE Syntax (ANSI Standard)

```sql
MERGE INTO target t
USING source s
ON t.business_key = s.business_key           -- Join condition
WHEN MATCHED AND s.hash_diff <> t.hash_diff  -- Only update when data changed
    THEN UPDATE SET
        t.name = s.name,
        t.email = s.email,
        t.updated_at = s.updated_at
WHEN MATCHED AND s.op = 'D'                  -- CDC delete
    THEN DELETE
WHEN NOT MATCHED                             -- New record
    THEN INSERT (business_key, name, email, updated_at)
    VALUES (s.business_key, s.name, s.email, s.updated_at);
```

### Idempotent Incremental Load Pattern

```sql
-- Full idempotent daily load using partition overwrite (no MERGE needed)
-- Delete + Insert within transaction
BEGIN TRANSACTION;

DELETE FROM fact_orders
WHERE order_date = '2024-01-15';  -- Remove today's data first

INSERT INTO fact_orders (order_id, customer_id, order_date, amount)
SELECT order_id, customer_id, order_date, amount
FROM staging_orders
WHERE order_date = '2024-01-15';

COMMIT;
-- Safe to retry: DELETE removes any prior insert, INSERT adds fresh data
```

### MERGE Pitfalls

```sql
-- ⚠️ TRAP: Duplicate source rows cause errors in MERGE
-- ANSI MERGE is undefined behavior when source has duplicate match keys

-- ✅ Always deduplicate source before MERGE
MERGE INTO target t
USING (
    -- Deduplicate source first
    SELECT *
    FROM (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY business_key ORDER BY updated_at DESC) AS rn
        FROM staging
    ) WHERE rn = 1
) s
ON t.business_key = s.business_key
WHEN MATCHED THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT ...;
```

### SCD Type 2 MERGE Pattern

```sql
-- Close current record and insert new version
-- Step 1: Close existing records that have changed
UPDATE dim_customer
SET is_current = FALSE,
    valid_to = CURRENT_TIMESTAMP
WHERE customer_bk IN (
    SELECT s.customer_bk FROM staging_customer s
    JOIN dim_customer d ON d.customer_bk = s.customer_bk AND d.is_current = TRUE
    WHERE d.tier <> s.tier OR d.region <> s.region
);

-- Step 2: Insert new versions for changed records
INSERT INTO dim_customer (customer_sk, customer_bk, tier, region, valid_from, valid_to, is_current)
SELECT
    NEXTVAL('customer_sk_seq'),
    s.customer_bk, s.tier, s.region,
    CURRENT_TIMESTAMP, TIMESTAMP '9999-12-31', TRUE
FROM staging_customer s
WHERE EXISTS (
    SELECT 1 FROM dim_customer d
    WHERE d.customer_bk = s.customer_bk AND d.is_current = FALSE AND d.valid_to = CURRENT_TIMESTAMP
);

-- Step 3: Insert truly new customers (not in dim yet)
INSERT INTO dim_customer (customer_sk, customer_bk, tier, region, valid_from, valid_to, is_current)
SELECT NEXTVAL('customer_sk_seq'), s.customer_bk, s.tier, s.region,
       CURRENT_TIMESTAMP, TIMESTAMP '9999-12-31', TRUE
FROM staging_customer s
WHERE NOT EXISTS (SELECT 1 FROM dim_customer d WHERE d.customer_bk = s.customer_bk);
```

### Interview Answer (4–6 lines)
"MERGE is the primary SQL mechanism for idempotent incremental loads — it combines INSERT and UPDATE atomically, so reruns don't create duplicates. The critical MERGE pitfall is duplicate source rows: most engines have undefined or error behavior when multiple source rows match the same target row. I always deduplicate the source CTE before the MERGE clause. For performance, I add a hash_diff column to target tables — a fingerprint of all tracked columns — so the MATCH condition skips updates when data hasn't changed, reducing unnecessary I/O. For partition-level idempotency without MERGE, the DELETE + INSERT within a transaction pattern is cleaner and often faster for full partition reloads."

---

## 11. Sessionization & Gaps-and-Islands

### One-liner
Sessionization groups sequential events into sessions using LAG and cumulative SUM; gaps-and-islands problems identify contiguous sequences separated by breaks — both rely on window function patterns.

### Why it matters
Sessionization and gaps-and-islands appear constantly in user analytics, SLA violation detection, and event stream analysis. These are canonical senior SQL interview questions.

### Session Detection with LAG

```sql
-- Step 1: Identify session starts (gap > 30 min from prior event)
WITH events AS (
    SELECT
        user_id,
        event_ts,
        CASE
            WHEN event_ts - LAG(event_ts) OVER (
                     PARTITION BY user_id ORDER BY event_ts
                 ) > INTERVAL '30 minutes'
            OR   LAG(event_ts) OVER (
                     PARTITION BY user_id ORDER BY event_ts
                 ) IS NULL   -- First event = new session
            THEN 1 ELSE 0
        END AS is_session_start
    FROM clickstream
),
-- Step 2: Assign session IDs (cumulative sum of session starts)
sessionized AS (
    SELECT *,
           SUM(is_session_start) OVER (
               PARTITION BY user_id
               ORDER BY event_ts
               ROWS UNBOUNDED PRECEDING
           ) AS session_id
    FROM events
)
SELECT
    user_id,
    session_id,
    MIN(event_ts) AS session_start,
    MAX(event_ts) AS session_end,
    DATEDIFF(second, MIN(event_ts), MAX(event_ts)) AS session_duration_sec,
    COUNT(*) AS event_count
FROM sessionized
GROUP BY user_id, session_id
ORDER BY user_id, session_id;
```

### Gaps-and-Islands (Consecutive Date Detection)

```sql
-- Find continuous date ranges for an employee's active periods
-- "Islands" = consecutive date ranges; "Gaps" = breaks in continuity

WITH employee_dates AS (
    SELECT employee_id, work_date,
           ROW_NUMBER() OVER (PARTITION BY employee_id ORDER BY work_date) AS row_num
    FROM work_records
),
grouped AS (
    SELECT *,
           work_date - ROW_NUMBER() OVER (
               PARTITION BY employee_id ORDER BY work_date
           ) * INTERVAL '1 day' AS group_key  -- Constant for consecutive days
    FROM employee_dates
)
SELECT
    employee_id,
    MIN(work_date) AS period_start,
    MAX(work_date) AS period_end,
    COUNT(*) AS consecutive_days
FROM grouped
GROUP BY employee_id, group_key
ORDER BY employee_id, period_start;
```

### Interview Answer (4–6 lines)
"Sessionization assigns session IDs to groups of user events separated by inactivity gaps. The two-step window function pattern: first use LAG to detect session boundaries (gap > 30 minutes from prior event), flag with 1/0, then take a cumulative SUM of those flags to assign sequential session IDs. Gaps-and-islands problems detect contiguous sequences — consecutive dates, consecutive IDs — using the trick of subtracting the ROW_NUMBER from the date value: consecutive dates produce a constant difference, so they GROUP BY into the same island. Both patterns are elegant examples of where window functions completely replace procedural loops — one query handles what would require cursor-based row-by-row processing in older approaches."

---

## 12. Query Performance & Optimization

### One-liner
SQL optimization follows four principles: read less data, move less data, sort less data, materialize less often — measured from execution plans, not assumptions.

### Why it matters
Performance optimization is a core senior engineering responsibility. The right approach is evidence-based: read the execution plan, identify the bottleneck, fix the structural cause.

### Optimization Principles

```
Read less data:
├── Partition pruning: WHERE on partition column eliminates entire partitions
├── Column projection: SELECT only needed columns (columnar storage benefit)
├── Predicate pushdown: filter as early as possible, before joins
└── Avoid SELECT *: forces reading all columns even in columnar storage

Move less data:
├── Broadcast join: send small table to all nodes, avoid shuffle
├── Pre-aggregate before join: reduce row count before expensive join
└── Filter early: reduce rows before shuffle

Sort less data:
├── Window functions imply sort: ensure partition key reduces sort scope
├── ORDER BY only when needed: never add ORDER BY inside CTEs
└── Pre-sorted data: use bucketing or clustering to provide sorted input

Materialize less:
├── Avoid repeated scans of same large table: materialize once as CTE/temp
└── Materialized views for frequently-repeated expensive queries
```

### Predicate Pushdown — The Most Impactful Optimization

```sql
-- ❌ BAD: Function on filter column breaks predicate pushdown
SELECT * FROM events
WHERE DATE(event_ts) = '2024-01-15';
-- DATE(event_ts) transforms the column — optimizer can't use partition/index on event_ts
-- Must compute DATE(event_ts) for EVERY row before filtering

-- ✅ GOOD: Range predicate on raw column
SELECT * FROM events
WHERE event_ts >= '2024-01-15 00:00:00'
  AND event_ts <  '2024-01-16 00:00:00';
-- Optimizer can use partition pruning and range index/sort key scan

-- ❌ BAD: Function on join column prevents join optimization
SELECT * FROM orders o
JOIN dim_date d ON TO_DATE(o.order_ts) = d.full_date;  -- TO_DATE prevents optimization

-- ✅ GOOD: Compute derived columns in ETL, join on clean columns
SELECT * FROM orders o
JOIN dim_date d ON o.order_date = d.full_date;  -- order_date pre-computed in ETL
```

### Reading Execution Plans

```sql
-- Spark: explain extended
EXPLAIN EXTENDED SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id;

-- PostgreSQL / Redshift: EXPLAIN ANALYZE
EXPLAIN ANALYZE SELECT customer_id, SUM(amount) FROM orders GROUP BY customer_id;

-- Key metrics to identify in plan:
-- ├── Estimated vs actual rows (cardinality estimation error)
-- ├── Join algorithm: HashJoin vs MergeJoin vs NestedLoop vs BroadcastHashJoin
-- ├── Scan type: SeqScan vs IndexScan vs PartitionPruned
-- ├── Sort nodes: expensive; look for pre-sorted alternatives
-- └── Shuffle (Exchange): most expensive operation in distributed SQL
```

### Skew Handling

```sql
-- Problem: one partition key value (e.g., customer_id '999' = 70% of orders)
-- causes one executor/reducer to process 70% of data → stragglers

-- Solution 1: Salting (for aggregations)
SELECT customer_id, SUM(amount) AS total
FROM (
    SELECT customer_id, amount,
           CAST(RAND() * 10 AS INT) AS salt_key
    FROM orders
)
GROUP BY customer_id, salt_key  -- Distribute hot key across 10 virtual keys
-- Then aggregate salt keys together

-- Solution 2: Broadcast small dimension
-- Join orders (huge) to customer segment (small)
-- Engine broadcasts segment table to every executor (eliminates shuffle)
SELECT /*+ BROADCAST(s) */ o.*, s.segment
FROM orders o
JOIN customer_segments s ON o.customer_id = s.customer_id;

-- Solution 3: Isolate hot keys
SELECT 'hot' AS category, customer_id, COUNT(*)
FROM orders WHERE customer_id IN ('001', '002')  -- Known hot keys
GROUP BY customer_id
UNION ALL
SELECT 'cold', customer_id, COUNT(*)
FROM orders WHERE customer_id NOT IN ('001', '002')
GROUP BY customer_id;
```

### Interview Answer (4–6 lines)
"SQL optimization is evidence-based: read the execution plan, identify the bottleneck stage, then fix it. The four principles are: read less data (partition pruning, column projection), move less data (broadcast joins, pre-aggregation), sort less data (avoid unnecessary ORDER BY, use pre-sorted layouts), and materialize less often (avoid repeated large scans). The highest-impact optimization is predicate pushdown — filter as early as possible, and never put functions on filter columns because that breaks partition and index use. Skew is the most common performance issue in distributed SQL: one hot key dominates one executor's work. Fixes are salting (distribute the hot key artificially), broadcasting small dimensions, or isolating hot keys separately."

---

## 13. Indexes, Partitions & Storage Layout

### One-liner
Indexes accelerate point lookups and range scans; partitions enable scan elimination at table-region level; storage layout (columnar, sort order, clustering) determines how efficiently data can be read for analytical workloads.

### Why it matters
Storage layout decisions — made at table creation time — determine query performance for the life of the table. Wrong choices require expensive table rewrites.

### Index Types

| Index Type | Best For | Limitations |
|------------|---------|-------------|
| **B-Tree** | Equality, range, ORDER BY — universal default | Not useful for low-selectivity columns |
| **Hash** | Equality only (=) — faster for exact match | No range, no ORDER BY |
| **Bitmap** | Low-cardinality columns (gender, status) | Expensive updates; OLAP only |
| **Covering Index** | Query uses only indexed columns (no table lookup) | Larger, more maintenance |
| **Composite Index** | Multi-column queries — column order matters | Only leftmost prefix usable |

### SARGable Predicates (Index-Friendly)

```sql
-- SARG = Search ARGument able — predicate that can use an index

-- ✅ SARGable: range on indexed column
WHERE salary > 50000 AND salary < 100000
WHERE event_date = '2024-01-15'
WHERE name LIKE 'Smith%'  -- Leading anchor — can use index

-- ❌ Not SARGable: function on indexed column
WHERE YEAR(event_date) = 2024      -- Must compute YEAR() for every row
WHERE UPPER(name) = 'SMITH'        -- Must compute UPPER() for every row
WHERE name LIKE '%Smith'           -- Trailing wildcard — cannot use index
WHERE salary + 1000 > 60000        -- Arithmetic on column — breaks index use

-- ✅ Rewrite to SARGable equivalent
WHERE event_date >= '2024-01-01' AND event_date < '2025-01-01'  -- Range instead of function
WHERE name = 'SMITH' OR name = 'Smith'  -- Or add a computed/functional index
```

### Composite Index Column Order

```sql
-- Rule: Equality columns first, then range/sort columns
CREATE INDEX idx_orders ON orders (customer_id, order_date, status);

-- Query using all three in prefix order — ✅ Index used
WHERE customer_id = 'A001' AND order_date >= '2024-01-01' AND status = 'shipped'

-- Query skipping customer_id — ❌ Index not used (must start from leftmost)
WHERE order_date >= '2024-01-01' AND status = 'shipped'

-- Query using only customer_id — ✅ Partial index use
WHERE customer_id = 'A001'
```

### Redshift / Warehouse-Specific Layout

```sql
-- Redshift: Distribution + Sort keys govern query performance

-- DISTKEY: determines how data is distributed across nodes
-- Rule: choose the most common join key
DISTSTYLE KEY DISTKEY(customer_id)  -- Co-locate orders and customer_dim on customer_id

-- SORTKEY: determines physical ordering within each node
-- Rule: choose primary filter/range column
SORTKEY(order_date, region)         -- Efficient range scans by date

-- DISTSTYLE ALL: replicate small dimension to every node (no shuffle for joins)
DISTSTYLE ALL  -- For small dimension tables (< 10M rows)
```

### Interview Answer (4–6 lines)
"Indexes accelerate specific access patterns — B-Tree for range and equality, covering indexes to avoid table lookups, composite indexes where column order must match query patterns (leftmost prefix rule). The critical concept is SARGability: predicates with functions applied to indexed columns break index use — `WHERE YEAR(event_date) = 2024` requires scanning every row. Rewrite as a range: `WHERE event_date >= '2024-01-01' AND event_date < '2025-01-01'`. For warehouse environments (Redshift, BigQuery, Snowflake), the performance levers shift from indexes to distribution keys (which node holds which data), sort/clustering keys (physical ordering for range pruning), and file sizing. In columnar storage, column pruning via explicit SELECT column list is as important as partition pruning."

---

## 14. Transactions, ACID & Isolation Levels

### One-liner
ACID guarantees atomic, consistent, isolated, durable transactions; isolation levels trade concurrency against anomalies — understanding which anomalies matter in analytical vs operational workloads is the senior signal.

### Why it matters
Isolation level misunderstanding leads to data corruption, phantom reads in reports, or unnecessarily low throughput from over-locking. Data engineers must understand these for both source system understanding and lake/warehouse design.

### ACID Properties

```
Atomicity:    All operations in a transaction succeed or all fail.
              "All or nothing" — no partial updates visible.

Consistency:  Database transitions from one valid state to another.
              Constraints, rules, and invariants maintained.

Isolation:    Concurrent transactions behave as if run sequentially.
              Degree depends on isolation level chosen.

Durability:   Committed transactions survive crashes.
              WAL (Write-Ahead Log) provides durability.
```

### Isolation Levels & Anomalies

| Isolation Level | Dirty Read | Non-Repeatable Read | Phantom Read | Performance |
|----------------|------------|--------------------|--------------|-|
| **READ UNCOMMITTED** | ✅ Possible | ✅ Possible | ✅ Possible | Highest |
| **READ COMMITTED** | ❌ Prevented | ✅ Possible | ✅ Possible | High |
| **REPEATABLE READ** | ❌ | ❌ Prevented | ✅ Possible | Medium |
| **SERIALIZABLE** | ❌ | ❌ | ❌ Prevented | Lowest |

```
Dirty Read:          Read uncommitted data that might be rolled back
Non-Repeatable Read: Re-reading a row returns different data (updated by another txn)
Phantom Read:        Re-running a query returns different rows (inserted by another txn)
Write Skew:          Two txns read, decide based on read, write non-overlapping rows
                     → Violates a constraint neither transaction individually violated
                     Prevented only by SERIALIZABLE
```

### MVCC (Multi-Version Concurrency Control)

```
MVCC: Each transaction sees a snapshot of the database at a point in time.
├── Readers don't block writers; writers don't block readers
├── Each write creates a new version; old versions kept for active readers
├── Cleanup: VACUUM/autovacuum removes old versions no longer needed
└── Used by: PostgreSQL, Oracle (Snapshot Isolation), Delta Lake, Iceberg

Delta Lake ACID:
├── Transaction log = ordered list of JSON commit files
├── Each write commits atomically to the log
├── Readers see the latest committed snapshot
└── MVCC snapshot isolation: readers see consistent view during long-running queries
```

### Interview Answer (4–6 lines)
"ACID guarantees atomicity (all-or-nothing), consistency (valid state transitions), isolation (concurrent transactions behave as if sequential to some degree), and durability (committed data survives crashes). The isolation level determines which anomalies are permitted: READ COMMITTED (default in PostgreSQL) prevents dirty reads but allows non-repeatable reads. SERIALIZABLE is correct but expensive. In practice, most analytical workloads run on READ COMMITTED or Snapshot Isolation (MVCC) — readers and writers don't block each other, which is why Delta Lake and Iceberg achieve high concurrency. Write skew is the subtle anomaly that only SERIALIZABLE prevents — two transactions both read a condition, both decide it's safe to write, and their writes together violate an invariant neither individually violated. In data engineering, understanding source system isolation levels is important for designing reliable CDC ingestion."

---

## 15. Views & Materialized Views

### One-liner
Views are virtual query aliases with no storage; materialized views store pre-computed results — the trade-off is query-time flexibility vs pre-computation cost and refresh latency.

### Why it matters
Views and materialized views are the primary mechanisms for semantic abstraction and query acceleration in a data warehouse or lakehouse. Knowing when each is appropriate is an architect-level SQL concept.

### Views vs Materialized Views

| | Regular View | Materialized View |
|---|---|---|
| **Storage** | None — executes query at read time | Stored result set |
| **Performance** | Query cost incurred every access | Pre-computed; fast reads |
| **Freshness** | Always current | May be stale until refreshed |
| **Refresh** | N/A | Manual or scheduled REFRESH |
| **Use when** | Security layer, semantic abstraction | Frequently-queried expensive aggregations |

```sql
-- Regular view: security layer and semantic abstraction
CREATE VIEW customer_safe_v AS
SELECT
    customer_id,
    customer_name,
    region,
    segment
    -- Excludes: email, phone, ssn (PII columns not visible to analysts)
FROM dim_customer
WHERE is_current = TRUE;

GRANT SELECT ON customer_safe_v TO ROLE analyst;
REVOKE SELECT ON TABLE dim_customer FROM ROLE analyst;  -- Direct table access removed

-- Materialized view: pre-compute expensive daily aggregation
CREATE MATERIALIZED VIEW daily_revenue_summary AS
SELECT
    order_date,
    region,
    product_category,
    COUNT(DISTINCT order_id)     AS order_count,
    SUM(total_amount)            AS gross_revenue,
    SUM(discount_amount)         AS total_discounts,
    SUM(total_amount) - SUM(discount_amount) AS net_revenue
FROM fact_orders fo
JOIN dim_product dp ON fo.product_key = dp.product_key
GROUP BY order_date, region, product_category;

-- Refresh daily (or on schedule)
REFRESH MATERIALIZED VIEW daily_revenue_summary;

-- BI tools query the materialized view — sub-second response
SELECT * FROM daily_revenue_summary
WHERE order_date >= CURRENT_DATE - 30;
```

### Materialized View Refresh Strategies

```
FULL REFRESH:
├── DROP and recreate from scratch
├── Consistent; correct for any query
└── Expensive for large views

INCREMENTAL REFRESH (where supported):
├── Apply only new/changed source rows
├── Much cheaper
└── Requires: append-only source, or engine support for incremental computation

Auto-refresh (Redshift, Snowflake):
├── Engine detects source table changes
└── Automatically refreshes dependent materialized views
```

### Interview Answer (4–6 lines)
"Regular views are virtual query aliases — they provide semantic abstraction and security (grant SELECT on the view, revoke on the underlying table to hide PII columns), but incur full query cost on every access. Materialized views pre-compute and store query results — I use them for frequently-queried expensive aggregations that BI tools hit hundreds of times per day. The trade-off is freshness: materialized views can be stale between refreshes. For real-time data requirements, regular views are necessary. For historical summaries or daily/hourly aggregations, materialized views provide 10–100x query speedup. In dbt, materialized views map to the `materialized='view'` vs `materialized='table'` vs `materialized='incremental'` configuration choices."

---

## 16. SQL Anti-Patterns & Interview Traps

### Common Anti-Patterns

| Anti-Pattern | Why It's Bad | Fix |
|-------------|-------------|-----|
| `SELECT *` in production queries | Reads all columns; schema changes break downstream | Always specify needed columns explicitly |
| `NOT IN` with nullable subquery | Returns 0 rows silently when NULL present | Use `NOT EXISTS` |
| Filter on right side of LEFT JOIN in WHERE | Converts outer join to inner join silently | Move filter to ON clause |
| `DISTINCT` to hide join duplicates | Masks the real problem (bad join cardinality) | Fix join grain or add proper deduplication |
| CTE assumed free of cost | Optimization fence in some engines | Profile; use subquery or temp table if needed |
| Function on filter column | Breaks index/partition use (not SARGable) | Rewrite as range predicate on raw column |
| Ignoring output grain before aggregating | Wrong aggregation level | Define grain first; verify output row count |
| `ORDER BY` inside CTE or subquery | Meaningless and wasteful in most engines | Remove; only ORDER BY at final SELECT |
| `COUNT(DISTINCT)` at scale without approximate | Very expensive, often avoidable | Use APPROX_COUNT_DISTINCT if ±2% acceptable |
| Correlated subquery in SELECT | Executes per row — O(n) performance | Rewrite as JOIN or window function |

### Interview Trick Questions & Model Answers

**"Why does my query return fewer rows than expected with a LEFT JOIN?"**
> "Most likely a filter on the NULL-producing side in WHERE — this silently converts the LEFT JOIN to an INNER JOIN. Any row where the right-table condition produces NULL (no match) evaluates to UNKNOWN and is filtered out. Move the filter to the ON clause if you want to preserve unmatched left rows."

**"What's wrong with `WHERE COUNT(*) > 5`?"**
> "COUNT(*) is an aggregate function — it doesn't exist at the time WHERE is evaluated (WHERE runs before GROUP BY). The correct placement is HAVING, which runs after GROUP BY: `GROUP BY dept HAVING COUNT(*) > 5`."

**"What's the difference between DELETE, TRUNCATE, and DROP?"**
> "DELETE removes rows matching a WHERE clause (or all rows if no WHERE), logs each deletion (slower, can be rolled back). TRUNCATE removes all rows by deallocating data pages (much faster, minimal logging, effectively unrollable in most engines). DROP removes the entire table object including its schema definition. In data engineering: TRUNCATE + INSERT is an idempotent load pattern for staging tables."

**"Is `SELECT DISTINCT` always the right deduplication fix?"**
> "No — DISTINCT deduplicates entire rows. If the root cause is a join multiplying rows due to duplicate keys on one side, DISTINCT hides the problem and adds unnecessary cost. The correct fix is to deduplicate the join key on the duplicated side before joining, or to aggregate correctly. DISTINCT is appropriate when you genuinely want distinct values of the projected columns."

### SQL Optimization Mantra

```
1. Read less data:    Partition pruning + predicate pushdown + column selection
2. Move less data:    Broadcast joins + pre-aggregation before shuffle
3. Sort less data:    Avoid unnecessary ORDER BY + window partitioning
4. Materialize less:  Reuse CTEs or temp tables; don't rescan same large table

Debug order:
1. Check execution plan (EXPLAIN ANALYZE)
2. Identify bottleneck: scan, join, sort, or shuffle?
3. Fix the structural cause (layout, predicate, join order)
4. Verify improvement with actual execution
```

### One-Line Interview Positioning Phrases

- *"Before writing the query, I define the output grain explicitly."*
- *"I default to NOT EXISTS for anti-joins — NOT IN with NULLs is a trap."*
- *"A LEFT JOIN filter in WHERE is an outer join in syntax and inner join in behavior."*
- *"SQL optimization is evidence-based: read the plan first, fix the bottleneck."*
- *"The mantra: read less, move less, sort less, materialize less."*
- *"DISTINCT to hide bad joins is a symptom, not a cure."*
- *"SARGability: any function on a filter column breaks index and partition use."*

---

*Document complete. 16 topics. Senior/Architect/Staff level. Interview + production ready.*

---

## 17. Set Operators — UNION / UNION ALL / INTERSECT / EXCEPT

**One-liner:** Set operators combine result sets from two queries — UNION ALL is always preferred for performance (no dedup cost); use INTERSECT and EXCEPT as clean, readable alternatives to EXISTS-based anti-join or intersection patterns.

**Why it matters:** UNION vs UNION ALL is a guaranteed interview trap. Wrong choice = invisible full-table sort on every pipeline run.

**All Four Operators:**
| Operator | Returns | Deduplicates | Performance |
|---|---|---|---|
| UNION | Rows in either result set | Yes — sorts + deduplicates | Expensive — implicit DISTINCT |
| UNION ALL | All rows from both result sets | No | Fast — no sort, no dedup |
| INTERSECT | Rows present in both result sets | Yes — deduplicates | Moderate |
| EXCEPT / MINUS | Rows in first set not in second | Yes — deduplicates | Moderate |

**Rules:** All set operators require:
- Same column count in both SELECT lists
- Compatible data types in each column position
- Column names taken from the first SELECT

**UNION ALL — Always Prefer Unless Duplicates Must Be Eliminated:**
```sql
-- ETL union: appending two source extracts into one staging table
SELECT customer_id, name, email, 'CRM' AS source FROM crm_customers
UNION ALL
SELECT customer_id, name, email, 'ERP' AS source FROM erp_customers;
-- No dedup needed -- each source is distinct; UNION here would sort+dedup billions of rows unnecessarily
```

**UNION — Only When True Dedup Is Required:**
```sql
-- Find all distinct products that appear in either Q1 or Q2 (deduplicate intentionally)
SELECT product_id FROM q1_sales
UNION
SELECT product_id FROM q2_sales;
-- If duplicates are acceptable: UNION ALL + GROUP BY is faster and explicit
```

**INTERSECT — Find Common Rows:**
```sql
-- Customers who ordered in BOTH January AND February
SELECT DISTINCT customer_id FROM orders WHERE DATE_TRUNC('month', order_date) = '2024-01-01'
INTERSECT
SELECT DISTINCT customer_id FROM orders WHERE DATE_TRUNC('month', order_date) = '2024-02-01';
```

**EXCEPT — Find Gaps (Anti-Join Alternative):**
```sql
-- Customers who ordered in January but NOT in February
SELECT DISTINCT customer_id FROM orders WHERE DATE_TRUNC('month', order_date) = '2024-01-01'
EXCEPT
SELECT DISTINCT customer_id FROM orders WHERE DATE_TRUNC('month', order_date) = '2024-02-01';

-- Equivalent NOT EXISTS (more explicit, same performance in most engines):
SELECT DISTINCT customer_id FROM orders o1
WHERE DATE_TRUNC('month', o1.order_date) = '2024-01-01'
  AND NOT EXISTS (
    SELECT 1 FROM orders o2
    WHERE o2.customer_id = o1.customer_id
      AND DATE_TRUNC('month', o2.order_date) = '2024-02-01'
  );
```

**EXCEPT for Data Validation — Finding Missing Rows:**
```sql
-- Find rows in source that didn't make it to target (reconciliation check)
SELECT id, amount, created_at FROM source_table
EXCEPT
SELECT id, amount, created_at FROM target_table;
-- If result is empty: source and target are identical on these columns
```

**Ordering with Set Operators:**
```sql
-- ORDER BY applies to the final combined result, not individual queries
SELECT customer_id, 'A' AS tier FROM vip_customers
UNION ALL
SELECT customer_id, 'B' AS tier FROM standard_customers
ORDER BY customer_id;   -- orders the combined output
```

**Common Mistakes:**
- Using UNION instead of UNION ALL in ETL pipelines — silently adds full-sort cost on every run
- Using EXCEPT when NOT EXISTS would be clearer and NULL-safe
- Assuming EXCEPT returns ordered output — it doesn't; use ORDER BY explicitly
- Column type mismatch causing implicit cast — always verify compatible types

**Interview Answer** (4–6 lines):
"UNION ALL is my default — it appends rows from both result sets without any deduplication cost. I only use UNION when I genuinely need the implicit DISTINCT, and even then I consider whether an explicit GROUP BY after UNION ALL is clearer and more controllable. INTERSECT finds rows present in both result sets; EXCEPT finds rows in the first set not present in the second — both implicitly deduplicate. I use EXCEPT as a clean, readable alternative to NOT EXISTS for anti-join patterns, especially for data reconciliation — comparing source vs target row-by-row is elegantly expressed with EXCEPT. The trap in interviews is mistaking UNION for UNION ALL — on billion-row ETL pipelines, that implicit sort is a massive and invisible performance hit."

---

## 18. Lateral Joins and CROSS APPLY

**One-liner:** A lateral join (CROSS JOIN LATERAL / CROSS APPLY) is a subquery in the FROM clause that can reference columns from preceding tables — unlike a regular subquery, it can return multiple rows and multiple columns per outer row.

**Why it matters:** Top-N-per-group is one of the most common analytical patterns. Lateral join is the cleanest, most explicit solution — clearer than a correlated subquery and often more performant.

**How Lateral Join Works:**
```sql
-- For each customer, get their top 3 most recent orders
SELECT c.customer_id, c.name, o.order_id, o.amount, o.order_date
FROM customers c
CROSS JOIN LATERAL (
    SELECT order_id, amount, order_date
    FROM orders
    WHERE customer_id = c.customer_id   -- references outer table c
    ORDER BY order_date DESC
    LIMIT 3
) o;
-- The lateral subquery executes once per customer row
-- Returns up to 3 rows per customer -- classic top-N-per-group
```

**LEFT JOIN LATERAL — Keep Outer Rows with No Matches:**
```sql
-- Keep customers even if they have no recent orders
SELECT c.customer_id, c.name, o.order_id, o.amount
FROM customers c
LEFT JOIN LATERAL (
    SELECT order_id, amount
    FROM orders
    WHERE customer_id = c.customer_id
    ORDER BY order_date DESC
    LIMIT 1
) o ON TRUE;
-- c rows with no orders: o columns are NULL (LEFT JOIN preserves outer row)
```

**Lateral Join vs Correlated Subquery — Key Difference:**
| Feature | Correlated Subquery | Lateral Join |
|---|---|---|
| Returns | Single value (scalar) | Multiple rows and multiple columns |
| Position | SELECT or WHERE clause | FROM clause |
| Multiple columns | No | Yes |
| Explicit | Implicit per-row execution | Explicit per-row execution |
| Readability | Harder to trace | Cleaner with complex logic |

**CROSS APPLY — SQL Server / Azure Synapse Syntax:**
```sql
-- SQL Server / Azure Synapse equivalent of CROSS JOIN LATERAL
SELECT c.customer_id, o.order_id, o.amount
FROM customers c
CROSS APPLY (
    SELECT TOP 3 order_id, amount
    FROM orders
    WHERE customer_id = c.customer_id
    ORDER BY order_date DESC
) o;

-- LEFT equivalent: OUTER APPLY
SELECT c.customer_id, o.order_id
FROM customers c
OUTER APPLY (
    SELECT TOP 1 order_id FROM orders WHERE customer_id = c.customer_id
) o;
```

**Engine Support:**
| Engine | Syntax |
|---|---|
| PostgreSQL, Snowflake, BigQuery | CROSS JOIN LATERAL |
| SQL Server, Azure Synapse | CROSS APPLY / OUTER APPLY |
| Spark SQL / Databricks | LATERAL VIEW (for exploding arrays); limited LATERAL support |
| MySQL 8.0+ | LATERAL |

**Common Use Cases:**
```sql
-- 1. Top-N per group (most common use case)
SELECT dept_id, emp_name, salary
FROM departments d
CROSS JOIN LATERAL (
    SELECT emp_name, salary FROM employees
    WHERE dept_id = d.dept_id
    ORDER BY salary DESC LIMIT 3
) top_earners;

-- 2. Flatten JSON arrays into rows (Snowflake LATERAL FLATTEN)
SELECT f.value:order_id AS order_id, f.value:amount AS amount
FROM raw_events,
LATERAL FLATTEN(input => parse_json(payload):orders) f;

-- 3. Compute a derived value per row with multiple outputs
SELECT p.product_id, stats.avg_price, stats.order_count
FROM products p
CROSS JOIN LATERAL (
    SELECT AVG(price) AS avg_price, COUNT(*) AS order_count
    FROM order_lines WHERE product_id = p.product_id
) stats;
```

**Interview Answer** (4–6 lines):
"A lateral join is a subquery in the FROM clause that can reference columns from tables to its left — it runs once per outer row, like a correlated subquery, but unlike a correlated subquery it can return multiple rows and multiple columns. The canonical use case is top-N-per-group: give me the 3 most recent orders per customer — this is one of the cleanest ways to express that pattern without a window function. In SQL Server the equivalent syntax is CROSS APPLY and OUTER APPLY, where OUTER preserves outer rows with no matches. In Snowflake and PostgreSQL the syntax is CROSS JOIN LATERAL. The key distinction to articulate in interviews: a correlated subquery in SELECT returns one scalar value; a lateral join in FROM can return a full result set per row."

---

## 19. Correlated vs Non-Correlated Subqueries

**One-liner:** A non-correlated subquery executes once and its result is reused; a correlated subquery re-executes once per outer row — O(n²) complexity that must be rewritten as a JOIN with pre-aggregation.

**Why it matters:** Correlated subqueries are the most common SQL performance anti-pattern in analytical code. Recognizing them and rewriting as joins is a standard senior interview question.

**Non-Correlated Subquery — Executes Once:**
```sql
-- Subquery runs ONCE; result is reused for every outer row
SELECT name, salary
FROM employees
WHERE salary > (SELECT AVG(salary) FROM employees);
-- Inner query: one execution, one scalar result
-- No correlation to outer query -- efficient
```

**Correlated Subquery — Executes Per Row (Dangerous):**
```sql
-- BAD: correlated subquery -- runs once per employee row
-- If employees has 1M rows, this inner query runs 1M times
SELECT e.name, e.salary
FROM employees e
WHERE e.salary > (
    SELECT AVG(salary)
    FROM employees
    WHERE dept_id = e.dept_id   -- references outer e.dept_id -- correlated!
);
```

**Rewriting Correlated Subquery as JOIN (Always Do This):**
```sql
-- GOOD: pre-aggregate once, then join
WITH dept_avg AS (
    SELECT dept_id, AVG(salary) AS avg_sal
    FROM employees
    GROUP BY dept_id
)
SELECT e.name, e.salary
FROM employees e
JOIN dept_avg d ON e.dept_id = d.dept_id
WHERE e.salary > d.avg_sal;
-- dept_avg computed once; join replaces the per-row execution
```

**EXISTS vs IN — Correlated vs Non-Correlated:**
```sql
-- EXISTS: correlated (references outer row) but often optimized by engine
SELECT c.name FROM customers c
WHERE EXISTS (
    SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id  -- correlated
);

-- IN with subquery: non-correlated (inner runs once)
SELECT name FROM customers
WHERE customer_id IN (SELECT DISTINCT customer_id FROM orders);
-- Both return same result; EXISTS is often preferred for readability and NULL safety
```

**NOT IN vs NOT EXISTS — Critical Trap:**
```sql
-- DANGEROUS: NOT IN returns 0 rows if subquery contains ANY NULL
SELECT name FROM customers
WHERE customer_id NOT IN (SELECT customer_id FROM orders);
-- If any order has customer_id IS NULL -> result is empty (NULL comparison poison)

-- SAFE: NOT EXISTS is NULL-safe
SELECT name FROM customers c
WHERE NOT EXISTS (
    SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id
);
-- Always use NOT EXISTS for anti-join patterns
```

**Identifying Correlated Subqueries (Interview Diagnostic):**
> A subquery is correlated if it references a column from a table in the outer query.
> Check: does the inner WHERE or HAVING clause reference an alias or column from the outer FROM clause?
> If yes → correlated → rewrite as CTE + JOIN.

**Rewrite Patterns:**

| Pattern | Correlated (Slow) | Rewrite (Fast) |
|---|---|---|
| Filter by group aggregate | WHERE col > (SELECT AVG(col) FROM t WHERE group = outer.group) | CTE with GROUP BY + JOIN |
| Find max per group | WHERE id = (SELECT MAX(id) FROM t WHERE key = outer.key) | ROW_NUMBER() OVER PARTITION BY |
| Anti-join | WHERE NOT IN (SELECT ...) | NOT EXISTS or LEFT JOIN WHERE NULL |
| Scalar lookup | SELECT (SELECT name FROM dim WHERE id = fact.id) | JOIN dim ON id |

**Interview Answer** (4–6 lines):
"A correlated subquery references a column from the outer query, which forces it to re-execute once per outer row — O(n²) complexity on a million-row table means a million inner executions. The fix is always to pre-aggregate the inner result once in a CTE and then join. I identify correlated subqueries by checking whether the inner WHERE clause references a column from the outer FROM clause — if yes, I immediately rewrite. The NOT IN vs NOT EXISTS trap is the most dangerous variant: NOT IN returns zero rows silently if any value in the subquery result set is NULL, because NULL comparisons with IN are undefined in SQL three-valued logic. NOT EXISTS is always NULL-safe and is my default for anti-join patterns."

---

## 20. PIVOT and UNPIVOT

**One-liner:** PIVOT rotates rows to columns (one row per group, one column per value category); UNPIVOT rotates columns to rows. Use conditional aggregation for the most portable PIVOT approach across SQL engines.

**Why it matters:** PIVOT is a common reporting transformation; the conditional aggregation pattern is the answer that works everywhere — not the engine-specific PIVOT syntax that breaks portability.

**PIVOT — Rows to Columns (Conditional Aggregation — Most Portable):**
```sql
-- Transform: one row per dept with separate columns for M/F count
SELECT
    dept_id,
    SUM(CASE WHEN gender = 'M' THEN 1 ELSE 0 END) AS male_count,
    SUM(CASE WHEN gender = 'F' THEN 1 ELSE 0 END) AS female_count,
    SUM(CASE WHEN gender = 'M' THEN salary ELSE 0 END) AS male_total_salary,
    SUM(CASE WHEN gender = 'F' THEN salary ELSE 0 END) AS female_total_salary
FROM employees
GROUP BY dept_id;
```

**PIVOT — Engine-Specific Syntax (SQL Server, Snowflake):**
```sql
-- SQL Server / Azure Synapse PIVOT syntax
SELECT dept_id, [M] AS male_count, [F] AS female_count
FROM (
    SELECT dept_id, gender FROM employees
) src
PIVOT (
    COUNT(gender)
    FOR gender IN ([M], [F])
) pvt;
-- Limitation: pivot values must be hardcoded -- no dynamic pivot in standard SQL
```

**UNPIVOT — Columns to Rows (UNION ALL — Most Portable):**
```sql
-- Transform: quarterly_sales has q1_sales, q2_sales, q3_sales, q4_sales columns
-- Unpivot to: one row per quarter
SELECT product_id, 'Q1' AS quarter, q1_sales AS sales FROM quarterly_sales
UNION ALL
SELECT product_id, 'Q2', q2_sales FROM quarterly_sales
UNION ALL
SELECT product_id, 'Q3', q3_sales FROM quarterly_sales
UNION ALL
SELECT product_id, 'Q4', q4_sales FROM quarterly_sales
ORDER BY product_id, quarter;
```

**UNPIVOT — Engine-Specific Syntax (SQL Server):**
```sql
SELECT product_id, quarter, sales
FROM quarterly_sales
UNPIVOT (
    sales FOR quarter IN (q1_sales, q2_sales, q3_sales, q4_sales)
) upvt;
```

**Dynamic PIVOT — When Column Values Are Unknown at Query Write Time:**
```sql
-- SQL Server: dynamic PIVOT using string aggregation
DECLARE @cols AS NVARCHAR(MAX), @query AS NVARCHAR(MAX);

SELECT @cols = STRING_AGG(QUOTENAME(category), ',')
FROM (SELECT DISTINCT category FROM products) t;

SET @query = 'SELECT dept_id, ' + @cols + '
FROM (SELECT dept_id, category, revenue FROM sales) s
PIVOT (SUM(revenue) FOR category IN (' + @cols + ')) pvt';

EXEC(@query);
-- Use carefully -- dynamic SQL requires QUOTENAME to prevent injection
```

**Lakehouse PIVOT — Spark SQL / Databricks:**
```python
# Spark pivot (works in PySpark DataFrame API)
df.groupBy("dept_id").pivot("gender").agg(F.count("*"))

# Spark SQL pivot syntax
spark.sql("""
    SELECT * FROM (
        SELECT dept_id, gender FROM employees
    ) PIVOT (COUNT(*) FOR gender IN ('M', 'F'))
""")
```

**Interview Answer** (4–6 lines):
"For PIVOT I default to conditional aggregation — `SUM(CASE WHEN category = 'X' THEN value ELSE 0 END)` — because it's portable across Snowflake, BigQuery, Spark, Postgres, and SQL Server without engine-specific syntax. The engine-specific PIVOT keyword requires hardcoded column values, which breaks when the set of categories is dynamic. For dynamic PIVOT in SQL Server I use string aggregation to build the column list and execute as dynamic SQL with QUOTENAME for injection safety. For UNPIVOT, UNION ALL is the most portable approach — select each column with a hardcoded label string. The interviewer usually cares more about the conditional aggregation pattern than whether you know the PIVOT keyword."

---

## 21. DELETE vs TRUNCATE vs DROP

**One-liner:** DELETE = row-by-row DML with a WHERE clause, rollbackable. TRUNCATE = fast full-table DDL, minimal logging, usually not rollbackable. DROP = removes the entire table structure permanently.

**Why it matters:** Using DELETE for full-table clears in ETL is a common performance anti-pattern. Confusing TRUNCATE rollback behavior across engines causes production data loss.

**Comparison Table:**
| Operation | Removes | WHERE Clause | Logged | Rollback | Resets Identity | Type |
|---|---|---|---|---|---|---|
| DELETE | Specific rows (or all rows) | Yes | Row-by-row (full) | Yes — within transaction | No | DML |
| TRUNCATE | All rows | No | Minimal | Engine-dependent | Yes | DDL |
| DROP | Entire table + structure + indexes + grants | No | Minimal | No | N/A | DDL |

**DELETE — Row-by-Row, Rollbackable:**
```sql
-- Conditional delete (the right use case for DELETE)
DELETE FROM orders WHERE order_date < '2022-01-01' AND status = 'cancelled';

-- Full table delete (wrong choice for ETL -- use TRUNCATE instead)
DELETE FROM staging_orders;  -- scans every row, generates full undo log -- slow
```

**TRUNCATE — Fast Full Table Clear:**
```sql
-- Fast full-table clear for ETL truncate-and-reload pattern
TRUNCATE TABLE staging_orders;

-- TRUNCATE does NOT support WHERE -- cannot truncate conditionally
-- TRUNCATE TABLE staging_orders WHERE status = 'X';  -- ERROR
```

**TRUNCATE Rollback Behavior — Engine-Specific (Critical):**
| Engine | TRUNCATE Rollbackable? |
|---|---|
| SQL Server | Yes — within an open transaction |
| PostgreSQL | Yes — within an open transaction |
| MySQL / MariaDB | No — implicit commit before TRUNCATE |
| Oracle | No — DDL auto-commits |
| Snowflake | Yes — within a transaction |
| Delta Lake (Databricks) | Yes — via transaction log |

**DROP — Destructive and Permanent:**
```sql
-- Remove the entire table definition, data, indexes, constraints, permissions
DROP TABLE old_archive_table;

-- Safe pattern: check existence first
DROP TABLE IF EXISTS temp_staging_orders;

-- Dropped tables in Delta Lake can be restored within the retention window
-- (if it was a managed table with time travel)
RESTORE TABLE old_archive_table TO VERSION AS OF 5;  -- only if not vacuumed
```

**ETL Pattern — TRUNCATE and Reload:**
```sql
-- Full-refresh ETL: clear staging, load fresh batch, then swap/merge
BEGIN TRANSACTION;
    TRUNCATE TABLE staging_orders;
    -- [batch insert new data]
    MERGE INTO prod_orders t USING staging_orders s ON t.order_id = s.order_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *;
COMMIT;
```

**When Each Operation Is Appropriate:**
| Scenario | Use |
|---|---|
| ETL full-refresh clear before reload | TRUNCATE |
| Delete rows matching a condition | DELETE with WHERE |
| Decommission a table | DROP |
| Delete most rows but keep a few | DELETE with WHERE NOT IN |
| Atomic replace (full overwrite) in Delta | TRUNCATE or replaceWhere |
| Rollback needed within transaction | DELETE (or TRUNCATE if engine supports it) |

**Interview Answer** (4–6 lines):
"DELETE is DML — it removes rows one at a time, generates a full undo log, respects a WHERE clause, and can always be rolled back within a transaction. It's the right choice for conditional row removal but the wrong choice for clearing large tables in ETL — for that I use TRUNCATE. TRUNCATE is DDL — it clears the entire table with minimal logging, resets identity columns, and is much faster, but it doesn't support a WHERE clause. The critical nuance is rollback behavior: TRUNCATE is rollbackable in SQL Server, PostgreSQL, and Snowflake within an open transaction, but NOT in MySQL or Oracle where it auto-commits. DROP removes the entire table definition permanently — data, indexes, constraints, and grants all gone. I treat DROP as a decommission operation, not a data management one, and always require explicit approval before running it in production."

---

## 22. Join Algorithm Internals

**One-liner:** SQL engines choose between nested loop join, hash join, and sort-merge join based on data size and available indexes — understanding when each is chosen and when to force a different strategy is critical for query performance at scale.

**Why it matters:** A wrong join algorithm on a billion-row table is the difference between a 2-minute query and a 45-minute one. This is the most commonly missed performance topic in SQL interviews.

**Three Join Algorithms:**

**1. Nested Loop Join:**
```
For each row in outer table:
    Scan inner table for matching rows
Complexity: O(n × m) — quadratic
```
```sql
-- Good: outer table is small, inner table has an index on the join key
SELECT * FROM orders o JOIN customers c ON o.customer_id = c.customer_id
-- Good: orders is small (outer), customers has index on customer_id (inner)

-- Bad: both tables are large, inner table has no index -- full inner scan per outer row
```
**When engines choose nested loop:** Small outer table + indexed inner table. If inner table lacks index, nested loop on large data is catastrophic.

**2. Hash Join:**
```
Phase 1 (Build): read smaller table, build hash table in memory keyed on join col
Phase 2 (Probe): scan larger table, probe hash table for matches
Complexity: O(n + m) — linear
```
```sql
-- In Spark: default for most large-large table joins
-- Force a hash join hint in SQL Server:
SELECT * FROM large_fact f JOIN large_dim d ON f.dim_id = d.dim_id
OPTION (HASH JOIN);

-- In Spark: broadcast hash join when one side fits in memory
from pyspark.sql.functions import broadcast
result = fact_df.join(broadcast(dim_df), "dim_id")
```
**When engines choose hash join:** Two large tables with no useful index on the join key. Build phase uses memory — if the build side doesn't fit in memory, it spills to disk (hash batches > 1).

**3. Sort-Merge Join:**
```
Phase 1: sort both tables on join key
Phase 2: merge sorted streams (linear scan)
Complexity: O(n log n) — sort cost dominates
```
```sql
-- Good when: data is already sorted on the join key, or sort is needed downstream anyway
-- Spark: sort-merge join is the default for large-large joins
-- AQE can convert sort-merge to broadcast hash join if one side is smaller than expected
```
**When engines choose sort-merge:** Large-large joins where hash build side would exceed memory, or when data is already sorted.

**Algorithm Selection Summary:**
| Scenario | Best Algorithm | Why |
|---|---|---|
| Small outer + indexed inner | Nested Loop | Index seek per outer row — very fast |
| Large + large, no index | Hash Join | Linear complexity; build hash table in memory |
| Both sides already sorted | Sort-Merge | Avoid re-sort cost |
| One side small (fits memory) | Broadcast Hash Join | Eliminate shuffle entirely; sub-second |
| Memory-constrained hash join | Sort-Merge | Hash spills to disk; sort-merge is more predictable |

**Reading the Execution Plan — Key Signals:**
```sql
-- PostgreSQL / SQL Server: check EXPLAIN ANALYZE output
EXPLAIN ANALYZE
SELECT * FROM fact_orders f JOIN dim_customer c ON f.customer_id = c.customer_id;

-- Key signals:
-- "Hash Join" + "Hash Cond" -> hash join chosen
-- "Merge Join" -> sort-merge join chosen  
-- "Nested Loop" -> nested loop chosen
-- "Hash Batches: 4" -> hash join spilling to disk (memory pressure)
-- "Rows Removed by Filter: 9999000" -> good selectivity
-- "Actual Rows: 10000000, Estimated Rows: 100" -> stale statistics -> run ANALYZE
```

**Forcing Join Strategies:**
```sql
-- SQL Server hints
SELECT * FROM a JOIN b ON a.id = b.id OPTION (LOOP JOIN);    -- nested loop
SELECT * FROM a JOIN b ON a.id = b.id OPTION (HASH JOIN);    -- hash join
SELECT * FROM a JOIN b ON a.id = b.id OPTION (MERGE JOIN);   -- sort-merge

-- PostgreSQL
SET enable_hashjoin = off;    -- disable hash join for session
SET enable_mergejoin = off;

-- Spark broadcast hint
result = large_df.join(broadcast(small_df), "key")
```

**Interview Answer** (4–6 lines):
"SQL engines choose from three join algorithms. Nested loop join is O(n×m) — it's only efficient when the outer table is small and the inner table has an index on the join key; on large unindexed tables it's catastrophic. Hash join is the workhorse for large-large joins — it builds a hash table from the smaller side in memory and probes with the larger side in a linear scan; if the build side doesn't fit in memory, it spills to disk and degrades significantly. Sort-merge join sorts both sides first and merges — it's preferred when data is already sorted or when the hash build side would exceed memory. In distributed systems like Spark, broadcast hash join is the fastest option when one side fits in executor memory — it eliminates the shuffle entirely. Reading the execution plan is essential: I look for hash batches greater than one (spill), cardinality estimate mismatches (stale statistics), and nested loop on large tables as the three most expensive plan choices to fix."

---

## 23. Cost-Based Optimizer (CBO) Deep Dive

**One-liner:** The CBO uses table statistics — row counts, column cardinality, histograms, and null counts — to estimate the cost of different execution plans and choose the cheapest one; stale or missing statistics make it choose wrong plans.

**Why it matters:** Every slow query that doesn't have an obvious cause (missing index, bad predicate) is usually a statistics problem. Senior engineers know how to diagnose and fix CBO failures.

**How the CBO Works:**
```
1. Parser: SQL text -> AST
2. Logical plan: semantic analysis, name resolution
3. CBO input: table stats (row count, column stats, histograms, correlation)
4. Plan enumeration: generate candidate physical plans (join orders, join types, access paths)
5. Cost estimation: estimate CPU + I/O + memory cost for each plan using statistics
6. Plan selection: choose lowest estimated cost plan
7. Execution: run the chosen plan
```

**Key Statistics the CBO Uses:**
| Statistic | What It Powers | How to Update |
|---|---|---|
| Row count | Overall join cost estimation | ANALYZE TABLE / UPDATE STATISTICS |
| Distinct value count (NDV) | Cardinality of GROUP BY, join key selectivity | ANALYZE TABLE FOR COLUMNS |
| Null count | Filter selectivity adjustment | ANALYZE TABLE |
| Min / max values | Range predicate selectivity | ANALYZE TABLE |
| Histograms | Skewed value distribution detection | Frequency or equi-depth histograms |
| Column correlation | Multi-column predicate selectivity | Advanced stats in some engines |

**Collecting Statistics:**
```sql
-- Spark / Databricks: analyze specific columns for join selectivity
ANALYZE TABLE catalog.silver.orders COMPUTE STATISTICS;
ANALYZE TABLE catalog.silver.orders COMPUTE STATISTICS FOR ALL COLUMNS;
ANALYZE TABLE catalog.silver.orders COMPUTE STATISTICS FOR COLUMNS customer_id, order_date;

-- PostgreSQL: update statistics (auto-run by VACUUM, manual trigger)
ANALYZE orders;
ANALYZE orders (customer_id, order_date);

-- SQL Server
UPDATE STATISTICS orders;
UPDATE STATISTICS orders (idx_customer_id);

-- Snowflake: automatic -- no manual ANALYZE needed (metadata maintained automatically)
```

**CBO Failure Modes — Diagnosing Bad Plans:**
```sql
-- Symptom: estimated rows << actual rows -> optimizer underestimates cost
-- Postgres EXPLAIN ANALYZE output:
-- "  -> Seq Scan on orders  (cost=0.00..180.00 rows=100 width=40)"   <- estimated 100
-- "         (actual time=0.014..12.400 rows=1000000 loops=1)"        <- actual 1M

-- Fix: run ANALYZE to refresh statistics; add histograms for skewed columns
```

**When Statistics Are Wrong — Common Causes:**
| Cause | Symptom | Fix |
|---|---|---|
| Stale after bulk load | Estimated 100 rows, actual 1M | Run ANALYZE immediately after bulk inserts |
| High data skew | Wrong join order, full scan | Create histogram statistics on skewed columns |
| Missing column stats | Default guess used (often 1000 rows) | ANALYZE FOR COLUMNS on join/filter columns |
| Transient temp table | CBO has no stats at all | Pre-compute stats or use hints |
| Partition stats not collected | Full table scan instead of partition scan | ANALYZE per partition or use engine-level partition stats |

**Forcing Plan Choices When CBO Is Wrong:**
```sql
-- SQL Server: disable optimizer hints / use plan guides
SELECT * FROM orders WITH (INDEX(idx_customer_id)) WHERE customer_id = 123;
SELECT * FROM orders o JOIN customers c ON o.customer_id = c.customer_id
OPTION (MAXDOP 1, HASH JOIN);

-- PostgreSQL: join hints via extensions (pg_hint_plan)
/*+ HashJoin(o c) */ SELECT ...

-- Spark: force broadcast when AQE estimate is wrong
from pyspark.sql.functions import broadcast
result = fact_df.join(broadcast(dim_df), "key")
```

**CBO in Column-Store Databases (Snowflake, BigQuery, Redshift):**
- Statistics are maintained automatically — no manual ANALYZE
- CBO uses micro-partition metadata (min/max per column per file) for scan pruning
- The "cost" model emphasizes I/O (bytes scanned) more than CPU
- Key intervention: cluster/sort data so min/max stats enable skipping

**Interview Answer** (4–6 lines):
"The cost-based optimizer generates candidate execution plans and picks the one with the lowest estimated cost, using table statistics — row counts, column cardinality, histograms, and null counts — to estimate that cost. The most common failure mode is stale statistics: after a large bulk load, the CBO still thinks the table has 10,000 rows when it now has 10 million, so it chooses a nested loop join instead of a hash join and the query takes 100x longer than expected. The fix is always to run ANALYZE immediately after bulk loads. In Snowflake and BigQuery, statistics are maintained automatically so this is less of an issue, but in Spark I explicitly run ANALYZE TABLE FOR COLUMNS on join and filter columns before complex multi-table pipelines. When statistics are fundamentally wrong and the optimizer can't be trusted, I use join hints or broadcast hints to force the correct strategy."

---

## 24. Predicate Pushdown and Late Materialization

**One-liner:** Predicate pushdown moves filter conditions as close to the data source as possible — reducing I/O before processing begins. Late materialization defers fetching non-filter columns until after row filtering — critical in columnar stores.

**Why it matters:** These are the two most impactful physical execution optimizations in columnar databases. Understanding them explains why `SELECT *` is expensive, why partition column filters matter, and why writing queries that enable these optimizations is a senior skill.

**Predicate Pushdown — Filter Early, Move Less Data:**
```
Without pushdown:
  Read all 10B rows from storage
  Apply filter in query engine: WHERE region = 'US'
  Result: 100M rows passed to downstream operators

With pushdown:
  Pass filter predicate to storage layer
  Storage reads/returns only matching rows/blocks
  Result: 100M rows read from storage, not 10B
```

**How It Works at Each Layer:**

**1. Partition Pruning (coarsest level — skip entire partitions):**
```sql
-- Filter on partition column -> engine skips non-matching directories entirely
SELECT * FROM events WHERE event_date = '2024-06-01';
-- If partitioned by event_date: only 1 partition directory scanned, not all

-- BROKEN: function on partition column destroys pruning
SELECT * FROM events WHERE YEAR(event_date) = 2024;
-- Fix: range predicate instead
SELECT * FROM events WHERE event_date >= '2024-01-01' AND event_date < '2025-01-01';
```

**2. File-Level Pruning (Delta / Iceberg / Parquet — min/max stats):**
```sql
-- Delta stores min/max per column per Parquet file in the transaction log
-- Query with filter: WHERE customer_id = 12345
-- Engine checks each file's min/max for customer_id
-- Files where min > 12345 or max < 12345 are skipped entirely
-- This is "data skipping" -- enabled by ZORDER on high-cardinality columns

-- In Delta: OPTIMIZE + ZORDER BY (customer_id) makes data skipping effective
```

**3. Row Group Pruning (inside a Parquet file):**
```sql
-- Parquet files are divided into row groups (default ~128 MB)
-- Each column in each row group has min/max statistics
-- WHERE customer_id = 12345: engine checks row group min/max, skips non-matching groups
-- Page-level filtering: further granularity within row groups
```

**4. Connector-Level Pushdown (when reading from external systems):**
```sql
-- Spark reading from JDBC source: predicate pushed to the database
df = spark.read.jdbc(url, "orders",
    predicates=["order_date >= '2024-01-01'"])
-- WHERE clause evaluated by the source DB, not by Spark -- only matching rows transferred

-- Spark reading from Parquet in S3: predicate pushed to Parquet reader
df = spark.read.parquet("s3://bucket/orders").filter("region = 'US'")
-- Parquet reader applies filter at row group level before data crosses network
```

**Late Materialization — Defer Fetching Non-Filter Columns:**
```
Row store (traditional):
  Read entire row (all columns) then apply filter
  
Column store (Parquet, ORC, Snowflake, BigQuery):
  1. Read only filter column(s) from storage
  2. Apply predicate -> get qualifying row positions
  3. Fetch remaining projected columns ONLY for qualifying rows
  
Result: if filter removes 99% of rows, only 1% of remaining column data is read
```

**Writing Queries to Enable Pushdown:**
```sql
-- GOOD: filter on indexed/partition/clustered column -- pushdown applies
SELECT customer_id, amount, order_date
FROM orders
WHERE event_date = '2024-06-01'   -- partition column -> pruning
  AND customer_id = 12345;         -- Z-ORDERed column -> data skipping

-- BAD: function on filter column destroys pushdown at all levels
SELECT * FROM orders WHERE MONTH(event_date) = 6;  -- cannot use partition stats
SELECT * FROM orders WHERE UPPER(status) = 'ACTIVE';  -- cannot use column stats
```

**Late Materialization — Why SELECT * Is Expensive in Columnar Stores:**
```sql
-- BAD: SELECT * reads all 50 columns from storage even if only 3 are needed
SELECT * FROM fact_orders WHERE region = 'US';

-- GOOD: late materialization applies -- only 4 columns read
SELECT order_id, amount, customer_id FROM fact_orders WHERE region = 'US';
-- Filter applied first on region column (narrow I/O)
-- Then only 3 remaining columns fetched for qualifying rows
```

**Interview Answer** (4–6 lines):
"Predicate pushdown moves filter evaluation as close to the storage layer as possible — at the partition level it skips entire directories, at the file level it uses min/max statistics to skip Parquet files or Delta files that can't contain matching rows, and at the row group level it skips sections within a file. The critical rule for enabling partition pruning is that the filter must reference the partition column directly without any function wrapping — `YEAR(event_date) = 2024` breaks pruning; `event_date >= '2024-01-01'` enables it. Late materialization is the complementary optimization in columnar stores: the engine reads only the filter columns first, identifies matching row positions, then fetches the remaining projected columns only for qualifying rows. This is why `SELECT *` is especially expensive in Snowflake or BigQuery — it forces all columns to be materialized even if the filter eliminates 99% of rows."

---

## 25. Dimensional Modelling in SQL

**One-liner:** Dimensional modelling organizes data into facts (measures) and dimensions (context) — optimized for analytics queries, not transactional integrity. Star schema for consumption; snowflake schema for integration layers.

**Why it matters:** Dimensional modelling is the primary design paradigm for data warehouse serving layers. Getting grain, fact type, and SCD type wrong produces silently incorrect business metrics.

**Star Schema vs Snowflake Schema vs Data Vault:**
| Model | Structure | Joins | Best For | Weakness |
|---|---|---|---|---|
| Star Schema | Fact + denormalized dims | Minimal (1 hop) | Reporting, BI, self-service analytics | Redundancy in large dims |
| Snowflake Schema | Fact + normalized sub-dimensions | Multiple hops | Large dim tables, strict DQ | Complex queries, poor BI UX |
| Data Vault 2.0 | Hubs + Links + Satellites | Many joins | Enterprise integration, auditability | Complex, requires tooling |

**Fact Table Measure Types:**
| Type | Can SUM? | Example | Handling |
|---|---|---|---|
| Additive | Across ALL dimensions | Revenue, quantity sold | SUM freely |
| Semi-additive | Across SOME dims, NOT time | Account balance, inventory level | AVG, MAX, or point-in-time snapshot |
| Non-additive | Never | Ratio, percentage, margin | Compute from component additives |

**Critical rule:** Never SUM a balance or inventory level across time periods. This is the most common wrong-answer trap in dimensional modelling interviews.

**Fact Table Types:**
| Type | Grain | Rows Grow | Rows Update | Use Case |
|---|---|---|---|---|
| Transaction | One row per event | Yes — append only | No | Sales, clicks, payments |
| Periodic Snapshot | One row per entity per period | Yes — per period | No | Inventory, balances, headcount |
| Accumulating Snapshot | One row per lifecycle | Slower growth | Yes — milestones | Order fulfillment, loan lifecycle |

**Key Dimensional Concepts:**
```sql
-- Surrogate key: system-generated, decouples dim from source business key changes
-- Natural key: real-world identifier from source system (email, order_number)
-- Degenerate dimension: transaction identifier stored in fact with no dim table
--   e.g., order_number in fact_orders -- no separate dim_order needed

-- Grain declaration example: "One row = one order line item at time of shipment"
-- Atomic grain is always preferred -- can aggregate up, can never drill down

-- Conformed dimension: shared across multiple fact tables
-- Junk dimension: combines multiple low-cardinality flag columns into one small dim table
-- Factless fact table: records events with no measures (e.g., student-course enrollment)
-- Bridge table: resolves many-to-many in dimensional model -- requires careful double-count handling
```

**SCD Type 2 — Full History with Effective Dating:**
```sql
-- Schema: customer_sk (surrogate), customer_bk (business key), valid_from, valid_to, is_current, row_hash
CREATE TABLE dim_customer (
    customer_sk     BIGINT      NOT NULL,   -- surrogate key (join key for facts)
    customer_bk     VARCHAR(50) NOT NULL,   -- business key (matching key from source)
    email           VARCHAR(255),
    city            VARCHAR(100),
    valid_from      DATE        NOT NULL,
    valid_to        DATE        NOT NULL DEFAULT '9999-12-31',
    is_current      BOOLEAN     NOT NULL DEFAULT TRUE,
    row_hash        VARCHAR(64)             -- MD5 of tracked columns for efficient change detection
);

-- SCD2 MERGE: expire old row, insert new current row
MERGE INTO dim_customer AS tgt
USING staging_customer AS src
ON tgt.customer_bk = src.customer_bk AND tgt.is_current = TRUE
WHEN MATCHED AND MD5(CONCAT(src.email, src.city)) != tgt.row_hash THEN
    UPDATE SET valid_to = CURRENT_DATE - 1, is_current = FALSE
WHEN NOT MATCHED THEN
    INSERT (customer_sk, customer_bk, email, city, valid_from, valid_to, is_current, row_hash)
    VALUES (nextval('customer_sk_seq'), src.customer_bk, src.email, src.city,
            CURRENT_DATE, '9999-12-31', TRUE, MD5(CONCAT(src.email, src.city)));

-- Then: INSERT new current rows for changed records (rows just expired above)
INSERT INTO dim_customer (customer_sk, customer_bk, email, city, valid_from, valid_to, is_current, row_hash)
SELECT nextval('customer_sk_seq'), src.customer_bk, src.email, src.city,
       CURRENT_DATE, '9999-12-31', TRUE, MD5(CONCAT(src.email, src.city))
FROM staging_customer src
JOIN dim_customer tgt ON tgt.customer_bk = src.customer_bk
WHERE tgt.valid_to = CURRENT_DATE - 1 AND tgt.is_current = FALSE;
```

**Late-Arriving Fact — Join to Correct Historical Dim Version:**
```sql
-- WRONG: joins to current dim (ignores history)
SELECT f.order_id, f.amount, c.city
FROM fact_orders f
JOIN dim_customer c ON f.customer_sk = c.customer_sk AND c.is_current = TRUE;

-- CORRECT: joins to dim version valid at time of the order event
SELECT f.order_id, f.amount, c.city
FROM fact_orders f
JOIN dim_customer c ON f.customer_bk = c.customer_bk
    AND f.order_date BETWEEN c.valid_from AND c.valid_to;
```

**Hierarchy Modelling:**
| Type | Approach | SQL Pattern |
|---|---|---|
| Fixed-depth balanced | Columns per level in dim | Simple joins, fast |
| Variable-depth (ragged) | Adjacency list (parent_id) | Recursive CTE |
| Variable-depth (ragged) | Closure table | JOIN to pre-computed ancestor table — fastest reads |

**Interview Answer** (4–6 lines):
"Dimensional modelling separates business metrics (facts) from business context (dimensions) — the star schema is flat denormalized dims joined to a central fact table, designed for query simplicity and BI performance. The most important design decision is grain: I declare it explicitly before adding any columns — 'one row equals one order line item at time of shipment.' Atomic grain is always preferred because you can aggregate up, but you can never drill down from a pre-aggregated fact. The semi-additive measure trap is the most common wrong answer: never SUM an account balance or inventory level across time periods — use AVG or a point-in-time snapshot query. For SCD Type 2, the fact table must join to the dimension version that was valid at the time of the event using `valid_from <= event_date <= valid_to`, not just `is_current = TRUE` — otherwise historical reporting is silently wrong."

---

## 26. Data Vault 2.0

**One-liner:** Data Vault separates business keys (Hubs), relationships (Links), and descriptive history (Satellites) — designed for enterprise integration with full auditability, parallel loading, and unknown future query patterns.

**Why it matters:** Data Vault appears in enterprise interview questions as an alternative integration architecture. The key insight is: use it for the ingestion/integration layer, never expose it directly to BI users.

**Three Core Components:**

**Hubs — Unique Business Keys:**
```sql
-- Hub: one row per unique business key from any source
-- No descriptive attributes -- only the key and source metadata
CREATE TABLE hub_customer (
    customer_hk     VARCHAR(64)  NOT NULL PRIMARY KEY,  -- MD5/SHA256 of customer_bk
    customer_bk     VARCHAR(50)  NOT NULL,               -- business key
    load_dts        TIMESTAMP    NOT NULL,
    record_source   VARCHAR(100) NOT NULL                -- which source system
);
-- Hash key enables parallel loading from multiple sources without sequence coordination
-- One row per unique customer_bk regardless of how many sources report it
```

**Links — Relationships Between Hubs:**
```sql
-- Link: records the relationship between two or more hubs
-- Many-to-many friendly by design
CREATE TABLE link_order_customer (
    link_hk         VARCHAR(64)  NOT NULL PRIMARY KEY,  -- MD5 of (order_hk + customer_hk)
    order_hk        VARCHAR(64)  NOT NULL,               -- FK to hub_order
    customer_hk     VARCHAR(64)  NOT NULL,               -- FK to hub_customer
    load_dts        TIMESTAMP    NOT NULL,
    record_source   VARCHAR(100) NOT NULL
);
```

**Satellites — Descriptive Attributes + History:**
```sql
-- Satellite: one row per change in descriptive attributes for a hub
-- Insert-only -- no updates; new row per change = full audit trail
CREATE TABLE sat_customer_profile (
    customer_hk     VARCHAR(64)  NOT NULL,
    load_dts        TIMESTAMP    NOT NULL,               -- PK is (customer_hk, load_dts)
    email           VARCHAR(255),
    city            VARCHAR(100),
    phone           VARCHAR(20),
    hash_diff       VARCHAR(64),                         -- hash of all tracked columns; skip insert if unchanged
    record_source   VARCHAR(100) NOT NULL,
    PRIMARY KEY (customer_hk, load_dts)
);
-- Multiple satellites per hub: split by rate of change or source system
-- Fast-changing attributes (login_ts) in one sat; slow-changing (address) in another
```

**Key Principles:**
- Hash keys (not sequences) enable parallel loading across sources without coordination
- **Insert-only** — no updates anywhere in Raw Vault; every version retained
- **Raw Vault** = source-aligned, no business rules applied
- **Business Vault** = business-rule-applied layer built on top of Raw Vault
- Always deliver via **Information Marts** (star schema or wide tables) — never expose raw vault to BI

**Loading Pattern:**
```sql
-- Idempotent hub load (insert new business keys only)
INSERT INTO hub_customer (customer_hk, customer_bk, load_dts, record_source)
SELECT MD5(customer_bk), customer_bk, CURRENT_TIMESTAMP, 'CRM'
FROM staging_crm_customers src
WHERE NOT EXISTS (
    SELECT 1 FROM hub_customer h WHERE h.customer_hk = MD5(src.customer_bk)
);

-- Idempotent satellite load (insert only when hash_diff changes)
INSERT INTO sat_customer_profile (customer_hk, load_dts, email, city, hash_diff, record_source)
SELECT MD5(src.customer_bk), CURRENT_TIMESTAMP, src.email, src.city,
       MD5(CONCAT(src.email, src.city)), 'CRM'
FROM staging_crm_customers src
WHERE NOT EXISTS (
    SELECT 1 FROM sat_customer_profile s
    WHERE s.customer_hk = MD5(src.customer_bk)
      AND s.hash_diff = MD5(CONCAT(src.email, src.city))
);
```

**When Data Vault Wins vs Star Schema:**
| Scenario | Use Data Vault | Use Star Schema |
|---|---|---|
| Many source systems feeding same entities | Yes — hub deduplication across sources | No — merging is complex |
| Regulatory auditability required | Yes — insert-only, full history | No — SCD2 is the closest |
| Query patterns unknown at design time | Yes — Raw Vault is schema-flexible | No — star schema is query-optimized for known patterns |
| Business users need direct query access | No — use Info Mart on top | Yes — star schema is the consumption layer |
| Team has Data Vault tooling | Yes (datavault4dbt, WhereScape) | Always needed for serving layer |

**Interview Answer** (4–6 lines):
"Data Vault separates the integration concern (what does this business entity look like across all our source systems?) from the consumption concern (what do business users need to query?). Hubs hold unique business keys; Links hold relationships between entities; Satellites hold descriptive attributes in an insert-only history table — no updates, ever. The hash key pattern is what makes it parallelizable: MD5 of the business key is computed independently by each source loader, so multiple source systems can load into the same hub simultaneously without coordinating on a sequence. The most important rule I emphasize: Raw Vault is never exposed to BI users — business rules and query-friendly views live in the Business Vault and Information Marts, which are typically star schema. I use Data Vault for enterprise integration layers with many source systems and unknown future query patterns; I use star schema for analytics serving."

---

## 27. Lakehouse SQL Patterns — Medallion Architecture

**One-liner:** Medallion architecture (Bronze → Silver → Gold) is a progressive data refinement pattern — each layer is independently replayable from the layer below, with progressively stronger quality contracts and more business context.

**Why it matters:** Medallion is the de facto lakehouse design pattern. Senior engineers must articulate the design contract at each layer, when to use each, and how to write SQL that respects the layer boundaries.

**Layer Design Contracts:**
| Layer | Also Known As | What Goes Here | Key Properties |
|---|---|---|---|
| Bronze | Raw / Landing | Exact source data — no transformations | Immutable, append-only, full history, schema-on-read |
| Silver | Cleansed / Conformed | Deduplicated, typed, validated, joined | Row-level quality enforced, SCD logic applied |
| Gold | Curated / Serving | Aggregated, business-ready, domain-specific | Optimized for consumption, denormalized, SLA-bound |

**Bronze Layer — Landing Zone:**
```sql
-- Bronze: exact copy of source, never modified
-- Add only ingestion metadata -- never business transformation
CREATE TABLE bronze.orders_raw (
    _raw_payload    STRING,         -- original JSON blob as-is
    _source_file    STRING,         -- where it came from
    _ingest_ts      TIMESTAMP,      -- when we received it
    _ingest_date    DATE            -- partition column
) PARTITIONED BY (_ingest_date)     -- partition by load date, NOT event date
USING DELTA;

-- Bronze write: append-only, never overwrite or delete
INSERT INTO bronze.orders_raw
SELECT to_json(struct(*)) AS _raw_payload,
       input_file_name()  AS _source_file,
       current_timestamp() AS _ingest_ts,
       current_date()     AS _ingest_date
FROM read_files("s3://landing/orders/*.json");
```

**Silver Layer — Cleansed and Conformed:**
```sql
-- Silver: parse, cast, validate, deduplicate, apply SCD logic
-- Separate event_ts (when event happened) from ingest_ts (when we received it)
CREATE TABLE silver.orders (
    order_id        BIGINT      NOT NULL,
    customer_id     BIGINT,
    amount          DECIMAL(15,2),
    status          STRING,
    event_ts        TIMESTAMP,          -- when order was placed (event time)
    ingest_ts       TIMESTAMP,          -- when we received it (load time)
    event_date      DATE,               -- partition column = from event_ts
    _source_file    STRING,             -- provenance
    _load_date      DATE                -- which Bronze batch
) PARTITIONED BY (event_date)
USING DELTA;

-- Silver deduplication using ROW_NUMBER
MERGE INTO silver.orders AS tgt
USING (
    SELECT * FROM (
        SELECT
            CAST(get_json_object(_raw_payload, '$.order_id') AS BIGINT)     AS order_id,
            CAST(get_json_object(_raw_payload, '$.customer_id') AS BIGINT)  AS customer_id,
            CAST(get_json_object(_raw_payload, '$.amount') AS DECIMAL(15,2)) AS amount,
            get_json_object(_raw_payload, '$.status')                        AS status,
            to_timestamp(get_json_object(_raw_payload, '$.event_ts'))       AS event_ts,
            current_timestamp()                                               AS ingest_ts,
            to_date(get_json_object(_raw_payload, '$.event_ts'))            AS event_date,
            _source_file,
            _ingest_date AS _load_date,
            ROW_NUMBER() OVER (
                PARTITION BY get_json_object(_raw_payload, '$.order_id')
                ORDER BY to_timestamp(get_json_object(_raw_payload, '$.event_ts')) DESC
            ) AS rn
        FROM bronze.orders_raw
        WHERE _ingest_date > (SELECT MAX(_load_date) FROM silver.orders)  -- incremental
    ) WHERE rn = 1
) AS src
ON tgt.order_id = src.order_id AND tgt.event_date = src.event_date
WHEN MATCHED AND src.event_ts > tgt.event_ts THEN
    UPDATE SET status = src.status, ingest_ts = src.ingest_ts
WHEN NOT MATCHED THEN INSERT *;
```

**Gold Layer — Business-Ready Serving:**
```sql
-- Gold: aggregated, denormalized, partitioned for query patterns
-- Define explicit consumer contracts (SLA, grain, freshness)
CREATE TABLE gold.daily_order_summary (
    event_date      DATE        NOT NULL,       -- partition column
    region          STRING,
    customer_tier   STRING,
    order_count     BIGINT,
    total_revenue   DECIMAL(20,2),
    avg_order_value DECIMAL(15,2),
    _computed_at    TIMESTAMP                   -- freshness metadata
) PARTITIONED BY (event_date)
USING DELTA;

-- Gold refresh: idempotent partition overwrite (replaceWhere)
INSERT OVERWRITE gold.daily_order_summary
PARTITION (event_date = '2024-06-01')
SELECT
    '2024-06-01' AS event_date,
    c.region,
    c.tier AS customer_tier,
    COUNT(DISTINCT o.order_id) AS order_count,
    SUM(o.amount) AS total_revenue,
    ROUND(SUM(o.amount) / COUNT(DISTINCT o.order_id), 2) AS avg_order_value,
    CURRENT_TIMESTAMP() AS _computed_at
FROM silver.orders o
JOIN silver.dim_customer c ON o.customer_id = c.customer_id
    AND o.event_date BETWEEN c.valid_from AND c.valid_to  -- correct SCD2 join
WHERE o.event_date = '2024-06-01'
GROUP BY c.region, c.tier;
```

**Critical Design Rules:**
```sql
-- Rule 1: Separate event_ts from ingest_ts -- critical for late data handling
-- event_ts  = when the business event occurred (determines partition placement)
-- ingest_ts = when we received it (irrelevant to business time windows)

-- Rule 2: Each layer must be independently replayable from the layer below
-- Bronze -> Silver replayable: re-run the MERGE with full Bronze table as source
-- Silver -> Gold replayable: re-run INSERT OVERWRITE for the affected date partition

-- Rule 3: Bronze partition by ingest_date, Silver/Gold partition by event_date
-- Late-arriving events in Bronze on 2024-06-05 may have event_date = 2024-05-30
-- Silver must route them to the correct event_date partition, not the ingest partition

-- Rule 4: Never skip layers -- Bronze to Gold in one step means you can't replay independently
```

**Late-Arriving Data in Medallion:**
```sql
-- Late data handling: Bronze receives June 1 events on June 5
-- Step 1: Bronze already has them (append-only, no issue)
-- Step 2: Silver re-processes the June 1 partition using replaceWhere
-- (Delta replaceWhere overwrites only the specified partition atomically)

-- Trigger Silver backfill for the affected event_date partition
spark.sql("""
    INSERT OVERWRITE silver.orders PARTITION (event_date = '2024-06-01')
    SELECT ... FROM bronze.orders_raw
    WHERE get_json_object(_raw_payload, '$.event_date') = '2024-06-01'
""")
```

**Interview Answer** (4–6 lines):
"Medallion architecture is a three-layer progressive refinement pattern: Bronze is the immutable raw copy of source data, append-only, never modified; Silver applies deduplication, type casting, validation, and SCD logic to produce a trusted, query-ready current state; Gold is the consumer-facing serving layer with pre-aggregated, denormalized tables optimized for specific access patterns and bound by explicit SLAs. The most critical design rule is that each layer must be independently replayable from the layer below — if Silver logic has a bug, I can re-derive it from Bronze without re-extracting from the source. The most common mistake is mixing event time and ingestion time: Bronze partitioned by ingest date, but late-arriving events must be routed to the correct event_date partition in Silver — mixing these produces incorrect time-window queries. Never skip layers and go Bronze to Gold directly — that breaks the replay guarantee."

---

## 28. Extended Anti-Patterns and Interview Traps

**One-liner:** These are the SQL mistakes that silently produce wrong results or catastrophic performance — knowing them signals senior-level production experience, not just syntax knowledge.

**Data Correctness Anti-Patterns:**

**1. NULL in NOT IN — Returns Zero Rows Silently:**
```sql
-- DANGEROUS: if any customer_id in the subquery is NULL, entire result is empty
SELECT name FROM customers
WHERE customer_id NOT IN (SELECT customer_id FROM orders);
-- NULL comparison: customer_id NOT IN (..., NULL) -> UNKNOWN for all rows -> no rows returned

-- SAFE: NOT EXISTS is always NULL-safe
SELECT name FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id);
```

**2. Outer Join Filter in WHERE — Silently Becomes Inner Join:**
```sql
-- WRONG: filter on NULL-producing side converts LEFT JOIN to INNER JOIN
SELECT c.name, o.amount
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id
WHERE o.status = 'shipped';  -- customers with no orders filtered OUT -> LEFT JOIN = INNER JOIN

-- CORRECT: move filter to ON clause
SELECT c.name, o.amount
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id AND o.status = 'shipped';
-- Customers with no matching shipped orders still appear with NULL amount
```

**3. DISTINCT as a Band-Aid for Bad Joins:**
```sql
-- SYMPTOM: unexpected duplicates in result
SELECT DISTINCT c.customer_id, c.name
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id;
-- DISTINCT is masking: customer appears once per order -> multiplication from join

-- CORRECT: fix the root cause
-- Option A: if you only need customer data, don't join orders at all
SELECT customer_id, name FROM customers WHERE customer_id IN (SELECT DISTINCT customer_id FROM orders);
-- Option B: aggregate orders first, then join
SELECT c.customer_id, c.name, o.order_count
FROM customers c
JOIN (SELECT customer_id, COUNT(*) AS order_count FROM orders GROUP BY customer_id) o
  ON c.customer_id = o.customer_id;
```

**4. SUM on Semi-Additive Measures:**
```sql
-- WRONG: summing account balance across all dates (double-counts same balance)
SELECT SUM(balance) FROM account_snapshots;

-- CORRECT: point-in-time query (balance at a specific date)
SELECT account_id, balance FROM account_snapshots WHERE snapshot_date = '2024-06-30';
-- Or: average daily balance across a period
SELECT account_id, AVG(balance) FROM account_snapshots
WHERE snapshot_date BETWEEN '2024-01-01' AND '2024-06-30'
GROUP BY account_id;
```

**5. COUNT(*) vs COUNT(column) Confusion:**
```sql
SELECT COUNT(*)          -- counts all rows including NULLs: 1000
     , COUNT(email)      -- counts non-NULL emails only: 850
     , COUNT(DISTINCT email)  -- counts distinct non-NULL emails: 820
FROM customers;
-- If you want "how many customers have emails?" -> COUNT(email), not COUNT(*)
```

**6. AVG Ignoring NULLs When NULLs Have Meaning:**
```sql
-- AVG(response_time) ignores NULL rows entirely (both numerator and denominator)
-- If NULL means "no response" (timeout), AVG excludes those cases -> misleadingly optimistic
SELECT AVG(response_time_ms) FROM api_calls;  -- excludes timeout rows silently

-- More honest: include timeouts with a default or explicit denominator
SELECT SUM(COALESCE(response_time_ms, 30000)) / COUNT(*) AS true_avg_including_timeouts
FROM api_calls;
```

**7. Mixed Grain in Fact Table — Silent Double Count:**
```sql
-- WRONG: fact_orders contains both order-header and order-line rows (two grains)
SELECT SUM(amount) FROM fact_orders;  -- double-counts header amount for multi-line orders

-- CORRECT: one fact table per grain
-- fact_order_headers: one row per order (for header-level metrics)
-- fact_order_lines: one row per line item (for line-level metrics)
```

**8. ROWS vs RANGE Frame — Non-Deterministic Results:**
```sql
-- RANGE with ORDER BY on non-unique column includes all ties in the frame
SELECT order_id, order_date,
    SUM(amount) OVER (ORDER BY order_date RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM orders;
-- If multiple rows share the same order_date, ALL are included in "current row" frame
-- Result: same running total for all rows with same order_date (unexpected)

-- ROWS is always deterministic: exactly the physical rows in the offset range
SELECT order_id, order_date,
    SUM(amount) OVER (ORDER BY order_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM orders;
-- Each row gets its own running total regardless of ties
```

**9. CTE Re-scanning — When CTEs Are Not Materialized:**
```sql
-- Most engines inline CTEs by default -- they run multiple times if referenced multiple times
WITH expensive_cte AS (
    SELECT customer_id, AVG(amount) AS avg_amount
    FROM orders GROUP BY customer_id  -- expensive aggregation
)
SELECT a.customer_id, a.avg_amount, b.avg_amount AS global_avg
FROM expensive_cte a
CROSS JOIN (SELECT AVG(avg_amount) FROM expensive_cte) b;  -- CTE runs TWICE

-- Fix: materialize into a temp table when referenced multiple times
CREATE TEMP TABLE expensive_result AS
SELECT customer_id, AVG(amount) AS avg_amount FROM orders GROUP BY customer_id;
-- Now use expensive_result twice without re-execution
```

**10. Bitemporal Confusion — Valid Time vs Transaction Time:**
```sql
-- Valid time: when the business fact was true in the real world
-- Transaction time: when the record was loaded into the database
-- Mixing them produces incorrect historical queries

-- WRONG: using load_ts to find "what the customer's address was on June 1"
SELECT address FROM customer_history WHERE load_ts <= '2024-06-01' ORDER BY load_ts DESC LIMIT 1;

-- CORRECT: use valid_from / valid_to (business valid time)
SELECT address FROM customer_history
WHERE '2024-06-01' BETWEEN valid_from AND valid_to;
```

**Performance Anti-Patterns Recap:**
| Anti-Pattern | Consequence | Fix |
|---|---|---|
| Correlated subquery | O(n^2) — re-executes per row | Rewrite as CTE + JOIN |
| SELECT * in columnar store | Reads all columns, no late materialization | Explicit column list |
| Function on filter column | Breaks index and partition pruning | Rewrite predicate without function |
| NOT IN with nullable subquery | Returns 0 rows silently | NOT EXISTS |
| UNION instead of UNION ALL | Full dedup sort on every run | UNION ALL unless dedup is required |
| ORDER BY without LIMIT | Sorts entire result | Add LIMIT or sort client-side |
| DISTINCT masking bad join | Hides data/join design problem | Fix the root cause |
| MERGE without partition filter | Full table scan on every run | Add partition column to ON clause |

**Interview Answer** (4–6 lines):
"The SQL traps that signal senior experience are the ones that fail silently. NOT IN returns zero rows when the subquery contains any NULL — it doesn't error, it just returns nothing. A LEFT JOIN filter in WHERE converts it to an INNER JOIN without warning. SUM on a balance column across time periods produces a meaningless number that looks reasonable. DISTINCT on a bad join hides the root cause instead of fixing it. RANGE window frames include all tied values in 'current row' which is almost never what you want — ROWS is deterministic and I use it by default. These are the questions I ask in code reviews: 'Is this NOT IN or NOT EXISTS?' and 'Is this a semi-additive measure that someone might SUM across time?' Senior SQL is about knowing where the silent failures are."

---

*Document complete. 28 topics. Senior/Architect/Staff level. Interview + production ready.*
