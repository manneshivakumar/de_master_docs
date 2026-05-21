# 12 — Python for Data Engineering Master Reference
**Level**: Senior / Architect / Staff | **Format**: Interview + Production Ready  
**Template per topic**: One-liner → Why it matters → Core Concepts → Deep Dive → Example/Use Case → Best Practices → Interview Answer

---

## Table of Contents
1. [Python's Role in Data Engineering](#1-pythons-role-in-data-engineering)
2. [CPython Internals — Object Model & Memory](#2-cpython-internals--object-model--memory)
3. [The GIL — Threading vs Multiprocessing vs Async](#3-the-gil--threading-vs-multiprocessing-vs-async)
4. [Generators & Lazy Evaluation](#4-generators--lazy-evaluation)
5. [Context Managers & Resource Safety](#5-context-managers--resource-safety)
6. [Decorators — Cross-Cutting Concerns](#6-decorators--cross-cutting-concerns)
7. [Type Hints & Protocols — Contracts at Scale](#7-type-hints--protocols--contracts-at-scale)
8. [Dataclasses & Pydantic — Schema Enforcement](#8-dataclasses--pydantic--schema-enforcement)
9. [Python Concurrency Patterns for DE](#9-python-concurrency-patterns-for-de)
10. [Performance Profiling & Optimization](#10-performance-profiling--optimization)
11. [Pandas Performance Patterns](#11-pandas-performance-patterns)
12. [Python for Orchestration — Control Plane Patterns](#12-python-for-orchestration--control-plane-patterns)
13. [API Integration Patterns](#13-api-integration-patterns)
14. [Python Package Architecture for Data Platforms](#14-python-package-architecture-for-data-platforms)
15. [Testing Data Pipelines in Python](#15-testing-data-pipelines-in-python)
16. [Error Handling, Retries & Idempotency](#16-error-handling-retries--idempotency)
17. [Logging, Observability & Structured Output](#17-logging-observability--structured-output)
18. [Python + Spark Integration Patterns](#18-python--spark-integration-patterns)
19. [Modern Python Tools for DE (Polars, Arrow, DuckDB)](#19-modern-python-tools-for-de-polars-arrow-duckdb)
20. [Python Anti-Patterns & Interview Framework](#20-python-anti-patterns--interview-framework)

---

## 1. Python's Role in Data Engineering

**One-liner**: Python is the dominant control-plane and orchestration language for data engineering — not because it's the fastest execution engine, but because its ecosystem, velocity, and readability make it the connective tissue of modern data platforms.

**Why it matters**: Senior DE interviews require positioning Python correctly — as orchestration and ecosystem glue, not as the compute engine. The wrong answer is "Python for everything"; the right answer is "Python where it belongs."

**Core Concepts**:
- **Control plane**: Orchestration, metadata management, scheduling, configuration, API integration
- **Ecosystem dominance**: NumPy, Pandas, PySpark, Airflow, dbt, Great Expectations, MLflow, FastAPI — all Python-first
- **Push compute down**: SQL for set logic in warehouses; Spark/Flink for distributed compute; Python for coordination
- **Developer velocity**: Type hints, dataclasses, generators, context managers make Python readable at scale
- **Weaknesses**: CPU-bound pure Python is slow; the GIL prevents true threading parallelism; not suitable for ultra-low-latency systems

**Deep Dive**:
```
Python's Position in the DE Stack:

Orchestration (Airflow / Prefect / Dagster)     ← Python control plane
     ↓
Data Quality (Great Expectations / Soda)        ← Python validation layer
     ↓
Transformation (dbt / Spark / SQL warehouse)    ← push to execution engine
     ↓
Serving (FastAPI / metadata APIs)               ← Python API layer

Python SHOULD own: scheduling, retry logic, lineage calls, API integration,
                   schema validation, metadata operations, custom business rules

Python should NOT own: large-scale distributed compute, OLTP writes,
                       sub-millisecond serving, vectorized analytics at petabyte scale
```

**Decision Framework**:
```python
# Ask before writing Python computation:
# 1. Can this be SQL in the warehouse?      → push down
# 2. Can this be a Spark transformation?   → push to Spark
# 3. Is this orchestration/coordination?   → Python is right
# 4. Is this I/O-bound API work?           → Python async is right
# 5. Is this CPU-bound heavy compute?      → Python alone is wrong
```

**Best Practices**:
- Separate orchestration logic from business transform logic — never mix them in the same function
- Push heavy computation to SQL/Spark; use Python as the coordinator
- Design for idempotency from the start — every Python pipeline task should be safe to retry
- Use type hints on all function signatures for documentation, tooling, and onboarding

**Interview Answer** (4–6 lines):  
"Python is the control-plane language for data engineering — it's dominant because of ecosystem breadth and developer velocity, not because it's the fastest execution engine. My design principle is: Python orchestrates, SQL/Spark/Flink executes. When I see Python doing heavy row-by-row data processing, that's usually a design smell — the computation belongs in a warehouse SQL engine or Spark. For orchestration, API integration, metadata management, schema validation, and custom business rules that don't fit cleanly into SQL, Python is exactly the right tool."

---

## 2. CPython Internals — Object Model & Memory

**One-liner**: In CPython, everything is an object and names are bindings (not boxes) — assignment copies a reference, not a value, which causes subtle mutation bugs in data pipelines.

**Why it matters**: Mutation bugs from pass-by-reference, mutable default arguments, and shallow copies are the most common Python production bugs in data platforms. Understanding the object model prevents them.

**Core Concepts**:
- **Names are bindings**: `x = [1,2,3]` binds the name `x` to a list object; `y = x` makes both names point to the same object
- **Reference counting**: CPython tracks reference count per object; object is freed when count hits 0
- **Cyclic GC**: Separate garbage collector handles reference cycles (A → B → A)
- **Mutable vs immutable**: Lists, dicts, sets are mutable (dangerous to share); int, str, tuple are immutable (safe to share)
- **Interning**: Small integers (-5 to 256) and some strings are interned (shared single objects) — don't rely on this behavior

**Deep Dive**:
```python
# TRAP: Mutable default argument — most common Python bug in pipelines
def process_batch(records, results=[]):  # BAD: list created ONCE at function def
    results.append(len(records))
    return results

process_batch([1, 2, 3])  # [3]
process_batch([4, 5])     # [3, 2]  ← BUG: same list persisted!

# FIX: Use None sentinel
def process_batch(records, results=None):
    if results is None:
        results = []
    results.append(len(records))
    return results

# TRAP: Shallow copy pitfall
import copy

original = {"name": "Alice", "tags": ["A", "B"]}
shallow = original.copy()          # or dict(original)
shallow["tags"].append("C")        # ← modifies original["tags"] too!

deep = copy.deepcopy(original)     # safe: fully independent copy
deep["tags"].append("D")           # original unaffected

# TRAP: Late binding in closures
def make_multipliers():
    return [lambda x: x * i for i in range(3)]  # BAD: all closures share same 'i'

multipliers = make_multipliers()
print(multipliers[0](5))  # 10, not 0! (i=2 at call time)

# FIX: Capture value at definition time
def make_multipliers():
    return [lambda x, i=i: x * i for i in range(3)]

# is vs == 
x = 257
y = 257
print(x is y)   # False (no interning above 256)
print(x == y)   # True (value equality)
# Always use is None, is True, is False — never == None
```

**Memory Management Pattern**:
```python
# Use generators for memory-safe large-data processing
def read_large_file(filepath):
    """Stream file line by line — constant memory regardless of file size"""
    with open(filepath) as f:
        for line in f:
            yield line.strip()

# BAD: loads entire file into memory
lines = open("huge.csv").readlines()  # potentially OOM

# GOOD: processes line by line
for line in read_large_file("huge.csv"):
    process(line)
```

**Best Practices**:
- Always use `None` as default for mutable arguments
- Use `copy.deepcopy()` only when needed — it's expensive; prefer immutable data structures
- Use `is` for identity checks (`is None`, `is True`), `==` for value equality
- Use `frozen=True` dataclasses for immutable value objects in pipelines

**Interview Answer** (4–6 lines):  
"In CPython, names are bindings to objects — assignment doesn't copy data, it copies a reference. This causes the two most common Python bugs in data pipelines: mutable default arguments (the list is created once at function definition, shared across all calls) and shallow copy mutations (modifying a nested list in a 'copy' modifies the original). I solve this with the None-sentinel pattern for defaults, explicit `copy.deepcopy()` when I need full independence, and immutable dataclasses for objects that should never change after creation."

---

## 3. The GIL — Threading vs Multiprocessing vs Async

**One-liner**: The GIL (Global Interpreter Lock) means only one Python thread executes bytecode at a time — threads work for I/O-bound work, multiprocessing for CPU-bound work, and async for high-concurrency I/O.

**Why it matters**: Choosing the wrong concurrency model is a common senior-level mistake. Using threading for CPU-heavy ETL doesn't speed it up; using multiprocessing for light I/O wastes memory; using sync for 1000 API calls wastes connections.

**Core Concepts**:
- **GIL**: Mutex that protects CPython's internal state — only one thread executes Python bytecode at a time
- **GIL releases**: I/O operations and native C extensions (NumPy, network operations) release the GIL, so threads can parallelize these
- **Threading**: Shared memory, low overhead, GIL-limited for CPU work, good for I/O
- **Multiprocessing**: Separate processes with separate GILs, true parallelism for CPU work, higher overhead (serialization + memory)
- **Asyncio**: Single-threaded cooperative concurrency — extremely efficient for thousands of concurrent I/O operations

**Deep Dive**:
```python
# THREADING: Best for I/O-bound tasks (file reads, network calls, DB queries)
import concurrent.futures

def fetch_api(url):
    import requests
    return requests.get(url).json()

urls = ["https://api.example.com/item/{}".format(i) for i in range(100)]

# ThreadPoolExecutor releases GIL during I/O — real parallelism here
with concurrent.futures.ThreadPoolExecutor(max_workers=20) as executor:
    results = list(executor.map(fetch_api, urls))

# MULTIPROCESSING: Best for CPU-bound Python work
from multiprocessing import Pool
import json

def parse_heavy_json(raw):
    # CPU-intensive parsing — benefits from true parallelism
    return json.loads(raw)

raw_payloads = load_raw_data()  # list of raw JSON strings
with Pool(processes=4) as pool:
    parsed = pool.map(parse_heavy_json, raw_payloads)

# ASYNCIO: Best for high-concurrency I/O (thousands of connections)
import asyncio
import aiohttp

async def fetch_async(session, url):
    async with session.get(url) as response:
        return await response.json()

async def fetch_all(urls):
    async with aiohttp.ClientSession() as session:
        tasks = [fetch_async(session, url) for url in urls]
        return await asyncio.gather(*tasks)

# Run 1000 concurrent requests efficiently — far fewer threads than ThreadPoolExecutor
results = asyncio.run(fetch_all(urls_1000))
```

**Decision Matrix**:
```
Workload Type          Best Choice     Why
─────────────────────  ──────────────  ────────────────────────────────
File/DB/network I/O    Threading       GIL releases during I/O; low overhead
CPU-heavy Python       Multiprocessing Separate processes, each with own GIL
1000+ concurrent conns Asyncio         Single thread, event loop, minimal memory
ML/vectorized compute  NumPy/Spark     C extensions release GIL; Python is coordinator
Mixed I/O + CPU        Multiprocessing + async workers inside each process
```

**Best Practices**:
- Profile before choosing: is the bottleneck CPU, I/O, or connection count?
- Use `concurrent.futures.ThreadPoolExecutor` for simple I/O parallelism — cleaner than raw threading
- Use `concurrent.futures.ProcessPoolExecutor` for CPU work — simpler than raw multiprocessing
- Asyncio is powerful but requires all I/O libraries to be async-aware (aiohttp, asyncpg, etc.)
- For data engineering, pushing CPU work to Spark is almost always better than multiprocessing

**Interview Answer** (4–6 lines):  
"The GIL means threading doesn't help for CPU-bound Python code — only one thread runs bytecode at a time. For I/O-bound work (API calls, file reads, DB queries), threading works well because the GIL is released during I/O. For CPU-heavy Python transforms, multiprocessing gives true parallelism by spawning separate processes. For thousands of concurrent connections, asyncio's event loop is the most memory-efficient. In practice, for data engineering, I usually avoid multiprocessing for heavy compute and instead push it to Spark or SQL — Python stays in the control plane."

---

## 4. Generators & Lazy Evaluation

**One-liner**: Generators produce values on-demand rather than materializing entire collections, enabling memory-safe processing of arbitrarily large datasets with constant memory footprint.

**Why it matters**: Loading a 50GB file into a Python list causes OOM. The same file processed as a generator stream uses kilobytes. In data engineering, generators are the foundation of memory-safe pipeline design.

**Core Concepts**:
- **Iterator protocol**: Objects implementing `__iter__` and `__next__`
- **Generator function**: Function with `yield` — produces values lazily on each `next()` call
- **Generator expression**: `(x for x in iterable if condition)` — lazy version of list comprehension
- **`itertools`**: Standard library of efficient iterator combinators (chain, islice, groupby, product)
- **Backpressure**: Generators naturally implement backpressure — producer only generates when consumer pulls

**Deep Dive**:
```python
# Generator function — streaming file processing
def read_csv_stream(filepath, batch_size=1000):
    """Read CSV in batches — constant memory regardless of file size"""
    import csv
    batch = []
    with open(filepath) as f:
        reader = csv.DictReader(f)
        for row in reader:
            batch.append(row)
            if len(batch) >= batch_size:
                yield batch
                batch = []
    if batch:
        yield batch  # flush remaining

# Generator pipeline — composable transformations
def parse_records(batches):
    for batch in batches:
        yield [
            {
                "id": int(r["id"]),
                "amount": float(r["amount"]),
                "ts": r["timestamp"]
            }
            for r in batch
        ]

def filter_valid(batches):
    for batch in batches:
        yield [r for r in batch if r["amount"] > 0 and r["id"] is not None]

def write_to_delta(batches, target_path):
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    for batch in batches:
        df = spark.createDataFrame(batch)
        df.write.format("delta").mode("append").save(target_path)

# Compose pipeline — each stage is lazy
batches = read_csv_stream("/data/large_file.csv")
parsed = parse_records(batches)
valid = filter_valid(parsed)
write_to_delta(valid, "/delta/output")
# Memory: only one batch in memory at a time regardless of file size

# itertools for efficient combinators
import itertools

# Process multiple files as single stream
all_files = ["file1.csv", "file2.csv", "file3.csv"]
all_batches = itertools.chain.from_iterable(
    read_csv_stream(f) for f in all_files
)

# Take first N records for sampling
sample = list(itertools.islice(all_batches, 5))

# Group by key without materializing full dataset
sorted_data = sorted(records, key=lambda r: r["customer_id"])
for customer_id, group in itertools.groupby(sorted_data, key=lambda r: r["customer_id"]):
    process_customer(customer_id, list(group))
```

**Memory Comparison**:
```python
# BAD: Materializes all 10M rows in memory
all_rows = [process(row) for row in read_all_rows()]  # ~8GB memory

# GOOD: Processes one row at a time
for row in (process(r) for r in read_rows_stream()):  # ~KB memory
    write(row)

# GOOD: Batch processing with controlled memory
for batch in read_rows_batched(batch_size=10000):     # ~10K rows * row_size
    write_batch(batch)
```

**Best Practices**:
- Default to generators for any data processing that reads more than fits in RAM
- Compose generator pipelines — each stage is a generator consuming the previous
- Use `itertools.islice` for safe sampling without materializing
- Be careful: generators can only be iterated once — if you need multiple passes, materialize selectively
- Use `yield from` to delegate to sub-generators cleanly

**Interview Answer** (4–6 lines):  
"Generators are how you process arbitrarily large datasets in Python with constant memory — they produce values on-demand rather than materializing everything at once. I design data ingestion pipelines as composable generator chains: one generator reads from source, the next validates/transforms, the next batches for writing. This gives natural backpressure — the producer only generates when the consumer pulls. The key gotcha: generators are single-use iterators. If you need multiple passes over data, you must either re-create the generator or selectively materialize into a list."

---

## 5. Context Managers & Resource Safety

**One-liner**: Context managers (`with` statements) guarantee cleanup of resources — files, database connections, locks, temporary state — even when exceptions occur, preventing resource leaks in long-running pipelines.

**Why it matters**: Data pipelines run unattended for hours. A file handle left open, a DB connection not returned to pool, or a lock not released can silently degrade a platform. Context managers make resource cleanup automatic and exception-safe.

**Core Concepts**:
- **Protocol**: Objects implementing `__enter__` and `__exit__`
- **`with` statement**: Calls `__enter__` on entry, guarantees `__exit__` on exit (even if exception raised)
- **`contextlib.contextmanager`**: Decorator to build context managers from generator functions
- **`contextlib.suppress`**: Suppress specific exceptions cleanly
- **`contextlib.ExitStack`**: Dynamically compose multiple context managers

**Deep Dive**:
```python
from contextlib import contextmanager, ExitStack
import logging

# Custom context manager for DB transactions
@contextmanager
def db_transaction(connection):
    """Guarantees commit on success, rollback on any failure"""
    cursor = connection.cursor()
    try:
        yield cursor
        connection.commit()
        logging.info("Transaction committed")
    except Exception as e:
        connection.rollback()
        logging.error(f"Transaction rolled back: {e}")
        raise
    finally:
        cursor.close()  # always runs

# Custom context manager for pipeline span tracking
@contextmanager
def pipeline_span(name: str, metrics_client=None):
    """Track pipeline step timing and status"""
    import time
    start = time.perf_counter()
    try:
        logging.info(f"Starting: {name}")
        yield
        duration = time.perf_counter() - start
        logging.info(f"Completed: {name} in {duration:.3f}s")
        if metrics_client:
            metrics_client.timing(f"pipeline.{name}.duration", duration)
    except Exception as e:
        duration = time.perf_counter() - start
        logging.error(f"Failed: {name} after {duration:.3f}s — {e}")
        if metrics_client:
            metrics_client.increment(f"pipeline.{name}.failures")
        raise

# Usage
with pipeline_span("silver_transform"):
    df = spark.table("bronze.orders")
    # ... transform logic

# Context manager for temp file cleanup
import tempfile
import os

@contextmanager
def temp_working_dir():
    """Create and clean up a temp directory"""
    tmpdir = tempfile.mkdtemp()
    try:
        yield tmpdir
    finally:
        import shutil
        shutil.rmtree(tmpdir, ignore_errors=True)

with temp_working_dir() as tmpdir:
    # process files in tmpdir
    pass  # tmpdir automatically cleaned up

# ExitStack for dynamic resource composition
def process_multiple_sources(source_paths):
    with ExitStack() as stack:
        file_handles = [
            stack.enter_context(open(path)) 
            for path in source_paths
        ]
        # all files open; all will be closed on ExitStack exit
        for handle in file_handles:
            process(handle)
```

**Best Practices**:
- Use `@contextmanager` for any resource that needs setup and teardown
- Always close DB connections, file handles, and network sessions via context managers — never rely on GC
- Use `ExitStack` when the number of context managers is dynamic
- Add timing and status logging inside context managers for free observability
- Prefer context managers over try/finally for readability

**Interview Answer** (4–6 lines):  
"Context managers guarantee cleanup regardless of success or failure — they're how I make resource management exception-safe in data pipelines. I use them for DB transaction semantics (commit on success, rollback on failure), pipeline span tracking (start/end timing + status logging), temp file cleanup, and Spark session lifecycle. The `@contextmanager` decorator makes building custom ones trivial — just `yield` inside a `try/finally`. In a long-running Airflow task that opens connections, processes data, and writes to multiple systems, context managers are what prevent resource leaks from silently degrading the platform over time."

---

## 6. Decorators — Cross-Cutting Concerns

**One-liner**: Decorators wrap functions with reusable cross-cutting behavior — retries, timing, logging, authentication, caching — without polluting business logic with infrastructure concerns.

**Why it matters**: Data pipeline functions need retries, metrics, and logging uniformly. Without decorators, these get copy-pasted across every function. With decorators, they're applied once and work everywhere.

**Core Concepts**:
- **Decorator**: A function that takes a function and returns a new function with added behavior
- **`@wraps`**: Preserves the wrapped function's name and docstring (critical for debugging)
- **Parameterized decorators**: Decorators with arguments (factory pattern)
- **Class-based decorators**: Useful when decorator needs to maintain state across calls

**Deep Dive**:
```python
import time
import functools
import logging
from typing import Callable, TypeVar

F = TypeVar('F', bound=Callable)

# Timing decorator
def timed(fn: F) -> F:
    @functools.wraps(fn)  # preserves fn.__name__, fn.__doc__
    def wrapper(*args, **kwargs):
        start = time.perf_counter()
        try:
            result = fn(*args, **kwargs)
            elapsed = time.perf_counter() - start
            logging.info(f"{fn.__name__} completed in {elapsed:.3f}s")
            return result
        except Exception:
            elapsed = time.perf_counter() - start
            logging.error(f"{fn.__name__} failed after {elapsed:.3f}s")
            raise
    return wrapper  # type: ignore

# Retry decorator with exponential backoff
def retry(max_attempts=3, backoff_base=2.0, exceptions=(Exception,)):
    """Parameterized retry decorator"""
    def decorator(fn: F) -> F:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            last_exc = None
            for attempt in range(1, max_attempts + 1):
                try:
                    return fn(*args, **kwargs)
                except exceptions as e:
                    last_exc = e
                    if attempt < max_attempts:
                        wait = backoff_base ** (attempt - 1)
                        logging.warning(
                            f"{fn.__name__} attempt {attempt}/{max_attempts} failed: {e}. "
                            f"Retrying in {wait:.1f}s"
                        )
                        time.sleep(wait)
                    else:
                        logging.error(f"{fn.__name__} failed after {max_attempts} attempts")
            raise last_exc
        return wrapper  # type: ignore
    return decorator

# Idempotency check decorator
def idempotent(key_fn):
    """Skip execution if this key has already been processed"""
    processed = set()
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            key = key_fn(*args, **kwargs)
            if key in processed:
                logging.info(f"Skipping {fn.__name__} for key={key} (already processed)")
                return None
            result = fn(*args, **kwargs)
            processed.add(key)
            return result
        return wrapper
    return decorator

# Usage — compose decorators for production pipeline functions
@timed
@retry(max_attempts=3, exceptions=(ConnectionError, TimeoutError))
def load_to_warehouse(batch_id: str, records: list) -> int:
    """Load records to warehouse — retried on transient errors, timed"""
    # ... warehouse load logic
    return len(records)
```

**Best Practices**:
- Always use `@functools.wraps` to preserve function metadata
- Keep decorators focused on one concern — don't build mega-decorators
- Use parameterized decorators (`retry(max_attempts=3)`) for configurable behavior
- Decorators add cognitive overhead — document them clearly, especially in team codebases
- Don't hide business logic inside decorators — they should be pure infrastructure concerns

**Interview Answer** (4–6 lines):  
"Decorators are how I apply infrastructure concerns — retries, timing, logging, idempotency checks — uniformly across pipeline functions without tangling them with business logic. The key production patterns are a retry decorator with exponential backoff for transient failures, a timing decorator for automatic latency tracking, and an idempotency decorator that skips already-processed batches. `@functools.wraps` is non-negotiable — without it, decorated functions lose their name and docstring, which breaks debugging and logging. The trap is over-using decorators to hide business logic — they should be infrastructure-only."

---

## 7. Type Hints & Protocols — Contracts at Scale

**One-liner**: Python type hints enforce interface contracts at development time (not runtime), dramatically improving maintainability, IDE support, and team onboarding in large data platform codebases.

**Why it matters**: A data platform with 50 engineers and 500 pipeline functions, where any function signature can silently change, becomes unmaintainable. Type hints make interfaces explicit and let static analysis catch breakage before production.

**Core Concepts**:
- **Type hints**: `def fn(x: int) -> str:` — annotations that tools (mypy, pyright) check statically
- **`typing.Protocol`**: Structural subtyping — "if it has these methods, it's compatible" — more flexible than inheritance
- **`Optional[T]`**: Equivalent to `Union[T, None]` — makes nullable explicit
- **`TypedDict`**: Type-checked dictionaries — common in data schemas
- **Generic types**: `list[str]`, `dict[str, int]`, `Callable[[int], str]`

**Deep Dive**:
```python
from typing import Protocol, Iterator, TypedDict, Optional
from dataclasses import dataclass

# Protocol — structural typing (duck typing with contracts)
class DataSource(Protocol):
    def read(self, batch_size: int) -> Iterator[list[dict]]: ...
    def close(self) -> None: ...

class DataSink(Protocol):
    def write(self, records: list[dict]) -> int: ...
    def flush(self) -> None: ...

# Any class implementing these methods is compatible — no inheritance needed
class S3Source:
    def read(self, batch_size: int) -> Iterator[list[dict]]:
        # S3 reading implementation
        yield []

    def close(self) -> None:
        pass

class DeltaSink:
    def write(self, records: list[dict]) -> int:
        return len(records)

    def flush(self) -> None:
        pass

# Pipeline function typed against protocols — not concrete classes
def run_pipeline(
    source: DataSource,
    sink: DataSink,
    batch_size: int = 1000
) -> int:
    """Type-safe pipeline — accepts any compatible source/sink"""
    total = 0
    for batch in source.read(batch_size):
        total += sink.write(batch)
    sink.flush()
    source.close()
    return total

# TypedDict for data schema contracts
class OrderRecord(TypedDict):
    order_id: int
    customer_id: int
    amount: float
    status: str
    created_at: str

class OrderRecordPartial(TypedDict, total=False):
    # Optional fields
    region: str
    discount: float

# Function with explicit schema contract
def validate_order(record: OrderRecord) -> Optional[str]:
    """Returns error message if invalid, None if valid"""
    if record["amount"] <= 0:
        return f"Invalid amount: {record['amount']}"
    if record["status"] not in {"pending", "complete", "cancelled"}:
        return f"Invalid status: {record['status']}"
    return None

# Generic pipeline types
from typing import TypeVar, Generic, Iterator

T = TypeVar('T')
R = TypeVar('R')

class Pipeline(Generic[T, R]):
    def __init__(self, transform_fn):
        self._fn = transform_fn

    def map(self, data: Iterator[T]) -> Iterator[R]:
        for item in data:
            yield self._fn(item)
```

**Best Practices**:
- Add type hints to all public function signatures — not necessarily to internal helpers
- Use `Protocol` for plugin systems and dependency injection — more flexible than ABC
- Use `TypedDict` for data record schemas — provides IDE autocomplete on dict fields
- Run mypy or pyright in CI — catch type errors before they reach production
- Don't over-annotate — complex nested generics can harm readability

**Interview Answer** (4–6 lines):  
"In large data platform codebases, type hints are how you make interfaces explicit and catch breakage early. My preferred pattern is `typing.Protocol` for dependency injection — it lets me write pipeline functions that accept any compatible source or sink without requiring inheritance. `TypedDict` captures data record schemas so IDE tools catch field name typos that would otherwise cause silent KeyError bugs at runtime. I run mypy in CI to enforce type correctness before merge. The trap is over-annotating internal helpers with complex generics — type hints should improve readability, not obscure it."

---

## 8. Dataclasses & Pydantic — Schema Enforcement

**One-liner**: Dataclasses provide lightweight immutable value objects for pipeline metadata; Pydantic adds runtime schema validation, type coercion, and serialization — together they enforce data contracts at ingestion boundaries.

**Why it matters**: Schema drift is one of the top causes of silent data quality failures. Pydantic catches invalid records at the boundary (ingestion, API response, config loading) before they corrupt downstream tables.

**Core Concepts**:
- **`@dataclass`**: Generates `__init__`, `__repr__`, `__eq__` automatically; `frozen=True` makes it immutable
- **`@dataclass(frozen=True)`**: Immutable — good for batch metadata, config objects, keys
- **Pydantic BaseModel**: Runtime validation + type coercion + JSON serialization
- **Pydantic validators**: Custom field-level or model-level validation logic
- **`model_validate`**: Parse and validate from dict/JSON (v2 API)

**Deep Dive**:
```python
from dataclasses import dataclass, field
from typing import Optional
import json
from pydantic import BaseModel, validator, Field, model_validator
from datetime import datetime

# Dataclass for immutable pipeline metadata
@dataclass(frozen=True)
class BatchMetadata:
    """Immutable batch tracking object — hashable, safe to use as dict key"""
    batch_id: str
    source_table: str
    partition_date: str
    row_count: int
    schema_version: str = "1.0"

    def to_dict(self) -> dict:
        return {
            "batch_id": self.batch_id,
            "source_table": self.source_table,
            "partition_date": self.partition_date,
            "row_count": self.row_count,
            "schema_version": self.schema_version,
        }

# Pydantic model for runtime validation at ingestion boundary
class OrderEvent(BaseModel):
    """Validates and coerces incoming order events"""
    order_id: int
    customer_id: int
    amount: float = Field(gt=0, description="Must be positive")
    status: str = Field(pattern=r"^(pending|complete|cancelled)$")
    event_ts: datetime
    region: Optional[str] = None

    @validator("order_id")
    def validate_order_id(cls, v):
        if v <= 0:
            raise ValueError(f"order_id must be positive, got {v}")
        return v

    @model_validator(mode="after")
    def validate_business_rules(self):
        if self.status == "complete" and self.amount < 0.01:
            raise ValueError("Completed orders must have amount >= 0.01")
        return self

# Usage at ingestion boundary — validate before writing to Bronze
def ingest_events(raw_events: list[dict]) -> tuple[list[OrderEvent], list[dict]]:
    """Returns (valid_events, failed_records)"""
    valid, failed = [], []
    for raw in raw_events:
        try:
            event = OrderEvent.model_validate(raw)
            valid.append(event)
        except Exception as e:
            failed.append({"raw": raw, "error": str(e)})
    return valid, failed

# Pipeline config with validation
class PipelineConfig(BaseModel):
    source_path: str
    target_table: str
    batch_size: int = Field(default=1000, ge=100, le=100_000)
    max_retries: int = Field(default=3, ge=1, le=10)
    dry_run: bool = False

    @classmethod
    def from_env(cls) -> "PipelineConfig":
        import os
        return cls(
            source_path=os.environ["SOURCE_PATH"],
            target_table=os.environ["TARGET_TABLE"],
            batch_size=int(os.environ.get("BATCH_SIZE", "1000")),
        )

# Usage
config = PipelineConfig.from_env()  # fails fast if env vars missing/invalid
valid_events, bad_records = ingest_events(kafka_messages)
```

**Best Practices**:
- Use `frozen=True` dataclasses for pipeline keys, batch IDs, and config objects
- Use Pydantic at ingestion boundaries (API responses, Kafka messages, file records, config loading)
- Route validation failures to a Dead Letter Queue (DLQ), not a silent discard
- Use `Field` constraints (gt, ge, regex pattern) for self-documenting validations
- Version your Pydantic models — `OrderEventV2` when schema evolves incompatibly

**Interview Answer** (4–6 lines):  
"I use Pydantic at all ingestion boundaries — Kafka message deserialization, API response parsing, config loading — to enforce schema contracts at runtime. Invalid records get routed to a DLQ with the validation error attached, not silently discarded. For internal pipeline metadata (batch IDs, run configs), frozen dataclasses are lightweight and hashable. The key senior point: schema validation at the boundary is far cheaper than hunting a silent corruption bug that propagated through three pipeline layers before anyone noticed."

---

## 9. Python Concurrency Patterns for DE

**One-liner**: Data engineering concurrency is almost always I/O-bound (API calls, DB queries, cloud storage) — thread pools and asyncio are the right tools, not CPU-targeted multiprocessing.

**Why it matters**: Fetching 1000 API endpoints sequentially takes 1000× longer than fetching them concurrently. Choosing the wrong concurrency model either adds complexity with no gain (threading for CPU work) or is simply too slow (sequential for I/O).

**Core Concepts**:
- **`concurrent.futures.ThreadPoolExecutor`**: Managed thread pool — best for I/O-bound parallelism
- **`concurrent.futures.ProcessPoolExecutor`**: Managed process pool — best for CPU-bound Python work
- **`asyncio.gather`**: Run many async coroutines concurrently in one event loop
- **`asyncio.Semaphore`**: Rate limit concurrent async tasks
- **Backpressure**: Avoid spawning unbounded tasks — bound concurrency explicitly

**Deep Dive**:
```python
import asyncio
import aiohttp
import concurrent.futures
from typing import Callable

# Pattern 1: Thread pool for parallel DB queries / S3 reads
from typing import Any

def fetch_partition(partition_date: str) -> list[dict]:
    """Fetch one partition from source DB"""
    return db.query(f"SELECT * FROM orders WHERE date = '{partition_date}'")

def parallel_fetch(dates: list[str], max_workers: int = 10) -> list[Any]:
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(fetch_partition, d): d for d in dates}
        results = []
        for future in concurrent.futures.as_completed(futures):
            date = futures[future]
            try:
                results.extend(future.result())
            except Exception as e:
                logging.error(f"Failed to fetch partition {date}: {e}")
    return results

# Pattern 2: Asyncio for high-concurrency API ingestion
async def fetch_with_rate_limit(
    session: aiohttp.ClientSession,
    url: str,
    semaphore: asyncio.Semaphore
) -> dict:
    async with semaphore:  # max N concurrent requests
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=30)) as resp:
            resp.raise_for_status()
            return await resp.json()

async def ingest_api_batch(urls: list[str], max_concurrent: int = 50) -> list[dict]:
    """Fetch all URLs with rate limiting — handles 1000s of endpoints efficiently"""
    semaphore = asyncio.Semaphore(max_concurrent)
    async with aiohttp.ClientSession() as session:
        tasks = [fetch_with_rate_limit(session, url, semaphore) for url in urls]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    # Separate successes from failures
    successful = [r for r in results if not isinstance(r, Exception)]
    failed = [(urls[i], r) for i, r in enumerate(results) if isinstance(r, Exception)]
    logging.warning(f"Failed {len(failed)}/{len(results)} API calls")
    return successful

# Pattern 3: Process pool for CPU-bound file parsing
import json

def parse_json_chunk(raw_chunk: list[bytes]) -> list[dict]:
    """CPU-intensive parsing — benefits from process pool"""
    return [json.loads(line) for line in raw_chunk]

def parallel_parse(raw_chunks: list[list[bytes]]) -> list[dict]:
    with concurrent.futures.ProcessPoolExecutor() as pool:
        results = list(pool.map(parse_json_chunk, raw_chunks))
    return [record for batch in results for record in batch]
```

**Best Practices**:
- Always bound concurrency — never spawn unlimited threads/tasks; use pool sizes or semaphores
- Handle individual failures gracefully — use `return_exceptions=True` in `gather`, handle per-future in `as_completed`
- Add timeouts to all async operations — hanging connections are silent killers
- For Airflow tasks, use thread pools for parallel subtask I/O; ProcessPoolExecutor rarely needed (Airflow already parallelizes tasks)

**Interview Answer** (4–6 lines):  
"DE concurrency is almost always I/O-bound — parallel API calls, concurrent S3 reads, multi-partition DB queries. For this, `ThreadPoolExecutor` or asyncio with a semaphore for rate-limiting are the right tools. I always bound concurrency explicitly — `max_workers=20` or `Semaphore(50)` — to avoid overwhelming upstream APIs or exhausting connection pools. For CPU-heavy pure Python work, `ProcessPoolExecutor` gives real parallelism, but in most data engineering contexts I'd push that work to Spark instead. The key design decision is: identify the bottleneck first (CPU vs I/O), then choose the model."

---

## 10. Performance Profiling & Optimization

**One-liner**: Optimize Python data pipelines in this order: profile to find the bottleneck → push compute to SQL/Spark → vectorize what remains → parallelize I/O → only then tune low-level Python.

**Why it matters**: Premature optimization wastes time. Most Python performance problems in data engineering are not Python's fault — they're bad data design (full table scans), wrong engine choice (Python for distributed compute), or N+1 call patterns. Profile first.

**Core Concepts**:
- **`cProfile`**: Built-in statistical profiler — shows function call counts and time
- **`time.perf_counter()`**: High-resolution timer for micro-benchmarks
- **`tracemalloc`**: Track memory allocations — find where memory is being consumed
- **`line_profiler`**: Line-by-line profiling (install separately)
- **Vectorization**: Replace Python loops with NumPy/Pandas column operations (10–100× faster)

**Deep Dive**:
```python
import cProfile
import pstats
import tracemalloc
import time

# Profiling a pipeline function
def profile_function(fn, *args, **kwargs):
    profiler = cProfile.Profile()
    profiler.enable()
    result = fn(*args, **kwargs)
    profiler.disable()
    
    stats = pstats.Stats(profiler)
    stats.sort_stats("cumulative")
    stats.print_stats(20)  # top 20 functions by cumulative time
    return result

# Memory profiling
def find_memory_hog(fn, *args, **kwargs):
    tracemalloc.start()
    result = fn(*args, **kwargs)
    snapshot = tracemalloc.take_snapshot()
    top_stats = snapshot.statistics("lineno")
    print("Top 10 memory allocations:")
    for stat in top_stats[:10]:
        print(stat)
    tracemalloc.stop()
    return result

# BEFORE: Slow row-by-row Pandas (the most common Python DE performance killer)
import pandas as pd

def calculate_discount_slow(df: pd.DataFrame) -> pd.DataFrame:
    """DON'T DO THIS: apply() calls Python function per row"""
    df["discount"] = df.apply(
        lambda row: row["amount"] * 0.1 if row["customer_tier"] == "premium" else 0.0,
        axis=1
    )
    return df

# AFTER: Vectorized Pandas (100x faster)
def calculate_discount_fast(df: pd.DataFrame) -> pd.DataFrame:
    """Vectorized: operates on entire column at once"""
    df["discount"] = 0.0
    mask = df["customer_tier"] == "premium"
    df.loc[mask, "discount"] = df.loc[mask, "amount"] * 0.1
    return df

# AFTER: Even faster with numpy
import numpy as np
def calculate_discount_numpy(df: pd.DataFrame) -> pd.DataFrame:
    df["discount"] = np.where(df["customer_tier"] == "premium", df["amount"] * 0.1, 0.0)
    return df

# Benchmark comparison
def benchmark(fn_name, fn, df_size=1_000_000):
    df = pd.DataFrame({
        "amount": np.random.uniform(10, 1000, df_size),
        "customer_tier": np.random.choice(["standard", "premium"], df_size)
    })
    start = time.perf_counter()
    fn(df.copy())
    elapsed = time.perf_counter() - start
    print(f"{fn_name}: {elapsed:.3f}s for {df_size:,} rows")

# Profile output:
# calculate_discount_slow:  12.4s for 1,000,000 rows
# calculate_discount_fast:  0.08s for 1,000,000 rows
# calculate_discount_numpy: 0.04s for 1,000,000 rows

# N+1 query pattern — the silent performance killer
# BAD: one DB query per record
def enrich_orders_bad(order_ids: list[int]) -> list[dict]:
    return [
        {**order, "customer": db.get_customer(order["customer_id"])}  # N queries!
        for order in [db.get_order(id) for id in order_ids]           # N queries!
    ]

# GOOD: batch queries
def enrich_orders_good(order_ids: list[int]) -> list[dict]:
    orders = db.get_orders_bulk(order_ids)          # 1 query
    customer_ids = {o["customer_id"] for o in orders}
    customers = {c["id"]: c for c in db.get_customers_bulk(customer_ids)}  # 1 query
    return [{**order, "customer": customers[order["customer_id"]]} for order in orders]
```

**Performance Killer Checklist**:
```
1. Pandas apply(axis=1) → replace with vectorized ops (np.where, .str., .dt.)
2. pd.concat in loop → pre-collect list, concat once at end
3. N+1 DB/API calls → batch queries
4. Loading full dataset then filtering → filter at source (SQL WHERE clause)
5. Repeated JSON parse → parse once, cache result
6. Object dtype columns → convert to categorical/numeric
7. String matching in Python loop → use .isin(), .str.contains()
8. Full file load → streaming read with generators
```

**Best Practices**:
- Profile before optimizing — `cProfile` takes 2 minutes to run, guess-based optimization takes hours
- The biggest wins are usually architectural (pushing to SQL/Spark), not micro-optimizations
- Vectorized Pandas operations are typically 10–100× faster than `apply(axis=1)`
- Batch external calls — never do N queries when 1 batch query is possible

**Interview Answer** (4–6 lines):  
"My optimization order: profile first with `cProfile` to find the actual bottleneck — don't guess. The most common Python data engineering performance problems are: pushing computation that belongs in SQL/Spark into Python loops, using `apply(axis=1)` in Pandas instead of vectorized column operations, and N+1 call patterns where one batch query could replace N individual ones. Vectorized Pandas operations are 100× faster than row-wise `apply`. And often the best optimization isn't a code change — it's pushing the computation to the right engine (SQL for filters/joins, Spark for distribution, Python for coordination)."

---

## 11. Pandas Performance Patterns

**One-liner**: Pandas is fast when vectorized and slow when used row-by-row — the senior DE pattern is knowing exactly when Pandas is the right tool vs when to push to SQL, Spark, or Polars.

**Why it matters**: "My Pandas job is slow" is a top-10 interview question. The answer is almost always one of five patterns: apply(axis=1), repeated concat, object dtype, loading too much data, or doing work that belongs in SQL.

**Core Concepts**:
- **Vectorized operations**: Pandas column operations use NumPy/C under the hood — fast
- **`apply(axis=1)`**: Calls a Python function once per row — bypasses vectorization — slow
- **`object` dtype**: Stores Python objects, not C arrays — loses all vectorization benefits
- **Memory layout**: Pandas DataFrame backed by NumPy arrays — efficient for numeric, inefficient for mixed types
- **Categorical**: Convert low-cardinality string columns to `category` dtype — 10× memory reduction + faster groupby

**Deep Dive**:
```python
import pandas as pd
import numpy as np

# MEMORY OPTIMIZATION
df = pd.read_csv("large_orders.csv")

# Check memory usage
print(df.memory_usage(deep=True).sum() / 1e6, "MB")

# Optimize dtypes at load time
df_optimized = pd.read_csv("large_orders.csv", dtype={
    "order_id":      "int32",      # int64 by default (2x memory)
    "customer_id":   "int32",
    "amount":        "float32",    # float64 by default
    "status":        "category",   # string → category (huge savings)
    "region":        "category",
})
print(df_optimized.memory_usage(deep=True).sum() / 1e6, "MB")  # 60-80% less

# FAST CONDITIONAL OPERATIONS
# BAD: 100x slower
df["tier"] = df["amount"].apply(lambda x: "premium" if x > 1000 else "standard")

# GOOD: vectorized
df["tier"] = np.where(df["amount"] > 1000, "premium", "standard")

# GOOD: multiple conditions with np.select
conditions = [df["amount"] > 1000, df["amount"] > 500, df["amount"] > 100]
choices = ["platinum", "gold", "silver"]
df["tier"] = np.select(conditions, choices, default="bronze")

# FAST STRING OPERATIONS — use .str accessor, not apply
# BAD:
df["name_upper"] = df["name"].apply(str.upper)

# GOOD: vectorized string operations
df["name_upper"] = df["name"].str.upper()
df["domain"] = df["email"].str.split("@").str[-1]
df["is_corporate"] = df["email"].str.endswith(".com")

# FAST GROUPBY AGGREGATION
# This is already fast — Pandas groupby uses C-level aggregations
summary = df.groupby(["region", "status"]).agg(
    total_revenue=("amount", "sum"),
    order_count=("order_id", "count"),
    avg_amount=("amount", "mean")
).reset_index()

# EFFICIENT CONCAT — avoid in loops
# BAD: O(n²) memory copies
result = pd.DataFrame()
for batch in batches:
    result = pd.concat([result, batch])  # creates new DataFrame each time

# GOOD: collect then concat once
parts = []
for batch in batches:
    parts.append(batch)
result = pd.concat(parts, ignore_index=True)  # one allocation

# EFFICIENT FILTERING
# Use query() for readable complex filters (compiles to numpy)
filtered = df.query("amount > 100 and status == 'complete' and region in @valid_regions")

# Use boolean indexing for programmatic filters
mask = (df["amount"] > 100) & (df["status"] == "complete")
filtered = df.loc[mask, ["order_id", "amount", "customer_id"]]

# When to use Pandas vs alternatives:
# Pandas: < 1M rows, single node, analytical transforms, prototyping
# Polars: > 1M rows, need multithreading, lazy evaluation
# DuckDB: SQL-first analytics, query Parquet directly
# Spark: distributed, > fits in single machine memory
# SQL (warehouse): set logic, joins, aggregations — push down
```

**Best Practices**:
- Set dtypes at read time to cut memory usage by 50–80%
- Convert low-cardinality string columns to `category` immediately after loading
- Never use `apply(axis=1)` for simple conditions — `np.where`, `np.select`, vectorized ops always exist
- Collect chunks into a list, then `pd.concat` once — never concat in a loop
- For > 5M rows or multi-core needs, switch to Polars or push to SQL/Spark

**Interview Answer** (4–6 lines):  
"Pandas performance problems in data engineering fall into five categories: `apply(axis=1)` instead of vectorized operations (100× slower), repeated `pd.concat` in loops (O(n²) memory), object dtype columns that prevent NumPy acceleration, loading full datasets when SQL could filter at source, and using Pandas where Spark/DuckDB/Polars is the right tool. My optimization order: set dtypes at read time (cuts memory 60–80%), replace `apply` with `np.where`/`np.select`, collect-then-concat instead of incremental concat, and then ask whether this workload even belongs in Pandas or should be pushed to the warehouse SQL engine."

---

## 12. Python for Orchestration — Control Plane Patterns

**One-liner**: Python orchestration code should be thin, declarative, and idempotent — it coordinates execution across engines (Spark, SQL, dbt) rather than doing heavy computation itself.

**Why it matters**: The most common orchestration anti-pattern is embedding heavy ETL logic in Airflow Python operators. This creates tightly coupled, hard-to-test, hard-to-scale pipelines. The right pattern separates coordination from computation.

**Core Concepts**:
- **Thin operators**: Airflow/Prefect tasks submit work to Spark/dbt/SQL, they don't compute data themselves
- **Idempotent tasks**: Same task run twice produces same result — critical for retries and backfills
- **Dependency injection**: Pass config as parameters, not hardcoded paths — makes tasks testable
- **State externalization**: Store pipeline state in external systems (Delta tables, DynamoDB), not in-memory

**Deep Dive**:
```python
from airflow.decorators import dag, task
from datetime import datetime
from typing import TypedDict

# GOOD PATTERN: Thin Python task that submits work to the right engine
class TaskResult(TypedDict):
    rows_processed: int
    output_path: str
    status: str

@task
def run_silver_transform(
    partition_date: str,
    source_table: str,
    target_table: str
) -> TaskResult:
    """Submits Spark job — does NOT process data in Python"""
    from databricks_cli.sdk import ApiClient, JobsApi
    
    api_client = ApiClient(host=DATABRICKS_HOST, token=DATABRICKS_TOKEN)
    jobs_api = JobsApi(api_client)
    
    # Submit and wait — Python is coordinator, Spark does computation
    run = jobs_api.run_now(
        job_id=SILVER_TRANSFORM_JOB_ID,
        notebook_params={
            "partition_date": partition_date,
            "source_table": source_table,
            "target_table": target_table,
        }
    )
    result = jobs_api.wait_for_run(run["run_id"])
    
    return {
        "rows_processed": result.get("output", {}).get("row_count", 0),
        "output_path": f"s3://bucket/{target_table}/dt={partition_date}",
        "status": "success"
    }

# Idempotent task — safe to run multiple times
@task
def idempotent_load(partition_date: str, target_table: str) -> int:
    """Idempotent: checks if partition already exists, skips if so"""
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    
    # Check if already loaded
    if partition_exists(spark, target_table, partition_date):
        logging.info(f"Partition {partition_date} already exists in {target_table}, skipping")
        return 0
    
    # Otherwise, load (will be idempotent: overwrite if partially loaded)
    rows = load_and_write(spark, partition_date, target_table)
    return rows

# Metadata-driven task generation (dynamic fan-out)
@task
def get_pending_partitions(lookback_days: int = 7) -> list[str]:
    """Return list of partitions needing processing"""
    from datetime import date, timedelta
    today = date.today()
    return [
        (today - timedelta(days=i)).isoformat()
        for i in range(lookback_days)
        if not partition_exists_in_target(today - timedelta(days=i))
    ]

@dag(schedule="@daily", start_date=datetime(2024, 1, 1))
def orders_medallion():
    pending = get_pending_partitions()
    
    # Dynamic task mapping — one task per pending partition
    silver_results = run_silver_transform.expand(
        partition_date=pending,
        source_table=["bronze.orders"],
        target_table=["silver.orders"]
    )

orders_medallion_dag = orders_medallion()
```

**Control Plane Design Principles**:
```
DO:
  - Keep task functions thin (< 50 lines of actual logic)
  - Pass config/paths as parameters (not hardcoded)
  - Use idempotency checks before writing
  - Log metrics from tasks (row counts, duration, status)
  - Use task.output / XCom for passing small metadata between tasks

DON'T:
  - Load DataFrames in Airflow tasks
  - Run Pandas transforms in Airflow operators
  - Store large results in XCom (it's a DB, not a data store)
  - Put Spark or SQL transformation logic inside Python task functions
  - Use global state in DAG files (causes scheduler parsing issues)
```

**Best Practices**:
- Python orchestration tasks should be thin wrappers around external job submissions
- Make every task idempotent: check-then-write, or always use overwrite semantics
- Use dynamic task mapping for fan-out patterns (one task per partition/tenant)
- Store orchestration metadata (run_id, row_counts, durations) in audit tables for observability

**Interview Answer** (4–6 lines):  
"Orchestration Python code should coordinate, not compute — it submits work to Spark, dbt, SQL warehouses, and waits for results. The anti-pattern is running Pandas transforms inside Airflow tasks; that means your orchestrator is doing data processing, which doesn't scale and is hard to test. Every task should be idempotent: either check if the output already exists and skip, or use overwrite semantics. I pass all config as task parameters (not hardcoded paths) so tasks are reusable and testable in isolation. Dynamic task mapping is the modern pattern for fan-out — one task per partition or tenant without manually listing them."

---

## 13. API Integration Patterns

**One-liner**: Production API integration requires retry logic with exponential backoff, rate limiting, circuit breaking, response normalization, and DLQ routing for persistent failures — not just a `requests.get()` call.

**Why it matters**: APIs are the most unreliable data source — rate limits, transient 5xx errors, timeouts, and schema drift are constant. Production-grade API integration handles all of these before any data reaches storage.

**Core Concepts**:
- **Exponential backoff with jitter**: Prevents thundering herd on retry storms
- **Rate limiting**: Respect per-host limits — use semaphore or token bucket
- **Circuit breaker**: Stop calling a failing service to allow recovery time
- **Response normalization**: Map unstable upstream schema to stable internal schema
- **Pagination**: Handle cursor-based and offset-based pagination correctly

**Deep Dive**:
```python
import asyncio
import aiohttp
import time
import random
from typing import Optional, AsyncIterator

class APIClient:
    """Production-grade API client with retries, rate limiting, normalization"""
    
    def __init__(
        self,
        base_url: str,
        api_key: str,
        max_concurrent: int = 20,
        max_retries: int = 3,
    ):
        self.base_url = base_url
        self.headers = {"Authorization": f"Bearer {api_key}"}
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self.max_retries = max_retries

    async def get(
        self,
        endpoint: str,
        params: Optional[dict] = None,
        session: Optional[aiohttp.ClientSession] = None
    ) -> dict:
        """Single request with retry + exponential backoff"""
        url = f"{self.base_url}/{endpoint}"
        
        for attempt in range(1, self.max_retries + 1):
            try:
                async with self._semaphore:
                    async with session.get(
                        url, 
                        headers=self.headers,
                        params=params,
                        timeout=aiohttp.ClientTimeout(total=30)
                    ) as resp:
                        if resp.status == 429:  # Rate limited
                            retry_after = float(resp.headers.get("Retry-After", 5))
                            await asyncio.sleep(retry_after)
                            continue
                        if resp.status >= 500:  # Server error — retry
                            raise aiohttp.ClientResponseError(
                                resp.request_info, resp.history, status=resp.status
                            )
                        resp.raise_for_status()
                        return await resp.json()
            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                if attempt == self.max_retries:
                    raise
                # Exponential backoff with jitter
                wait = (2 ** (attempt - 1)) + random.uniform(0, 1)
                logging.warning(f"Attempt {attempt}/{self.max_retries} failed: {e}. Waiting {wait:.2f}s")
                await asyncio.sleep(wait)

    async def paginate(
        self,
        endpoint: str,
        page_size: int = 100,
        session: Optional[aiohttp.ClientSession] = None
    ) -> AsyncIterator[list[dict]]:
        """Handle cursor-based pagination"""
        cursor = None
        while True:
            params = {"limit": page_size}
            if cursor:
                params["cursor"] = cursor
            
            response = await self.get(endpoint, params=params, session=session)
            records = response.get("data", [])
            yield records
            
            cursor = response.get("next_cursor")
            if not cursor or not records:
                break

def normalize_order(raw: dict) -> dict:
    """Stable internal schema regardless of upstream API version"""
    return {
        "order_id":     raw.get("id") or raw.get("orderId") or raw.get("order_id"),
        "customer_id":  raw.get("customerId") or raw.get("customer", {}).get("id"),
        "amount":       float(raw.get("totalAmount") or raw.get("amount", 0)),
        "status":       (raw.get("orderStatus") or raw.get("status", "unknown")).lower(),
        "created_at":   raw.get("createdAt") or raw.get("created_at"),
        "_raw_version": raw.get("_apiVersion", "unknown"),
    }
```

**Best Practices**:
- Always add jitter to backoff — pure exponential backoff causes thundering herd on service recovery
- Normalize API responses to stable internal schema immediately — don't pass raw API dicts downstream
- Route persistent failures (after all retries exhausted) to a DLQ, not silent discard
- Log the raw response schema version for debugging API drift
- Implement per-host rate limiting — different APIs have different limits

**Interview Answer** (4–6 lines):  
"Production API integration needs five things: retry with exponential backoff plus jitter (prevents thundering herd), rate limiting via semaphore or token bucket, response normalization to a stable internal schema (API schemas drift), pagination handling, and DLQ routing for persistent failures. The `requests.get()` call is 10 lines in a tutorial — in production it's 100 lines of error handling. The most important design decision is normalization: never let the upstream API's unstable field names propagate into your storage schema, because API v2 will rename everything and break all your downstream queries."

---

## 14. Python Package Architecture for Data Platforms

**One-liner**: A production data platform library should separate interfaces (protocols), implementations, utilities, and CLI entry points — with versioned releases, dependency pinning, and CI-enforced quality gates.

**Why it matters**: Data platform teams share Python code across dozens of pipelines. Poor package architecture means copy-paste proliferation, untestable functions, and breaking changes that cascade across all pipelines.

**Core Concepts**:
- **Package structure**: Separate `src/`, `tests/`, `pyproject.toml`, `Makefile`
- **Dependency management**: `pyproject.toml` with pinned versions; dev vs prod dependencies
- **Versioning**: Semantic versioning — breaking changes → major bump
- **Entry points**: CLI commands registered via `console_scripts` in pyproject.toml
- **Plugin systems**: Use `Protocol` or `importlib.metadata.entry_points` for extensible platforms

**Deep Dive**:
```
platform_lib/
├── pyproject.toml              # Dependencies + build config
├── src/
│   └── platform_lib/
│       ├── __init__.py         # Public API surface
│       ├── protocols.py        # Interfaces (DataSource, DataSink, Validator)
│       ├── sources/
│       │   ├── s3.py           # S3DataSource
│       │   ├── kafka.py        # KafkaDataSource
│       │   └── api.py          # APIDataSource
│       ├── sinks/
│       │   ├── delta.py        # DeltaSink
│       │   └── snowflake.py    # SnowflakeSink
│       ├── validators/
│       │   ├── schema.py       # PydanticSchemaValidator
│       │   └── rules.py        # BusinessRuleValidator
│       ├── utils/
│       │   ├── retry.py        # retry decorator
│       │   ├── logging.py      # structured_logger
│       │   └── config.py       # PipelineConfig
│       └── cli/
│           └── run.py          # CLI entry points
├── tests/
│   ├── unit/
│   ├── integration/
│   └── conftest.py             # Shared fixtures
└── Makefile                    # lint, test, build, publish targets
```

```toml
# pyproject.toml
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[project]
name = "platform-lib"
version = "2.3.1"
requires-python = ">=3.11"
dependencies = [
    "pydantic>=2.0,<3.0",
    "aiohttp>=3.9,<4.0",
    "structlog>=23.0",
]

[project.optional-dependencies]
spark = ["pyspark>=3.5"]
dev = ["pytest", "mypy", "ruff", "pytest-asyncio"]

[project.scripts]
run-pipeline = "platform_lib.cli.run:main"
```

**Best Practices**:
- Use `src/` layout to prevent accidental imports from the development directory
- Separate `dev` dependencies from `runtime` dependencies — Spark is optional in many contexts
- Version semantically — any change to a Protocol interface is a major version bump
- Publish to internal PyPI/Artifactory — `pip install platform-lib==2.3.1` in all pipeline dependencies
- Keep `__init__.py` minimal — only expose the intended public API

**Interview Answer** (4–6 lines):  
"Platform library architecture follows a clear separation: protocols define interfaces (DataSource, DataSink, Validator), implementations provide concrete classes (S3Source, DeltaSink), utilities house cross-cutting code (retry, logging, config), and CLI provides entry points. The most important practice is semantic versioning with a stable public API surface — any Protocol interface change is a major version bump so teams know when to update. I use `src/` layout to prevent import confusion, publish to internal Artifactory so all pipelines pin exact versions, and enforce `mypy` + `ruff` in CI to catch type and style issues before merge."

---

## 15. Testing Data Pipelines in Python

**One-liner**: Data pipeline testing requires a four-layer pyramid: unit tests for transformation logic, schema/contract tests, integration tests on representative samples, and runtime data quality monitoring in production.

**Why it matters**: "We rely only on dbt tests" is a senior-level red flag. A complete test strategy covers transformation correctness, schema compatibility, failure mode simulation, and production anomaly detection.

**Core Concepts**:
- **Unit tests**: Test pure transformation functions with synthetic data — fast, no I/O
- **Schema/contract tests**: Validate schema compatibility — column names, types, nullable, new columns
- **Integration tests**: Run pipeline on representative sample dataset against real (scaled-down) infrastructure
- **Property-based testing**: Use `hypothesis` to generate edge cases automatically
- **Failure mode tests**: Test late data, duplicates, schema drift, null injection, partial failures

**Deep Dive**:
```python
import pytest
import pandas as pd
import numpy as np
from unittest.mock import MagicMock, patch
from hypothesis import given, strategies as st

# Unit test — pure function, synthetic data, no I/O
def calculate_revenue_by_region(df: pd.DataFrame) -> pd.DataFrame:
    return df.groupby("region")["amount"].sum().reset_index()

class TestRevenueCalculation:
    def test_basic_aggregation(self):
        df = pd.DataFrame({
            "region": ["US", "US", "EU"],
            "amount": [100.0, 200.0, 150.0]
        })
        result = calculate_revenue_by_region(df)
        assert result.loc[result["region"] == "US", "amount"].values[0] == 300.0
        assert result.loc[result["region"] == "EU", "amount"].values[0] == 150.0

    def test_empty_dataframe(self):
        df = pd.DataFrame({"region": [], "amount": []})
        result = calculate_revenue_by_region(df)
        assert len(result) == 0

    def test_null_amounts_handled(self):
        df = pd.DataFrame({
            "region": ["US", "US"],
            "amount": [100.0, None]
        })
        result = calculate_revenue_by_region(df)
        # Should handle nulls gracefully (sum ignores NaN by default)
        assert result.loc[result["region"] == "US", "amount"].values[0] == 100.0

# Property-based test — hypothesis generates edge cases
@given(st.lists(
    st.fixed_dictionaries({
        "region": st.sampled_from(["US", "EU", "APAC"]),
        "amount": st.floats(min_value=0.01, max_value=1_000_000, allow_nan=False)
    }),
    min_size=1
))
def test_revenue_calculation_invariants(records):
    df = pd.DataFrame(records)
    result = calculate_revenue_by_region(df)
    # Invariant: total revenue must equal sum of input
    assert abs(result["amount"].sum() - df["amount"].sum()) < 0.001

# Schema contract test
def test_silver_orders_schema(spark):
    """Schema of silver.orders must match contract"""
    expected_columns = {
        "order_id": "bigint",
        "customer_id": "bigint",
        "amount": "decimal(18,2)",
        "status": "string",
        "order_ts": "timestamp"
    }
    actual_schema = {f.name: f.dataType.simpleString()
                     for f in spark.table("silver.orders").schema}
    for col, dtype in expected_columns.items():
        assert col in actual_schema, f"Missing column: {col}"
        assert actual_schema[col] == dtype, f"Column {col}: expected {dtype}, got {actual_schema[col]}"

# Failure mode test
def test_duplicate_handling():
    """Pipeline must deduplicate records with same order_id"""
    df = pd.DataFrame({
        "order_id": [1, 1, 2],  # duplicate order_id=1
        "amount": [100.0, 100.0, 200.0],
        "event_ts": ["2024-01-01", "2024-01-01 00:01:00", "2024-01-01"]
    })
    result = deduplicate_orders(df)
    assert len(result) == 2  # should have only 2 unique orders
    assert result["order_id"].is_unique

# Mock external dependencies for unit testing
def test_api_ingestion_handles_rate_limit():
    with patch("requests.get") as mock_get:
        mock_get.return_value.status_code = 429
        mock_get.return_value.headers = {"Retry-After": "1"}
        
        with pytest.raises(RateLimitExceeded):
            fetch_from_api("https://api.example.com/orders")
```

**Test Pyramid for Data Pipelines**:
```
Layer 4: Production monitoring (anomaly detection, SLA alerts)      ← runtime
Layer 3: Integration tests on sample data (real infra, small data)  ← pre-deploy
Layer 2: Contract/schema tests (column names, types, compatibility)  ← CI
Layer 1: Unit tests for transform logic (synthetic data, no I/O)    ← CI (fastest)

Time to run: L1 < 30s, L2 < 2min, L3 < 15min, L4 = continuous
```

**Best Practices**:
- Test failure modes explicitly: what happens with nulls, duplicates, late data, empty input?
- Use `hypothesis` for property-based testing — it finds edge cases your examples miss
- Mock external dependencies (DB, API, Spark) in unit tests — keep them fast and deterministic
- Schema contract tests should run in CI against the actual Delta/warehouse schema
- Production monitoring is the 4th layer of testing — alert on data anomalies, not just job failures

**Interview Answer** (4–6 lines):  
"Data pipeline testing is a four-layer pyramid: unit tests for pure transformation logic (fast, synthetic data, no I/O), schema contract tests (column names and types validated in CI), integration tests on representative sample data against real infrastructure, and production runtime monitoring for data anomalies. The critical gap most teams have is the failure mode layer — explicitly testing what happens with nulls, duplicates, late-arriving records, and schema drift. I also use `hypothesis` for property-based testing — it automatically generates edge cases that example-based tests miss. 'We have dbt tests' is one layer, not a complete testing strategy."

---

## 16. Error Handling, Retries & Idempotency

**One-liner**: Production data pipelines must distinguish retriable from non-retriable errors, implement exponential backoff for transient failures, and design all writes as idempotent — retries must never produce duplicates.

**Why it matters**: In distributed systems, partial failures are guaranteed. A pipeline that isn't idempotent will produce duplicates when retried. A pipeline that retries non-retriable errors wastes time. The combination of correct error classification + idempotent design is what makes pipelines production-safe.

**Core Concepts**:
- **Retriable errors**: Transient network failures, 5xx server errors, throttling (429), lock timeouts
- **Non-retriable errors**: Schema violations, authentication failures, business rule violations, 4xx client errors
- **Idempotency key**: A stable, deterministic key that identifies a specific write operation
- **Dead Letter Queue (DLQ)**: Route persistent failures to a separate location for investigation
- **At-least-once with idempotent sink**: The safe default — retries are safe because the sink deduplicates

**Deep Dive**:
```python
import time
import random
import logging
from enum import Enum
from typing import Optional, Callable, TypeVar

T = TypeVar('T')

class ErrorCategory(Enum):
    RETRIABLE = "retriable"
    NON_RETRIABLE = "non_retriable"

def classify_error(exc: Exception) -> ErrorCategory:
    """Classify errors to decide retry vs DLQ routing"""
    import requests
    
    if isinstance(exc, requests.HTTPError):
        if exc.response.status_code in (429, 500, 502, 503, 504):
            return ErrorCategory.RETRIABLE
        if exc.response.status_code in (400, 401, 403, 404, 422):
            return ErrorCategory.NON_RETRIABLE
    
    if isinstance(exc, (ConnectionError, TimeoutError, OSError)):
        return ErrorCategory.RETRIABLE
    
    if isinstance(exc, (ValueError, TypeError, KeyError)):
        return ErrorCategory.NON_RETRIABLE
    
    return ErrorCategory.RETRIABLE  # default: retry unknown errors

def retry_with_backoff(
    fn: Callable[[], T],
    max_attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    on_failure: Optional[Callable[[Exception], None]] = None
) -> T:
    """Execute fn with exponential backoff; raise on non-retriable or exhausted"""
    last_exc = None
    for attempt in range(1, max_attempts + 1):
        try:
            return fn()
        except Exception as e:
            category = classify_error(e)
            if category == ErrorCategory.NON_RETRIABLE:
                logging.error(f"Non-retriable error: {e}")
                if on_failure:
                    on_failure(e)
                raise
            last_exc = e
            if attempt < max_attempts:
                # Exponential backoff with jitter
                delay = min(base_delay * (2 ** (attempt - 1)) + random.uniform(0, 1), max_delay)
                logging.warning(f"Attempt {attempt}/{max_attempts} failed: {e}. Retry in {delay:.2f}s")
                time.sleep(delay)
    
    logging.error(f"All {max_attempts} attempts exhausted")
    if on_failure:
        on_failure(last_exc)
    raise last_exc

# Idempotent write pattern
def idempotent_write_to_delta(
    records: list[dict],
    partition_date: str,
    target_table: str
) -> int:
    """
    Idempotent: safe to call multiple times for same partition_date.
    Uses Delta's dynamic partition overwrite — rewrites only the target partition.
    """
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.getOrCreate()
    
    df = spark.createDataFrame(records)
    
    # Dynamic partition overwrite: replaces only this partition
    # Multiple runs → same result (last run wins, no duplicates)
    (df.write
        .format("delta")
        .mode("overwrite")
        .option("partitionOverwriteMode", "dynamic")
        .partitionBy("partition_date")
        .saveAsTable(target_table)
    )
    return df.count()

# DLQ routing for persistent failures
class PipelineDLQ:
    def __init__(self, dlq_path: str):
        self.dlq_path = dlq_path
        self._failures = []
    
    def add(self, record: dict, error: Exception, context: dict = None):
        self._failures.append({
            **record,
            "_dlq_error": str(error),
            "_dlq_error_type": type(error).__name__,
            "_dlq_timestamp": time.time(),
            "_dlq_context": context or {}
        })
    
    def flush(self):
        if self._failures:
            from pyspark.sql import SparkSession
            spark = SparkSession.builder.getOrCreate()
            df = spark.createDataFrame(self._failures)
            df.write.format("delta").mode("append").save(self.dlq_path)
            count = len(self._failures)
            self._failures.clear()
            logging.warning(f"Wrote {count} records to DLQ: {self.dlq_path}")
```

**Best Practices**:
- Classify errors before retrying — retrying a 401 or schema violation wastes time and hides the real problem
- Use jitter in backoff — pure exponential backoff causes thundering herd when many jobs fail simultaneously
- Design every write as idempotent: partition overwrite, MERGE with dedup key, or check-before-write
- Always have a DLQ — silent discard of failures makes debugging impossible
- Log the error category and attempt number — essential for post-mortem analysis

**Interview Answer** (4–6 lines):  
"Production pipelines need three things for reliable error handling: error classification (retriable vs non-retriable — never retry a 401 or schema violation), exponential backoff with jitter for transient failures (pure exponential backoff causes thundering herd), and idempotent writes so retries are safe. I treat idempotency as non-negotiable: use dynamic partition overwrite or MERGE with a deterministic business key so running the same task twice produces the same result. Persistent failures route to a DLQ with the error attached — silent discard is a debugging nightmare. The DLQ becomes the starting point for every data quality investigation."

---

## 17. Logging, Observability & Structured Output

**One-liner**: Data pipelines need structured JSON logging (not `print`), pipeline-level metrics (row counts, durations, error rates), and distributed tracing correlation IDs — so failures can be diagnosed from logs alone.

**Why it matters**: A pipeline that fails silently at 3am is only as debuggable as its logs. Unstructured `print()` statements can't be queried. Structured logging enables log aggregation, alerting, and root cause analysis.

**Core Concepts**:
- **Structured logging**: JSON-format logs with consistent fields — queryable in CloudWatch/Datadog/Elastic
- **`structlog`**: Best-in-class structured logging library for Python
- **Pipeline metrics**: Row counts in/out, duration, error count, DLQ count — emitted per pipeline run
- **Correlation ID**: Unique ID per pipeline run — trace all events back to a single run
- **Log levels**: DEBUG (verbose), INFO (normal flow), WARNING (handled issue), ERROR (failure requiring attention)

**Deep Dive**:
```python
import structlog
import uuid
import time
from contextlib import contextmanager
from typing import Any

# Configure structlog for JSON output
structlog.configure(
    processors=[
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
        structlog.processors.JSONRenderer(),
    ],
    logger_factory=structlog.stdlib.LoggerFactory(),
)

logger = structlog.get_logger()

class PipelineObservability:
    """Structured observability for data pipeline runs"""
    
    def __init__(self, pipeline_name: str, partition_date: str):
        self.run_id = str(uuid.uuid4())
        self.pipeline_name = pipeline_name
        self.partition_date = partition_date
        self.start_time = time.perf_counter()
        self.metrics: dict[str, Any] = {}
        
        # Bind context to all subsequent log calls
        self.log = logger.bind(
            run_id=self.run_id,
            pipeline=pipeline_name,
            partition_date=partition_date
        )
    
    def record_metric(self, name: str, value: Any):
        self.metrics[name] = value
        self.log.info("metric", metric_name=name, metric_value=value)
    
    @contextmanager
    def step(self, step_name: str):
        step_start = time.perf_counter()
        self.log.info("step_start", step=step_name)
        try:
            yield
            duration = time.perf_counter() - step_start
            self.log.info("step_complete", step=step_name, duration_sec=round(duration, 3))
        except Exception as e:
            duration = time.perf_counter() - step_start
            self.log.error("step_failed", step=step_name, duration_sec=round(duration, 3),
                          error=str(e), error_type=type(e).__name__)
            raise
    
    def finalize(self, status: str, rows_in: int = 0, rows_out: int = 0, dlq_count: int = 0):
        total_duration = time.perf_counter() - self.start_time
        self.log.info(
            "pipeline_complete",
            status=status,
            duration_sec=round(total_duration, 3),
            rows_input=rows_in,
            rows_output=rows_out,
            rows_dlq=dlq_count,
            metrics=self.metrics
        )

# Usage
def run_silver_orders(partition_date: str):
    obs = PipelineObservability("silver_orders", partition_date)
    
    try:
        with obs.step("read_bronze"):
            bronze_df = read_bronze_orders(partition_date)
            obs.record_metric("bronze_row_count", bronze_df.count())
        
        with obs.step("deduplicate"):
            deduped = deduplicate(bronze_df)
            obs.record_metric("deduped_row_count", deduped.count())
        
        with obs.step("write_silver"):
            write_count = write_silver(deduped, partition_date)
            obs.record_metric("silver_row_count", write_count)
        
        obs.finalize("success", rows_in=bronze_df.count(), rows_out=write_count)
    
    except Exception as e:
        obs.finalize("failure")
        raise

# Resulting structured log output (JSON):
# {"event": "step_complete", "step": "read_bronze", "duration_sec": 12.4,
#  "run_id": "abc-123", "pipeline": "silver_orders", "partition_date": "2024-01-15",
#  "timestamp": "2024-01-15T06:00:12Z", "level": "info"}
```

**Best Practices**:
- Use `structlog` or `python-json-logger` — never `print()` in production
- Bind `run_id`, `pipeline_name`, and `partition_date` to the logger at start — every subsequent message inherits context
- Log row counts at every major step — data volume anomalies are often the first sign of upstream issues
- Emit metrics to your monitoring system (DataDog, CloudWatch) — don't rely on log parsing alone
- Use correlation IDs that can be searched across all systems (Spark UI, warehouse query history, pipeline logs)

**Interview Answer** (4–6 lines):  
"Production pipeline observability needs three things: structured JSON logging with consistent fields so logs are queryable in aggregation systems, pipeline-level metrics (row counts in/out, step durations, error rates) emitted each run, and a correlation ID bound to every log message so you can trace a single run across Spark UI, warehouse query history, and application logs. I use `structlog` which lets me bind `run_id` and `pipeline_name` to the logger once, and every subsequent message inherits that context automatically. `print()` statements are debuggable locally but completely useless in production log aggregation systems."

---

## 18. Python + Spark Integration Patterns

**One-liner**: In PySpark, Python UDFs serialize data through the JVM-Python boundary — use built-in Spark functions and pandas_udf (Apache Arrow) instead to stay in the Photon/vectorized execution path.

**Why it matters**: The performance difference between a Python UDF and a pandas_udf is 10–50×. The difference between pandas_udf and a built-in Spark function is another 2–5×. Knowing which to use and when determines whether a Spark job runs in minutes or hours.

**Core Concepts**:
- **Python UDF (`@udf`)**: Serializes row → Python process → deserialize result. Slowest.
- **Pandas UDF (`@pandas_udf`)**: Uses Apache Arrow for zero-copy batch transfer. Much faster.
- **Built-in SQL functions**: `F.col()`, `F.when()`, `F.regexp_extract()` etc. — JVM-native, Photon-compatible. Fastest.
- **`foreachBatch`**: Apply arbitrary Pandas/Python logic per micro-batch in Structured Streaming
- **`toPandas()`**: Collects entire Spark DataFrame to driver — only for small results

**Deep Dive**:
```python
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType
import pandas as pd

# HIERARCHY: built-ins > pandas_udf > @udf (Python UDF)

# TIER 1: Built-in SQL functions — Photon-compatible, fastest
df_tier1 = df.withColumn(
    "discount",
    F.when(F.col("tier") == "premium", F.col("amount") * 0.1).otherwise(F.lit(0.0))
).withColumn(
    "domain",
    F.regexp_extract(F.col("email"), r"@(.+)$", 1)
)

# TIER 2: pandas_udf — Apache Arrow batch transfer, 10-50x faster than Python UDF
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import DoubleType

@pandas_udf(DoubleType())
def calculate_score_vectorized(amount_series: pd.Series, tier_series: pd.Series) -> pd.Series:
    """Vectorized business logic using pandas — operates on entire column at once"""
    base_score = amount_series / 100.0
    premium_bonus = (tier_series == "premium").astype(float) * 50.0
    return (base_score + premium_bonus).clip(0, 1000)

df_tier2 = df.withColumn(
    "score",
    calculate_score_vectorized(F.col("amount"), F.col("tier"))
)

# TIER 3: Python UDF — only when no other option exists
from pyspark.sql.types import StringType

@F.udf(StringType())
def extract_country_code(phone: str) -> str:
    """Complex regex not expressible in Spark SQL"""
    if not phone:
        return None
    # Complex parsing logic that has no Spark equivalent
    import phonenumbers
    try:
        parsed = phonenumbers.parse(phone, None)
        return phonenumbers.region_code_for_number(parsed)
    except:
        return None

# foreachBatch — apply complex Pandas logic per streaming micro-batch
def process_batch(pandas_df: pd.DataFrame, batch_id: int) -> None:
    """Complex ML scoring using pandas — applied per Spark streaming micro-batch"""
    import mlflow.pyfunc
    
    # Load model once (cached between batches in the same process)
    model = mlflow.pyfunc.load_model("models:/churn_model@champion")
    
    # Score with pandas — avoids serialization overhead of UDF
    feature_cols = ["recency", "frequency", "monetary"]
    pandas_df["churn_score"] = model.predict(pandas_df[feature_cols])
    
    # Write back to Spark via createDataFrame
    spark = SparkSession.builder.getOrCreate()
    result_df = spark.createDataFrame(pandas_df)
    result_df.write.format("delta").mode("append").saveAsTable("silver.churn_scores")

stream = (spark.readStream.table("silver.events")
    .writeStream
    .foreachBatch(process_batch)
    .option("checkpointLocation", "s3://chk/churn_scores")
    .trigger(processingTime="5 minutes")
    .start()
)

# toPandas() — only for small results (driver memory)
# Good: aggregate result (thousands of rows)
summary_pdf = (df.groupBy("region")
    .agg(F.sum("amount").alias("total"))
    .toPandas()  # small result — safe
)

# BAD: collecting large tables
all_orders_pdf = df.toPandas()  # OOM if table is large!
```

**UDF Performance Hierarchy**:
```
Built-in functions:    1×   baseline (Photon-native, vectorized, JVM)
pandas_udf (Arrow):   2–5× slower than built-ins  
Python UDF (@udf):    10–100× slower (row-by-row serialization)
collect() + Pandas:   Infinity× (pulls everything to driver)
```

**Best Practices**:
- Always check if a built-in Spark/SQL function exists before writing a UDF
- Use `pandas_udf` for complex vectorizable logic that has no Spark equivalent
- Python `@udf` only as last resort — document why no built-in works
- Never call `toPandas()` on large tables — only on aggregate results
- Cache model objects in `foreachBatch` functions to avoid repeated deserialization

**Interview Answer** (4–6 lines):  
"PySpark UDF performance follows a clear hierarchy: built-in SQL functions (Photon-native, fastest) → pandas_udf with Apache Arrow batch transfer (10× faster than row UDFs) → Python `@udf` (slowest — serializes each row through the JVM-Python boundary). The practical rule: always check if a built-in `F.col()` expression or SQL function can replace the UDF. For complex ML scoring or custom business logic, `pandas_udf` keeps the Arrow batch transfer path. The `foreachBatch` pattern is for applying arbitrary Pandas logic per streaming micro-batch — it's the right escape hatch for streaming CDC MERGE patterns."

---

## 19. Modern Python Tools for DE (Polars, Arrow, DuckDB)

**One-liner**: Polars, Apache Arrow, and DuckDB are the three modern Python tools that fill the performance gap between single-node Pandas and distributed Spark — each is 10–100× faster than equivalent Pandas code for medium-scale workloads.

**Why it matters**: "Pandas is slow but Spark is too much overhead for this dataset" is a common gap. These tools fill it: Polars for in-memory transforms on single nodes, Arrow for zero-copy data interchange, DuckDB for SQL analytics on Parquet/Delta files.

**Core Concepts**:
- **Polars**: Rust-based DataFrame library with lazy evaluation, multi-threading, and Arrow columnar memory. Faster than Pandas for most workloads.
- **Apache Arrow**: In-memory columnar format — zero-copy data interchange between Pandas, Spark, DuckDB, and cloud services
- **DuckDB**: In-process SQL analytics engine — query Parquet, Arrow, Pandas, and S3 files directly with SQL, no server required
- **`polars.LazyFrame`**: Deferred execution with query optimization — similar to Spark's lazy evaluation

**Deep Dive**:
```python
# POLARS — 10-50x faster than Pandas for typical DE workloads
import polars as pl

# Lazy execution with query optimization (like Spark's logical plan)
result = (
    pl.scan_parquet("s3://bucket/orders/*.parquet")   # lazy scan
    .filter(pl.col("amount") > 100)                   # predicate pushdown
    .filter(pl.col("status") == "complete")
    .group_by(["region", "customer_tier"])
    .agg([
        pl.sum("amount").alias("total_revenue"),
        pl.count("order_id").alias("order_count"),
        pl.mean("amount").alias("avg_order"),
    ])
    .sort("total_revenue", descending=True)
    .collect()  # execute all at once
)

# Polars vs Pandas benchmark (1M rows):
# pandas apply:  12.4s
# pandas vectorized: 0.08s
# polars:  0.02s  (multi-threaded by default)

# DUCKDB — SQL analytics on files without a server
import duckdb

# Query Parquet files directly with SQL
conn = duckdb.connect()
result = conn.execute("""
    SELECT 
        region,
        DATE_TRUNC('month', order_ts) AS order_month,
        SUM(amount) AS revenue,
        COUNT(*) AS orders
    FROM read_parquet('s3://bucket/orders/*.parquet')
    WHERE order_ts >= '2024-01-01'
      AND status = 'complete'
    GROUP BY region, order_month
    ORDER BY order_month, revenue DESC
""").df()  # returns pandas DataFrame

# Query Delta tables directly
result = conn.execute("""
    SELECT * FROM delta_scan('s3://bucket/delta/orders')
    WHERE partition_date = '2024-01-15'
""").df()

# Zero-copy Pandas integration via Arrow
pandas_df = result  # DuckDB returns pandas DataFrames
arrow_table = conn.execute("SELECT * FROM result").arrow()  # Apache Arrow format

# APACHE ARROW — zero-copy data interchange
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.dataset as ds

# Read partitioned Parquet as Arrow dataset (lazy, predicate pushdown)
dataset = ds.dataset("s3://bucket/orders/", format="parquet")
filtered = dataset.scanner(
    filter=ds.field("region") == "US",
    columns=["order_id", "amount", "order_ts"]
).to_table()

# Zero-copy conversion to Pandas (no data copying)
pandas_df = filtered.to_pandas()

# Write back to Parquet with compression
pq.write_table(
    pa.Table.from_pandas(pandas_df),
    "output.parquet",
    compression="zstd",
    row_group_size=100_000
)
```

**When to Use Each**:
```
Dataset Size  | Tool         | When
─────────────────────────────────────────────────────────────────
< 1M rows     | Pandas       | Simple transforms, familiar API
1M - 100M rows| Polars       | Complex transforms, speed matters
1M - 100M rows| DuckDB       | SQL-first analytics on files
100M+ rows    | Spark        | Distributed, cluster-scale
Any size      | Arrow        | Data interchange between tools
```

**Best Practices**:
- Use `polars.LazyFrame` (not `DataFrame`) for multi-step transforms — enables query optimization
- DuckDB is excellent for ad-hoc analysis of Parquet/Delta files — faster than Spark for single-node queries
- Arrow is the best interchange format — zero-copy between DuckDB, Polars, Pandas, and Spark
- Polars is not a Spark replacement — it's single-node (though very fast on large machines)

**Interview Answer** (4–6 lines):  
"Polars, Arrow, and DuckDB fill the gap between Pandas (single-threaded, moderate scale) and Spark (distributed but operational overhead). Polars is a Rust-backed DataFrame library with lazy evaluation and automatic multi-threading — 10–50× faster than Pandas for typical transforms. DuckDB is an in-process SQL engine that queries Parquet and Delta files directly with no server — ideal for analytics workloads that don't need distributed compute. Apache Arrow is the zero-copy columnar interchange format that connects all these tools. I reach for Polars when a single machine can handle the data but Pandas is too slow; DuckDB when I want SQL syntax on files; and Spark only when data exceeds single-machine memory."

---

## 20. Python Anti-Patterns & Interview Framework

**One-liner**: Senior Python DE answers start with workload classification and trade-offs, not language features — the anti-patterns section is the fastest way to demonstrate principal-level thinking.

**Why it matters**: Junior candidates recite Python features. Senior candidates explain when Python is and isn't the right choice, identify performance anti-patterns before they're asked, and frame every design decision around trade-offs.

**Top Anti-Patterns with Corrections**:

| Anti-Pattern | Symptom | Senior Fix |
|-------------|---------|-----------|
| Python for distributed compute | Pandas job OOMs or takes hours | Push to Spark/SQL |
| `apply(axis=1)` everywhere | Slow Pandas transforms | `np.where`, vectorized ops |
| Mutable default arguments | Silent state bugs | `def fn(x=None): x = x or []` |
| No retry logic | Pipeline fails permanently on transient errors | Retry decorator + backoff |
| `print()` for logging | Unqueryable log output | structlog JSON logging |
| `toPandas()` on large tables | Driver OOM | Only collect aggregates |
| Python UDFs in Spark hot paths | 100× slower than built-ins | Built-in functions or pandas_udf |
| No idempotency | Duplicate data on retry | Dynamic partition overwrite / MERGE |
| Silent error discard | Data corruption hidden | DLQ routing for all failures |
| Sequential API calls | 100× slower than concurrent | ThreadPoolExecutor / asyncio |
| No type hints in platform code | Undiscoverable interfaces, runtime bugs | Protocol + TypedDict + mypy |
| Heavy logic in Airflow operators | Untestable, unscalable orchestration | Thin operators, push to engines |

**The Senior Python DE Interview Framework**:

```
When asked a Python question, answer in this order:

1. WORKLOAD CLASSIFICATION
   "Is this orchestration/control-plane, I/O-bound processing,
    CPU-bound compute, or analytical transformation?"

2. ENGINE CHOICE
   "Should this run in Python at all, or should it be pushed to SQL/Spark?"

3. CONCURRENCY MODEL (if parallel)
   "Threading for I/O, multiprocessing for CPU, asyncio for high-fanout I/O"

4. SAFETY PROPERTIES
   "Is it idempotent? What happens on retry? How are errors classified?"

5. OBSERVABILITY
   "Structured logging with correlation ID, metrics emitted, DLQ for failures"

6. TRADE-OFFS
   "Pandas vs Polars vs DuckDB vs Spark for this dataset size"
```

**5-Minute Pre-Interview Python Revision**:
```
POSITIONING:  Control plane, not compute engine. Push heavy work to SQL/Spark.

CONCURRENCY:  Threading=I/O, Multiprocessing=CPU, Asyncio=high-fanout I/O
              GIL only blocks CPU-bound threading

GENERATORS:   Lazy evaluation = constant memory for large datasets

PERFORMANCE:  Profile first. np.where > vectorized > apply(axis=1). N+1=bad.
              Pandas: set dtypes, concat-once, never apply(axis=1)
              Polars: 10-50x faster, lazy eval, multi-threaded
              DuckDB: SQL on Parquet files, no server

CONTRACTS:    Protocol for interfaces. Pydantic at boundaries. TypedDict for schemas.

RELIABILITY:  Classify errors (retriable vs not). Exponential backoff with jitter.
              Idempotent writes. DLQ for persistent failures.

OBSERVABILITY: structlog JSON. Correlation IDs. Row count metrics. Never print().
```

**Strong Interview Phrases**:
```
"My first question is whether this compute belongs in Python at all
 or should be pushed to the SQL engine."

"I distinguish retriable from non-retriable errors before deciding
 on retry strategy."

"Every pipeline write should be idempotent — retries must never
 produce duplicates."

"Python is the right control plane; Spark/SQL is the right compute plane."

"I profile before I optimize — most Python performance problems are
 architectural, not code-level."
```

**Best Practices**:
- Position Python correctly: orchestration + ecosystem glue, not compute engine
- Name failure modes proactively: "and here's what happens when this fails at 3am"
- Mention observability without being asked — it's what separates production code from demos
- Use trade-off language: "I'd choose X over Y because Z is the main constraint here"

**Interview Answer** (4–6 lines):  
"When I answer Python questions in senior DE interviews, I start by classifying the workload: is this orchestration (Python is right), I/O-bound processing (threading or asyncio), CPU-bound compute (push to Spark/SQL or multiprocessing), or analytical transformation (depends on data size — Pandas/Polars/DuckDB/Spark). Then I address safety: is it idempotent, how are errors classified, where do failures route. The anti-patterns that most often signal junior thinking are: Python UDFs in Spark hot paths instead of built-in functions, `apply(axis=1)` instead of vectorized operations, `print()` instead of structured logging, and no retry/idempotency design. Getting these right, even without being asked, demonstrates principal-level thinking."

---

## Quick Reference — Python DE Decision Matrix

| Question | Answer |
|----------|--------|
| Heavy CPU compute? | Push to Spark or SQL |
| I/O-bound parallelism? | ThreadPoolExecutor or asyncio |
| CPU-bound Python? | ProcessPoolExecutor |
| 1000 concurrent API calls? | asyncio + Semaphore |
| > 5M rows, single node? | Polars or DuckDB |
| SQL analytics on Parquet? | DuckDB |
| Schema validation at ingestion? | Pydantic BaseModel |
| Immutable config objects? | frozen=True dataclass |
| Cross-cutting concerns (retry, timing)? | Decorators + @wraps |
| Large file processing? | Generators, not list comprehension |
| Concurrent writes idempotent? | Partition overwrite or MERGE |
| Persistent failures? | DLQ, not silent discard |

---
*Master document: 12_python_master.md | 20 topics | Senior/Architect/Staff level*  
*Part of DE Master Reference Series: docs 01–19 in `/Users/shiva/02_Personal/Preperation/DE_Master_Docs/`*
