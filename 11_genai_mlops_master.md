# GenAI & MLOps for Data Engineers — Master Reference
> Senior/Architect Level | Interview + Real-World Ready | Single Source of Truth

**Domains Covered:** GenAI Architecture, Vector Databases, RAG, Embeddings, Feature Stores, MLOps, Model Monitoring, LLMOps, AI-Assisted Data Engineering

---

## Table of Contents

1. [GenAI for Data Engineers — Role & Architecture](#1-genai-for-data-engineers)
2. [Vector Databases](#2-vector-databases)
3. [Embeddings & Embedding Pipelines](#3-embeddings--embedding-pipelines)
4. [RAG Architecture (Retrieval-Augmented Generation)](#4-rag-architecture)
5. [Feature Engineering for ML](#5-feature-engineering-for-ml)
6. [Feature Store Architecture](#6-feature-store-architecture)
7. [MLOps Pipeline Design](#7-mlops-pipeline-design)
8. [ML Data Pipeline Best Practices](#8-ml-data-pipeline-best-practices)
9. [Model Monitoring & Data Drift Detection](#9-model-monitoring--data-drift-detection)
10. [LLMOps — Operationalizing LLMs](#10-llmops--operationalizing-llms)
11. [GenAI Use Cases for Data Engineering](#11-genai-use-cases-for-data-engineering)
12. [Scalable Training Data Pipelines](#12-scalable-training-data-pipelines)

---

## 1. GenAI for Data Engineers

**One-liner:**
Data engineers don't train LLMs — they build the data infrastructure that makes AI systems reliable, fresh, governable, and production-grade.

**Why it matters:**
GenAI systems are fundamentally data problems. RAG quality degrades with bad chunking. Models hallucinate when retrieval fails. Inference latency blows up when pipelines aren't optimized. The Data Engineer owns the knowledge layer, ingestion, indexing, freshness, ACLs, and observability — the components that determine whether the AI product works in production, not just in a demo.

**Core Concepts:**
- DE owns: ingestion, chunking, embedding pipelines, vector index management, feature stores, training data, prediction logging, feedback loops
- DE does NOT own: model architecture, training loops, hyperparameter tuning, model evaluation math
- The three-plane model: **knowledge plane** (documents, embeddings, index), **reasoning plane** (LLM + tool orchestration), **control plane** (policies, evals, monitoring, routing)
- GenAI applications are stochastic distributed systems — they need circuit breakers, retries, backpressure, observability, and graceful degradation
- Treat prompts, retrieval configs, embedding models, and eval datasets as versioned artifacts, not ad-hoc settings

**Deep Dive:**
- **System layers** a Data Engineer builds for AI:
  - *Source layer*: data lake, warehouses, Confluence, SharePoint, APIs, databases
  - *Ingestion layer*: batch + incremental sync, dedup, lineage, ACL propagation
  - *Understanding layer*: parsing, OCR, chunking, metadata enrichment, table extraction
  - *Knowledge access layer*: vector DB, BM25 index, hybrid search, graph lookup, embedding cache
  - *Reasoning layer*: prompt assembly, model routing, tool orchestration (built by AI/ML engineers, DE provides the data contracts)
  - *Control layer*: guardrails, rate limiting, schema validation, retry policy
  - *Measurement layer*: retrieval hit rate, hallucination audits, cost-per-task, p95 latency
- Key insight: **RAG quality is mostly a data engineering problem** — chunking strategy, metadata quality, document freshness, ACL propagation, deduplication, and re-indexing discipline determine 80% of system quality
- Design principle: prefer **deterministic pipelines around stochastic models** — the model's nondeterminism is bounded by how well you constrain its inputs and outputs

**Example / Use Case:**
A financial services company builds an internal document Q&A system over 100K regulatory documents. The DE team owns: incremental ingestion from SharePoint (event-driven on file change), section-aware chunking (preserving table/policy block boundaries), metadata tagging (document type, region, regulatory body, effective date), ACL propagation (user's group membership → allowed document scope), hybrid vector+BM25 index in OpenSearch, and freshness monitoring (alert if any document category is >7 days stale). The AI engineer builds the prompt + model layer on top of this foundation.

**Best Practices:**
- Separate knowledge plane from reasoning plane in architecture — changes to one shouldn't break the other
- Build incremental indexing, not full rebuilds — document corpora change daily; rebuild costs add up
- Propagate ACLs at retrieval time, not just at ingestion — users shouldn't retrieve documents they don't have access to
- Log every retrieval query, retrieved chunks, and final answer for offline evaluation
- Cache: embedding cache (for unchanged chunks), retrieval cache (for repeated queries), response cache (for low-risk repeated questions with TTL)
- Design for abstention — "I don't have enough information" is a valid, safe answer

**Common Mistakes / Interview Traps:**
- Saying "we'll put everything in the prompt" — irrelevant context degrades answer quality and inflates cost
- Treating vector search as sufficient — hybrid retrieval + reranking almost always wins in enterprise
- Ignoring ACL propagation — a critical security failure in multi-tenant systems
- Focusing only on model choice, not data pipeline quality — interviewers at senior level expect DE-angle thinking
- No mention of evals, observability, or rollback strategy

**Interview Answer (Concise):**
As a Data Engineer in a GenAI system, my responsibility is the knowledge and data plane — not the model. I own the ingestion pipelines, chunking strategy, vector index management, metadata and ACL propagation, embedding freshness, and observability. I separate the knowledge plane (documents, embeddings, indexes) from the reasoning plane (LLM orchestration) so each can evolve independently. In my experience, most RAG failures trace back to data engineering problems — bad chunking, stale retrieval, missing metadata filters — not to the model itself. I treat prompts, retrieval configs, and eval datasets as versioned production artifacts.

---

## 2. Vector Databases

**One-liner:**
A vector database stores high-dimensional embedding vectors and enables fast approximate nearest-neighbor (ANN) search for semantic similarity retrieval.

**Why it matters:**
Semantic search is the retrieval backbone of RAG systems, recommendation engines, duplicate detection, and similarity matching. Traditional databases using exact SQL can't efficiently find "semantically similar" content. Vector DBs solve this by indexing vectors with ANN algorithms (HNSW, IVF) that trade a small amount of recall for orders-of-magnitude speedup in retrieval.

**Core Concepts:**
- **Vector**: a dense numerical representation of text, images, audio, or any data — produced by embedding models
- **ANN (Approximate Nearest Neighbor)**: finds vectors closest to a query vector without exhaustive search
- **Distance metrics**: cosine similarity (angle between vectors), dot product (magnitude + angle), Euclidean distance (L2)
- **Metadata filtering**: filter candidates by structured attributes (tenant, date, category) before or after vector search
- **Hybrid search**: combining dense vector search with sparse keyword search (BM25) for better enterprise recall
- Major options: Pinecone (managed, simple), Weaviate (open-source, hybrid native), Chroma (local/lightweight), Qdrant (Rust-based, high performance), pgvector (Postgres extension), OpenSearch/Elasticsearch with vector plugin

**Deep Dive:**
- **HNSW (Hierarchical Navigable Small World)**: graph-based ANN index; builds a multi-layer graph where each node connects to neighbors; queries traverse from coarse top layers to fine bottom layers; tuning knobs: `M` (edges per node, controls graph density) and `efSearch` (search beam width, controls recall vs latency trade-off); best for: low-latency serving with high recall
- **IVF (Inverted File Index)**: clusters vectors into `nlist` Voronoi cells using k-means; at query time, probes `nprobe` closest cells; more scalable for very large indexes at the cost of indexing time; best for: bulk search over billions of vectors
- **Flat index**: exact brute-force search; perfect recall; viable only for small corpora (<1M vectors)
- **Filtering strategies**: pre-filtering (filter before ANN — reduces candidate pool, hurts recall); post-filtering (ANN then filter — better recall, may return fewer than k results); in-filter (Weaviate/Pinecone approach — integrates filters into graph traversal)
- **Multi-tenancy**: per-tenant namespaces/indexes vs. shared index with metadata filters; per-tenant is stronger isolation but higher ops cost; metadata filters scale better but require careful ACL discipline

**Example / Use Case:**
A support ticketing platform uses Weaviate for semantic search over 5M support tickets. Each ticket is chunked into problem description + resolution. Metadata: `tenant_id`, `product`, `severity`, `created_at`. At query time: (1) embed the incoming support request, (2) apply metadata filter (`tenant_id = X`, `product = Y`), (3) hybrid search (dense + BM25 for ticket IDs and error codes), (4) rerank top 20 by cross-encoder, (5) return top 5 for RAG context injection.

**Best Practices:**
- Always use metadata filters to scope retrieval — pure ANN without filters produces noisy, cross-tenant, stale results
- Use hybrid retrieval (dense + sparse) as the default for enterprise search — BM25 catches exact identifiers and codes that embedding models often miss
- Add a reranker (cross-encoder) after first-stage retrieval — single biggest quality improvement after basic ANN
- Cache embeddings for unchanged documents — re-embedding is expensive; track document hashes
- Tune HNSW `efSearch` and `M` for your latency/recall curve — don't use defaults in production
- Benchmark recall@k separately from latency — don't sacrifice recall for marginal latency gains

**Common Mistakes / Interview Traps:**
- Choosing a vector DB based on hype rather than filter support, hybrid capability, multi-tenancy, and operational maturity
- No metadata filtering — returns documents from wrong tenants or stale time periods
- Using vector search alone without reranking — first-stage ANN is noisy; reranking is usually required for production quality
- Assuming cosine similarity always works — for some domains (code, structured data), dot product or specialized embeddings perform better
- Ignoring index rebuild strategy for updated/deleted documents — stale vectors degrade quality over time

**Interview Answer (Concise):**
A vector database indexes high-dimensional embeddings using ANN algorithms like HNSW to enable fast semantic similarity search. The key design decisions I'd make are: choosing HNSW over IVF for low-latency serving, enabling hybrid retrieval (dense + BM25) since pure vector search misses exact-match queries on identifiers, implementing metadata filters for tenant and ACL scope, and adding a cross-encoder reranker before prompt assembly. For multi-tenant systems, I'd evaluate per-tenant namespaces versus a shared index with filter-based isolation based on scale and compliance requirements. I treat the vector index like a database — it needs incremental updates, TTLs for stale documents, and a refresh strategy tied to source document changes.

---

## 3. Embeddings & Embedding Pipelines

**One-liner:**
Embeddings are dense vector representations that encode semantic meaning — producing them at scale reliably requires a pipeline, not just a model call.

**Why it matters:**
The quality of every downstream RAG, semantic search, or recommendation system is directly determined by embedding quality. Chunking strategy, model choice, metadata enrichment, and refresh discipline each compound into the final retrieval performance. Bad embeddings produce irretrievable knowledge; good embedding pipelines are the foundation of trustworthy AI systems.

**Core Concepts:**
- **Embedding model**: transforms text → fixed-length dense vector; examples: OpenAI `text-embedding-3-small/large`, Cohere Embed, Google `text-embedding-004`, open-source: `BAAI/bge-m3`, `sentence-transformers`
- **Chunking**: splitting documents into retrievable units; strategy critically affects recall and coherence
- **Metadata enrichment**: attaching structured attributes (source, date, category, ACL, section type) to chunks for filtering
- **Embedding cache**: storing embeddings keyed by content hash to avoid redundant re-embedding
- **Incremental indexing**: only re-embed changed documents, not the entire corpus

**Deep Dive:**
- **Chunking strategies**:
  - *Fixed-size*: split every N tokens; simple but breaks sentences and semantic units mid-thought
  - *Sentence/paragraph-aware*: split at natural language boundaries; better coherence, variable chunk size
  - *Section-aware*: split at H1/H2/H3 headers; preserves document structure; best for structured corpora (wikis, docs, policies)
  - *Parent-child*: index small chunks (for precision), store large parent chunks (for context); retrieve small, expand to parent before prompt injection
  - *Semantic chunking*: embed each sentence, cluster by semantic similarity, merge similar adjacent sentences — highest quality, highest cost
- **Overlap**: adding N-token overlap between chunks prevents context loss at boundaries; 10-20% overlap is a common default
- **Embedding pipeline steps**:
  1. Fetch changed documents from source (CDC or polling)
  2. Parse (PDF, HTML, Markdown extraction; OCR if needed)
  3. Clean (remove boilerplate headers/footers, deduplicate near-identical content)
  4. Chunk (apply strategy, compute overlap)
  5. Enrich with metadata (source URL, section, category, updated_at, ACL)
  6. Hash content → check embedding cache (skip if unchanged)
  7. Batch embed (call embedding API in batches of 100-500 for throughput)
  8. Upsert to vector index (update existing, insert new, mark deleted as tombstoned)
- **Dimension reduction**: some models produce 3072-dim vectors; dimensionality reduction (PCA, Matryoshka embeddings) reduces storage/latency at small recall cost

**Example / Use Case:**
A legal tech company indexes 2M legal documents (PDFs). Pipeline: (1) Airflow DAG runs every hour, queries S3 event log for new/modified PDFs, (2) Apache Tika extracts text, (3) section-aware chunker splits by legal section headers (Article, Section, Clause), (4) chunks enriched with `doc_id`, `jurisdiction`, `practice_area`, `effective_date`, `client_acl_group`, (5) content hash checked against Redis cache — 60% cache hit rate in steady state, (6) remaining chunks batched to OpenAI embedding API (100 chunks/batch), (7) upserted to Pinecone with namespace per client. Full pipeline processes 50K new/updated documents per hour on 4 Airflow workers.

**Best Practices:**
- Match chunking strategy to document type — legal/policy documents benefit from section-aware chunking; conversational data from sentence chunking; code from function-level chunking
- Always enrich with metadata at chunking time — retrofitting metadata after indexing is painful
- Cache embeddings by content hash — for most corpora, 50-80% of documents don't change between runs
- Use batch embedding APIs — sequential single-chunk calls are 10-50x slower
- Store raw chunks alongside embeddings — you'll need them for reranking, debugging, and prompt injection
- Test embedding quality with domain-specific retrieval benchmarks before committing to a model — benchmark != production performance

**Common Mistakes / Interview Traps:**
- Using default chunking (fixed 512 tokens) without considering document structure — destroys semantic coherence
- Not handling document updates — reindexing the whole corpus nightly is wasteful; implement incremental updates with CDC or event-based triggers
- Embedding the question differently than documents — question and document embeddings must be compatible (same model, same preprocessing)
- No deduplication — near-duplicate chunks inflate the index and confuse retrieval
- Treating embedding model choice as the primary variable — chunking and metadata quality usually matter more

**Interview Answer (Concise):**
Embedding pipelines are more than model calls — they're production data pipelines with CDC ingestion, document parsing, chunking strategy selection, metadata enrichment, embedding caching, batch API calls, and incremental upsert to the vector index. The chunking strategy I choose depends on document type: section-aware for structured docs, sentence-level for conversational data, parent-child when I need both retrieval precision and contextual coherence. I cache embeddings by content hash to avoid redundant re-embedding — typically 50-70% cache hit rates in steady-state corpora. The most underappreciated variable is metadata enrichment at chunk time, because filtering precision depends entirely on having accurate, consistent metadata at retrieval time.

---

## 4. RAG Architecture

**One-liner:**
RAG (Retrieval-Augmented Generation) grounds LLM responses in retrieved evidence from a private knowledge base, dramatically reducing hallucination and enabling responses about private, fresh, or proprietary data.

**Why it matters:**
LLMs have a training cutoff, no access to private data, and hallucinate when they lack knowledge. RAG solves this by retrieving relevant documents at query time and injecting them into the prompt as context. For enterprise use cases — internal knowledge bases, support systems, document Q&A, policy assistants — RAG is the dominant architectural pattern. The Data Engineer's role is to ensure the retrieval layer is high-quality, fresh, and secure.

**Core Concepts:**
- **Naive RAG**: embed query → ANN search → inject top-k chunks into prompt → generate answer; simple but often insufficient for enterprise quality
- **Advanced RAG**: adds query rewriting, hybrid retrieval, reranking, context compression, and structured output validation
- **Modular RAG**: composable components (retrievers, rerankers, filters, generators) that can be swapped independently
- **RAG vs Fine-tuning**: RAG for changing/private knowledge with citation support; fine-tuning for stable behavioral patterns (tone, output format, domain-specific reasoning style)
- **RAG vs Long context**: RAG is cheaper, more targeted, and fresher; long context is simpler but noisier and more expensive

**Deep Dive:**
- **Query rewriting**: transform user query before retrieval — normalize, expand acronyms, generate multiple sub-queries, extract entities; improves recall for vague or conversational queries
- **Retrieval pipeline**:
  1. Query normalization and intent detection
  2. Dense retrieval (embedding similarity) — top-K candidates
  3. Sparse retrieval (BM25) — top-K candidates for exact-match signals
  4. Hybrid merge (Reciprocal Rank Fusion or weighted score combination)
  5. Metadata filters (tenant, date, ACL, domain)
  6. Reranking (cross-encoder model scores query-chunk relevance; most accurate but slower)
  7. Context compression (extract only salient spans to fit token budget)
  8. Prompt assembly (instructions + compressed context + output schema)
- **Reranking**: a cross-encoder model reads (query, chunk) pairs together and scores relevance more accurately than embedding similarity alone; typical setup: retrieve top-40 with ANN, rerank to top-5 before prompt injection
- **Guardrails**: schema validation of output (JSON schema / function calling), groundedness check (does the answer cite retrieved chunks?), citation enforcement, PII redaction, refusal logic for low-confidence or out-of-scope queries
- **Freshness**: incremental ingestion pipeline triggers re-embedding on document change; TTL on vector entries for deleted documents; staleness monitoring and alerting

**Example / Use Case:**
Enterprise HR assistant: employee queries natural language question about PTO policy. Pipeline: (1) query rewriting extracts "PTO", "accrual", "rollover" as expanded terms, (2) hybrid search over policy documents (dense + BM25 on policy IDs and codes), (3) metadata filter: `country = user.country`, `policy_version = latest`, (4) top-40 chunks reranked by cross-encoder, (5) top-5 passed to prompt with citation requirement, (6) output schema enforces `{answer, citations, confidence, disclaimer}`, (7) groundedness check verifies answer references retrieved chunks, (8) full trace logged to observability platform with retrieval_hit_rate, latency_p95, and answer_quality signals.

**Best Practices:**
- Treat retrieval quality as the primary lever — most production RAG failures are retrieval failures, not generation failures
- Use hybrid retrieval as the default for enterprise — BM25 captures policy codes, product names, and IDs that semantic search misses
- Add a reranker — consistently the single highest-value improvement after basic retrieval is working
- Enforce structured output — free-text answers are hard to validate; JSON schema + function calling makes output deterministic and machine-parseable
- Build an eval harness before optimizing — measure recall@k, groundedness, citation accuracy, and latency separately; you can't improve what you don't measure
- Design abstention logic — a system that says "I don't know" when retrieval confidence is low is safer than one that fabricates an answer

**Common Mistakes / Interview Traps:**
- Dense search only, no BM25 — misses exact identifiers, policy numbers, product codes
- No reranking — first-stage ANN recall is noisy; top-5 ANN results are rarely the 5 most relevant chunks
- No metadata filters — returns documents from wrong tenants, outdated policy versions, or unrelated domains
- Stuffing maximum context into the prompt — irrelevant context degrades answer quality; context compression is often better than more context
- Confusing RAG with fine-tuning — fine-tuning doesn't give the model access to new facts; RAG does
- No evaluation framework — shipping a RAG system without a golden test set is flying blind

**Interview Answer (Concise):**
RAG grounds LLM responses in retrieved evidence, making it the dominant pattern for enterprise AI over private, fresh, or proprietary data. My production RAG architecture goes beyond naive top-k retrieval: I use hybrid retrieval (dense + BM25 merged with RRF), metadata filters for tenant and ACL scope, a cross-encoder reranker to improve precision before prompt injection, and context compression to fit the token budget without noise. I enforce structured output with JSON schema and add a groundedness check to verify answers reference retrieved chunks. Most RAG failures I've debugged trace back to data engineering problems — bad chunking, stale retrieval, missing metadata — not to the model. I'd measure retrieval recall@k, groundedness, and latency separately, using golden test sets, before optimizing any individual component.

---

## 5. Feature Engineering for ML

**One-liner:**
Feature engineering transforms raw data into ML-ready numerical representations — the quality of features determines model quality more than algorithm choice in most practical applications.

**Why it matters:**
Models learn from numbers, not raw events. The Data Engineer builds the pipelines that transform source data into well-formed, consistent, leakage-free features at scale. Training-serving skew — computing features differently at training time vs. serving time — is one of the most common causes of model performance degradation in production.

**Core Concepts:**
- **Encoding categorical variables**: one-hot (low cardinality <20), label encoding (ordinal categories), target encoding (high cardinality, must fit on train only), embeddings (very high cardinality: product_id, user_id)
- **Scaling numerical features**: StandardScaler (Gaussian distribution), MinMaxScaler (bounded range, outlier-sensitive), RobustScaler (robust to outliers, uses IQR)
- **Temporal features**: lag features, rolling window aggregates (7-day spend, 30-day order count), recency (days since last event)
- **Point-in-time correctness**: for each training label event, features must reflect what was known *before* that event — not future information
- **Training-serving skew**: features computed differently in the training pipeline vs. production serving API; root cause of many model performance degradations

**Deep Dive:**
- **Point-in-time join**: the central challenge in training data generation. For a churn label event on March 15 for customer C001, you must retrieve the customer's features *as they existed before March 15* — not their current values. Naive joins produce future leakage: the model learns patterns that won't exist at prediction time, producing false optimism in evaluation metrics.
- **Implementation**: join feature history table with label spine on entity key + time constraint: `feature_timestamp <= label_timestamp`. Then window to pick the most recent feature record per entity+label event.
- **Feature types by pipeline latency**:
  - *Batch features*: daily aggregates (monthly spend, 90-day frequency) — computed in Spark/SQL, stored in offline store
  - *Near-real-time*: hourly aggregates (last-hour transaction velocity) — micro-batch or streaming aggregation
  - *Real-time streaming features*: per-event aggregates (transactions in last 5 minutes) — Flink/Spark Streaming → online store
- **Leakage prevention**: fit all preprocessing (scalers, encoders, imputers) on training data only; apply transform to validation/test; use sklearn Pipeline to enforce this mechanically

**Example / Use Case:**
Fraud detection model needs "number of transactions by this card in the last 10 minutes." This is a streaming feature: Kafka events → Flink sliding window aggregation (10-min window, 1-min slide) → Redis online store keyed by `card_id`. At inference: payment API reads from Redis in <5ms, injects into feature vector, calls fraud model. For training: replay historical Kafka events through the same Flink logic to generate point-in-time correct training features, storing results in the offline store (Delta Lake) before joining with fraud labels.

**Best Practices:**
- Never fit preprocessing on validation or test data — always fit on training, transform everywhere
- Compute streaming features using the exact same logic path that will run at serving — separate train/serve code is training-serving skew waiting to happen
- Log serving features alongside predictions — enables offline debugging and drift detection
- Use feature stores to enforce feature reuse — prevent team A and team B from computing "30-day spend" with different logic
- Validate feature distributions in the training dataset before model training — null rates, distribution shapes, outliers surface data pipeline bugs

**Common Mistakes / Interview Traps:**
- Target leakage — using a feature that is causally downstream of the label (e.g., using fraud investigation status to predict fraud)
- Future leakage — using features computed after the label event in training
- Fitting scalers on the full dataset including test — artificially inflates validation metrics
- Not handling nulls consistently — nulls at training vs. serving time cause silent failures
- Recomputing features differently for training vs. serving — the definition of training-serving skew

**Interview Answer (Concise):**
Feature engineering is where DE work most directly determines ML model quality. My primary concern is preventing training-serving skew and training leakage. I implement point-in-time joins to ensure each training label only sees features from before the event timestamp. I use the same feature computation code for training and serving — typically through a feature store — so the logic is defined once and served from the appropriate store (offline for training, online for inference). For streaming features like rolling transaction counts, I implement them in Flink or Spark Streaming, writing to a Redis online store, and replay historical events through the same logic to generate training data. All preprocessing (scaling, encoding) is fit exclusively on training data and applied via a pipeline object that prevents leakage.

---

## 6. Feature Store Architecture

**One-liner:**
A feature store is the data infrastructure layer that ensures ML features are computed consistently, stored for fast serving, and shared across models without duplication.

**Why it matters:**
Without a feature store, every model team reinvents feature computation independently, creating inconsistency, duplication, and training-serving skew. The feature store enforces a single source of truth for feature logic, separates offline storage (for training) from online storage (for serving), and provides point-in-time correctness for training dataset generation.

**Core Concepts:**
- **Offline store**: data warehouse or data lake (BigQuery, Redshift, Delta Lake, S3 Parquet) storing full historical feature values; used for model training — batch reads of millions of rows joined with labels
- **Online store**: low-latency key-value store (Redis, DynamoDB, Bigtable, Cassandra) storing only the latest feature value per entity; used for real-time inference (<10ms latency target)
- **Materialization**: the process of syncing values from offline → online store; runs as a scheduled batch job or triggered by pipeline completion
- **Point-in-time join**: for training dataset generation, retrieves feature values as they were at the time of each label event — prevents future leakage
- **Feature view**: a logical group of related features for a given entity (e.g., `customer_30d_stats` containing `total_spend_30d`, `order_count_30d`, `avg_order_value`)

**Deep Dive:**
- **Offline vs online consistency**: the same feature computation logic must produce the same values in both stores — this is the core value proposition of a feature store. Divergence between offline and online is the definition of training-serving skew.
- **Feast (open-source)**: defines features in Python, supports pluggable offline (BigQuery, Redshift, Parquet) and online (DynamoDB, Redis, Bigtable) stores; materialization job syncs offline → online; `get_historical_features()` for training, `get_online_features()` for serving
- **Databricks Feature Store**: built on Delta Lake with Unity Catalog integration; native point-in-time join; `FeatureStoreClient.create_training_set()` with `FeatureLookup`; supports `merge` mode for upsert-based updates; integrates with MLflow model registry for lineage tracking (which features were used to train which model)
- **Tecton**: managed, production-grade; supports batch, streaming, and on-demand feature pipelines from a single definition; best for enterprises needing SLA guarantees on feature freshness
- **TTL on online store**: expired features are better than stale features — set TTL shorter than your acceptable staleness window; monitor cache miss rate
- **Streaming features**: computed from Kafka/Kinesis events using Flink or Spark Streaming; written to online store in real-time (seconds latency); historical values materialized from replay for training

**Example / Use Case:**
E-commerce churn prediction: Feature store has two feature views — `customer_behavioral` (batch, daily: 30-day spend, order frequency, avg basket size) and `customer_realtime` (streaming, per-event: last-session duration, cart abandonment count). Offline store: Delta Lake table for historical values. Online store: Redis for serving. Training dataset: `fs.create_training_set(labels_df, [FeatureLookup('customer_behavioral'), FeatureLookup('customer_realtime')], timestamp_lookup_key='event_timestamp')` — produces point-in-time correct training data. Inference: payment API calls `fs.get_online_features(['customer_behavioral:total_spend_30d', 'customer_realtime:cart_abandonment_count'], entity_rows=[{'customer_id': 'C001'}])` in 6ms.

**Best Practices:**
- Define feature logic once in the feature store — never compute the same feature in two different places
- Monitor feature freshness — alert when materialization lags behind its SLA
- Log which features were used to train each model — enables impact analysis when a feature definition changes
- Set TTL on online store entries — expired is better than stale for fraud/risk use cases
- Use shadow mode when changing feature computation logic — run old and new computation in parallel, compare distributions, only cut over when they match
- Point-in-time joins are expensive — pre-compute and cache training datasets for hyperparameter tuning iterations; don't re-run the join for every experiment

**Common Mistakes / Interview Traps:**
- Building a feature store as a "catalog" without enforcing that serving uses the same logic as training — doesn't solve the skew problem
- Using an online store with no TTL — model gets predictions using year-old feature values for churned customers
- Not monitoring materialization lag — a silent freshness failure can degrade model performance without triggering any alert
- Assuming Databricks Feature Store and Feast are equivalent — they have different trade-offs in deployment model, online store support, and streaming capabilities

**Interview Answer (Concise):**
A feature store solves three problems: training-serving skew (compute features once, serve from appropriate store), feature reuse (share across teams without duplication), and point-in-time correctness (training data sees only past-as-of-label-time feature values). The architecture splits into an offline store (Delta Lake or BigQuery for training batch reads) and an online store (Redis for <10ms inference serving). A scheduled materialization job syncs offline → online. The critical contract is that the same feature logic produces consistent values in both stores. I'd instrument feature freshness monitoring and alert when materialization lags behind its SLA. For model lineage, I'd integrate the feature store with the MLflow model registry so every model version records exactly which features and feature versions were used in training.

---

## 7. MLOps Pipeline Design

**One-liner:**
MLOps is the engineering discipline of making machine learning models reliable, reproducible, and continuously deliverable in production — applying software engineering principles to the ML lifecycle.

**Why it matters:**
A model that exists only in a notebook is not a product. MLOps encompasses the pipelines, infrastructure, and processes that take a model from experiment to production and keep it reliable as data drifts, code evolves, and business requirements change. Data engineers own the data side of this lifecycle — training data pipelines, feature stores, prediction logging, and feedback loops.

**Core Concepts:**
- **ML lifecycle phases**: data preparation → feature engineering → model training → evaluation → deployment → monitoring → retraining
- **Experiment tracking**: MLflow, Weights & Biases — logs parameters, metrics, artifacts, and dataset versions for every training run
- **Model registry**: central catalog of model versions with lifecycle stages (Staging → Production → Archived); MLflow Model Registry, Databricks Model Registry
- **CI/CD for ML**: automated pipelines that retrain, evaluate, and promote models on schedule or triggered by data/performance events
- **Reproducibility**: given a model version, you must be able to reproduce its exact training data, code, and environment months later

**Deep Dive:**
- **MLflow components**:
  - *Tracking*: `mlflow.log_params()`, `mlflow.log_metrics()`, `mlflow.log_artifact()` — every run captured with hyperparameters, evaluation metrics, feature importance, model signature
  - *Model Registry*: `mlflow.register_model()` → versions transition through `None → Staging → Production → Archived`; aliases (`@champion`, `@challenger`) decouple deployment from version numbers
  - *Projects*: reproducible ML code with conda/docker environment spec
  - *Models*: standardized model packaging with `MLmodel` spec; enables deployment to REST API, Spark UDF, or batch inference without code changes
- **Model signature**: records input schema (feature names + types) and output schema (prediction format) at registration time; enables schema validation at serving time to catch feature drift
- **Training pipeline automation**: Airflow/Prefect DAG that (1) reads training data from feature store, (2) runs training job on Databricks/EMR/Vertex, (3) evaluates on holdout set, (4) compares to current champion model, (5) if challenger wins on key metrics → promotes to Staging → runs integration tests → promotes to Production
- **Champion/challenger pattern**: run new model as shadow alongside production model, compare predictions and outcomes before full cutover

**Example / Use Case:**
Weekly churn model retraining pipeline (Airflow): Task 1 — generate training dataset from Databricks Feature Store (last 90 days, point-in-time correct). Task 2 — train GBM model on Databricks cluster, log to MLflow with `training_data_version`, `feature_store_version`, hyperparameters, AUC, F1. Task 3 — evaluate challenger vs. champion on a held-out validation set. Task 4 — if challenger AUC > champion AUC + 0.005 threshold → transition challenger to Staging. Task 5 — run integration test (feature contract validation, inference latency test). Task 6 — promote to Production, archive old champion.

**Best Practices:**
- Log the training data version (Delta Lake version or Feast snapshot ID) in every MLflow run — enables reproduction months later
- Use model signatures — catches feature drift at serving time before it silently degrades predictions
- Implement champion/challenger — never cut over to a new model without comparing against production on real data
- Automate but gate: automated training is fine; automated promotion should require metric thresholds and optionally human approval for high-stakes models
- Test infrastructure, not just model metrics — verify inference latency, feature contract compliance, and monitoring hookup before promoting

**Common Mistakes / Interview Traps:**
- Not logging training data version — makes it impossible to debug model behavior issues 6 months later
- Promoting based on validation accuracy alone — ignoring latency, fairness, and feature contract compliance
- Manual model deployment — creates inconsistency and no rollback path
- No rollback plan — production model breaks, no quick path back to the previous version

**Interview Answer (Concise):**
MLOps for a Data Engineer means owning the training data pipeline, feature store integration, experiment tracking, and model deployment automation. I use MLflow to log every training run with hyperparameters, metrics, the training data version (Delta Lake snapshot), and model signature. The model registry provides lifecycle management — champion/challenger staging, automated promotion based on metric thresholds, and clean rollback paths. I automate retraining with Airflow: feature store → training job → evaluation → challenger comparison → staged promotion with integration tests. The two non-negotiables are: (1) log the exact training data version so any model can be reproduced, and (2) never promote a new model to Production without comparing it against the current champion on held-out data and validating feature contract compliance.

---

## 8. ML Data Pipeline Best Practices

**One-liner:**
ML data pipelines differ from standard ETL in that they must produce point-in-time correct, reproducible, leakage-free datasets while handling schema evolution and supporting model debugging months after training.

**Why it matters:**
A model trained on a bad dataset performs badly — and worse, it may appear to perform well in evaluation while silently failing in production. Data engineers are accountable for the correctness, reproducibility, and freshness of training data, which directly determines model reliability.

**Core Concepts:**
- **Reproducibility**: given a model trained on date X, you must reconstruct the exact training dataset; requires data versioning (Delta Lake time travel, DVC) and logging dataset provenance in MLflow
- **Leakage prevention**: no future information in training features; fit preprocessing on train only; no direct access to the label in features
- **Train/validation/test split strategy**: temporal splits for time-series data (not random); stratified splits for imbalanced classes; group splits when entities (customers, users) must not appear in both train and test
- **Schema evolution**: track feature schema versions; alert and re-validate when upstream data schema changes
- **Data quality for ML**: null rate monitoring per feature, distribution shift detection, label distribution stability

**Deep Dive:**
- **Temporal train/test split**: for time-series or event-based models, random splitting causes future leakage — test data rows from the past can "see" future patterns. Always split by time: train on events before date T, test on events after T. Use a gap period (e.g., 2 weeks) between train end and test start to simulate production latency.
- **Delta Lake time travel for reproducibility**: store the Delta version number in MLflow. Six months later, reconstruct exact training data: `spark.read.format("delta").option("versionAsOf", N).load(path)`. This is simpler and more reliable than DVC for Spark-based pipelines.
- **Versioning strategy**: treat training datasets like code releases — tag with semantic version, link to the model version that consumed them, never overwrite historical snapshots
- **Data quality checks before training**: run automated checks (Great Expectations or dbt tests) on the training dataset before kicking off expensive training jobs — null rate thresholds, distribution range checks, label balance validation

**Example / Use Case:**
Credit risk model: training data pipeline runs monthly. Step 1: generate loan application spine (all applications in past 24 months with outcome labels — default/no-default). Step 2: point-in-time join with customer features from feature store (as-of application date). Step 3: temporal split (last 3 months for test; preceding 21 months for train; 1-month gap). Step 4: Great Expectations suite validates null rates (<5% per feature), label balance (7-15% default rate expected), feature ranges (income > 0, credit_score 300-850). Step 5: If validation passes → log Delta version + GE validation ID to MLflow → kick off training. If fails → alert data engineering team, block training.

**Best Practices:**
- Always use temporal splits for time-based models — random splits cause future leakage and overly optimistic evaluation
- Run data quality checks before training, not only after — failing fast on a bad dataset saves hours of wasted compute
- Log dataset URI and version to MLflow for every run — not just for compliance, but for your own sanity when debugging model regressions
- Test the data pipeline like code — unit test transformation logic, integration test end-to-end with a small sample, validate output schema
- Build idempotent pipelines — re-running the same pipeline for the same time window should produce identical results

**Common Mistakes / Interview Traps:**
- Random train/test split on time-series data — produces inflated metrics and models that fail in production
- Not validating training data before training — bugs in feature computation silently corrupt the entire training run
- Overwriting historical training datasets — impossible to reproduce or debug model behavior after the fact
- Different preprocessing code paths for training vs. serving — root cause of training-serving skew

**Interview Answer (Concise):**
ML data pipelines differ from standard ETL in three key ways: they must be temporally correct (point-in-time joins, temporal splits), reproducible (versioned datasets linked to model runs), and leakage-free (no future information, no fitting preprocessors on test data). I implement temporal splits with a gap period for time-series models to mirror production latency. I use Delta Lake time travel to pin training datasets to a specific version and log that version to MLflow — enabling exact reproduction months later. I run automated data quality checks (Great Expectations) as a gate before expensive training jobs. The most common production failure I've debugged is training-serving skew from different preprocessing code paths — which I prevent by using a feature store as the single source of feature computation logic.

---

## 9. Model Monitoring & Data Drift Detection

**One-liner:**
Model monitoring detects when a deployed model's predictions degrade — either because input data distributions shifted (data drift) or because the relationship between features and outcomes changed (concept drift).

**Why it matters:**
Models trained on historical data become stale as the world changes. A fraud model trained before COVID underperforms post-COVID because user behavior patterns shifted. Without monitoring, degraded models continue serving bad predictions silently until a business event (spike in fraud losses, drop in conversion) surfaces the problem — often weeks later and at significant cost.

**Core Concepts:**
- **Data drift**: feature distributions at serving time differ from training time (e.g., income distribution shifted post-economic shock)
- **Concept drift**: the relationship between features and labels changed even if feature distributions are stable (e.g., new fraud patterns not seen in training data)
- **Prediction drift**: model output distribution shifts (e.g., fraud score average increasing)
- **PSI (Population Stability Index)**: measures distribution shift; PSI < 0.1: stable; 0.1–0.25: moderate, monitor; > 0.25: significant, investigate/retrain
- **KS test (Kolmogorov-Smirnov)**: non-parametric test for distributional equality; p-value < 0.05 indicates significant shift

**Deep Dive:**
- **PSI formula**: `PSI = Σ (actual% - expected%) × ln(actual% / expected%)` where actual = current production distribution, expected = training distribution. Computed per feature, per time window (daily/weekly).
- **Monitoring architecture**: (1) log serving features and predictions to a Kafka topic or S3 at inference time; (2) batch job (daily) reads production serving logs + training distribution baselines; (3) compute PSI/KS per feature; (4) alert if PSI > threshold; (5) if labels available (delayed feedback): compute model performance metrics (AUC, precision/recall) and compare to training holdout
- **Label availability challenge**: for many use cases (fraud, churn), true labels arrive with delay (days to weeks). Monitoring pipelines must handle this: log predictions with a `prediction_id`, join with delayed labels when they arrive, compute performance metrics on a rolling window
- **Retraining triggers**: (1) scheduled (weekly/monthly retraining regardless of drift — common for stable domains); (2) drift-triggered (PSI > 0.25 on key features → automated retraining pipeline); (3) performance-triggered (AUC drops below threshold on recent labeled window → alert + optional automated retrain)
- **Shadow mode**: run new model alongside production model; compare prediction distributions and (when labels arrive) performance metrics before cutting over

**Example / Use Case:**
Recommendation model monitoring: prediction logs written to S3 (user_id, item_id, score, timestamp, features). Daily Spark job: (1) reads yesterday's serving logs, (2) computes PSI for top-20 features vs. training distribution baseline, (3) writes PSI scores to monitoring table, (4) alerts Slack if any feature PSI > 0.25, (5) joins with click/purchase outcomes (2-day delay) to compute precision@10 and NDCG@10, (6) retraining Airflow DAG triggered if NDCG@10 < 0.35 (vs. training 0.42 benchmark).

**Best Practices:**
- Log serving features, not just predictions — feature drift is the leading indicator of prediction degradation
- Set different PSI thresholds for different feature importance — high-importance features warrant tighter thresholds
- Monitor data drift separately from model performance drift — a model can degrade without measurable feature drift (concept drift) or features can drift without immediate performance impact
- Don't retrain automatically on every drift signal — investigate root cause first; upstream data pipeline bugs cause spurious drift signals
- Build a feedback loop for label collection — even a sampled 5% of outcomes is valuable for performance monitoring

**Common Mistakes / Interview Traps:**
- Monitoring predictions only, not input features — by the time prediction distribution shifts visibly, the model has already been serving degraded results for days
- Using single accuracy metric for retraining decisions — precision, recall, and domain-specific metrics may diverge from overall accuracy
- Not accounting for seasonal drift — many distributions shift seasonally (holiday shopping) without model degradation; baselines must be seasonally appropriate
- Confusing data drift with concept drift — they have different remediation strategies (data drift: sometimes retrain; concept drift: always requires new data and potentially new features)

**Interview Answer (Concise):**
Model monitoring covers two separate problems: data drift (input feature distributions shifting from training) and concept drift (the feature-label relationship changing). I implement PSI per-feature on a daily basis — PSI > 0.25 triggers investigation, PSI > 0.1 triggers monitoring alerts. Serving features and predictions are logged to S3 at inference time; a daily Spark job computes drift metrics and joins with delayed labels to compute performance metrics on a rolling window. Retraining is triggered when: (1) PSI exceeds threshold on high-importance features, or (2) model performance metrics drop below defined thresholds on recent labeled data. I separate drift detection from retraining decisions — upstream data pipeline bugs can cause spurious drift signals, so I investigate root cause before triggering an expensive retraining run.

---

## 10. LLMOps — Operationalizing LLMs

**One-liner:**
LLMOps applies MLOps principles to large language model systems — managing prompt versioning, evaluation, cost control, latency, and reliability for production LLM-powered applications.

**Why it matters:**
LLMs in production have unique operational challenges: nondeterministic outputs, high inference cost, latency variability, prompt sensitivity to small changes, and hallucination risk. LLMOps provides the discipline to deploy, iterate, and monitor LLM systems without breaking production quality or blowing the inference budget.

**Core Concepts:**
- **Prompt versioning**: prompts are code — version-controlled in Git with semantic versioning, tested before deployment, with rollback capability
- **Evaluation harness**: automated evaluation of LLM outputs against golden datasets; metrics: groundedness, faithfulness, citation accuracy, task-specific metrics (SQL correctness, entity extraction F1)
- **LLM-as-judge**: using a strong LLM (GPT-4, Claude Opus) to evaluate outputs from a weaker/cheaper LLM; useful for scalable automated eval but requires calibration against human judgments
- **Model routing**: route queries by complexity — cheap/fast model for classification/extraction, strong model for reasoning/synthesis
- **Cost controls**: token budget enforcement, model routing, caching, batching offline jobs, prompt compression

**Deep Dive:**
- **Prompt versioning workflow**: prompts stored in Git repo with semantic versions; changes go through PR review; CI runs automated eval on golden dataset (100–500 curated Q&A pairs); deployment via feature flag (gradual rollout to 5% → 25% → 100% traffic); monitoring for answer quality and cost per request after each rollout
- **Evaluation metrics by task**:
  - *RAG*: retrieval recall@k, groundedness (does answer cite retrieved chunks?), faithfulness (does answer contradict retrieved chunks?), citation accuracy
  - *Text-to-SQL*: execution accuracy (does generated SQL run without error?), result accuracy (does it return correct rows?), semantic equivalence
  - *Summarization*: ROUGE (recall/precision of n-grams), BERTScore (semantic similarity), conciseness, coverage
  - *Classification*: standard ML metrics (precision, recall, F1, AUC)
- **Caching strategies**: semantic caching (cache responses for semantically similar queries, not just exact matches) reduces cost by 20-60% for enterprise knowledge assistants with repeated query patterns; use Redis with embedding-based similarity lookup; TTL tied to knowledge freshness SLA
- **LangSmith / Helicone / Langfuse**: LLM observability platforms that capture every LLM call with inputs, outputs, latency, token count, and cost; enable filtering by failure patterns, latency outliers, and cost analysis per user/feature
- **Rate limiting and backpressure**: LLM APIs have rate limits (tokens per minute, requests per minute); implement exponential backoff, queue depth monitoring, and graceful degradation (return cached/fallback responses when LLM API is under load)
- **Prompt injection defense**: user inputs injected into prompts can override instructions; mitigations: input sanitization, role separation in prompt structure, output validation, schema-constrained generation

**Example / Use Case:**
A customer support copilot serves 50K queries/day. LLMOps setup: (1) Prompts in Git with semantic versioning; CI runs 200-question golden eval before any merge; (2) LangSmith traces every call — captures query, retrieved chunks, prompt, response, latency, token count; (3) Daily job: compute groundedness score and user satisfaction rate per prompt version; (4) Model routing: intent classification with `gpt-4o-mini` (fast, cheap) → if intent is "policy question" route to full RAG + `gpt-4o`; if "greeting" → template response (no LLM needed); (5) Semantic cache in Redis (500ms TTL for pricing, 7-day TTL for stable policy content); (6) Cost tracking: $/query per model tier, $/user, budget alerts at 80% of monthly allocation.

**Best Practices:**
- Version prompts like code — never change a production prompt without going through eval + staged rollout
- Build a golden eval dataset before shipping — 100+ curated Q&A pairs covering success cases, edge cases, and adversarial inputs
- Monitor cost per successful task, not cost per request — a cheaper model that requires 3 retries is more expensive than a single call to a stronger model
- Cache aggressively for repeated low-risk queries — semantic caching can cut LLM inference costs 20-60% for knowledge assistant use cases
- Build abstention — a system that says "I don't know" on out-of-scope queries is a feature, not a failure

**Common Mistakes / Interview Traps:**
- Treating prompts as immutable configuration rather than versioned code
- No offline evaluation before deploying prompt changes — flying blind in production
- Single model for all tasks — routing even 30% of simple queries to a cheaper model can cut costs by 50%+
- No rate limit handling — LLM API throttling brings down the entire feature when not handled gracefully
- Measuring only latency — token cost, groundedness, and user satisfaction are equally important production metrics

**Interview Answer (Concise):**
LLMOps applies software engineering discipline to LLM systems: version-controlled prompts, automated evaluation on golden datasets, staged rollouts, cost monitoring, and observability. I version prompts in Git with semantic versions and run CI evals (groundedness, task-specific accuracy) on every change before merging. In production, I use an observability platform (LangSmith or equivalent) to trace every LLM call with inputs, outputs, token counts, and latency — enabling cost analysis and failure debugging. I implement model routing to send simple classification tasks to cheap models and complex reasoning to strong models, typically cutting inference costs by 40-60%. Semantic caching in Redis handles repeated queries. The most important operational discipline: never change a production prompt without an automated eval gate and a rollback path.

---

## 11. GenAI Use Cases for Data Engineering

**One-liner:**
GenAI is increasingly embedded in data engineering workflows — AI-assisted SQL generation, automated data quality detection, pipeline code generation, and metadata enrichment are shifting from experimental to production.

**Why it matters:**
Data engineers who understand where GenAI adds genuine value (and where it doesn't) can leverage it to move faster on repetitive tasks while maintaining the rigor required for production systems. Equally important: knowing when classic deterministic pipelines are more reliable than AI-assisted approaches.

**Core Concepts:**
- **AI-assisted SQL generation (Text-to-SQL)**: natural language → SQL using a governed semantic layer; DE role is building the semantic layer and schema metadata that grounds the generation
- **AI-assisted data quality**: using LLMs to detect anomalies, generate quality rules from data, or explain quality failures in natural language
- **Pipeline code generation**: LLMs generating Spark/dbt/Airflow boilerplate from natural language specifications; useful for scaffolding, risky for complex logic
- **Metadata enrichment**: LLMs classifying tables, columns, and data assets with business context, sensitivity labels, and descriptions at scale
- **Data catalog AI search**: natural language search over data catalog (tables, columns, dashboards) using RAG over metadata

**Deep Dive:**
- **Text-to-SQL architecture for data platforms**: (1) semantic layer / business glossary that maps business terms to tables/columns (what is "active customer"? what is "revenue"?); (2) schema retrieval — embed table/column descriptions, retrieve relevant schema at query time; (3) few-shot examples — retrieve similar past queries to guide generation; (4) SQL generation with the strong model; (5) syntax validation + EXPLAIN (no execution without validation); (6) semantic validation (does the SQL match the question intent?); (7) read-only execution with row/cost limits; (8) result presentation; (9) logging for feedback and model improvement. Key insight: "active customer" ambiguity causes more failures than SQL syntax errors — the semantic layer is the most important component.
- **AI-assisted data quality**: LLMs can generate Great Expectations test suites from sample data (column statistics, distribution, null rates); explain data quality failures in plain English for non-technical stakeholders; cluster similar quality incidents and suggest root causes; not reliable for mathematical precision — use deterministic checks for numerical validations
- **Pipeline generation limitations**: LLMs generate syntactically correct Spark/dbt code for common patterns; fail on complex logic (multi-level window functions, custom aggregations, CDC merge patterns); always require human review before production deployment; most useful for scaffolding that a human then refines

**Example / Use Case:**
A data platform team builds an internal "data analyst copilot" with: (1) a semantic layer (dbt semantic models defining `active_customer`, `revenue`, `churn_event` with their SQL definitions), (2) a RAG pipeline indexing table descriptions, column metadata, sample queries, and data catalog entries, (3) a Text-to-SQL LLM that receives retrieved schema context + past similar queries, generates SQL, validates syntax, and returns the result with an explanation. Non-technical business users can ask "show me revenue by region for active customers this quarter" and get a governed, validated SQL result. All queries logged; SQL review required before any write operations.

**Best Practices:**
- Build the semantic layer before Text-to-SQL — without it, the LLM guesses what "revenue" means and produces inconsistent results
- Never allow autonomous write operations from AI-generated queries — always require human approval or read-only execution
- Use AI for scaffolding, humans for production logic — LLM-generated pipeline code is a starting point, not a finished product
- Log every AI-assisted action — prompts, generated outputs, executed SQL — for audit, debugging, and model improvement
- Validate AI-generated data quality rules against known-good test cases before deploying to production pipelines

**Common Mistakes / Interview Traps:**
- No semantic layer for Text-to-SQL — generates syntactically valid but semantically wrong SQL (wrong table join, wrong metric definition)
- Allowing AI-generated SQL to execute writes — massive data integrity risk
- Over-trusting pipeline code generation for complex logic — review is mandatory
- No governance on AI-assisted metadata enrichment — incorrect sensitivity labels (missing PII classification) are a compliance risk

**Interview Answer (Concise):**
The most production-ready GenAI use cases for data engineering are Text-to-SQL with a governed semantic layer, AI-assisted metadata enrichment for data catalogs, and natural language search over catalog assets. For Text-to-SQL, the semantic layer is the most important component — it defines what "active customer" and "revenue" mean in SQL, preventing the model from generating syntactically correct but semantically wrong queries. I'd implement schema retrieval (embedding table/column descriptions, retrieving relevant context at query time), SQL generation with validation and EXPLAIN, read-only execution with row limits, and full audit logging. AI-assisted pipeline code generation is useful for scaffolding common patterns but requires mandatory human review before production — complex CDC merge logic, multi-level windows, and custom aggregations are reliably wrong in LLM output without expert review.

---

## 12. Scalable Training Data Pipelines

**One-liner:**
Scalable training data pipelines generate high-quality, reproducible, point-in-time correct ML datasets at the scale of billions of rows — applying the same engineering rigor as production ETL pipelines.

**Why it matters:**
Foundation models and large-scale ML systems require training datasets at a scale that overwhelms traditional approaches: terabytes of cleaned, tokenized, deduplicated text or feature matrices. Data engineers build the infrastructure to generate, validate, version, and serve these datasets to training jobs efficiently.

**Core Concepts:**
- **Data curation**: selecting, cleaning, deduplicating, and quality-filtering source data for training
- **Tokenization pipeline**: for LLM training — text → tokens at scale using distributed processing
- **Dataset versioning**: tagging training datasets with immutable versions for reproducibility
- **Distributed data loading**: efficient data loading during training (preventing GPU idle time waiting for data)
- **RLHF (Reinforcement Learning from Human Feedback) data pipelines**: collecting, storing, and processing human preference labels for alignment training

**Deep Dive:**
- **Scale considerations**: a typical LLM pre-training dataset (hundreds of billions of tokens) requires multi-TB storage; deduplication of web-crawled text at this scale requires MinHash LSH (locality-sensitive hashing for near-duplicate detection); quality filtering with fast language models to remove low-quality content
- **Training data pipeline architecture for LLM fine-tuning**: (1) curate source data (select high-quality documents from data lake, apply domain filters); (2) clean (remove HTML, boilerplate, code artifacts, PII); (3) deduplicate (exact hash and MinHash near-duplicate removal); (4) format (apply instruction-tuning template: system prompt + user turn + assistant turn); (5) tokenize (apply model tokenizer); (6) shard into fixed-size files (e.g., 1GB Parquet shards for streaming during training); (7) validate dataset statistics (token count distribution, label balance for classification tasks); (8) version and register in model registry
- **Efficient data loading**: PyTorch DataLoader with multiple workers; streaming from S3/GCS (WebDataset format for sequential access); prefetch buffers to keep GPUs fed; mixed precision + gradient checkpointing to reduce memory pressure
- **RLHF data pipeline**: collect model outputs (prompt + multiple completions) → route to human annotators (Labelbox, Scale AI, internal tool) → annotators rank completions → preference pairs stored in database → process into training format for reward model training → reward model trains on preferences → used to fine-tune base model with PPO

**Example / Use Case:**
A company fine-tunes an LLM for SQL generation using 500K (natural language, SQL) pairs. Pipeline: (1) Airflow DAG ingests raw pairs from 5 sources (GitHub, internal BI query logs, synthetic generation); (2) quality filter: validate SQL syntax (sqlparse), remove duplicate queries (MD5 hash), filter pairs where SQL has > 5 tables joined (too complex for fine-tuning scope); (3) format as instruction-tuning pairs; (4) tokenize with the target model tokenizer; (5) split 80/10/10 train/val/test (by source domain, not random, to prevent contamination); (6) shard into 200 Parquet files, upload to S3; (7) register dataset version in MLflow with statistics report; (8) training job reads from S3 with streaming DataLoader. Full pipeline: 4 hours on a 32-core Spark cluster for 500K examples.

**Best Practices:**
- Apply deduplication before, not after, format conversion — dedup at source reduces downstream storage and compute
- Validate dataset statistics before training — token count distribution, label balance, null rates; a corrupt dataset wastes GPU hours
- Version datasets with immutable tags and log the dataset version in every training run
- Shard into fixed-size files for efficient distributed training — one large file creates a bottleneck; too many small files creates overhead
- For RLHF data, track annotator agreement — low inter-annotator agreement produces noisy reward signal; set a minimum agreement threshold before including preference pairs in training

**Common Mistakes / Interview Traps:**
- Not deduplicating training data — memorized near-duplicates inflate perceived performance without generalization
- Random train/test split when data has domain structure — leads to contamination (test examples too similar to training examples)
- Not versioning training datasets — makes reproducing a model run impossible
- GPU-starved training due to slow data loading — I/O bottleneck is often the limiting factor, not compute; pre-tokenize and shard data before training begins

**Interview Answer (Concise):**
Scalable training data pipelines require the same engineering rigor as production ETL — with additional constraints around point-in-time correctness, dataset versioning, and feeding GPUs at training throughput. For LLM fine-tuning data, my pipeline: curate sources → clean and deduplicate (MinHash LSH for near-duplicates at scale) → format into instruction-tuning templates → tokenize → shard into fixed-size Parquet files → validate dataset statistics → version and register in MLflow. The dataset version is logged in every training run for reproducibility. For training throughput, I pre-tokenize and shard data so the DataLoader doesn't become the bottleneck — GPU idle time waiting for data is wasted money. For RLHF pipelines, I add annotator agreement tracking and set minimum agreement thresholds before including preference pairs, since noisy human labels produce unreliable reward models.
