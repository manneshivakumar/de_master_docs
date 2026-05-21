# 03 — Streaming & Kafka: Senior/Architect/Staff Master Reference

> Single source of truth · Interview-ready · Production-grade  
> Template per topic: One-liner → Why it matters → Core Concepts → Deep Dive → Example/Use Case → Best Practices → Interview Answer

---

## Table of Contents

1. Kafka Architecture & Distributed Commit Log
2. Kafka Partitioning & Topic Design
3. Kafka Replication, Durability & ISR
4. Kafka Delivery Semantics — At-Least-Once to Exactly-Once
5. Kafka Consumer Groups & Rebalancing
6. Kafka Schema Registry & Schema Evolution
7. Kafka Connect & Debezium CDC
8. Transactional Outbox Pattern
9. Kafka Performance Tuning
10. Streaming Fundamentals — Event Time, Watermarks, Windowing
11. Spark Structured Streaming
12. Apache Flink — True Streaming Engine
13. Kafka Streams — Embedded Processing
14. Stateful Stream Processing
15. CDC Pipeline — Debezium → Kafka → Lakehouse
16. Lambda vs Kappa Architecture
17. Stream-Table Duality & Materialized Views
18. Streaming Observability & Monitoring
19. Dead Letter Queue (DLQ) Patterns
20. Real-Time System Design Patterns

---

## 1. Kafka Architecture & Distributed Commit Log

**One-liner:** Kafka is a distributed, append-only commit log that decouples producers from consumers via durable, replayable partitioned topics.

**Why it matters:** Every modern data platform has Kafka or a Kafka-equivalent at its core. Understanding Kafka's log-centric design is prerequisite for building event-driven, CDC, and streaming architectures that are reliable at scale.

**Core Concepts:**
- **Distributed commit log** — not a queue; records are immutable, append-only, retained by time/size
- **Topic** — logical stream; divided into partitions; each partition is an ordered, immutable log
- **Partition** — unit of parallelism, ordering, and storage distribution
- **Offset** — consumer progress marker; Kafka does not track what consumers have read
- **Broker** — a Kafka server; cluster has N brokers; each partition has one leader broker
- **ZooKeeper/KRaft** — legacy used ZooKeeper for metadata; Kafka 3.x KRaft mode eliminates ZooKeeper

**Deep Dive:**
```
Producers → Topic Partitions (P0, P1, P2)
               ↓ append-only log on each partition
Each partition:  [record0][record1][record2]...[recordN]
                                              ↑ producer writes here
Consumer:        reads from offset X → offset X+1, X+2...
```

**Internal mechanics that differentiate senior answers:**
- Writes are sequential to OS page cache → extremely fast disk I/O (sequential writes are faster than random)
- Zero-copy transfer via `sendfile()` syscall — OS pages directly to network socket without JVM heap
- Data stored in segment files; retention and compaction operate at segment level
- **Producer batching** is the primary throughput lever — batches of records sent per `linger.ms` window

**Key architecture components:**
| Component | Role |
|-----------|------|
| Broker | Stores partitions, serves reads/writes |
| Controller (KRaft) | Manages leader election, metadata |
| Producer | Writes to leader partition |
| Consumer Group | Reads partitions, coordinates via Group Coordinator |
| Schema Registry | Stores Avro/Protobuf schemas, enforces compatibility |
| Kafka Connect | Scalable connector framework for source/sink integration |
| MirrorMaker 2 | Cross-cluster replication |

**Best Practices:**
- Use KRaft mode (Kafka 3.3+) for new deployments — eliminates ZooKeeper operational burden
- Topic naming: `{domain}.{entity}.{version}` e.g., `payments.transactions.v1`
- Enable `compression.type=zstd` globally — best ratio with reasonable CPU overhead
- Set `auto.create.topics.enable=false` in production — enforce topic governance
- Monitor leader distribution across brokers; imbalanced leaders = hotspots

**Interview Answer (4-6 lines):**
Kafka's core design is an immutable, partitioned, append-only commit log — not a traditional message queue. This enables multiple independent consumers to read at their own pace, replay past events for backfill or bug recovery, and decouple producers from consumers entirely. Each partition guarantees ordering and provides the unit of parallelism. Kafka achieves high throughput through sequential I/O, OS page cache, producer batching, and zero-copy network transfer. The right mental model is "event storage layer" — Kafka is to events what S3 is to files.

---

## 2. Kafka Partitioning & Topic Design

**One-liner:** Partition key choice determines ordering, parallelism, and skew — getting it wrong causes hot partitions that are expensive to fix later.

**Why it matters:** Partitioning is both a scaling AND correctness decision. The wrong partition key creates uneven load, breaks ordering guarantees, and causes latency spikes that look like "Kafka is slow" but are really design failures.

**Core Concepts:**
- **Partition count** — maximum number of parallel consumers in one group; can increase (never decrease) but has side effects
- **Partition key** — determines which partition a record lands in via hash(key) % partition_count
- **Null key** — records round-robin across partitions; no ordering guarantee
- **Hot partition** — when partition key has high cardinality skew (e.g., one user generating 80% of traffic)
- **Ordering guarantee** — only within a partition, never across partitions

**Deep Dive:**

**Partition count tradeoffs:**
| Factor | More Partitions | Fewer Partitions |
|--------|----------------|-----------------|
| Parallelism | Higher | Lower ceiling |
| Throughput | Better (up to broker NIC limit) | Limited |
| Ordering | Per-key only, same | Per-key only, same |
| Metadata overhead | Higher (file handles, controller load) | Lower |
| Rebalance cost | Higher | Lower |
| Recovery time | Longer | Shorter |

**Partition key selection framework:**
```
1. What is the ordering boundary? → same key = same order
2. What is the join locality? → related events same key = no shuffle
3. What is the cardinality? → too low (e.g., boolean) = hot partitions
4. What is the traffic distribution? → skewed users/devices = hot partitions
5. Will this key be used for downstream joins? → align partition keys
```

**Hot partition diagnosis:**
```bash
# Check lag by partition — skew shows here
kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group my-consumer-group

# Look for: one partition with 10x more lag than others
# = hot partition (producer side) OR slow consumer (consumer side)
```

**Best Practices:**
- Choose partition key based on ordering requirement + cardinality, not business readability alone
- Avoid low-cardinality keys (`status=active/inactive`) — use compound key (`customer_id + event_type`)
- Avoid high-skew keys — user_id can work but audit traffic distribution first
- Start conservatively: 12–48 partitions for typical topics; scale up if needed
- Use key compaction for changelog/state topics (retain only latest per key)
- Test key distribution in staging before production: `echo 'key' | kafka-key-format-tool.sh`

**Interview Answer (4-6 lines):**
Partitioning is the most consequential design decision in a Kafka system — it governs ordering boundaries, parallelism, join locality, and skew risk simultaneously. I choose partition keys based on what requires ordering, what will be joined together, and what distributes traffic evenly. Low-cardinality keys cause hot partitions that cap throughput; high-skew keys have the same effect. Partition count determines the maximum consumer parallelism in a group, so I size it for projected peak with headroom, knowing I can increase but cannot decrease. The most common mistake I see is choosing a key for "readability" without analyzing traffic distribution.

---

## 3. Kafka Replication, Durability & ISR

**One-liner:** Durability in Kafka is governed by four settings together — replication factor, acks, min.insync.replicas, and unclean leader election — not by replication factor alone.

**Why it matters:** The most dangerous Kafka misconception is believing RF=3 means "safe." Understanding ISR dynamics is what separates engineers who have debugged data loss from those who haven't.

**Core Concepts:**
- **Replication Factor (RF)** — number of copies of each partition across brokers
- **Leader** — the one broker that handles all reads/writes for a partition
- **Follower** — replicas that copy from leader; serve as failover candidates
- **In-Sync Replica (ISR)** — the set of replicas fully caught up with the leader within `replica.lag.time.max.ms`
- **min.insync.replicas** — minimum number of replicas (including leader) that must ACK a write for it to succeed
- **acks=all** — producer waits for all ISR replicas to ACK; only as strong as ISR size

**Deep Dive:**

**The durability stack:**
```
acks=all + min.insync.replicas=2 + RF=3

Scenario: all 3 replicas healthy
→ write must be ACKed by leader + at least 1 follower
→ durable against single broker failure

Scenario: 1 follower leaves ISR (slow/network issue)
→ ISR = {leader, follower2} → still 2 → write succeeds
→ safe

Scenario: 2 followers leave ISR
→ ISR = {leader only} → 1 < min.insync.replicas=2
→ producer gets NotEnoughReplicasException
→ CORRECT behavior: refuse write rather than risk data loss

Scenario: acks=1 (not acks=all)
→ write ACKed by leader only
→ leader fails before replication → DATA LOSS even with RF=3
```

**Unclean leader election:**
```properties
# DANGER: if set to true, allows an out-of-sync replica to become leader
# This sacrifices durability for availability
unclean.leader.election.enable=false   # Production default

# Only set to true if you explicitly prefer availability over durability
# (e.g., log data where gaps are acceptable)
```

**ISR monitoring:**
```bash
# Check ISR health — any partition with ISR < RF is degraded
kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic payments.transactions.v1

# Sample output:
# Topic: payments.transactions.v1  Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3  ✓
# Topic: payments.transactions.v1  Partition: 1  Leader: 2  Replicas: 1,2,3  Isr: 2,3    ⚠ broker 1 lagging
# Topic: payments.transactions.v1  Partition: 2  Leader: 3  Replicas: 1,2,3  Isr: 3      ✗ ISR shrunk to 1
```

**Best Practices:**
- Production baseline: `RF=3`, `acks=all`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`
- Alert on ISR shrinkage — ISR < RF is a degraded state even if writes still succeed
- Spread replicas across AZs: `--replica-placement` or broker rack awareness
- Never set `min.insync.replicas=RF` — one broker outage will reject all writes (too conservative)
- For high-throughput, low-criticality topics: `acks=1` is acceptable; document the trade-off explicitly

**Interview Answer (4-6 lines):**
`acks=all` alone doesn't guarantee durability — it means "wait for all current ISR members to ACK." If ISR has shrunk to only the leader (due to follower lag or network), `acks=all` behaves like `acks=1`. The real durability guarantee comes from the combination: RF=3 ensures replicas exist, min.insync.replicas=2 ensures at least two copies must ACK a write, and acks=all ensures the producer waits. With unclean.leader.election disabled, we refuse availability in favor of safety when ISR shrinks below min.insync.replicas. This is the correct production posture for financial or critical data.

---

## 4. Kafka Delivery Semantics — At-Least-Once to Exactly-Once

**One-liner:** Exactly-once in Kafka is a narrowly-scoped guarantee for Kafka-to-Kafka pipelines; for external sinks, idempotent design is more practical than claiming exactly-once.

**Why it matters:** Over-claiming exactly-once is one of the most common senior engineering errors. Understanding where the transactional boundary ends is critical for designing correct pipelines.

**Core Concepts:**
- **At-most-once** — fast, no retries; message lost if failure occurs; only for non-critical metrics
- **At-least-once** — retries on failure; duplicates possible; most common default; requires idempotent consumers
- **Exactly-once** — no loss, no duplicates; requires Kafka EOS (producer idempotence + transactions)
- **Idempotent producer** — assigns sequence numbers; broker rejects out-of-order/duplicate batches from retries
- **Kafka transactions** — atomically write to multiple partitions AND commit consumer offsets in one transaction
- **Effectively-once** — at-least-once delivery + idempotent consumer = correct business outcome

**Deep Dive:**

**Producer idempotence configuration:**
```properties
# Idempotent producer — prevents duplicates from producer retries
enable.idempotence=true                     # Default: true in Kafka 3.0+
acks=all                                     # Required for idempotence
retries=Integer.MAX_VALUE                    # Let Kafka retry indefinitely
max.in.flight.requests.per.connection=5      # Safe with idempotence (ordering preserved)
```

**Kafka transactions — consume-process-produce loop:**
```python
from kafka import KafkaProducer, KafkaConsumer
import json

producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    transactional_id='enrichment-service-instance-1',  # Unique per instance
    enable_idempotence=True,
    acks='all',
)
producer.init_transactions()

consumer = KafkaConsumer(
    'raw-events',
    bootstrap_servers=['kafka:9092'],
    group_id='enrichment-service',
    isolation_level='read_committed',  # Only read committed transactional messages
    enable_auto_commit=False,
)

for message in consumer:
    try:
        producer.begin_transaction()
        
        enriched = enrich(message.value)
        producer.send('enriched-events', value=json.dumps(enriched).encode())
        
        # Commit offset AND produce atomically — exactly-once in Kafka-to-Kafka
        producer.send_offsets_to_transaction(
            {message.topic_partition: message.offset + 1},
            consumer.config['group_id']
        )
        producer.commit_transaction()
        
    except Exception:
        producer.abort_transaction()
        raise
```

**The exactly-once boundary problem:**
```
Kafka EOS scope:
  ✓ Producer → Kafka broker (no duplicate writes from retries)
  ✓ Consume-process-produce within Kafka (transactional offset commit)
  ✗ Kafka → PostgreSQL (database doesn't participate in Kafka transaction)
  ✗ Kafka → REST API (no transaction boundary)
  ✗ Kafka → S3/Delta Lake (filesystem operations outside Kafka tx)

For external sinks, use:
  → Idempotent upsert (MERGE on primary key + version)
  → Deduplicate by event_id before writing
  → Outbox + inbox pattern for microservices
```

**Best Practices:**
- Enable idempotent producer for all production pipelines — the overhead is minimal
- Use `isolation.level=read_committed` on consumers reading from transactional producers
- For Kafka-to-database, use MERGE with monotonicity guard rather than INSERT
- Distinguish "Kafka EOS" from "business exactly-once" in every design conversation
- Design idempotent consumers by default; exactly-once EOS is a bonus, not a substitute

**Interview Answer (4-6 lines):**
I distinguish log-level exactly-once from end-to-end exactly-once. Kafka's EOS (idempotent producer + transactions) ensures a consume-process-produce pipeline within Kafka produces no duplicates. But once you write to an external database, S3, or REST API, those systems don't participate in Kafka's transaction — exactly-once no longer holds. For external sinks, I design idempotent consumers: MERGE by primary key with a monotonicity guard so re-processing the same event is a no-op. I prefer saying "effectively-once business outcome" over overclaiming "exactly-once" unless I can prove the full transactional boundary.

---

## 5. Kafka Consumer Groups & Rebalancing

**One-liner:** Consumer groups provide horizontal scaling and failover, but rebalances — especially eager rebalances — are a major hidden source of latency spikes and throughput degradation.

**Why it matters:** Rebalance storms are one of the most common production Kafka incidents. Understanding rebalance protocols and mitigation strategies is what distinguishes operators from architects.

**Core Concepts:**
- **Consumer group** — one or more consumers sharing a group_id; Kafka assigns each partition to exactly one consumer
- **Group Coordinator** — a broker that manages group membership, heartbeats, and partition assignment
- **Eager rebalance** — all consumers stop, give up all partitions, then group re-assigns from scratch (disruptive)
- **Cooperative/Incremental rebalance** — only the affected partitions are reassigned; others continue processing
- **Static membership** — consumers use a persistent `group.instance.id`; tolerates rolling restarts without rebalancing
- **Consumer lag** — how far behind the consumer is from the latest offset; primary health metric

**Deep Dive:**

**Rebalance triggers:**
```
1. New consumer joins the group
2. Consumer leaves (explicit or session timeout)
3. Consumer fails to poll within max.poll.interval.ms
4. Partition count changes
5. Topic subscription changes (new topics matching regex)
```

**Critical consumer configurations:**
```properties
# How long before a consumer is considered dead (heartbeat-based)
session.timeout.ms=45000          # Default 45s; lower = faster failure detection, more rebalances
heartbeat.interval.ms=15000       # Should be 1/3 of session.timeout

# How long a consumer can go without polling before being kicked out
# Set > your longest processing time per poll batch
max.poll.interval.ms=300000       # 5 minutes; critical for batch sinks

# How many records to fetch per poll — tune based on processing time
max.poll.records=500

# Use cooperative rebalance (Kafka 2.4+) — reduces stop-the-world
partition.assignment.strategy=org.apache.kafka.clients.consumer.CooperativeStickyAssignor

# Static membership — survive rolling restarts without rebalance
group.instance.id=consumer-instance-pod-1   # Unique per instance
```

**Consumer lag monitoring:**
```bash
# Per-partition lag — look for skew (some partitions far behind)
kafka-consumer-groups.sh --bootstrap-server kafka:9092 \
  --describe --group fraud-detector

# Output columns: TOPIC | PARTITION | CURRENT-OFFSET | LOG-END-OFFSET | LAG | CONSUMER-ID

# Alert thresholds:
# Lag > 10,000: consumer is slower than producer
# Lag > 100,000: consumer significantly behind, check for hot partitions or slow sink
# Lag = -: no current offset committed = consumer never started or was reset
```

**Rebalance mitigation pattern (Python):**
```python
from kafka import KafkaConsumer
from kafka.rebalance_listener import ConsumerRebalanceListener

class GracefulRebalanceListener(ConsumerRebalanceListener):
    def __init__(self, consumer, buffer):
        self.consumer = consumer
        self.buffer = buffer
    
    def on_partitions_revoked(self, revoked):
        # Flush buffered records BEFORE giving up partitions
        # This prevents in-flight records from being re-processed by new consumer
        self.buffer.flush()
        self.consumer.commit()  # Commit current offset
        print(f"Partitions revoked: {revoked}, committed offsets")
    
    def on_partitions_assigned(self, assigned):
        print(f"Partitions assigned: {assigned}")

consumer = KafkaConsumer(
    'orders',
    bootstrap_servers=['kafka:9092'],
    group_id='order-processor',
    enable_auto_commit=False,
    partition_assignment_strategy=['CooperativeStickyAssignor'],
)
consumer.subscribe(['orders'], listener=GracefulRebalanceListener(consumer, buffer))
```

**Best Practices:**
- Use `CooperativeStickyAssignor` for all production consumers — reduces rebalance disruption significantly
- Set `group.instance.id` for stable consumers (K8s pods with persistent identity) — eliminates rolling-restart rebalances
- Set `max.poll.interval.ms` higher than your worst-case processing time per batch
- Never do long synchronous work inside the poll loop — hand off to a thread pool, commit separately
- Monitor rebalance frequency as a first-class metric; more than 1/hour indicates a design issue

**Interview Answer (4-6 lines):**
Consumer groups scale consumption by assigning partitions to consumers — each partition goes to exactly one consumer, so parallelism is capped by partition count. The hidden danger is rebalancing: whenever a consumer joins, leaves, or times out, all partition assignments are renegotiated. With the default eager rebalance, every consumer stops processing during the rebalance — at high throughput, this causes visible latency spikes. The solution is the cooperative/incremental rebalance (CooperativeStickyAssignor) combined with static membership for stable consumers, reducing rebalance to only moving the affected partitions while others continue processing.

---

## 6. Kafka Schema Registry & Schema Evolution

**One-liner:** Schema Registry enforces compatibility contracts between producers and consumers so schema changes don't silently break downstream consumers.

**Why it matters:** Schema evolution is a production governance concern, not just a serialization choice. Without Schema Registry, a producer schema change can corrupt or crash all consumers without warning.

**Core Concepts:**
- **Schema Registry** — central repository for Avro/Protobuf/JSON schemas; enforces compatibility on registration
- **Subject** — schema namespace; by default `{topic}-key` and `{topic}-value`
- **Schema ID** — compact integer embedded in each Kafka message; consumer fetches schema by ID
- **Compatibility modes** — BACKWARD (new can read old), FORWARD (old can read new), FULL (both), NONE
- **Avro** — most common CDC schema format; compact binary, schema evolution built-in
- **Schema evolution** — adding/removing/renaming fields; each change has compatibility implications

**Deep Dive:**

**Compatibility rules:**
```
BACKWARD (default):
  New schema can read data written with old schema
  Safe: add optional field with default
  Unsafe: remove field, change type, add required field without default

FORWARD:
  Old schema can read data written with new schema
  Safe: remove optional field
  Unsafe: add new field (old consumer can't handle unknown fields in JSON)

FULL = BACKWARD + FORWARD:
  Best for long-lived topics with many consumers

NONE:
  No enforcement; dangerous for production
```

**Schema evolution change type matrix:**
| Change | Backward? | Forward? | Recommended Action |
|--------|-----------|----------|-------------------|
| Add nullable field with default | ✓ | ✓ | Safe; bump minor version |
| Add NOT NULL field | ✗ | ✓ | Bump major; migrate consumers first |
| Remove optional field | ✓ | ✗ | Bump minor; ensure no consumers use it |
| Remove required field | ✗ | ✗ | Major version; create new topic |
| Rename field | ✗ | ✗ | Add alias in Avro schema; major version |
| Widen type (INT→BIGINT) | ✓ | ✗ | Safe in Avro promotion rules |
| Narrow type (BIGINT→INT) | ✗ | ✗ | Never do this; add new field instead |

**Producer/consumer with Confluent Schema Registry:**
```python
from confluent_kafka import Producer, Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

sr_client = SchemaRegistryClient({"url": "http://schema-registry:8081"})

# Avro schema
order_schema_str = """
{
  "type": "record",
  "name": "Order",
  "namespace": "com.company.payments",
  "fields": [
    {"name": "order_id", "type": "string"},
    {"name": "amount",   "type": "double"},
    {"name": "currency", "type": "string", "default": "USD"},
    {"name": "metadata", "type": ["null", "string"], "default": null}
  ]
}
"""

# Producer with Avro serializer
avro_serializer = AvroSerializer(sr_client, order_schema_str)
producer = Producer({"bootstrap.servers": "kafka:9092"})

def delivery_report(err, msg):
    if err: print(f"Delivery failed: {err}")

producer.produce(
    topic="payments.orders.v1",
    key="order-123",
    value=avro_serializer(
        {"order_id": "O-123", "amount": 99.99, "currency": "USD"},
        SerializationContext("payments.orders.v1", MessageField.VALUE)
    ),
    on_delivery=delivery_report
)
producer.flush()

# Consumer with Avro deserializer
avro_deserializer = AvroDeserializer(sr_client)  # Fetches schema by ID from message
consumer = Consumer({
    "bootstrap.servers": "kafka:9092",
    "group.id": "order-processor",
    "auto.offset.reset": "earliest",
})
consumer.subscribe(["payments.orders.v1"])
```

**Best Practices:**
- Enforce `FULL` compatibility for high-traffic, multi-consumer topics
- Never set compatibility to `NONE` in production
- Use Avro with default values for all new fields to ensure backward compatibility
- Version topics by major version: `payments.orders.v1`, `payments.orders.v2`; don't mutate breaking schemas in-place
- Automate schema registration in CI/CD: reject PRs that introduce incompatible schema changes
- Monitor schema version count per topic; > 20 versions = schema debt requiring cleanup

**Interview Answer (4-6 lines):**
Schema Registry provides the contract enforcement layer between producers and consumers — without it, a producer can change a schema and silently break every consumer at runtime. It stores Avro/Protobuf schemas indexed by ID; producers embed the schema ID in each message, consumers fetch the schema by ID to deserialize. Compatibility modes define what changes are allowed: BACKWARD lets new consumers read old data, FORWARD lets old consumers read new data, FULL requires both. I enforce FULL compatibility on production topics and treat schema changes like API versioning — breaking changes require a new topic version rather than mutating existing contracts.

---

## 7. Kafka Connect & Debezium CDC

**One-liner:** Kafka Connect is a scalable connector framework; Debezium runs within it to capture database changes via transaction log reading (log-based CDC) with seconds of latency.

**Why it matters:** Log-based CDC is the gold standard for real-time data ingestion from databases — it reads the transaction log rather than polling the table, giving sub-minute latency with minimal source DB load, and capturing true deletes.

**Core Concepts:**
- **Kafka Connect** — distributed integration framework; workers load connector plugins; scales horizontally
- **Source connector** — reads from external systems into Kafka (e.g., Debezium)
- **Sink connector** — writes from Kafka to external systems (e.g., S3, Elasticsearch, JDBC)
- **SMT (Single Message Transformation)** — lightweight transforms applied per message in the connector
- **Debezium** — open-source CDC engine; reads MySQL binlog, PostgreSQL WAL, Oracle LogMiner, MongoDB oplog
- **WAL/binlog** — database transaction log; Debezium reads it without touching application tables
- **Replication slot** (PostgreSQL) — server-side cursor that retains WAL segments until consumed

**Deep Dive:**

**CDC approaches comparison:**
| Approach | Latency | Source Load | Captures Deletes | Reliability |
|----------|---------|-------------|-----------------|-------------|
| Log-based (Debezium) | Seconds | Very low | Yes | High |
| Query-based (polling) | Minutes | Medium | No (unless soft delete) | Medium |
| Trigger-based | Seconds | High | Yes | Medium |
| Dual-write | Milliseconds | None | Yes | Low (no atomicity) |

**Debezium event structure:**
```json
{
  "before": {"order_id": "O1001", "status": "CONFIRMED"},
  "after":  {"order_id": "O1001", "status": "SHIPPED"},
  "op": "u",
  "ts_ms": 1711100400000,
  "source": {
    "db": "orders_db", "schema": "public", "table": "orders",
    "lsn": 24059250, "txId": 491
  }
}
```

**PostgreSQL Debezium connector (production config):**
```json
{
  "name": "postgres-orders-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres.company.com",
    "database.dbname": "orders_db",
    "database.server.name": "orders-prod",
    "plugin.name": "pgoutput",
    "slot.name": "debezium_slot",
    "table.include.list": "public.orders,public.customers",
    "snapshot.mode": "initial",
    "key.converter": "io.confluent.kafka.serializers.KafkaAvroSerializer",
    "value.converter": "io.confluent.kafka.serializers.KafkaAvroSerializer",
    "key.converter.schema.registry.url": "http://schema-registry:8081",
    "value.converter.schema.registry.url": "http://schema-registry:8081",
    "heartbeat.interval.ms": "10000",
    "slot.drop.on.stop": "false",
    "transforms": "unwrap",
    "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    "transforms.unwrap.delete.handling.mode": "rewrite",
    "errors.deadletterqueue.topic.name": "cdc-dlq.orders-prod",
    "max.batch.size": "2048",
    "max.queue.size": "16384"
  }
}
```

**PostgreSQL setup for Debezium:**
```sql
-- Enable logical replication
ALTER SYSTEM SET wal_level = 'logical';
ALTER SYSTEM SET max_replication_slots = 10;

-- Create Debezium user
CREATE ROLE debezium_user REPLICATION LOGIN PASSWORD 'secure_password';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium_user;
CREATE PUBLICATION dbz_publication FOR TABLE orders, customers;

-- Monitor replication slot lag (CRITICAL — slot bloat fills disk)
SELECT
    slot_name,
    active,
    pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) / 1024 / 1024 AS lag_mb
FROM pg_replication_slots
WHERE slot_type = 'logical';
-- Alert if lag_mb > 10240 (10GB)
```

**Best Practices:**
- **Never** set `slot.drop.on.stop=true` in production — drops WAL position, requires full re-snapshot on restart
- Monitor replication slot lag daily; unmonitored lag can fill the disk and crash PostgreSQL
- Set `heartbeat.interval.ms=10000` — without heartbeats, a quiet table never advances the slot position
- Use `snapshot.mode=initial` for first deployment; `schema_only` if you already have history loaded
- Apply `ExtractNewRecordState` SMT to flatten the envelope (removes before/after nesting) for sink consumers
- Use DLQ for all connectors to prevent one bad record from halting the entire connector

**Interview Answer (4-6 lines):**
Log-based CDC is the gold standard for near-real-time ingestion because it reads the database's transaction log — not the tables — giving sub-second capture latency with near-zero source database impact, and capturing hard deletes. Debezium runs as a Kafka Connect plugin, reads MySQL binlog or PostgreSQL WAL, and produces structured before/after events to Kafka topics. The key operational risk unique to PostgreSQL is replication slot bloat: if the Debezium connector stops without the slot being dropped, PostgreSQL accumulates WAL files indefinitely. I monitor slot lag with a Prometheus alert, and always use heartbeats to keep the slot position advancing even on quiet tables.

---

## 8. Transactional Outbox Pattern

**One-liner:** The Outbox pattern atomically writes a business event to a database table alongside the business entity, then CDC ships it to Kafka — eliminating the dual-write race condition.

**Why it matters:** The most common microservice messaging failure is the dual-write problem: write to DB succeeds, Kafka publish fails → event is silently lost. The Outbox pattern makes event publishing as reliable as the database transaction itself.

**Core Concepts:**
- **Dual-write problem** — writing to DB and Kafka in sequence without atomicity; crash between the two = inconsistency
- **Outbox table** — a staging table in the source database; transactional event log
- **CDC on outbox** — Debezium captures outbox inserts and routes them to Kafka
- **Outbox Event Router SMT** — Debezium transform that routes events to topic based on aggregate type
- **Inbox pattern** — consumer-side equivalent; write incoming event to inbox table before processing

**Deep Dive:**

```sql
-- Step 1: Create outbox table
CREATE TABLE outbox_events (
    event_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_id   VARCHAR(50) NOT NULL,    -- e.g., order_id
    aggregate_type VARCHAR(50) NOT NULL,    -- e.g., 'Order'
    event_type     VARCHAR(100) NOT NULL,   -- e.g., 'OrderShipped'
    payload        JSONB NOT NULL,
    created_at     TIMESTAMP DEFAULT NOW()
);

-- Step 2: Application code — write both tables in ONE transaction
BEGIN;
    UPDATE orders SET status = 'SHIPPED', shipped_at = NOW()
    WHERE order_id = 'O1001';
    
    INSERT INTO outbox_events (aggregate_id, aggregate_type, event_type, payload)
    VALUES (
        'O1001', 'Order', 'OrderShipped',
        '{"order_id":"O1001","shipped_at":"2024-03-20T10:30:00Z"}'::jsonb
    );
COMMIT;
-- ACID ensures: both succeed or both fail — no phantom events, no lost events
```

```json
// Step 3: Debezium Outbox Event Router SMT config
{
  "transforms": "outbox",
  "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
  "transforms.outbox.table.field.event.id": "event_id",
  "transforms.outbox.table.field.event.key": "aggregate_id",
  "transforms.outbox.table.field.event.type": "event_type",
  "transforms.outbox.table.field.event.payload": "payload",
  "transforms.outbox.route.by.field": "aggregate_type",
  "transforms.outbox.route.topic.replacement": "outbox.event.${routedByValue}"
}
// Order events → Kafka topic: outbox.event.Order
// Customer events → Kafka topic: outbox.event.Customer
```

**Why not just publish to Kafka directly:**
```
Option A: Publish to Kafka, THEN write to DB
  - Kafka publish succeeds, DB write fails → event exists but entity doesn't → PHANTOM EVENT

Option B: Write to DB, THEN publish to Kafka
  - DB write succeeds, Kafka publish fails → entity updated, no event → SILENT LOSS

Option C: Outbox pattern
  - DB transaction: update entity + insert to outbox → atomic
  - CDC ships outbox event to Kafka
  - If CDC fails → Kafka consumer sees nothing; DB is the source of truth; retryable
  - ✓ No phantom events, no silent loss
```

**Best Practices:**
- Archive or delete processed outbox rows to prevent table growth (soft-delete + periodic purge)
- Add `processed` flag + Debezium heartbeat to detect stuck outbox events
- Use `event_id` as Kafka message key for deduplication at consumers
- Inbox pattern at consumer: write received event to local inbox table before processing — enables exactly-once consumer logic
- Monitor outbox table row count; growth indicates CDC is lagging

**Interview Answer (4-6 lines):**
The dual-write problem is that writing to a database and publishing to Kafka are two separate operations — a crash between them creates inconsistency. The Outbox pattern solves this by writing both the business entity update AND an event record to an outbox table within a single database transaction. CDC (Debezium) then picks up the outbox insert and publishes it to Kafka. The database's ACID guarantee means either both writes succeed or both fail — no lost events, no phantom events. This pattern is the standard for microservices that need reliable event publishing without distributed transactions.

---

## 9. Kafka Performance Tuning

**One-liner:** Kafka performance problems are almost always partitioning design, producer batching, or sink slowness — not broker capacity — and adding brokers is rarely the right first fix.

**Why it matters:** At scale, tuning Kafka is the difference between a $50K/month cluster and a $200K/month cluster. Most bottlenecks are design issues, not hardware issues.

**Core Concepts:**
- **Throughput** — governed by batching, compression, partition count, producer parallelism
- **Latency** — governed by `linger.ms`, `acks`, replication lag, consumer fetch settings
- **Backpressure** — producer blocks or throws when broker is overwhelmed; correct behavior to protect cluster
- **Compression** — `zstd` gives best ratio; `lz4` for lowest latency; `snappy` for balance
- **Batching** — `linger.ms` waits up to N ms before sending a batch; `batch.size` is max bytes per batch

**Deep Dive:**

**Producer tuning for high throughput:**
```properties
# High-throughput, durable producer baseline
acks=all
enable.idempotence=true
retries=2147483647                          # MAX_VALUE — retry forever
max.in.flight.requests.per.connection=5     # Safe with idempotence

# Batching — primary throughput lever
linger.ms=20                               # Wait 20ms for batch to fill
batch.size=65536                           # 64KB batch size (default 16KB)
buffer.memory=67108864                     # 64MB producer buffer

# Compression — critical for network-bound clusters
compression.type=zstd                      # Best ratio (20-30% of original size)

# For lower latency (at throughput cost):
linger.ms=0                                # Send immediately
compression.type=none
```

**Consumer tuning for throughput:**
```properties
# Fetch large batches at once
fetch.min.bytes=65536                      # Wait for 64KB before returning
fetch.max.wait.ms=500                      # Max wait for fetch.min.bytes
max.poll.records=1000                      # Fetch 1000 records per poll
fetch.max.bytes=52428800                   # 50MB max per fetch

# Reduce rebalance risk
max.poll.interval.ms=600000                # 10 min max processing time
session.timeout.ms=45000
heartbeat.interval.ms=15000
```

**Broker-level bottleneck checklist:**
```
1. Disk I/O — check: iostat; Kafka likes sequential I/O, bad for compaction-heavy topics
2. Network — check: sar -n DEV; replication + consumer fetch + producer writes compete
3. Controller load — too many partitions/topics hurts metadata stability (cap ~200K partitions/cluster)
4. Page cache pressure — Kafka uses OS page cache heavily; if OS swaps, performance collapses
5. JVM GC — large heap = long GC pauses = ISR lag = rebalances; keep heap < 6GB
```

**Message size guidelines:**
```
Optimal: 1KB - 100KB per message
Acceptable: 100KB - 1MB

> 1MB messages:
  - hurt batching efficiency (one message fills a batch)
  - slow replication (large replicas)
  - GC pressure in consumers
  - cause latency spikes

Pattern: store large payload in S3, send reference pointer + metadata in Kafka
```

**Best Practices:**
- Enable compression at producer level — `zstd` reduces storage and network by 60-80%
- Tune batching before adding partitions or brokers
- Keep message sizes under 1MB; use S3 claim check pattern for large payloads
- Monitor per-partition lag, not just total lag — skew is the hidden bottleneck
- Cap cluster partition count; > 200K partitions on a Kafka cluster causes controller instability
- Use rack-aware replica placement to prevent all replicas on same AZ from failing together

**Interview Answer (4-6 lines):**
Most Kafka performance problems I've seen are not broker capacity issues — they're producer batching too small (linger.ms=0), poor partition key causing hot partitions, compression disabled, or the sink (database/S3/API) being the actual bottleneck. My tuning sequence: first check partition distribution and consumer lag by partition; if skew is found, investigate partition key; then check producer batch sizes and compression; then check sink write latency. Adding brokers solves storage and replication bandwidth but rarely solves the actual bottleneck. The highest-impact single change is usually enabling zstd compression.

---

## 10. Streaming Fundamentals — Event Time, Watermarks, Windowing

**One-liner:** Correct streaming requires separating when-an-event-happened (event time) from when-it-was-processed (processing time), with watermarks as a heuristic threshold for when to close a window.

**Why it matters:** Processing-time systems look simple until out-of-order events from mobile devices, CDC lag, or cross-region transport break correctness. Event time + watermarks are how production streaming systems handle the real world.

**Core Concepts:**
- **Event time** — timestamp embedded in the event by the producer at occurrence time
- **Processing time** — when the event arrives at the streaming engine; always later than event time
- **Ingestion time** — when the event enters the streaming system (broker timestamp)
- **Out-of-order events** — events arriving after events with later event timestamps; universal in production
- **Watermark** — system confidence threshold: "all events with timestamp ≤ W have arrived"; heuristic, not fact
- **Allowed lateness** — how long after window close to still accept late events
- **Window** — bounded time slice over which aggregations are computed

**Deep Dive:**

**Time domain comparison:**
| Dimension | Event Time | Processing Time | Ingestion Time |
|-----------|-----------|----------------|---------------|
| Correctness | Correct for business logic | Can be wrong for delayed events | Middle ground |
| Simplicity | Complex (watermarks needed) | Simple (no late data handling) | Simple |
| Use case | Fraud detection, billing, analytics | Operational metrics, alerts | Log aggregation |
| Reprocessing | Produces same results | Different results on replay | Middle |

**Watermark strategies:**
```
Bounded-out-of-order watermark:
  watermark = max(event_time seen) - allowed_skew

E.g., allowed_skew = 5 minutes:
  If latest event seen has timestamp 10:30 → watermark = 10:25
  All windows ending at ≤ 10:25 can be closed

Aggressive (low skew): 
  → lower latency, more late events dropped
Conservative (high skew):
  → higher latency, more state buffered, fewer drops

Perfect watermark: only exists if source guarantees order (rare in practice)
```

**Window types:**
```
Tumbling window (non-overlapping):
  [10:00–10:05] [10:05–10:10] [10:10–10:15]
  Use: session-less aggregation, billing periods

Sliding window (overlapping):
  [10:00–10:05], [10:01–10:06], [10:02–10:07]
  Use: moving averages, rolling counts
  Cost: each event is in multiple windows → higher state + compute

Session window (gap-based):
  [10:00–10:07] (gap 5min) [10:12–10:15]
  Use: user session analytics, clickstream
  Cost: unbounded duration; careful state management needed

Late event handling:
  Option 1: drop (fast, lossy)
  Option 2: side output (route to separate stream for analysis)
  Option 3: update + reemit (correct output, but correction downstream)
```

**Flink event-time window SQL:**
```sql
-- Tumbling 5-minute window on event time
SELECT 
    TUMBLE_START(event_time, INTERVAL '5' MINUTE) AS window_start,
    customer_id,
    SUM(amount) AS total_amount,
    COUNT(*) AS event_count
FROM orders
GROUP BY TUMBLE(event_time, INTERVAL '5' MINUTE), customer_id;

-- Stream-stream join with temporal bound (prevents unbounded state)
SELECT p.payment_id, o.order_id, p.amount
FROM payments p
JOIN orders o
  ON p.order_id = o.order_id
  AND p.event_time BETWEEN o.event_time AND o.event_time + INTERVAL '15' MINUTE;
```

**Best Practices:**
- Always use event time for business-critical aggregations; processing time only for operational health metrics
- Set watermark lag based on actual late event distribution from production data, not guesses
- Monitor dropped-late-event rate as a production metric; rising rate = watermark too aggressive
- Session windows with infinite gap = state leak; always set a max session duration
- Separate raw immutable log from processed output — enables re-windowing with different watermarks on replay

**Interview Answer (4-6 lines):**
Processing time is simpler but incorrect for business logic when events can arrive late — mobile devices, network retries, and CDC lag routinely deliver events out of order. Event time uses the timestamp in the event itself; watermarks tell the engine "I'm confident enough to close windows up to this point." The watermark is a heuristic tradeoff: set it too tight and you drop late arrivals affecting correctness; too loose and state grows, latency increases, and costs rise. In production, I set watermarks based on observed P99 lateness distribution, monitor dropped-late-event counts, and explicitly design late event handling — usually side output for audit, not silent discard.

---

## 11. Spark Structured Streaming

**One-liner:** Spark Structured Streaming runs continuous micro-batch queries over streaming sources with the same DataFrame/SQL API as batch, enabling batch-streaming code unification.

**Why it matters:** Most Databricks/Lakehouse streaming workloads use Structured Streaming. Understanding trigger modes, watermarks, foreachBatch, and checkpoint mechanics is essential for the lakehouse data engineer.

**Core Concepts:**
- **Micro-batch** — default mode; processes new records in time intervals (trigger interval); latency = seconds
- **Continuous processing** — experimental; sub-millisecond latency; limited operators supported
- **Input table** — abstraction: streaming source treated as an ever-growing table
- **Result table** — output of the streaming query; append/update/complete output modes
- **Checkpoint** — WAL storing query metadata + state; enables fault recovery
- **foreachBatch** — custom function applied to each micro-batch DataFrame; enables arbitrary sinks

**Deep Dive:**

**Structured Streaming modes:**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, sum as spark_sum
from pyspark.sql.types import StructType, StringType, DoubleType, TimestampType

spark = SparkSession.builder \
    .appName("OrdersStreaming") \
    .config("spark.sql.shuffle.partitions", "20") \
    .getOrCreate()

# Read from Kafka
orders_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "payments.orders.v1") \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

# Parse JSON
schema = StructType() \
    .add("order_id", StringType()) \
    .add("customer_id", StringType()) \
    .add("amount", DoubleType()) \
    .add("event_time", TimestampType())

parsed = orders_stream \
    .select(from_json(col("value").cast("string"), schema).alias("d")) \
    .select("d.*")

# Windowed aggregation with watermark
agg = parsed \
    .withWatermark("event_time", "10 minutes") \
    .groupBy(
        window("event_time", "5 minutes"),
        "customer_id"
    ) \
    .agg(spark_sum("amount").alias("total_spend"))
```

**Trigger modes:**
```python
# Default: process as fast as possible (new micro-batch when previous completes)
query = agg.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3://bucket/checkpoints/orders-agg/") \
    .start()

# Fixed interval: process every N seconds
query = agg.writeStream \
    .trigger(processingTime="30 seconds") \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3://bucket/checkpoints/orders-agg/") \
    .start()

# Once: process all available data and stop (useful for scheduled batch-on-stream)
query = agg.writeStream \
    .trigger(once=True) \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "s3://bucket/checkpoints/orders-agg/") \
    .start()

# AvailableNow: like Once but in multiple micro-batches (Spark 3.3+)
query = agg.writeStream \
    .trigger(availableNow=True) \
    .format("delta") \
    .outputMode("complete") \
    .start()
```

**foreachBatch for custom sink logic:**
```python
from delta.tables import DeltaTable

DELTA_PATH = "s3://data-lake/orders_aggregated/"

def upsert_to_delta(batch_df, batch_id):
    """Idempotent upsert: safe to re-run same batch_id"""
    if batch_df.rdd.isEmpty():
        return
    
    if DeltaTable.isDeltaTable(spark, DELTA_PATH):
        delta_table = DeltaTable.forPath(spark, DELTA_PATH)
        delta_table.alias("t").merge(
            batch_df.alias("s"),
            "t.customer_id = s.customer_id AND t.window = s.window"
        ).whenMatchedUpdateAll() \
         .whenNotMatchedInsertAll() \
         .execute()
    else:
        batch_df.write.format("delta").mode("overwrite").save(DELTA_PATH)

query = parsed.writeStream \
    .foreachBatch(upsert_to_delta) \
    .option("checkpointLocation", "s3://bucket/checkpoints/cdc-orders/") \
    .trigger(processingTime="30 seconds") \
    .start()

query.awaitTermination()
```

**Output modes:**
| Mode | Use Case | Constraint |
|------|---------|-----------|
| `append` | New rows only; immutable output | No aggregation with updates |
| `update` | Only changed rows per trigger | Aggregations with watermark |
| `complete` | Full result table each trigger | Aggregations; beware data volume |

**Best Practices:**
- Always set checkpoint location; without it, job cannot recover after restart
- Use `foreachBatch` + Delta MERGE for idempotent writes — safe to re-run on task failure
- Set `spark.sql.shuffle.partitions` to 2-3x your cluster cores, not the default 200
- Monitor watermark lag with `StreamingQueryListener` or Spark UI streaming tab
- Use `trigger(availableNow=True)` instead of `trigger(once=True)` in Spark 3.3+ — more efficient for large backlogs

**Interview Answer (4-6 lines):**
Spark Structured Streaming processes streaming data as continuous micro-batches using the same DataFrame API as batch — every query is `spark.readStream...writeStream`. The checkpoint stores both Kafka offsets and operator state, enabling exactly-once recovery: on restart, Spark re-reads from the last committed offset. For sinks that don't support streaming natively, I use `foreachBatch` with Delta MERGE — each micro-batch is an idempotent upsert keyed by business ID, so task retries are safe. The trade-off vs Flink is latency: Spark's minimum is ~seconds vs Flink's sub-second, but Spark's deep Delta Lake integration and batch-stream code unification make it the default choice for lakehouse architectures.

---

## 12. Apache Flink — True Streaming Engine

**One-liner:** Flink is a stateful, event-time-first stream processor offering sub-second latency, sophisticated windowing, and complex event processing that Spark's micro-batch model cannot match.

**Why it matters:** For latency-sensitive workloads (fraud detection, real-time scoring, sub-second alerting) or complex stateful logic (CEP, large keyed state), Flink is the industry standard. Understanding when Flink wins over Spark is an architect-level competency.

**Core Concepts:**
- **True streaming** — processes each event individually as it arrives, not in batches
- **Event time** — first-class citizen; watermarks built into the execution engine
- **Managed state** — keyed state (per-key) and operator state; backed by RocksDB for large state
- **Checkpoint** — distributed snapshot of all operator states; enables exactly-once recovery
- **Savepoint** — manually triggered checkpoint; enables version upgrades and job migration
- **CEP** — Complex Event Processing; pattern matching over event sequences (e.g., login → failure → retry = brute force)
- **Table API / Flink SQL** — SQL interface over Flink streaming; unified batch/stream

**Deep Dive:**

**Flink vs Spark Structured Streaming:**
| Dimension | Flink | Spark Structured Streaming |
|-----------|-------|---------------------------|
| Processing model | True streaming (per event) | Micro-batch |
| Latency | Sub-second (< 100ms possible) | Seconds (100ms–10s) |
| Event time | Native, built-in | Available but more complex |
| Stateful operators | Rich, scalable (RocksDB) | Good but less flexible |
| CEP | Native (FlinkCEP library) | Not native |
| Lakehouse integration | Via Flink+Iceberg/Delta | Deep Spark+Delta integration |
| ML/Analytics ecosystem | Limited | Rich (MLlib, pandas UDFs) |
| Operational complexity | Higher | Lower (especially on Databricks) |
| Best for | Low-latency, complex stateful | Lakehouse, batch-stream unification |

**Flink DataStream API (stateful aggregation):**
```python
# PyFlink — stateful windowed aggregation with event time
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import FlinkKafkaConsumer, FlinkKafkaProducer
from pyflink.common.watermark_strategy import WatermarkStrategy
from pyflink.common.time import Duration
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.common import Time

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(8)
env.enable_checkpointing(60000)  # Checkpoint every 60 seconds

# Watermark strategy: bounded out-of-order by 5 minutes
watermark_strategy = WatermarkStrategy \
    .for_bounded_out_of_orderness(Duration.of_minutes(5)) \
    .with_timestamp_assigner(lambda event, _: event.event_time_ms)

stream = env \
    .from_source(kafka_source, watermark_strategy, "Kafka Source") \
    .key_by(lambda e: e.customer_id) \
    .window(TumblingEventTimeWindows.of(Time.minutes(5))) \
    .aggregate(SumAggregator(), WindowResultFunction())

stream.add_sink(kafka_sink)
env.execute("Fraud Feature Aggregation")
```

**Flink SQL (stream-table join):**
```sql
-- Register Kafka as a Flink table source
CREATE TABLE orders (
    order_id    STRING,
    customer_id STRING,
    amount      DOUBLE,
    event_time  TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'payments.orders.v1',
    'properties.bootstrap.servers' = 'kafka:9092',
    'format' = 'json'
);

-- Register static dimension table (lookup join — no state expiry issue)
CREATE TABLE customers (
    customer_id STRING,
    tier        STRING,
    region      STRING,
    PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
    'connector' = 'jdbc',
    'url' = 'jdbc:postgresql://db:5432/crm',
    'table-name' = 'customers'
);

-- Streaming enrichment join
SELECT o.order_id, o.amount, c.tier, c.region
FROM orders o
LEFT JOIN customers FOR SYSTEM_TIME AS OF o.event_time c
  ON o.customer_id = c.customer_id;
```

**Checkpoint and savepoint:**
```bash
# Trigger savepoint before deployment (Flink 1.16+)
flink savepoint {job_id} s3://flink-savepoints/my-job/v2-upgrade/

# Resume from savepoint with new code version
flink run -s s3://flink-savepoints/my-job/v2-upgrade/ new-job.jar

# This is how you do zero-downtime Flink job upgrades
```

**Best Practices:**
- Use incremental checkpointing with RocksDB backend for large state (reduces checkpoint size by 90%)
- Set state TTL to bound state growth: `StateTtlConfig.newBuilder(Time.days(7)).build()`
- Use async I/O for external enrichment lookups — avoids blocking the processing thread
- Monitor checkpoint duration and failures; long checkpoints indicate state size issues
- Use savepoints for deployments; never update running Flink jobs without savepointing first

**Interview Answer (4-6 lines):**
Flink's advantage over Spark Structured Streaming is true per-event streaming with sub-second latency, native event-time semantics, and rich stateful processing including CEP. For fraud detection, real-time feature engineering, or complex pattern matching over event sequences, Flink is the right tool. The trade-off is operational complexity: Flink requires managing checkpoints, savepoints, and state backends (RocksDB), and lacks Spark's deep ecosystem integration with Delta Lake and ML libraries. My decision framework: if latency > 10 seconds is acceptable and the team runs on Databricks, Structured Streaming wins; if sub-second latency or native CEP is required, Flink wins.

---

## 13. Kafka Streams — Embedded Processing

**One-liner:** Kafka Streams is a lightweight, app-embedded library for building stateful stream processors that live inside your Java/Kotlin application without a separate cluster.

**Why it matters:** For microservices that need stream processing without the operational overhead of Flink or Spark clusters, Kafka Streams provides exactly-once semantics and stateful processing with zero additional infrastructure.

**Core Concepts:**
- **Embedded library** — runs inside your JVM application; no separate cluster; scales by running more instances
- **KStream** — unbounded stream of events; each message processed once
- **KTable** — materialized view of a compacted topic; represents current state per key
- **GlobalKTable** — broadcast table available to all stream tasks (for enrichment joins without repartitioning)
- **State store** — local RocksDB per task; backed by changelog Kafka topic for fault tolerance
- **Interactive queries** — expose state store as query API (for serving enriched state)

**Deep Dive:**

**Topology concepts:**
```
KStream (unbounded events)           KTable (current state per key)
Orders: [create, update, cancel] → ← Customers: {id → tier, name}

Stream-table join: enrich each order event with customer tier
(No shuffle needed with GlobalKTable — broadcast to all tasks)
```

**Kafka Streams DSL example:**
```java
// Order enrichment topology
StreamsBuilder builder = new StreamsBuilder();

// Read order events stream
KStream<String, Order> orders = builder.stream("payments.orders.v1");

// Read customer state as GlobalKTable (broadcast to all tasks — no repartition)
GlobalKTable<String, Customer> customers = builder.globalTable("customers.state.v1");

// Enrich orders with customer tier
KStream<String, EnrichedOrder> enriched = orders.join(
    customers,
    (orderId, order) -> order.getCustomerId(),  // Join key extractor
    (order, customer) -> new EnrichedOrder(order, customer.getTier())
);

// Aggregate: total spend per customer per hour
enriched
    .groupBy((k, v) -> v.getCustomerId())
    .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofHours(1)))
    .aggregate(
        SpendAggregate::new,
        (key, value, aggregate) -> aggregate.add(value.getAmount()),
        Materialized.as("customer-hourly-spend")  // Named store for interactive queries
    )
    .toStream()
    .to("customer-spend-hourly.v1");

KafkaStreams app = new KafkaStreams(builder.build(), config);
app.start();
```

**When to use Kafka Streams vs Flink:**
| Factor | Kafka Streams | Flink |
|--------|--------------|-------|
| Deployment | Embedded in app | Separate cluster |
| State | Local RocksDB | RocksDB + distributed |
| Scale | Add app instances | Add task managers |
| Latency | Sub-second | Sub-second |
| Complex windowing | Good | Better |
| Cross-domain joins | Harder (single Kafka cluster) | Easier |
| Best for | Microservice-embedded processing | Platform-wide stream processing |

**Best Practices:**
- Use `GlobalKTable` for reference/dimension data — avoids repartition shuffle for enrichment
- Enable EOS (`processing.guarantee=exactly_once_v2`) for financial data
- Size `num.stream.threads` to number of CPU cores per instance
- Use `named` state stores for interactive query support
- Monitor `consumer_lag` metric published by Kafka Streams to JMX

**Interview Answer (4-6 lines):**
Kafka Streams is the right choice when you need stream processing embedded in a microservice without operating a separate cluster. It provides exactly-once semantics, stateful operations, and windowed aggregations using a pure Kafka topology — the state store changelog is itself a Kafka topic, so failure recovery is just replaying the changelog. The limitation is scale: it's tightly coupled to a single Kafka cluster, less flexible for complex multi-source joins, and lacks the advanced event-time semantics of Flink. I use Kafka Streams for per-service enrichment and aggregation, and Flink or Spark Streaming for cross-domain platform-level stream processing.

---

## 14. Stateful Stream Processing

**One-liner:** Stateful stream processing is harder than stateless because it requires managing state size growth, hot keys, checkpoint overhead, and recovery time under failure — state is the real cost center.

**Why it matters:** Almost every meaningful streaming pipeline is stateful — deduplication, windowed aggregation, stream-stream joins, session tracking. Understanding state management failure modes is what separates architects from developers.

**Core Concepts:**
- **Keyed state** — state partitioned by a key; each key has its own state bucket
- **Operator state** — state per operator instance, not per key (e.g., offset tracking)
- **RocksDB backend** — disk-based state store; handles state larger than memory; default for Flink production
- **Checkpoint** — consistent snapshot of all operator states + source offsets; enables recovery
- **State TTL** — time-to-live for state entries; prevents unbounded state growth
- **Hot key** — a key that receives disproportionate traffic → one task is a bottleneck

**Deep Dive:**

**State management patterns:**
```python
# Flink keyed state — deduplication with TTL
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.common import Types
from pyflink.datastream.functions import KeyedProcessFunction

class DeduplicateFunction(KeyedProcessFunction):
    def open(self, runtime_context):
        # State: "have I seen this event_id?" with 24-hour TTL
        state_descriptor = ValueStateDescriptor("seen", Types.BOOLEAN())
        
        ttl_config = StateTtlConfig \
            .new_builder(Time.hours(24)) \
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite) \
            .set_state_visibility(StateTtlConfig.StateVisibility.NeverReturnExpired) \
            .build()
        state_descriptor.enable_time_to_live(ttl_config)
        
        self.seen_state = runtime_context.get_state(state_descriptor)
    
    def process_element(self, event, ctx):
        if self.seen_state.value() is None:
            self.seen_state.update(True)
            yield event  # First time — pass through
        # else: duplicate — drop silently
```

**Checkpoint mechanics:**
```
Flink Chandy-Lamport algorithm (distributed consistent snapshot):
1. Job Manager triggers checkpoint by injecting BARRIER markers into source streams
2. Each operator: when it receives BARRIER from all inputs, it snapshots its state
3. State uploaded to configured backend (S3/HDFS)
4. Downstream operators receive BARRIER, do the same
5. When all operators finish → checkpoint complete → job manager records checkpoint

On failure:
1. Restart all tasks from last completed checkpoint
2. State restored from snapshot
3. Sources seek back to offset at checkpoint time
4. Re-process events from that offset → exactly-once semantics
```

**State size anti-patterns:**
```
Anti-pattern 1: Accumulating session windows without duration limit
  → State grows forever for inactive sessions
  Fix: set max session gap = 30 minutes; evict after inactivity

Anti-pattern 2: Stream-stream join without time bound
  → Waiting for match forever
  Fix: define temporal join window (e.g., join within 15 minutes)
     → emit unmatched side as late-arrival side output

Anti-pattern 3: Unbounded dedupe window
  → State grows with every unique event_id
  Fix: TTL = max(expected replay window, message retention)

Anti-pattern 4: High cardinality hot key
  → One task handles 50% of traffic
  Fix: add random salt to key for pre-aggregation, then remove salt for final aggregation
```

**Best Practices:**
- Always configure state TTL — no TTL = inevitable OOM or disk exhaustion
- Use RocksDB backend for large state (> few GB per task); in-memory for small state only
- Enable incremental checkpoints for RocksDB — sends only changed state, not full snapshot
- Monitor checkpoint duration (> 2 minutes = state design problem) and checkpoint failures
- Test recovery time by injecting failures in staging; recovery time = max acceptable disruption

**Interview Answer (4-6 lines):**
State is the hardest part of streaming — stateless transformations are trivial, but stateful aggregations, joins, and deduplication require managing state growth, hot keys, and recovery time under failure. In production, the most common failure modes are unbounded state (no TTL set, state grows until OOM or disk full), hot keys (one task handles a disproportionate share of traffic, breaking parallelism), and checkpoint stalls (state too large to snapshot within the configured interval). My rule: always set state TTL, use RocksDB for anything > a few MB per key, and monitor checkpoint duration as a leading indicator of state design debt.

---

## 15. CDC Pipeline — Debezium → Kafka → Lakehouse

**One-liner:** A production CDC pipeline chains log-based capture (Debezium) → durable transport (Kafka) → idempotent merge (Spark/Delta) with deduplication at each layer for effectively-once delivery.

**Why it matters:** This is the dominant pattern for real-time data lake ingestion. Understanding the full pipeline from WAL to Delta MERGE, including failure modes at each layer, is essential for senior Data Engineer interviews.

**Core Concepts:**
- **Full pipeline** — PostgreSQL WAL → Debezium → Kafka → Spark Structured Streaming → Delta Lake MERGE
- **Deduplication layers** — (1) idempotent producer, (2) within-batch dedupe in foreachBatch, (3) MERGE monotonicity guard
- **Tombstone** — null-value Kafka message from Debezium signaling a record deletion
- **Snapshot + incremental** — initial full table snapshot establishes baseline; then CDC streams incremental changes
- **Schema evolution** — handled by Schema Registry; consumer must be resilient to new nullable columns

**Deep Dive:**

**Full pipeline CDC → Delta Lake (PySpark):**
```python
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, row_number
from pyspark.sql.window import Window
from pyspark.sql.types import *
from delta.tables import DeltaTable

spark = SparkSession.builder \
    .appName("CDC-Orders-Pipeline") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .getOrCreate()

order_schema = StructType([
    StructField("order_id",    StringType(),  False),
    StructField("customer_id", StringType(),  True),
    StructField("amount",      DoubleType(),  True),
    StructField("status",      StringType(),  True),
    StructField("__deleted",   BooleanType(), True),   # Debezium delete flag
    StructField("__source_ts_ms", LongType(), True),   # Source DB commit time
])

# Read from Kafka CDC topic
cdc_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "orders-prod.public.orders") \
    .option("failOnDataLoss", "false") \
    .load()

parsed = cdc_stream \
    .select(from_json(col("value").cast("string"), order_schema).alias("d")) \
    .select("d.*")

DELTA_PATH = "s3://data-lake/silver/orders/"

def upsert_to_delta(micro_batch_df, batch_id):
    if micro_batch_df.rdd.isEmpty():
        return
    
    # Layer 2: Within-batch deduplication (handle Kafka at-least-once re-delivery)
    window = Window.partitionBy("order_id").orderBy(col("__source_ts_ms").desc())
    deduped = micro_batch_df \
        .withColumn("_rn", row_number().over(window)) \
        .filter(col("_rn") == 1).drop("_rn")
    
    upserts = deduped.filter(col("__deleted") == False)
    deletes  = deduped.filter(col("__deleted") == True)
    
    if DeltaTable.isDeltaTable(spark, DELTA_PATH):
        dt = DeltaTable.forPath(spark, DELTA_PATH)
        
        if not upserts.rdd.isEmpty():
            dt.alias("t").merge(
                upserts.alias("s"),
                "t.order_id = s.order_id"
            ) \
            # Layer 3: Monotonicity guard — never overwrite newer with older
            .whenMatchedUpdateAll("s.__source_ts_ms >= t.__source_ts_ms") \
            .whenNotMatchedInsertAll() \
            .execute()
        
        if not deletes.rdd.isEmpty():
            dt.alias("t").merge(
                deletes.alias("s"), "t.order_id = s.order_id"
            ).whenMatchedDelete().execute()
    else:
        upserts.drop("__deleted", "__source_ts_ms") \
            .write.format("delta").mode("overwrite").save(DELTA_PATH)

query = parsed.writeStream \
    .foreachBatch(upsert_to_delta) \
    .option("checkpointLocation", "s3://checkpoints/cdc-orders/") \
    .trigger(processingTime="30 seconds") \
    .start()
query.awaitTermination()
```

**CDC pipeline failure mode matrix:**
| Layer | Failure | Impact | Recovery |
|-------|---------|--------|----------|
| PostgreSQL replication slot | Connector stopped, slot not dropped | WAL accumulates, disk fills | Monitor lag_mb; set max_slot_wal_keep_size |
| Debezium connector | Crash/restart | Re-sends events from last committed offset | Idempotent downstream handling |
| Kafka | Broker failure | ISR-based; no data loss with RF=3+min.isr=2 | Auto-rebalances; consumers resume |
| Spark checkpoint | Job restart | Re-reads from last checkpoint offset | foreachBatch + MERGE is idempotent |
| Delta MERGE | Concurrent writes | Optimistic locking; transaction retry | Delta handles via transaction log |

**Best Practices:**
- Partition Delta table by date column; MERGE within partition only (`MERGE INTO orders WHERE date = '${date}'`) — prevents full table scan
- Run OPTIMIZE + ZORDER on Delta target periodically to maintain read performance
- Use `VACUUM` to clean up old versions (default 7-day retention)
- Separate bronze (raw Kafka) → silver (merged/cleaned) → gold (aggregated) layers
- Store raw Kafka messages in bronze before merging — enables full replay of CDC history

**Interview Answer (4-6 lines):**
A production CDC pipeline has three deduplication layers: (1) idempotent Kafka producer prevents broker-level duplicates; (2) within-batch deduplication in foreachBatch using ROW_NUMBER per primary key handles Kafka at-least-once re-delivery; (3) a monotonicity guard in the Delta MERGE condition (`source.ts >= target.ts`) prevents out-of-order CDC events from overwriting newer data. The most operationally critical risk unique to this pattern is PostgreSQL replication slot bloat — if the Debezium connector stops without the slot being dropped, WAL accumulates indefinitely. I monitor slot lag with a Prometheus alert and always set `max_slot_wal_keep_size` as a safety backstop.

---

## 16. Lambda vs Kappa Architecture

**One-liner:** Lambda maintains separate batch and streaming pipelines for correctness vs latency; Kappa unifies them into one replayable streaming pipeline, which is the modern default with lakehouse.

**Why it matters:** Every streaming system design discussion eventually hits "how do we handle reprocessing and historical correction?" Understanding Lambda's failure modes and why Kappa became the preferred pattern demonstrates architecture maturity.

**Core Concepts:**
- **Lambda architecture** — two paths: batch layer (accurate, slow) + speed layer (fast, approximate) + serving layer merges both
- **Kappa architecture** — single streaming path; historical reprocessing = replay the immutable log with new code
- **Lambda problem** — maintaining two codebases for the same logic; constant divergence under maintenance
- **Kappa requirement** — durable, replayable log retention (Kafka with long retention or S3-backed tiered storage)
- **Medallion as Kappa** — Bronze (raw, append-only) → Silver (streaming merge) → Gold (streaming aggregation)

**Deep Dive:**

**Lambda architecture:**
```
                     ┌─── Batch Layer ─────────────────────────────────────┐
                     │  Recomputes history nightly; accurate but slow       │
Sources → Raw Store ─┤                                                       ├→ Serving Layer
                     │  Speed Layer ────────────────────────────────────── │
                     └─── Streaming job; low latency; may be approximate   ─┘

Problems:
- Same logic written twice (batch SQL + streaming code) — diverges over time
- Batch overwrite causes serving layer staleness for the batch window
- Operational burden: 2x systems to monitor, upgrade, and debug
```

**Kappa architecture:**
```
Sources → Immutable Event Log (Kafka with long retention) → Single Streaming Job → Serving Layer

Reprocessing: restart job from offset=beginning with new code version
              → same code, different starting point
              → same output as if Lambda's batch layer ran
              
Requirements:
- Kafka retention = max replay window needed (days/weeks, or S3 tiered storage = forever)
- Idempotent sink (writing same data twice = no-op)
- Deterministic processing (same input → same output)
```

**Modern lakehouse as Kappa:**
```
Kafka (Bronze Raw Log, 30-day retention)
  ↓ Spark Structured Streaming (30s trigger)
Delta Silver (merged, cleaned, MERGE idempotent)
  ↓ Spark Structured Streaming or dbt (hourly)
Delta Gold (aggregated metrics, SCD2 dimensions)

Reprocessing:
  1. Drop Silver/Gold Delta tables
  2. Reset Spark checkpoint (delete checkpoint dir)
  3. Restart with startingOffsets=earliest
  4. Replay from Bronze Kafka topic
  → Rebuilds Silver and Gold from scratch deterministically
```

**Best Practices:**
- Default to Kappa for new systems; use Lambda only when batch has unique correctness requirements that streaming cannot replicate
- Retain Kafka topics for at minimum 7 days (30+ days for compliance-sensitive domains)
- Use S3/Azure tiered storage (Confluent, MSK) for "infinite retention" Kafka — cost-effective for rare replay
- Make all transformations deterministic and idempotent; non-determinism breaks Kappa replay guarantees
- Document the replay runbook: which topics to seek to earliest, which checkpoints to delete, what order to replay Silver vs Gold

**Interview Answer (4-6 lines):**
Lambda's failure mode is divergence: the same business logic exists in two codebases — batch SQL and streaming code — and over months of maintenance they silently drift apart. Kappa eliminates this by treating the immutable event log as the source of truth for both real-time and historical processing: reprocessing is just replaying the log with a new job version. Kappa requires long-retention Kafka (or tiered storage), idempotent sinks, and deterministic transformations. The medallion architecture on Delta Lake is effectively a Kappa implementation: Bronze captures raw events as immutable append-only history, Silver streams continuous merges, and Gold streams aggregations — all replayable from Bronze.

---

## 17. Stream-Table Duality & Materialized Views

**One-liner:** Every stream can be viewed as a table (its accumulated state), and every table can be viewed as a stream of its changes — this duality unifies batch and streaming mental models.

**Why it matters:** Stream-table duality is the conceptual foundation of Kafka Streams, Flink, and modern lakehouse design. Engineers who understand it design better streaming systems because they think in terms of state, not just events.

**Core Concepts:**
- **Stream → Table** — fold a stream of events over time to get current state (aggregate, upsert)
- **Table → Stream** — CDC of a table produces a stream of its changes
- **Materialized view** — pre-computed result of a query, incrementally updated as source changes
- **Changelog topic** — a compacted Kafka topic where each key retains only the latest value (the table)
- **KTable** — Kafka Streams representation of a topic as a materialized state per key
- **Continuous queries** — Flink SQL / KSQL queries that run perpetually over streaming tables

**Deep Dive:**

**Stream-table duality in Kafka Streams:**
```
KStream (orders):         KTable (inventory):
→ ORDER_PLACED key=P001   key=P001 → stock: 150
→ ORDER_PLACED key=P002   key=P002 → stock: 30
→ ORDER_PLACED key=P001   key=P001 → stock: 148  (after two orders)

Stream-table join: for each ORDER_PLACED event, look up current inventory
→ real-time enrichment without database lookup

KTable update semantics:
  - new record for same key = UPDATE (not append)
  - tombstone (null value) = DELETE
  - compacted topic retains only latest value per key
```

**Flink SQL streaming materialized view:**
```sql
-- Continuously maintained customer spend summary
CREATE TABLE customer_spend_summary AS
SELECT 
    customer_id,
    SUM(amount) AS total_spend,
    COUNT(*) AS order_count,
    MAX(event_time) AS last_order_time
FROM orders
GROUP BY customer_id;
-- This query runs perpetually, updating the summary as new orders arrive
-- Downstream can query this table for always-fresh results
```

**Delta Live Tables as streaming materialized view:**
```python
import dlt
from pyspark.sql.functions import col, sum as spark_sum

@dlt.table(comment="Real-time customer spend summary")
@dlt.expect_all_or_drop({"valid_amount": "amount > 0"})
def customer_spend():
    return (
        dlt.read_stream("silver_orders")
           .groupBy("customer_id")
           .agg(spark_sum("amount").alias("total_spend"))
    )
```

**Best Practices:**
- Use compacted topics for reference data consumed by stream-table joins — compaction ensures consumers always see latest state
- Design streaming aggregations as materialized views with clear TTL and update semantics
- Serve materialized views from caches (Redis/Elasticsearch) for low-latency reads rather than querying the stream processor directly
- Think in terms of "what is the current state?" rather than "what happened?" for reference data
- Model slowly-changing dimensions as tables updated via CDC stream — eliminates nightly batch refresh

**Interview Answer (4-6 lines):**
Stream-table duality means a stream of upserts folded over time is a table, and a table emitting its CDC changes is a stream — they're two views of the same data. This unification is why Kafka Streams' KTable works: a compacted topic is a materialized table that happens to have a streaming changelog. For system design, it means I can replace nightly batch dimension refreshes with CDC-driven streaming updates, and expose pre-aggregated results as continuously maintained materialized views rather than on-demand queries. The practical benefit is eliminating the batch/streaming code duplication that plagues Lambda architectures.

---

## 18. Streaming Observability & Monitoring

**One-liner:** A streaming pipeline without observability is flying blind — consumer lag, watermark lag, checkpoint health, and dropped-late-event rate are the four leading indicators of streaming system health.

**Why it matters:** Streaming failures are often silent — a pipeline that looks healthy on throughput can be producing incorrect output (dropping late events), accumulating state, or quietly falling behind. Monitoring must be designed into the pipeline, not added after incidents.

**Core Concepts:**
- **Consumer lag** — primary health metric; offset distance between latest produced and latest consumed
- **Watermark lag** — how far behind current event time the watermark is; indicates late event arrival rate
- **Checkpoint duration** — time to complete a checkpoint; growing duration = state size debt
- **Dropped late events** — events discarded because they arrived after the watermark; correctness metric
- **End-to-end latency** — time from event creation to sink write; the business SLA metric
- **DLQ depth** — number of messages in dead letter queue; indicates processing errors

**Deep Dive:**

**Kafka monitoring stack:**
```bash
# Key metrics to monitor (Kafka JMX → Prometheus → Grafana)

# Consumer lag per partition (most important)
kafka_consumer_group_lag{group="fraud-detector", topic="transactions", partition="0"}

# Producer metrics
kafka_producer_record_send_rate        # Throughput
kafka_producer_record_error_rate       # Errors/retries
kafka_producer_request_latency_avg     # Latency

# Broker metrics
kafka_server_replicamanager_underreplicatedpartitions  # Should be 0 always
kafka_log_log_size                                      # Disk usage per topic-partition
kafka_network_requestmetrics_requestspersec             # Request rate

# Consumer lag alert thresholds:
# Warning: lag > 10,000 (consumer slower than producer)
# Critical: lag > 100,000 (significant backlog)
# Page: lag > 1,000,000 OR lag growing for > 10 minutes
```

**Spark Structured Streaming monitoring:**
```python
from pyspark.sql.streaming import StreamingQueryListener

class StreamingMonitor(StreamingQueryListener):
    def onQueryProgress(self, event):
        progress = event.progress
        
        # Input rate (records/second from Kafka)
        input_rate = progress.inputRowsPerSecond
        
        # Processing rate (records/second processed)
        processing_rate = progress.processedRowsPerSecond
        
        # Watermark lag
        for source in progress.sources:
            offset_lag = source.endOffset  # Current offset
        
        # State size
        for operator in progress.stateOperators:
            state_rows = operator.numRowsTotal
            
        # Publish to CloudWatch/Prometheus
        metrics.put_metric("streaming_input_rate", input_rate)
        metrics.put_metric("streaming_processing_rate", processing_rate)
        
        # Alert if processing_rate < input_rate (falling behind)
        if processing_rate < input_rate * 0.8:
            alert("Streaming pipeline falling behind: "
                  f"input={input_rate:.0f}/s, processing={processing_rate:.0f}/s")

spark.streams.addListener(StreamingMonitor())
```

**CDC pipeline monitoring:**
```python
# Monitor replication slot lag (PostgreSQL → Debezium)
SELECT
    slot_name,
    pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) / 1024 / 1024 AS lag_mb
FROM pg_replication_slots;
-- Alert: lag_mb > 10240

# Monitor end-to-end CDC latency
SELECT
    AVG(EXTRACT(EPOCH FROM (NOW() - source_committed_at))) AS avg_latency_seconds,
    PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY 
        EXTRACT(EPOCH FROM (NOW() - source_committed_at))) AS p99_latency_seconds
FROM silver.orders
WHERE created_at >= NOW() - INTERVAL '5 minutes';
```

**Alerting runbook:**
| Alert | Likely Cause | First Response |
|-------|-------------|---------------|
| Consumer lag growing | Slow sink, hot partition, rebalance | Check lag by partition; check sink latency |
| Checkpoint duration > 5min | State too large, slow S3 | Check state size; enable incremental checkpoints |
| Under-replicated partitions > 0 | Broker overloaded or failed | Check broker disk/network; ISR status |
| Slot lag > 10GB | Debezium connector stopped | Check connector status; consider dropping/recreating slot |
| DLQ depth growing | Schema mismatch, poison pill | Inspect DLQ messages; fix schema or add exception handler |

**Best Practices:**
- Monitor per-partition lag, not total lag — total lag hides skew that can cause hotspots
- Set multi-level alerts: warning (degraded) vs critical (SLA breach) vs page (business impact)
- Track end-to-end latency using event timestamp as the source, not processing timestamp
- Build a "replay health" dashboard: track how far back Kafka can replay (offset age vs retention)
- Define SLOs explicitly: e.g., "P99 end-to-end latency < 30 seconds" then build alerts to enforce it

**Interview Answer (4-6 lines):**
Streaming observability has four layers: transport health (Kafka consumer lag, ISR status), processing health (checkpoint duration, state size, watermark lag), correctness health (dropped-late-event rate, DLQ depth), and business health (end-to-end latency, event count by type). Of these, consumer lag is the most visible but least complete — a pipeline can have zero lag and still be incorrect if watermarks are misconfigured and late events are being dropped silently. I instrument all four layers and set per-partition lag alerts, not just total lag, to detect skew. End-to-end latency — from event creation timestamp to sink write — is the one metric that captures the entire pipeline's health from the business perspective.

---

## 19. Dead Letter Queue (DLQ) Patterns

**One-liner:** A DLQ is a safety net for non-retriable processing failures — not a graveyard, but an operational signal that requires a documented replay and resolution strategy.

**Why it matters:** Without a DLQ, one poison pill message can halt an entire consumer group indefinitely. With one but no process to act on it, the DLQ becomes a silent data loss bucket that's worse than having nothing.

**Core Concepts:**
- **Poison pill** — a message that causes consistent processing failure regardless of retry; must be sidelined
- **Retriable failure** — transient error (network, timeout); should retry with backoff
- **Non-retriable failure** — schema mismatch, business validation error, deserialization error; route to DLQ
- **DLQ enrichment** — original payload + error reason + source topic/partition/offset + timestamp
- **Replay strategy** — process DLQ messages after fixing the root cause; must be idempotent

**Deep Dive:**

**DLQ pattern implementation (Python consumer):**
```python
from kafka import KafkaConsumer, KafkaProducer
import json
import traceback
from datetime import datetime

consumer = KafkaConsumer(
    'payments.orders.v1',
    bootstrap_servers=['kafka:9092'],
    group_id='order-processor',
    enable_auto_commit=False,
)

dlq_producer = KafkaProducer(
    bootstrap_servers=['kafka:9092'],
    value_serializer=lambda v: json.dumps(v).encode(),
)

DLQ_TOPIC = 'payments.orders.v1.dlq'
MAX_RETRIES = 3

def process_with_dlq(message):
    retries = 0
    while retries < MAX_RETRIES:
        try:
            result = process_order(message.value)
            consumer.commit()
            return result
        except TransientError as e:
            # Retriable: network timeout, DB connection lost
            retries += 1
            time.sleep(2 ** retries)  # Exponential backoff
        except (SchemaError, ValidationError) as e:
            # Non-retriable: route to DLQ immediately
            dlq_message = {
                "original_topic":     message.topic,
                "original_partition": message.partition,
                "original_offset":    message.offset,
                "original_key":       message.key.decode() if message.key else None,
                "original_payload":   message.value.decode() if message.value else None,
                "error_type":         type(e).__name__,
                "error_message":      str(e),
                "stack_trace":        traceback.format_exc(),
                "failed_at":          datetime.utcnow().isoformat(),
                "consumer_group":     "order-processor",
            }
            dlq_producer.send(DLQ_TOPIC, 
                key=message.key, 
                value=dlq_message,
                headers=[("original_topic", message.topic.encode())]
            )
            dlq_producer.flush()
            consumer.commit()  # Commit past the bad message
            return None
    
    # Retries exhausted: also route to DLQ
    route_to_dlq(message, f"Max retries ({MAX_RETRIES}) exceeded")
```

**Kafka Connect DLQ config:**
```json
{
  "errors.tolerance": "all",
  "errors.deadletterqueue.topic.name": "cdc-dlq.orders-prod",
  "errors.deadletterqueue.context.headers.enable": "true",
  "errors.deadletterqueue.topic.replication.factor": "3",
  "errors.retry.delay.max.ms": "60000",
  "errors.retry.timeout": "300000"
}
```

**DLQ monitoring and replay:**
```python
# DLQ monitoring — alert on depth growth
def monitor_dlq():
    consumer = KafkaConsumer('payments.orders.v1.dlq', bootstrap_servers=['kafka:9092'])
    partitions = consumer.partitions_for_topic('payments.orders.v1.dlq')
    
    end_offsets = consumer.end_offsets([
        TopicPartition('payments.orders.v1.dlq', p) for p in partitions
    ])
    total_dlq_depth = sum(end_offsets.values())
    
    if total_dlq_depth > 100:
        alert(f"DLQ depth {total_dlq_depth}: investigate payments.orders.v1.dlq")
    
    # DLQ should be investigated daily; never silently accumulate

# Replay DLQ after fix — copy messages back to source topic
def replay_dlq():
    dlq_consumer = KafkaConsumer('payments.orders.v1.dlq', ...)
    replay_producer = KafkaProducer(...)
    
    for msg in dlq_consumer:
        original_payload = json.loads(msg.value)["original_payload"]
        replay_producer.send('payments.orders.v1', 
            key=msg.key, 
            value=original_payload.encode()
        )
```

**Best Practices:**
- Every production consumer must have a DLQ strategy — no DLQ means one bad message halts the group
- Include full context in DLQ message: original topic/partition/offset + error + stack trace
- Alert on DLQ depth daily; treat DLQ messages as incidents requiring root cause analysis
- Replay DLQ messages only after fixing the root cause — idempotent consumers handle safe replay
- Separate DLQ by error type: schema errors vs business errors vs transient errors have different resolution paths
- Never use DLQ as a substitute for schema governance or data quality enforcement

**Interview Answer (4-6 lines):**
A DLQ is a safety mechanism for messages that cannot be processed regardless of retry — schema mismatches, validation failures, or corrupted data. Without one, a single poison pill blocks the entire consumer group indefinitely. The design principle is: retry transient failures (network, timeouts) with exponential backoff; route non-retriable failures to DLQ with full context (original offset, error reason, stack trace); commit past the failed message; alert on DLQ depth daily. The DLQ is only half the solution — the other half is a documented replay runbook: fix the root cause, then replay DLQ messages back to the source topic, relying on the idempotent consumer to handle them safely.

---

## 20. Real-Time System Design Patterns

**One-liner:** Real-time system design problems are solved by framing the business SLA first, then choosing transport + processing + state + serving layers with explicit failure semantics for each.

**Why it matters:** System design interviews and real architectural decisions require the same skill: translating vague "real-time" requirements into concrete latency/correctness/cost/operability tradeoffs. This section provides the framework.

**Core Concepts:**
- **Latency SLA** — the single most important requirement; drives all other choices
- **Correctness SLA** — acceptable loss/duplication tolerance; drives delivery semantics
- **Hot path** — latency-critical processing; must be bounded and fast
- **Cold path** — enrichment or analytics that can tolerate higher latency; separate from hot path
- **Fan-out** — one event producing multiple downstream effects (alerts, analytics, CDC, caches)
- **Idempotency** — a design property, not a guarantee; build it in at every write boundary

**Deep Dive:**

**System design framework (7 questions to answer first):**
```
1. What is the latency SLA? (sub-second / seconds / minutes)
   → Drives: processing model (Flink vs Spark vs batch)

2. What is the throughput? (events/sec, bytes/sec)
   → Drives: partition count, broker sizing, consumer parallelism

3. What are the ordering requirements?
   → Drives: partition key choice, whether global order is needed

4. What is the correctness requirement? (at-least-once / effectively-once / exactly-once)
   → Drives: delivery semantics, idempotent sink design

5. Is replay required? How far back?
   → Drives: Kafka retention, Kappa vs Lambda, log immutability

6. What is the state boundary? (bounded / session-based / unbounded)
   → Drives: state backend, TTL, checkpointing strategy

7. Can the team operate it at 3 AM?
   → Drives: managed vs self-hosted, operational complexity budget
```

**Fraud detection system design:**
```
Business SLA: flag fraudulent transactions within 500ms of authorization

Components:
  Transactions (Visa/MC auth requests) 
  → Kafka (partition by card_id — ordering per card)
  → Flink (stateful, keyed by card_id):
      - Velocity check: > 5 transactions in 60 seconds
      - Geo anomaly: transaction in country different from last N transactions
      - Device fingerprint: new device + high amount
  → Two outputs:
      - Fraud score topic (consumed by authorization service)
      - Feature topic (consumed by ML feature store for model retraining)
  → Observability:
      - End-to-end latency from auth timestamp to score timestamp (P99 < 200ms)
      - False positive rate (separate analytics pipeline)

State design:
  - keyed by card_id (natural ordering boundary)
  - state TTL = 24 hours (velocity lookback)
  - RocksDB backend (millions of cards = large state)
  - Alert on hot cards (celebrity/corporate cards with high transaction rates)
```

**Real-time analytics dashboard design:**
```
Business SLA: dashboard refreshes within 5 seconds

Components:
  App events (clickstream, orders, errors)
  → Kafka (partitioned by event_type)
  → Spark Structured Streaming (30-second micro-batch):
      - Pre-aggregate counts/sums by metric dimensions
      - Write to Redis (low-latency read path)
  → Dashboard reads from Redis (< 1ms reads)

Key insight: Dashboard does NOT query the stream processor directly
  → Separate write path (streaming → Redis) from read path (dashboard → Redis)
  → Avoids thundering herd from dashboard refreshes hammering the processor

Correctness trade-off:
  → Dashboard may show data slightly inconsistent during late event processing
  → Acceptable: "within 30 seconds, accurate within 1 minute of event time"
  → Much simpler than end-to-end exactly-once for a metrics dashboard
```

**CDC + Lakehouse + BI system design:**
```
Business SLA: BI reports show data within 5 minutes of source DB commit

Architecture:
  PostgreSQL (OLTP) 
  → Debezium (log-based CDC, seconds latency) 
  → Kafka (long retention, 30 days) 
  → Spark Structured Streaming (30s trigger, foreachBatch + Delta MERGE)
  → Delta Silver (merged, deduped, ACID)
  → dbt (incremental models, 5-minute schedule) 
  → Delta Gold (aggregated, BI-ready)
  → Tableau/Looker (queries Gold layer)

Failure modes:
  - Slot bloat: monitor lag_mb; auto-alert + operator runbook
  - Schema change: Schema Registry + BACKWARD compatibility; consumer test in CI
  - Replay: delete Silver checkpoint + Gold checkpoint, restart from earliest offset
  
Cost trade-offs:
  - Kafka: 30-day retention on MSK with S3 tiered storage (~$200/TB-month vs $5/TB-month S3)
  - Spark: EMR Serverless; pay only during micro-batch window; near-zero cost when idle
```

**Best Practices:**
- Separate the hot path (fraud decision, real-time alert) from the cold path (analytics, reporting)
- Design for replay from day one — if you can't replay, you'll regret it during the first production bug
- Never let dashboards query stream processors directly — materialize to serving store first
- State is the cost center; minimize state by pre-aggregating, setting TTLs, and splitting large topics
- Ask "what happens if this component is down for 30 minutes?" for every component in your design

**Interview Answer (4-6 lines):**
My framework for real-time system design: (1) clarify the actual latency SLA — is "real-time" sub-second, 5 seconds, or 30 seconds? That single answer drives the entire architecture; (2) define correctness requirements — acceptable data loss/duplication tolerance determines delivery semantics; (3) identify state boundaries — bounded session state vs unbounded history affects choice of engine and backend; (4) separate the hot path (low-latency decision) from the cold path (enrichment, analytics); (5) always design a replay path — the first production bug always requires it. The most common mistake is building for the happy path without answering "what happens when component X is down for 30 minutes?"

---

## Quick Reference Card

### Kafka Configuration Cheat Sheet
```properties
# Producer — high durability + throughput
acks=all
enable.idempotence=true
compression.type=zstd
linger.ms=20
batch.size=65536

# Consumer — stable, high throughput
max.poll.records=1000
max.poll.interval.ms=300000
partition.assignment.strategy=CooperativeStickyAssignor
isolation.level=read_committed

# Topic — production baseline
replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
cleanup.policy=delete   # or compact for state topics
```

### Decision Framework Summary

| Requirement | Tool/Pattern |
|------------|-------------|
| > 10s latency OK, lakehouse | Spark Structured Streaming + Delta |
| < 1s latency required | Apache Flink |
| Embedded in microservice | Kafka Streams |
| DB changes to Kafka | Debezium (log-based CDC) |
| Atomic event publish | Transactional Outbox pattern |
| Historical + real-time | Kappa (immutable log + replay) |
| Schema safety | Schema Registry + BACKWARD compat |
| Idempotent sink | Delta MERGE with monotonicity guard |

### Key Interview Phrases

- *"I'd start by clarifying the business SLA and correctness requirements — not the tool."*
- *"I distinguish log-level exactly-once from end-to-end exactly-once across external side effects."*
- *"Partitioning is both a scaling and correctness decision — I choose keys based on ordering boundary + traffic distribution."*
- *"I design for effectively-once business outcomes via idempotent sinks rather than overclaiming exactly-once."*
- *"State is the real cost center in streaming — checkpoint stalls usually reveal state design debt."*
- *"Slot bloat is the most dangerous risk in a Debezium CDC deployment — I monitor it from day one."*
- *"The first question I ask in any streaming system design is: can we replay, and from how far back?"*
