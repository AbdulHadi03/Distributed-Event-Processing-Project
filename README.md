# Distributed Event Processing Backend

Java/J2EE backend with JSF management UI, Kafka event bus, JSON schema validation,
per-tenant ordering, retries, idempotency, and structured logging.

---

## Prerequisites

| Tool | Version |
|------|---------|
| Java | 11+ |
| Maven | 3.8+ |
| Apache Kafka | 3.x |

---

## 1 — Start Kafka (local)

```bash
# Download Kafka from https://kafka.apache.org/downloads and extract it, then:

# Start ZooKeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka broker
bin/kafka-server-start.sh config/server.properties

# Create the topic (6 partitions → 6 tenant lanes)
bin/kafka-topics.sh --create \
  --topic event-jobs \
  --partitions 6 \
  --replication-factor 1 \
  --bootstrap-server localhost:9092
```

---

## 2 — Build & Run

```bash
cd "Distributed Event Project"
mvn clean package tomcat7:run
```

App starts at **http://localhost:8080**

---

## 3 — Management UI (JSF)

Open **http://localhost:8080/dashboard.xhtml**

- Submit jobs via the form (tenant ID, event type, payload key/value)
- Watch jobs move from QUEUED → PROCESSING → COMPLETED (or RETRYING → FAILED)
- Filter by tenant; page auto-refreshes every 10 s
- Per-tenant job counts in the sidebar

---

## 4 — REST API

### Submit a job
```bash
curl -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "tenantId": "tenant-A",
    "eventType": "ORDER_CREATED",
    "payload": { "orderId": "ORD-001", "amount": 99.99 }
  }'
```

### List all jobs
```bash
curl http://localhost:8080/api/jobs
```

### Filter by tenant
```bash
curl "http://localhost:8080/api/jobs?tenantId=tenant-A"
```

### Get a specific job
```bash
curl http://localhost:8080/api/jobs/{eventId}
```

### Stats
```bash
curl http://localhost:8080/api/jobs/stats
```

### Idempotent submit (supply your own eventId)
```bash
curl -X POST http://localhost:8080/api/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "eventId": "my-unique-key-123",
    "tenantId": "tenant-B",
    "eventType": "PAYMENT_PROCESSED",
    "payload": { "txId": "TX-999" }
  }'
```
Sending the same `eventId` twice is silently deduplicated.

---

## Architecture

```
REST Client
    │  POST /api/jobs  (JSON schema validated)
    ▼
JobResource (JAX-RS / Jersey)
    │  save to JobService (QUEUED)
    │  send to Kafka (key = tenantId → same partition per tenant)
    ▼
Kafka Topic: event-jobs  [6 partitions]
    │
    ▼
EventConsumer (background thread)
    │  polls records
    │  groups by partition
    │  dispatches each partition's batch to a dedicated single-thread executor
    │        → parallelism across tenants, ordering within each tenant
    ▼
JobProcessor
    ├── idempotency check (skip duplicate eventIds)
    ├── process (simulate work, 10–60 ms)
    ├── on failure: retry up to 3× with exponential back-off
    └── update status → COMPLETED / FAILED
```

### Key design decisions

| Requirement | Implementation |
|---|---|
| Per-tenant ordering | `tenantId` is the Kafka message key → same hash → same partition |
| Parallelism | One `SingleThreadExecutor` per partition, all running concurrently |
| Idempotency | `LinkedHashMap` (bounded 100k) keyed by `eventId` |
| Retries | 3 attempts, 500 ms × attempt back-off in `JobProcessor` |
| Schema validation | `networknt/json-schema-validator` against `event-job-schema.json` |
| Structured logging | Logback + `logstash-logback-encoder` (JSON to stdout, plain to file) |

---

## Throughput

Each job takes 10–60 ms of simulated work per partition thread. With 6 partition
threads running in parallel, steady-state throughput exceeds **100 events/min**,
well above the 50 events/min target.
