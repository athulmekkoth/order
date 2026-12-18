# Airport Regulatory Intelligence Platform — 18-Day Build Plan

## 1. Project Goal

Build an interview-grade, production-inspired airport regulatory intelligence platform that:

- Ingests simulated airport operational events in real time.
- Uses Kafka as the event backbone.
- Uses Apache Flink for stateful, event-time stream processing.
- Detects regulatory/compliance violations using deterministic rules.
- Stores operational and compliance data in PostgreSQL.
- Exposes data and workflows through Go microservices (API, event-generator, report-service) plus a TypeScript AI service.
- Uses HashiCorp Vault for secrets and PKI/mTLS.
- Uses LangChain.js + an LLM for regulatory-document retrieval, explanations, and report summaries.
- Provides observability through Prometheus and Grafana.
- Demonstrates fault tolerance, recovery, idempotency, and load testing.
- Runs locally with Docker and can optionally be deployed to Kubernetes.

> **Important:** This is a synthetic portfolio project inspired by real-time airport regulatory-reporting workloads. It is not an implementation of any proprietary airport system.

---

# 2. Architecture

```text
                    ┌──────────────────────────┐
                    │ Synthetic Airport Events │
                    │ flights / runway / gate  │
                    │ baggage / security       │
                    └────────────┬─────────────┘
                                 │
                                 ▼
                         ┌───────────────┐
                         │     Kafka     │
                         │               │
                         │ flight-events │
                         │ security      │
                         │ baggage       │
                         │ compliance    │
                         │ DLQ           │
                         └───────┬───────┘
                                 │
                                 ▼
                         ┌───────────────┐
                         │ Apache Flink  │
                         │               │
                         │ Event time    │
                         │ Watermarks    │
                         │ Windows       │
                         │ State         │
                         │ Rules         │
                         │ Checkpoints   │
                         └───────┬───────┘
                                 │
                    ┌────────────┴────────────┐
                    ▼                         ▼
              PostgreSQL              compliance-events
                    │                         │
                    └────────────┬────────────┘
                                 ▼
                         ┌───────────────┐
                         │   Go API      │
                         │ (chi / net)   │
                         └───────┬───────┘
                                 │
                    ┌────────────┴────────────┐
                    ▼                         ▼
              REST API                  LangChain.js
                                            │
                                            ▼
                                      Vector Database
                                            │
                                            ▼
                                           LLM
                                            │
                                            ▼
                               Explanations / Reports

      ┌──────────────┐
      │    Vault     │
      │ secrets + PKI│
      └──────┬───────┘
             │
             └── mTLS between internal services

      Prometheus ───────────────► Grafana
```

---

# 3. Technology Stack

| Area | Technology |
|---|---|
| Application services (ingest, API, reports) | **Go 1.22+** |
| Stream processing | **Java** (Apache Flink) |
| AI service | **TypeScript / Node.js** (LangChain.js) |
| Streaming | Apache Kafka |
| Database | PostgreSQL |
| Cache | Redis |
| Vector storage | pgvector or Qdrant |
| AI orchestration | LangChain.js (ai-service only) |
| LLM | OpenAI or another suitable LLM |
| Secrets / PKI | HashiCorp Vault |
| Security | mTLS |
| Metrics | Prometheus (`client_golang` + `prom-client`) |
| Dashboards | Grafana |
| Local infrastructure | Docker Compose |
| Optional deployment | Kubernetes |
| Testing | Go `testing` / testify; Jest for ai-service; integration/load tests |

### Language map (polyglot microservices)

| Service | Language | Why |
|---|---|---|
| event-generator | Go | High-throughput Kafka producer, small container image |
| api | Go | Fast HTTP, Postgres/Redis, Prometheus metrics |
| report-service | Go | SQL aggregations, calls ai-service over HTTP |
| ai-service | TypeScript / Node.js | LangChain.js ecosystem for RAG |
| Flink jobs | Java | Flink APIs and examples |

---

# 4. Repository Structure

```text
airport-regulatory-platform/
│
├── services/
│   ├── event-generator/    # Go
│   ├── api/                # Go
│   ├── report-service/     # Go
│   └── ai-service/         # TypeScript / Node.js
├── pkg/events/             # optional shared Go types
│
├── flink/
│   ├── jobs/
│   ├── rules/
│   ├── schemas/
│   └── tests/
│
├── regulations/
│   ├── documents/
│   └── rules/
│
├── infrastructure/
│   ├── kafka/
│   ├── flink/
│   ├── postgres/
│   ├── vault/
│   ├── prometheus/
│   └── grafana/
│
├── scripts/
├── docs/
├── docker-compose.yml
└── README.md
```

---

# 5. 18-Day Implementation Plan

## Day 1 — Architecture and project bootstrap

### Tasks

- Define system boundaries.
- Define services.
- Create Git repository.
- Create Go modules for event-generator, api, and report-service.
- Create TypeScript project for ai-service only.
- Create Flink project.
- Create Docker Compose skeleton.
- Document initial architecture.

### Deliverable

Everything starts locally, even if the services are initially empty.

---

## Day 2 — Infrastructure

Set up:

- Kafka
- Kafka UI
- PostgreSQL
- Flink JobManager
- Flink TaskManager
- Redis if needed
- Vault
- Prometheus
- Grafana

### Deliverable

```bash
docker compose up
```

should start the development environment.

---

# Day 3 — Event Generator

Build a **Go** microservice (`services/event-generator`) that generates realistic synthetic airport events and publishes JSON to Kafka.

Example:

```json
{
  "eventId": "evt_89231",
  "flightId": "AI204",
  "airport": "NOIDA",
  "eventType": "RUNWAY_EXIT",
  "timestamp": "2026-09-03T08:31:21Z",
  "runway": "RWY-09",
  "durationSeconds": 184
}
```

Generate:

- Flight arrival
- Flight departure
- Runway entry
- Runway exit
- Taxi start/end
- Gate assignment
- Boarding
- Baggage events
- Security events
- Delays
- Cancellations

### Deliverable

Events continuously flow into Kafka.

---

# Day 4 — Kafka Architecture

Create topics:

```text
flight-events
runway-events
baggage-events
security-events
gate-events
compliance-events
dead-letter-events
```

Implement:

- Producers
- Consumers
- Consumer groups
- Partitioning
- Replication configuration
- Message keys
- Schema validation

Use the flight ID or another appropriate business key for partitioning.

### Deliverable

Document why each topic and partitioning strategy exists.

---

# Days 5–6 — Flink Streaming Pipeline

Implement Flink jobs for:

- Kafka ingestion
- JSON/schema parsing
- Event-time processing
- Watermarks
- Windowing
- Stateful processing
- Aggregation
- Deduplication

Example:

```text
Runway events
      ↓
Event-time processing
      ↓
Calculate occupancy duration
      ↓
Compare against threshold
      ↓
Potential violation
```

### Deliverable

Flink consumes Kafka events and produces processed events.

---

# Day 7 — Fault Tolerance

Implement:

- Flink checkpoints
- Kafka offset management
- State recovery
- Retry handling
- Dead-letter topic
- Idempotent writes

Test:

```text
Start pipeline
     ↓
Process events
     ↓
Kill Flink TaskManager
     ↓
Restart
     ↓
Recover state
     ↓
Continue processing
```

### Deliverable

Document exactly what happens during failure and recovery.

---

# Days 8–9 — Compliance Rule Engine

Create deterministic regulatory rules.

Example:

```json
{
  "ruleId": "TAXI_DURATION_001",
  "eventType": "TAXI_COMPLETE",
  "threshold": 180,
  "unit": "seconds",
  "severity": "MEDIUM"
}
```

Possible rules:

- Excessive taxi duration
- Runway occupancy threshold
- Gate turnaround threshold
- Baggage handling delay
- Security event frequency
- Repeated operational failures

The rule engine should be deterministic.

### Important architecture rule

**Flink/rule engine decides whether a violation occurred.**

The LLM does not make the compliance decision.

### Deliverable

```text
Operational event
       ↓
Compliance rule
       ↓
Violation
       ↓
compliance-events
```

---

# Day 10 — PostgreSQL Data Layer

Design tables for:

```text
flights
events
compliance_violations
regulatory_rules
reports
audit_logs
```

Add:

- indexes
- foreign keys
- timestamps
- event IDs
- rule IDs
- severity
- status

Implement idempotent persistence.

### Deliverable

Historical compliance data can be queried reliably.

---

# Day 11 — Go API

Build the API using **Go** (e.g. `chi` or `net/http`), PostgreSQL (`pgx`), and Redis.

Endpoints:

```text
GET  /flights
GET  /events
GET  /violations
GET  /violations/:id
GET  /reports
POST /reports/generate
GET  /metrics
```

Add:

- Request validation
- Authentication
- Authorization
- Structured logging
- Error handling
- Rate limiting

### Deliverable

A clean API over the streaming/compliance platform.

---

# Days 12–13 — Vault + mTLS

Configure Vault for:

```text
Database credentials
Application secrets
Kafka credentials
TLS certificates
```

Use Vault PKI to issue certificates.

Implement mTLS between internal services:

```text
Go API
   │
   │ mTLS
   ▼
Report Service (Go)
   │
   │ mTLS
   ▼
AI Service (Node.js)
```

Demonstrate:

- Certificate validation
- Certificate expiry handling
- Certificate rotation
- Secret retrieval from Vault
- No hard-coded credentials

### Deliverable

A security architecture that can be demonstrated live.

---

# Day 14 — Regulatory RAG

Create a synthetic regulatory knowledge base.

```text
regulations/
├── runway.md
├── taxi.md
├── baggage.md
├── security.md
└── gate-operations.md
```

Pipeline:

```text
Regulatory documents
        ↓
Chunking
        ↓
Embeddings
        ↓
Vector database
        ↓
LangChain.js
        ↓
LLM
```

### Deliverable

Ask:

> Why was flight AI204 flagged?

The system should retrieve the relevant rule and explain the violation.

---

# Day 15 — AI Reporting

Build AI-assisted reporting.

Example:

```text
Daily Compliance Report

Total flights: 842
Total violations: 17

Critical: 2
High: 5
Medium: 10

Top violation:
Excessive taxi duration

Affected flights:
AI204
6E721
UK934
```

LangChain should generate:

- Incident explanations
- Executive summaries
- Daily reports
- Rule references
- Evidence summaries

### Guardrail

AI output must be grounded in retrieved data and rules.

Do not allow the model to invent compliance decisions.

---

# Day 16 — Observability

Add Prometheus metrics.

Track:

```text
Kafka consumer lag
Events/sec
Flink processing latency
Processing failures
Violations/sec
API latency
API error rate
Database latency
AI request latency
```

Create Grafana dashboards.

### Deliverable

A dashboard showing the system operating in real time.

---

# Day 17 — Load and Failure Testing

Generate high-volume traffic.

Test:

```text
Normal traffic
Burst traffic
Duplicate events
Out-of-order events
Malformed events
Kafka failure
Flink failure
Database failure
Network failure
Expired certificate
Slow consumers
```

Measure:

- Throughput
- End-to-end latency
- Recovery time
- Consumer lag
- Error rate
- Data loss
- Duplicate processing

Record actual benchmark numbers.

### Example README result

```text
Throughput: 25,000 events/sec
p95 processing latency: 180 ms
Recovery after TaskManager failure: 12 sec
Duplicate event rate: 0 after idempotency
```

Use your **real measured numbers**, not these example values.

---

# Day 18 — Production Polish

Finish:

### Documentation

- Architecture diagram
- Data-flow diagram
- Kafka design
- Flink design
- Failure recovery
- Security architecture
- AI/RAG architecture
- API documentation
- Load-test results

### Demo

Create a 3–5 minute demonstration:

1. Start infrastructure.
2. Generate airport events.
3. Show Kafka traffic.
4. Show Flink processing.
5. Trigger a compliance violation.
6. Show the violation in the API.
7. Ask the AI why it happened.
8. Show the relevant regulatory source.
9. Kill Flink.
10. Restart it.
11. Demonstrate recovery.
12. Show Grafana metrics.

---

# 6. Core Features Checklist

## Streaming

- [ ] Kafka producers
- [ ] Kafka consumers
- [ ] Multiple topics
- [ ] Partitioning
- [ ] Consumer groups
- [ ] Event-time processing
- [ ] Watermarks
- [ ] Windows
- [ ] Stateful processing
- [ ] Checkpoints

## Compliance

- [ ] Rule engine
- [ ] Severity levels
- [ ] Violation persistence
- [ ] Evidence tracking
- [ ] Audit history
- [ ] Dead-letter events

## Security

- [ ] Vault secrets
- [ ] Vault PKI
- [ ] mTLS
- [ ] Certificate rotation
- [ ] No hard-coded credentials
- [ ] API authentication

## Go services (event-generator, api, report-service)

- [ ] Go modules + multi-stage Dockerfiles
- [ ] REST API (api)
- [ ] Request validation
- [ ] Authentication / authorization (api)
- [ ] Structured logging (`slog` or zap)
- [ ] Error handling
- [ ] Rate limiting (Redis, api)
- [ ] Prometheus metrics (`client_golang`)

## ai-service (Node.js)

- [ ] TypeScript
- [ ] LangChain.js RAG pipeline

## AI

- [ ] LangChain.js
- [ ] Document ingestion
- [ ] Chunking
- [ ] Embeddings
- [ ] Vector search
- [ ] RAG
- [ ] Grounded answers
- [ ] Report generation

## Reliability

- [ ] Retry
- [ ] Idempotency
- [ ] Checkpoint recovery
- [ ] DLQ
- [ ] Out-of-order event handling
- [ ] Duplicate handling
- [ ] Failure testing

## Observability

- [ ] Prometheus
- [ ] Grafana
- [ ] Kafka lag
- [ ] Flink latency
- [ ] API latency
- [ ] Error metrics
- [ ] AI latency

---

# 7. What Makes This Project Impressive

The value is not simply using many technologies.

The project demonstrates:

```text
Distributed Systems
       +
Event Streaming
       +
Stateful Processing
       +
Fault Tolerance
       +
Security
       +
Backend Engineering
       +
AI/RAG
       +
Observability
```

The strongest interview discussions will be around:

### Why Kafka?

Decoupling, buffering, replay, partitioning, and independent consumers.

### Why Flink?

Stateful stream processing, event-time semantics, windows, watermarks, and recovery.

### Why Go for ingest and API?

Strong concurrency, fast HTTP, simple static binaries for Docker/Kubernetes, and excellent Kafka/Postgres/Redis libraries—ideal for event-generator and query APIs.

### Why Node.js for ai-service only?

LangChain.js and the LLM tooling ecosystem fit RAG orchestration; compliance decisions stay in Flink, not in the AI runtime.

### Why LangChain?

Retrieval and orchestration for regulatory documents and grounded explanations—not compliance decision-making.

### Why Vault?

Centralized secret management and PKI/certificate lifecycle.

### Why mTLS?

Authenticate internal services and encrypt service-to-service communication.

### What happens when Flink crashes?

Checkpointed state and Kafka offsets allow the pipeline to recover.

### How do you handle duplicate events?

Stable event IDs + idempotent processing/persistence.

### How do you handle late events?

Event-time processing + watermarks + an appropriate allowed-lateness strategy.

---

# 8. Resume Version

Use a truthful version such as:

> **Airport Regulatory Intelligence Platform** — Built a real-time regulatory event-processing platform using Kafka and Apache Flink for event-time stream processing, stateful compliance detection, checkpoint-based recovery, and fault-tolerant pipelines. Implemented **Go** microservices for synthetic event ingestion, REST APIs, and reporting; a **TypeScript** ai-service with LangChain RAG for grounded explanations; Vault-backed PKI/mTLS; and Prometheus/Grafana observability with load/failure testing.

Do not claim this was built for or used by a real airport unless that is actually true.

---

# 9. Stretch Goals

Only add these after the core system works.

### Kubernetes

Deploy:

- Kafka
- Flink
- Go (event-generator, api, report-service)
- Node.js (ai-service)
- PostgreSQL
- Vault
- Prometheus
- Grafana

### Advanced Kafka

- Schema Registry
- Avro/Protobuf
- Exactly-once semantics
- Topic compaction
- Consumer lag alerting

### Advanced Flink

- CEP
- Broadcast state
- Side outputs
- Advanced event-time handling

### Advanced AI

- Tool calling
- Multi-step investigation agent
- Citation/evidence links
- Human approval workflow
- Evaluation dataset
- Hallucination testing

---

# 10. Recommended Priority

If time becomes limited, prioritize in this order:

```text
1. Kafka
2. Flink
3. Stateful/event-time processing
4. Compliance rules
5. Fault tolerance
6. Go API
7. Vault + mTLS
8. Observability
9. RAG/LangChain
10. Kubernetes
```

**Do not sacrifice the distributed-systems fundamentals just to add more AI features.**

A smaller project with excellent Kafka/Flink/recovery/security implementation will be more impressive in a backend interview than a huge project with ten shallow integrations.

---

# Target Duration

**Minimum:** 10–12 days  
**Recommended:** 18 days  
**Highly polished:** 25–30 days

The **18-day version** is the recommended target for a strong portfolio project.
