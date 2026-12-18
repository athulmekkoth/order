# Microservices Plan — Airport Regulatory Intelligence Platform

> Companion to `plan.md`. This document defines **how the system is split into microservices**, how they communicate, where fake data comes from, and the phased build order.

**Runtime stack:** **Go** for event-generator, api, and report-service; **Java** for Flink; **TypeScript / Node.js** for ai-service (LangChain.js). Kafka carries JSON—language-agnostic contracts live in `schemas/`.

---

## 1. What “Microservices” Means Here

Each **microservice** is:

- A **separate deployable** (own Docker container, own K8s Deployment)
- **One clear job** (single responsibility)
- **Own codebase** under `services/<name>/`
- Talks to others via **Kafka** (async events) or **HTTP** (sync requests)
- **Does not share a database table** with other services directly (API reads Postgres; Flink writes violations)

```text
NOT microservices:  one app that generates events + serves API + runs AI
IS microservices:   event-generator (Go) | api (Go) | report-service (Go) | ai-service (Node) + Flink (Java) + infra
```

---

## 1.1 Polyglot language map

| Component | Language | Key libraries |
|---|---|---|
| **event-generator** | Go | `segmentio/kafka-go`, `google/uuid`, `log/slog` |
| **api** | Go | `go-chi/chi`, `jackc/pgx`, `redis/go-redis`, `prometheus/client_golang` |
| **report-service** | Go | `pgx`, HTTP client to ai-service |
| **ai-service** | TypeScript / Node.js | LangChain.js, OpenAI SDK |
| **Flink** | Java | Flink Kafka connector, JDBC sink |

Shared **JSON schemas** in `schemas/` are the contract; each service maps them to Go structs or TS interfaces.

---

## 2. Service Map (Full System)

```text
┌─────────────────────────────────────────────────────────────────────────────┐
│                         APPLICATION MICROSERVICES                           │
├─────────────────┬─────────────────┬─────────────────┬───────────────────────┤
│ event-generator │       api       │   ai-service    │   report-service      │
│     (Go)        │     (Go)        │  (Node.js/TS)   │       (Go)            │
│                 │                 │                 │                       │
│ Creates fake    │ REST queries    │ RAG explanations│ Daily/weekly reports  │
│ airport events  │ over violations │ grounded in     │ aggregates violations │
│                 │ + Redis cache   │ regulation docs │ calls ai-service      │
└────────┬────────┴────────┬────────┴────────┬────────┴───────────┬───────────┘
         │                 │                 │                    │
         │ Kafka           │ HTTP            │ HTTP               │ HTTP
         ▼                 ▼                 ▼                    ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         STREAM & DATA LAYER                                 │
├──────────────────────────────┬──────────────────────────────────────────────┤
│         Apache Flink         │              PostgreSQL                      │
│         (Java)               │         (shared persistence)                 │
│  Consumes Kafka, applies     │  violations, events, rules, reports          │
│  rules, emits violations     │                                              │
└──────────────┬───────────────┴──────────────────────────────────────────────┘
               │
               ▼
┌─────────────────────────────────────────────────────────────────────────────┐
│                         INFRASTRUCTURE SERVICES                             │
├──────────┬──────────┬──────────┬────────────┬──────────┬───────────────────┤
│  Kafka   │  Redis   │  Vault   │ Prometheus │ Grafana  │  Kafka UI         │
│  (bus)   │ (cache)  │ (secrets)│ (metrics)  │ (charts) │  (debug)          │
└──────────┴──────────┴──────────┴────────────┴──────────┴───────────────────┘
```

---

## 3. Microservice Catalog

### 3.1 event-generator

| Property | Value |
|---|---|
| **Language** | Go 1.22+ |
| **Port** | 4001 (`/health`, `/metrics`) |
| **Job** | Generate synthetic airport JSON events continuously |
| **Data source** | **Internal code + optional seed files** — NOT external APIs |
| **Publishes to** | Kafka topic `flight-events` |
| **Depends on** | Kafka |
| **Day to build** | Day 3 |

**Fake data sources:**

```text
services/event-generator/
  go.mod
  cmd/event-generator/main.go
  internal/events/
    types.go           ← AirportEvent struct (matches schema)
    generator.go       ← random event builder
    scenarios.go       ← scripted demo sequences
  internal/kafka/
    producer.go        ← segmentio/kafka-go
data/                  ← repo-root seeds (loaded at runtime)
  flights.json
  airports.json
  scenarios/taxi-violation.json
```

**Example output (published to Kafka):**

```json
{
  "eventId": "evt_89231",
  "schemaVersion": "1.0",
  "flightId": "AI204",
  "airport": "NOIDA",
  "eventType": "TAXI_COMPLETE",
  "timestamp": "2026-09-03T08:31:21Z",
  "payload": { "durationSeconds": 184, "runway": "RWY-09" }
}
```

---

### 3.2 Flink compliance processor

| Property | Value |
|---|---|
| **Language** | Java |
| **Port** | 8081 (JobManager UI) |
| **Job** | Stream processing, rule engine, violation detection |
| **Consumes** | Kafka `flight-events` |
| **Produces** | Kafka `compliance-events` + PostgreSQL `compliance_violations` |
| **Depends on** | Kafka, PostgreSQL |
| **Day to build** | Days 5–9 |

> Flink is a **stream processor**, not a REST microservice — but it is a **separate deployable** with its own lifecycle (JobManager + TaskManager).

**Rule:** Flink decides IF a violation occurred. Deterministic only.

---

### 3.3 api (Gateway / Query Service)

| Property | Value |
|---|---|
| **Language** | Go 1.22+ |
| **Port** | 3001 |
| **Job** | REST API for flights, events, violations, reports |
| **Reads from** | PostgreSQL, Redis (cache) |
| **Calls** | report-service, ai-service (HTTP) |
| **Depends on** | PostgreSQL, Redis, Vault (secrets, later) |
| **Day to build** | Day 11 |

**Endpoints:**

```text
GET  /health
GET  /metrics          ← Prometheus scrapes this
GET  /flights
GET  /events
GET  /violations
GET  /violations/:id
GET  /reports
POST /reports/generate ← delegates to report-service
POST /violations/:id/explain ← delegates to ai-service
```

**Redis usage:**

- Cache `GET /violations` (TTL 60s)
- Rate limiting (100 req/min per IP)

---

### 3.4 ai-service

| Property | Value |
|---|---|
| **Language** | TypeScript / Node.js |
| **Port** | 3002 |
| **Job** | RAG: retrieve regulation docs, explain violations |
| **Reads from** | `regulations/documents/*.md`, vector DB (pgvector), violation context from API/DB |
| **Called by** | api (HTTP) |
| **Depends on** | PostgreSQL (pgvector), LLM API, Vault (API keys) |
| **Day to build** | Days 14–15 |

**Guardrail:** AI explains only. Never creates violations.

**Example request:**

```json
POST /explain
{ "violationId": "vio_12345", "flightId": "AI204", "ruleId": "TAXI_DURATION_001" }
```

---

### 3.5 report-service

| Property | Value |
|---|---|
| **Language** | Go 1.22+ |
| **Port** | 3003 |
| **Job** | Generate compliance reports (daily summary, PDF/JSON) |
| **Reads from** | PostgreSQL (via internal query or api) |
| **Calls** | ai-service for executive summary |
| **Called by** | api |
| **Depends on** | PostgreSQL, ai-service |
| **Day to build** | Day 15 |

---

### 3.6 Infrastructure services (not app code, but part of the mesh)

| Service | Port | Role |
|---|---|---|
| **Kafka** | 9092 | Event bus between generator, Flink, consumers |
| **Kafka UI** | 8080 | Debug: view topics, messages |
| **PostgreSQL** | 5432 | System of record |
| **Redis** | 6379 | API cache + rate limit |
| **Prometheus** | 9090 | Scrape `/metrics` from all app services |
| **Grafana** | 3000 | Dashboards |
| **Vault** | 8200 | Secrets, TLS certs, DB credentials |
| **Flink JM/TM** | 8081 | Stream processing cluster |

---

## 4. Communication Patterns

### 4.1 Async (Kafka) — preferred for events

```text
event-generator  ──produce──►  flight-events  ──consume──►  Flink
Flink            ──produce──►  compliance-events  ──consume──►  (future: audit consumer)
malformed events ──produce──►  dead-letter-events
```

**Partition key:** `flightId` (keeps one flight's events ordered)

### 4.2 Sync (HTTP) — for queries and orchestration

```text
Client  ──►  api  ──►  PostgreSQL
Client  ──►  api  ──►  ai-service      (explain violation)
Client  ──►  api  ──►  report-service  (generate report)
report-service  ──►  ai-service        (summary paragraph)
```

### 4.3 Service discovery

| Environment | How services find each other |
|---|---|
| **Docker Compose** | Service names as hostnames (`http://api:3001`, `redis://redis:6379`) |
| **Kubernetes** | K8s Service DNS (`http://api.airport-platform.svc:3001`) |

---

## 5. Data Ownership (Database per Service — Pragmatic)

For a portfolio project, **one PostgreSQL instance** is fine, but **logical ownership** matters:

| Table / Data | Owner (writes) | Readers |
|---|---|---|
| `events` (raw) | Flink or ingest consumer | api |
| `compliance_violations` | Flink | api, report-service, ai-service |
| `regulatory_rules` | Migration/seed script | Flink (broadcast), api |
| `reports` | report-service | api |
| `audit_logs` | api, Flink | api |
| `regulation_embeddings` | ai-service (ingestion job) | ai-service |

**Redis keys (api owns):**

```text
violations:list:{hash}     ← cached list queries
ratelimit:{ip}             ← rate limit counters
```

---

## 6. Shared Contracts (All Services Must Agree)

Place in repo root — **not inside one service**:

```text
schemas/
  events/airport-event.v1.json
  events/compliance-violation.v1.json
flink/rules/
  taxi-duration-001.json
  runway-occupancy-001.json
regulations/documents/
  taxi.md
  runway.md
  baggage.md
data/
  flights.json              ← shared seed data for generator
```

---

## 7. Repository Structure (Microservices Layout)

```text
airport-regulatory-platform/
│
├── services/                          ← APPLICATION MICROSERVICES
│   ├── event-generator/               ← Go
│   │   ├── Dockerfile
│   │   ├── go.mod
│   │   ├── cmd/event-generator/main.go
│   │   └── internal/events/, internal/kafka/, internal/http/
│   │
│   ├── api/                           ← Go
│   │   ├── Dockerfile
│   │   ├── go.mod
│   │   ├── cmd/api/main.go
│   │   └── internal/handlers/, internal/store/, internal/cache/, internal/metrics/
│   │
│   ├── ai-service/                    ← TypeScript / Node.js
│   │   ├── Dockerfile
│   │   ├── package.json
│   │   └── src/
│   │       ├── index.ts
│   │       ├── rag/
│   │       └── ingest.ts
│   │
│   └── report-service/                ← Go
│       ├── Dockerfile
│       ├── go.mod
│       ├── cmd/report-service/main.go
│       └── internal/reports/
│
├── flink/                             ← STREAM PROCESSOR (separate deployable)
│   ├── Dockerfile
│   ├── jobs/
│   ├── rules/
│   └── tests/
│
├── schemas/                           ← SHARED CONTRACTS
├── data/                              ← SHARED FAKE DATA SEEDS
├── regulations/documents/
│
├── infrastructure/                    ← INFRA CONFIG (not app code)
│   ├── kafka/
│   ├── postgres/init.sql
│   ├── redis/
│   ├── prometheus/prometheus.yml
│   ├── grafana/
│   └── vault/
│
├── k8s/                               ← KUBERNETES MANIFESTS (one folder per service)
│   ├── namespace.yaml
│   ├── event-generator/
│   ├── api/
│   ├── ai-service/
│   ├── report-service/
│   ├── kafka/
│   ├── postgres/
│   ├── redis/
│   ├── flink/
│   ├── prometheus/
│   └── grafana/
│
├── pkg/                               ← OPTIONAL: shared Go packages
│   └── events/
│       └── airport_event.go           ← mirrors schemas/events/*.json
│
├── scripts/
│   ├── create-topics.sh
│   ├── k8s-deploy.sh
│   └── seed-data.sh
│
├── docker-compose.yml                 ← runs ALL services locally
├── docker-compose.override.yml        ← dev overrides
├── Makefile                           ← go build/test, compose shortcuts
└── docs/
    ├── architecture.md
    ├── microservices-plan.md          ← this file
    └── decisions/
```

---

## 8. Docker Compose — All Microservices

Each app service gets a `Dockerfile` and an entry in `docker-compose.yml`:

```yaml
# Conceptual — full file created during Day 1 implementation
services:
  # --- Infrastructure ---
  zookeeper:
  kafka:
  kafka-ui:
  postgres:
  redis:
  prometheus:
  grafana:
  vault:
  flink-jobmanager:
  flink-taskmanager:

  # --- Application microservices ---
  event-generator:
    build: ./services/event-generator
    depends_on: [kafka]
    environment:
      KAFKA_BROKERS: kafka:9092

  api:
    build: ./services/api
    ports: ["3001:3001"]
    depends_on: [postgres, redis]
    environment:
      POSTGRES_URL: postgres://app:app@postgres:5432/airport
      REDIS_URL: redis://redis:6379

  ai-service:
    build: ./services/ai-service
    ports: ["3002:3002"]
    depends_on: [postgres]

  report-service:
    build: ./services/report-service
    ports: ["3003:3003"]
    depends_on: [postgres, ai-service]
```

**One command starts the full mesh:**

```bash
docker compose up
```

---

## 9. Kubernetes — One Deployment Per Microservice

```text
k8s/
  namespace.yaml                    # airport-platform
  event-generator/deployment.yaml   # replicas: 1
  api/deployment.yaml               # replicas: 2 (scale demo)
  ai-service/deployment.yaml
  report-service/deployment.yaml
  ...
```

**Deploy order (dependencies first):**

```bash
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/postgres/
kubectl apply -f k8s/redis/
kubectl apply -f k8s/kafka/
kubectl apply -f k8s/flink/
kubectl apply -f k8s/prometheus/
kubectl apply -f k8s/grafana/
kubectl apply -f k8s/event-generator/
kubectl apply -f k8s/api/
kubectl apply -f k8s/ai-service/
kubectl apply -f k8s/report-service/
```

**Local cluster options:** Docker Desktop K8s, kind, or minikube.

---

## 10. Observability Per Microservice

Every application microservice exposes:

```text
GET /health   → { "status": "ok", "service": "api" }
GET /metrics  → Prometheus format (`client_golang` on Go services; `prom-client` on ai-service)
```

**Prometheus scrape targets:**

| Job | Target |
|---|---|
| api | api:3001/metrics |
| ai-service | ai-service:3002/metrics |
| report-service | report-service:3003/metrics |
| event-generator | event-generator:4001/metrics |
| kafka | kafka-exporter:9308 (optional) |

**Grafana dashboards (one per concern):**

- Platform overview (events/sec, violations/sec)
- API latency + Redis cache hit rate
- Kafka consumer lag
- Flink processing latency

---

## 11. Security Between Microservices (Later — Days 12–13)

```text
Vault issues TLS certs
  │
  ├── api ←mTLS→ report-service
  ├── api ←mTLS→ ai-service
  └── All services fetch secrets from Vault at startup
```

No hard-coded credentials in any service.

---

## 12. Golden Demo Path (End-to-End Microservices)

```text
1. event-generator publishes TAXI_COMPLETE (AI204, 184s) → Kafka
2. Flink consumes, applies TAXI_DURATION_001 (threshold 180s)
3. Flink writes violation → compliance-events + PostgreSQL
4. User: GET api:3001/violations → sees AI204 (Redis cache on 2nd call)
5. User: POST api:3001/violations/vio_xxx/explain → ai-service → grounded answer
6. User: POST api:3001/reports/generate → report-service → daily summary
7. Grafana shows violations/sec spike
8. Kill Flink TaskManager → restart → no duplicate violation (idempotency)
```

---

## 13. Phased Build Plan (Microservices Order)

Build **one service at a time**. Each phase adds one box to the diagram.

### Phase 0 — Foundation (Day 1–2)

| Task | Output |
|---|---|
| Repo structure with all `services/*` folders | Empty stubs |
| Shared schemas in `schemas/` | Event + violation JSON |
| `data/flights.json` seed file | Fake flight list |
| `docker-compose.yml` with ALL infra | Kafka, Postgres, Redis, Prometheus, Grafana, Flink |
| K8s manifest skeletons | `k8s/*` folders |
| `go.mod` per Go service (or future Go workspace) | Independent builds |
| `schemas/` + optional `pkg/events` | Shared event contract |

**Deliverable:** `docker compose up` → all infra green.

---

### Phase 1 — First microservice: event-generator (Day 3–4)

| Task | Output |
|---|---|
| Implement `internal/events/generator.go` | Events in code |
| Load `data/flights.json` | Realistic flight IDs |
| `internal/kafka/producer.go` → `flight-events` | Messages in Kafka UI |
| `:4001` `/health` + `/metrics` (`client_golang`) | Prometheus target |
| Multi-stage Dockerfile + compose entry | Static binary in container |

**Deliverable:** Kafka UI shows continuous fake events.

---

### Phase 2 — Stream processor: Flink (Days 5–9)

| Task | Output |
|---|---|
| Kafka consumer for `flight-events` | Flink job running |
| Event-time + watermarks | Correct windowing |
| Rule engine (taxi + runway rules) | Violations detected |
| Sink to `compliance-events` + Postgres | Data persisted |
| Checkpoints + DLQ | Fault tolerance |

**Deliverable:** Violations appear in DB when taxi > 180s.

---

### Phase 3 — Query microservice: api (Day 10–11)

| Task | Output |
|---|---|
| `pgx` Postgres connection | Read violations |
| `go-redis` cache layer | Fast repeated queries |
| chi routes | `/violations`, `/events`, `/flights` |
| Rate limiting | Redis-backed middleware |
| `/metrics` + `/health` | Grafana dashboard |

**Deliverable:** `curl localhost:3001/violations` returns AI204.

---

### Phase 4 — AI microservice: ai-service (Days 14–15)

| Task | Output |
|---|---|
| Ingest `regulations/documents/*.md` | Vector embeddings |
| RAG pipeline (LangChain.js) | Retrieval works |
| `POST /explain` endpoint | Grounded explanations |
| api delegates to ai-service | End-to-end explain flow |

**Deliverable:** "Why was AI204 flagged?" → cites taxi regulation.

---

### Phase 5 — Report microservice: report-service (Day 15)

| Task | Output |
|---|---|
| Aggregate violations from Postgres | Daily stats |
| Call ai-service for summary | Executive paragraph |
| `POST /generate` endpoint | JSON/PDF report |
| api delegates to report-service | `POST /reports/generate` works |

**Deliverable:** Daily compliance report generated.

---

### Phase 6 — Security mesh (Days 12–13)

| Task | Output |
|---|---|
| Vault setup | Secrets + PKI |
| mTLS between api ↔ ai-service ↔ report-service | Encrypted internal HTTP |
| All services pull config from Vault | No hard-coded secrets |

---

### Phase 7 — Full K8s deploy (Day 16–17)

| Task | Output |
|---|---|
| Complete all K8s manifests | One deploy script |
| Deploy to kind/minikube | All pods running |
| Ingress for api + Grafana | External access |
| Load test across services | Benchmark numbers |

---

## 14. Fake Data Strategy (Complete)

### Where data comes from

| Data type | Source | Format | Used by |
|---|---|---|---|
| Live streaming events | **event-generator** (code) | JSON → Kafka | Flink |
| Flight/airport seeds | `data/flights.json`, `data/airports.json` | Static JSON | event-generator |
| Demo scenarios | `data/scenarios/*.json` | Static JSON | event-generator (replay mode) |
| Compliance rules | `flink/rules/*.json` | Static JSON | Flink |
| Regulation text | `regulations/documents/*.md` | Markdown | ai-service |
| Violations | **Flink output** | JSON → Postgres | api, ai-service, report-service |
| Metrics | **Each service** `/metrics` | Prometheus | Grafana |

### No external data APIs

- No real flight trackers
- No proprietary airport feeds
- LLM is for explanation only, not event generation

### Sample seed files to create (Day 1)

**`data/flights.json`:**

```json
[
  { "flightId": "AI204", "airline": "Air India", "origin": "DEL", "destination": "BOM" },
  { "flightId": "6E721", "airline": "IndiGo", "origin": "BLR", "destination": "HYD" },
  { "flightId": "UK934", "airline": "Vistara", "origin": "DEL", "destination": "GOI" },
  { "flightId": "SG815", "airline": "SpiceJet", "origin": "MAA", "destination": "CCU" }
]
```

**`data/scenarios/taxi-violation.json`:**

```json
[
  {
    "eventId": "evt_demo_001",
    "flightId": "AI204",
    "eventType": "TAXI_START",
    "timestamp": "2026-09-03T08:28:00Z",
    "payload": {}
  },
  {
    "eventId": "evt_demo_002",
    "flightId": "AI204",
    "eventType": "TAXI_COMPLETE",
    "timestamp": "2026-09-03T08:31:40Z",
    "payload": { "durationSeconds": 220 }
  }
]
```

---

## 15. Repo layout — Go modules + Node ai-service

Each **Go microservice** has its own `go.mod`:

```text
services/event-generator/go.mod   → module github.com/you/intelligence/event-generator
services/api/go.mod
services/report-service/go.mod
```

Optional **Go workspace** at repo root (`go.work`):

```text
go 1.22

use (
  ./services/event-generator
  ./services/api
  ./services/report-service
  ./pkg/events
)
```

**ai-service** stays a standalone npm project under `services/ai-service/`.

Example **Makefile** targets:

```makefile
docker-up:
\tdocker compose up -d

run-generator:
\tcd services/event-generator && go run ./cmd/event-generator

run-api:
\tcd services/api && go run ./cmd/api

run-ai:
\tcd services/ai-service && npm run dev
```

Shared **Go types** (optional) in `pkg/events/airport_event.go` — must stay aligned with `schemas/events/airport-event.v1.json`.

**ai-service** TypeScript types can duplicate the same JSON shape for RAG request/response payloads.

---

## 16. Microservices Checklist

### Application services

- [ ] event-generator — own Dockerfile, compose, K8s deployment
- [ ] api — own Dockerfile, compose, K8s deployment
- [ ] ai-service — own Dockerfile, compose, K8s deployment
- [ ] report-service — own Dockerfile, compose, K8s deployment
- [ ] Flink — separate JobManager + TaskManager deployables

### Infrastructure

- [ ] Kafka — event bus
- [ ] PostgreSQL — persistence
- [ ] Redis — cache
- [ ] Prometheus — metrics
- [ ] Grafana — dashboards
- [ ] Vault — secrets (Phase 6)

### Cross-cutting

- [ ] Shared schemas in `schemas/`
- [ ] Shared contract in `schemas/` (+ optional `pkg/events` in Go)
- [ ] Fake data seeds in `data/`
- [ ] Each service has `/health` + `/metrics`
- [ ] Docker Compose runs full mesh
- [ ] K8s manifests for all services
- [ ] Idempotency (`eventId` + `UNIQUE(event_id, rule_id)`)
- [ ] Flink decides compliance; AI explains only

---

## 17. What to Build Next (Immediate Action)

**Start with Phase 0 (Day 1):**

1. Create folder structure from Section 7
2. Add `data/flights.json` and schemas
3. Write `docker-compose.yml` with all infra + empty service stubs
4. Add K8s namespace + skeleton manifests
5. Verify `docker compose up` → Kafka UI, Grafana, Prometheus, Redis all green

Then **Phase 1:** implement `event-generator` as the first real microservice.

---

## 18. Interview Talking Points

- "Split into 3 Go microservices + 1 Node ai-service + Flink (Java), each independently deployable."
- "Go for high-throughput ingest and query APIs; Node only where LangChain.js adds value."
- "Async boundary at Kafka — generator doesn't know about Flink; Flink doesn't know about API."
- "Sync HTTP only for user-facing queries and AI/report orchestration."
- "Redis caches read-heavy API paths; Postgres remains source of truth."
- "Same compose file for local dev; K8s manifests mirror it for production-like deploy."
- "All fake data from event-generator — synthetic, schema-validated, partition-keyed by flightId."
