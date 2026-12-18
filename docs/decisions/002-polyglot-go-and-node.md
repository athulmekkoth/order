# ADR 002: Go for core microservices, Node for ai-service

## Status

Accepted

## Context

The platform needs high-throughput event ingestion, a query API, report aggregation, stream processing (Flink), and LLM-based RAG explanations.

## Decision

- **Go** for `event-generator`, `api`, and `report-service`
- **Java** for Apache Flink jobs
- **TypeScript / Node.js** for `ai-service` only (LangChain.js)

JSON event contracts in `schemas/` are the cross-language source of truth.

## Rationale

- Go: small containers, strong concurrency, excellent Kafka/HTTP/Postgres/Redis libraries
- Flink stays on Java (standard ecosystem)
- LangChain.js is the practical choice for RAG; compliance decisions remain in Flink, not in the LLM layer

## Consequences

- Each Go service has its own `go.mod` and multi-stage Dockerfile
- Optional repo-root `go.work` links Go modules
- `services/ai-service` remains npm/TypeScript
- Remove or replace any TypeScript code under `services/event-generator` when implementing Go
