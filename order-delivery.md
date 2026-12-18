# Order Delivery AI Learning Guide

Use `order-delivery-plan.md` for the build schedule and sample JSON. In each session teach the prerequisite before asking the learner to build anything. Start with the current checkpoint, explain it using one order, ask the readiness question, then assign one exercise and verify the result.

## First session: distinguish the event from the policy

1. Learn: an event records what happened. Its order ID identifies the purchase; its event ID identifies the occurrence. Check: which ID stays unchanged when replaying the same event?
2. Learn: elapsed time is delivery time minus acceptance time. Exercise: read both fixtures in the plan and calculate 45 and 30 minutes before looking up a policy.
3. Learn: a policy gives meaning to a measurement. Exercise: apply the synthetic standard-delivery rule strictly over 30 minutes. Verify that only ORD-1001 is late.
4. Learn: grounded answers cite evidence. Exercise: explain the alert from the event and policy revision v1. Ask about a refund; the source does not specify one.
5. Learn: missing evidence limits what can be concluded. Exercise: remove the policy in a fresh conversation. Verify that elapsed time is still known but lateness cannot be justified from the event alone.

## Learn before building

| Days | Learn first | Build and verify |
|---|---|---|
| 1-2 | JSON objects, IDs, timestamps, units, strict vs inclusive comparisons; observation vs policy. | Read the fixtures by hand. Expect one alert: ORD-1001 took 45 minutes, 15 over the limit. Exactly 30 is allowed. Remove the policy: the duration is still knowable but lateness is not. |
| 3-5 | Docker Compose services and ports; Go structs, JSON encoding, errors; Kafka brokers, topics, keys, offsets and replay. | Have `services/event-generator` publish both fixtures to `order-events`, keyed by order ID. Read them back with a CLI consumer before introducing Flink. |
| 6-9 | Java and Flink sources, transformations and sinks; event time, keyed state, watermarks and checkpoints. | Compute elapsed time from the two timestamps and emit late alerts to `delivery-alerts`. No window is needed for this rule. Test a replay and restart. |
| 10-14 | PostgreSQL keys, joins, unique constraints and idempotent writes; Go HTTP handlers, authorization and status codes. | Persist events, policies and alerts. Link each alert to the event and policy revision. Fetch via `GET /alerts/:id`; replay evt-001 and verify only one alert exists. |
| 15-18 | PDF ingestion, cleaning, page metadata, chunking/overlap, embeddings, vector similarity, top-K retrieval, context injection and citations; TypeScript async calls, streaming and output validation. | Begin with the policy text, then index a paginated policy PDF in pgvector. Stream an explanation and return a validated citation. Ask about refunds: the assistant should report missing evidence. |
| 19-21 | Fixed, recursive and semantic chunks; parent-child and metadata filtering; BM25, dense and hybrid search; reranking and query rewriting. | Compare queries against a labeled set. Add an older revision and verify the correct effective date. Try multi-query retrieval or contextual compression on a failed question. Sketch a multi-hop link from alert to policy to exception as a graph RAG exercise. |
| 22-26 | Golden datasets; precision, recall, Recall@K, MRR and nDCG; faithfulness, answer and context relevance, RAGAS. Learn re-indexing, deduplication, embedding versions, caching, failure handling and tenant isolation. | Separate retrieval failures from unsupported answers. Report quality for baseline vs candidate. Re-ingest a duplicate, update a revision, and check a second tenant cannot retrieve another tenant's evidence. |
| 27-30 | Prometheus counters, gauges and histograms; Grafana, consumer lag, throughput, p95 latency, LLM cost and recovery time. | Replay the full demo, measure stream and explanation latency separately, test restart recovery and document actual results. |

## Separate exercises after the cited assistant works

- Learn tool schemas, bounded planning/execution loops, state, reflection, short- and long-term memory and human review. Compare one tool-using agent with the fixed workflow; let it call a read-only alerts API and policy search. Compare single- and multi-agent designs before adding a second agent.
- Learn LangGraph checkpoints and interrupts before adding reviewer approval; learn MCP client/server discovery before exposing search as a tool.
- Learn SQL aggregation before adding the Go reporting service. Learn cache invalidation before Redis, PKI and mutual authentication before Vault/mTLS, and pods and services before Kubernetes. For the scaling exercise distinguish measured performance from estimates.
