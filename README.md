# Conductrix

> A durable workflow engine whose workflow events are consumable by any standard Kafka client — no proprietary SDK required on the downstream side.

**Status:** Week 0 — design phase. No working code yet.

## The thesis

Durable execution has matured into a crowded category. Temporal, Restate, Inngest, DBOS, Hatchet, Cloudflare Workflows, and Vercel Workflows all ship a durable state machine with retry semantics, versioning, and replay. They converge, however, on a single delivery surface: a proprietary SDK, a gRPC client, or an HTTP webhook. Every service that wants to observe workflow progress is expected to adopt that client.

In parallel, the Kafka ecosystem has been re-platformed. Redpanda, WarpStream, AutoMQ, and Tansu all speak the Kafka wire protocol — but every one of them is a broker. None of them ships durable workflow semantics. The two categories have grown up side by side without intersecting.

Conductrix sits on that intersection. It is a durable workflow engine that exposes its workflow event stream through a Kafka wire-protocol consumer surface, so downstream services subscribe with `kafka-clients`, `librdkafka`, Sarama, or whatever Kafka client they already run in production. Workflow authoring still uses an SDK (Java in v1); workflow consumption does not.

## Why not X?

| System | Durable execution | Kafka wire server | Notes |
|---|:---:|:---:|---|
| Temporal | ✅ | ❌ | Proprietary gRPC SDK per language. |
| Restate | ✅ | ❌ (ingress only) | Consumes from Kafka; does not serve Kafka. |
| Inngest | ✅ | ❌ | HTTP webhook delivery. |
| DBOS | ✅ | ❌ | Postgres-backed library model. |
| Hatchet | ✅ | ❌ | gRPC + Postgres. |
| Tansu | ❌ | ✅ | Kafka-compatible broker. Not a workflow engine. |
| Redpanda | ❌ | ✅ | Kafka-compatible broker. |
| WarpStream | ❌ | ✅ | S3-backed Kafka-compatible broker. |
| **Conductrix** | **✅** | **✅ (consumer-side subset)** | **Durable workflows consumable via any Kafka client.** |

## Non-goals

Conductrix is deliberately narrow. The following are explicit non-goals for v1 and for the foreseeable roadmap:

- **Not a Kafka replacement.** Only the consumer-side subset of the Kafka wire protocol is implemented (`ApiVersions`, `Metadata`, `FindCoordinator`, `JoinGroup`, `SyncGroup`, `Heartbeat`, `LeaveGroup`, `OffsetCommit`, `OffsetFetch`, `ListOffsets`, `Fetch`). There is no `Produce` path, no transactional coordinator, no log compaction, no tiered storage.
- **Not clustered in v1.** Single-node only. Replication, partition leadership, and cluster membership are out of scope for the first release.
- **Not multi-tenant.** One deployment serves one workflow namespace. Tenant isolation, quotas, and per-tenant ACLs are not implemented.
- **Not end-to-end exactly-once.** The delivery contract is at-least-once, with an idempotent-handler requirement at the consumer. Exactly-once across arbitrary downstream systems is a problem Conductrix does not attempt to solve.
- **Not a general-purpose message broker.** Topics are materialized from workflow state; they are not user-writable. Conductrix will refuse arbitrary publish traffic by design.

## Target use case

Teams already running Kafka who want durable workflow orchestration without forcing every consuming service to adopt a new SDK. A workflow team authors workflows in Java; downstream services — written in Go, Rust, Python, or another Java codebase — subscribe to workflow event topics through their existing Kafka tooling, using the consumer group machinery they already operate.

## Architecture (high level)

```
  ┌────────────────────────────┐
  │  Java SDK                  │   workflow authoring
  │  (conductrix-sdk-java)     │
  └──────────────┬─────────────┘
                 │
                 ▼
  ┌────────────────────────────┐
  │  StateMachine + Replay     │   deterministic replay
  │  (conductrix-core)         │
  └──────────────┬─────────────┘
                 │
                 ▼
  ┌────────────────────────────┐
  │  EventLog (RocksDB)        │   append-only, fsync per boundary
  └──────────────┬─────────────┘
                 │
                 ▼
  ┌────────────────────────────┐
  │  KafkaWireServer           │   TCP, consumer-side subset
  │  (conductrix-kafka)        │
  └──────────────┬─────────────┘
                 │
                 ▼
  ┌────────────────────────────┐
  │  Any Kafka consumer        │   kafka-clients / librdkafka / Sarama / ...
  └────────────────────────────┘
```

See [ARCHITECTURE.md](ARCHITECTURE.md) for component-level detail.

## Design decisions

- [ADR-0001: Why Kafka wire-protocol](docs/adr/0001-why-kafka-wire-protocol.md)

## Repository layout

- `conductrix-core/` — event-sourced state machine, replay engine, event log interface.
- `conductrix-kafka/` — Kafka wire-protocol server (consumer-side subset).
- `conductrix-sdk-java/` — annotation-based Java SDK for workflow authoring.
- `benchmarks/` — coordinated-omission-corrected throughput and latency harness, crash-injection tests, replay property tests.
- `docs/adr/` — architectural decision records.

## Benchmark targets (subject to revision)

These are working targets, not commitments. They will be revisited as the implementation lands and the measurement harness is built out.

- **Step-transition latency:** p99 < 500 ms under sustained load.
- **Single-node workflow-start throughput:** 5,000–10,000 starts/second.
- **Kafka wire consumer sustained throughput:** 50,000 messages/second (single topic, single consumer).
- **Crash recovery:** zero data loss across 20 scripted crash scenarios.
- **Replay determinism:** zero drift across 1,000 property-based replay scenarios.

## Why this project exists

Conductrix is a portfolio project. It is not VC-backed, not a company, and not competing in a market. It exists because the intersection it occupies is genuinely empty, and because implementing a durable workflow engine with a public wire-protocol surface is a useful forcing function for writing careful distributed-systems code. The engineering rigor aims to be production-grade; the scope does not.

## License

Apache License 2.0. See [LICENSE](LICENSE).
