# Architecture

High-level component map. Details are intentionally deferred to subsequent ADRs.

## System diagram

```mermaid
flowchart TD
    SDK["Java SDK<br/>(conductrix-sdk-java)"]
    SM["StateMachine + ReplayEngine<br/>(conductrix-core)"]
    LOG[("EventLog<br/>RocksDB")]
    KWS["KafkaWireServer<br/>(conductrix-kafka)"]
    C1["kafka-clients (Java)"]
    C2["librdkafka (C/C++/Python)"]
    C3["Sarama (Go)"]
    C4["..."]

    SDK --> SM
    SM --> LOG
    LOG --> KWS
    KWS --> C1
    KWS --> C2
    KWS --> C3
    KWS --> C4
```

## Components

### Java SDK — `conductrix-sdk-java`

Annotation-based workflow definition. Provides deterministic primitives (`sleep`, `activity`, `signal`) that compile to events in the durable log. v1 ships a Java SDK only; other languages are deferred until the Kafka-side contract is stable enough that adding authoring surfaces does not force simultaneous redesign of both sides.

### StateMachine + ReplayEngine — `conductrix-core`

Event-sourced workflow state machine. On crash recovery, workflow state is reconstructed by replaying the event log. Non-deterministic operations — current time, UUID generation, random numbers, external I/O — are recorded on first execution and replayed from the log on subsequent runs. Versioning follows the Temporal-style `GetVersion` pattern: code changes to in-flight workflows are gated behind explicit version markers so old histories remain replayable against new code.

### EventLog — `conductrix-core`, persisted via RocksDB

Append-only log keyed by workflow ID. Writes are batched; `fsync` is enforced at workflow boundaries (step completion, signal receipt, workflow completion) rather than per-record, trading a small amount of tail latency for order-of-magnitude throughput headroom. Replication is deliberately out of scope for v1; the log is single-node.

### KafkaWireServer — `conductrix-kafka`

TCP server implementing the consumer-side subset of the Kafka wire protocol. Where practical, the implementation reuses the request/response classes published as part of `kafka-clients`, but exercises them server-side. This avoids re-implementing binary framing and keeps protocol-version compatibility tracking tied to the Kafka client library's release cadence.

### Benchmark harness — `benchmarks`

Coordinated-omission-corrected latency measurement (HdrHistogram-style), sustained-throughput runs, crash injection for recovery tests, and property-based replay determinism tests. The harness is a first-class module, not an afterthought: correctness-under-load claims are only as credible as the measurement methodology behind them.

## Data flow

1. A client calls the Java SDK to start a workflow. The SDK serializes the start event and hands it to the state machine.
2. The state machine appends the event to the EventLog (RocksDB) and computes the next workflow state.
3. State transitions produce records on a Kafka-visible topic view. The KafkaWireServer exposes these records through `Fetch` responses.
4. Downstream services — using any standard Kafka client — subscribe, commit offsets, and process workflow events the same way they would process any other Kafka stream.

## What is deliberately missing

- **No clustering.** Single-node in v1. No Raft, no ISR, no partition replication.
- **No `Produce` API.** Workflows are started via the SDK (or a future HTTP endpoint), not by publishing to Kafka.
- **No transactional coordinator.** Kafka transaction requests (`InitProducerId`, `AddPartitionsToTxn`, `TxnOffsetCommit`, `EndTxn`) are not served.
- **No ACLs.** Authorization is deferred. v1 deployments assume a trusted network boundary.
- **No TLS.** `PLAINTEXT` listener only in v1.
- **No multi-tenancy.** One deployment, one workflow namespace.
- **No UI.** Observability is via logs, metrics, and `kcat` against the Kafka surface.

## Subsequent ADRs

- [ADR-0002](docs/adr/0002-topic-partitioning.md) — Topic partitioning model (per workflow ID vs. per workflow type). **Accepted.**
- [ADR-0003](docs/adr/0003-offset-semantics-and-retention.md) — Offset semantics and retention (standard Kafka offsets; workflow-lifecycle-aware retention). **Accepted.**
- [ADR-0004](docs/adr/0004-determinism-contract.md) — Determinism contract for the Java SDK (replay-safe primitives, forbidden operations, replay-diff enforcement). **Accepted.**
