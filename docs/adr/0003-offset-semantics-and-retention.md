# ADR-0003: Offset semantics and retention

- **Status:** Accepted
- **Date:** 2026-04-21
- **Deciders:** Dogukan
- **Related:** [ADR-0001](0001-why-kafka-wire-protocol.md), [ADR-0002](0002-topic-partitioning.md)

## Context

ADR-0001 commits Conductrix to a Kafka wire-protocol consumer surface. ADR-0002 establishes per-workflow-type topics keyed by workflow ID. Two questions remain unanswered, and both shape how `conductrix-core` will model its event log:

1. **Offset semantics.** What does a Kafka offset refer to inside Conductrix, and what does committing one mean?
2. **Retention.** How long do workflow events remain visible on the Kafka surface, and what happens to consumers that try to read beyond that window?

Getting either answer wrong has cascading consequences. Offset semantics determine whether downstream consumers behave like ordinary Kafka consumers or require special handling. Retention determines whether Conductrix appears to be a durable event log (it is not — it is a projection) or a transient view (closer to the truth).

## Decision

### Offset semantics: standard Kafka, consumer-local

Conductrix offsets behave exactly like standard Kafka offsets. An offset is a monotonic per-partition sequence number. Committing an offset is a consumer-local bookkeeping operation: it records "this consumer group has processed up to position N on this partition." It carries **no coupling** to Conductrix's internal workflow state.

This means:

- `OffsetCommit` does not mark a workflow as completed, acknowledged, or processed from Conductrix's perspective.
- A consumer that commits offset N and then crashes restarts at N+1, identical to any Kafka topic.
- Workflow progress inside `conductrix-core` is tracked independently in the EventLog. The Kafka surface is a read projection of that log, not its source of truth.

### Offset representation: synthetic, derived from the EventLog sequence

Each workflow event written to `conductrix-core`'s EventLog is assigned a monotonically increasing sequence number within its partition (derived from the `hash(workflowId) mod numPartitions` assignment of ADR-0002). This sequence number is the Kafka offset exposed on the wire.

- Sequence numbers are dense within a partition: `0, 1, 2, ...`, no gaps under normal operation.
- `ListOffsets` requests (`EARLIEST`, `LATEST`, timestamp lookup) are answered from the EventLog's partition index.
- `Fetch` requests are served by reading forward from the requested offset in the EventLog's partition view.

The EventLog is the durable source. The offset exposed on the Kafka surface is a direct function of the EventLog's internal ordering. There is no second log, no cross-reference table, no replication lag to reconcile in v1.

### Retention: workflow-lifecycle aware, default completion + 7 days

Conductrix is not a Kafka broker and does not pretend to be a long-term event store. Retention is tied to workflow lifecycle:

- **Active workflows:** all events are retained.
- **Completed workflows:** events remain visible on the Kafka surface for a configurable grace period (**default: 7 days** after completion).
- **Beyond the grace period:** events are evicted from the Kafka surface. The underlying EventLog may or may not retain them; that is an engine-internal question tracked by a separate GC policy, not the Kafka contract.

"Completion" means the workflow reached a terminal state: success, failure, cancellation, or terminated. Signals, activity calls, and in-flight timers do not trigger completion.

Retention is enforced at the partition level, not the record level. A record is removed from the Kafka-visible view when it belongs to a workflow whose completion + grace period has elapsed. The mechanism is metadata-driven (workflow state tracking) rather than purely time-based (Kafka's standard `retention.ms`).

### Replay semantics: bounded by retention

Consumers requesting offsets older than the retention window — whether explicitly or via `auto.offset.reset=earliest` — receive `OFFSET_OUT_OF_RANGE`, matching standard Kafka behavior. The earliest offset reported by `ListOffsets EARLIEST` moves forward as retention prunes old partitions of the EventLog view.

Unbounded replay from the beginning of time is **not** a feature of the Kafka surface in v1. Consumers with that requirement should:

1. Subscribe in real time and maintain their own durable projection, or
2. Request a full history dump via a future out-of-band API (not in v1 scope).

This preserves the "Kafka surface is a projection" framing and avoids promising durability guarantees Conductrix does not intend to back.

## Alternatives considered

### (a) Workflow-linked offset semantics

`OffsetCommit` would double as a workflow acknowledgment — committing offset N would mark the corresponding workflow (or workflow step) as completed from Conductrix's perspective, unlocking retention, garbage collection, or downstream state transitions. **Rejected because** it breaks the central thesis of ADR-0001: downstream consumers should use standard Kafka clients without special behavior. Any library that auto-commits (the default in most client defaults) would silently trigger workflow side effects. Every `kafka-console-consumer` invocation becomes dangerous.

### (b) Wall-clock or timestamp-based offsets

Offsets represented as timestamps (milliseconds since epoch), seek by time-range rather than by sequence. **Rejected because** Kafka's entire protocol — consumer groups, log compaction, ordering guarantees, `ListOffsets` semantics — assumes monotonic per-partition sequence numbers. Overloading offsets as timestamps would require custom client behavior and defeat the compatibility premise. Kafka already offers timestamp-based lookup via `ListOffsets(timestamp=...)`; that is the correct surface for time-based queries.

### (c) Infinite retention

Keep every workflow event forever on the Kafka surface. **Rejected because** it conflates Conductrix's role (durable workflow engine) with a role it is not taking (durable event store). Unbounded retention grows storage linearly with workflow history, forces operators to reason about disk pressure in a system marketed as a workflow engine, and leaks the engine's internal EventLog structure into the public contract. Workflow durability is provided by the EventLog; the Kafka surface is a view.

### (d) Standard time-based retention (7 days regardless of workflow state)

Apply Kafka's conventional `retention.ms` semantics uniformly: events older than N days are evicted regardless of whether their workflow is still running. **Rejected because** it creates a silent footgun: a long-running workflow (common in durable execution — think subscription renewal, multi-day saga, human-in-the-loop approval) would lose its historical events from the Kafka surface while still running, breaking any downstream consumer trying to reconstruct its full trajectory. The workflow-lifecycle-aware model eliminates this class of bug.

### (e) Consumer offset reset on retention violation

Instead of `OFFSET_OUT_OF_RANGE`, silently fast-forward lagging consumers to the earliest available offset. **Rejected because** it hides data loss from consumer applications that have explicit logic for handling gaps. Standard Kafka behavior (raise `OFFSET_OUT_OF_RANGE`, let the consumer decide via `auto.offset.reset`) is well-understood and preserves consumer autonomy.

## Consequences

### Positive

- **Zero surprise for downstream consumers.** `kafka-clients`, `librdkafka`, `Sarama`, and `kafka-python` all behave identically against Conductrix as they would against Apache Kafka. No custom client configuration required for offset handling.
- **Clean separation of concerns.** Workflow durability is owned by the EventLog; the Kafka surface is strictly a projection. Changes to one can evolve without breaking the other.
- **Lifecycle-aware retention avoids long-running-workflow footgun.** Events stay visible as long as their workflow is active, regardless of wall-clock age.
- **Synthetic offsets are cheap.** A single sequence number per partition, maintained by the EventLog, serves both internal ordering and the Kafka wire contract.

### Negative

- **`OffsetCommit` is not a workflow signal.** Users expecting to model workflow acknowledgment through Kafka commit semantics must use a signal API on the Conductrix SDK instead. Documentation must make this boundary loud.
- **Retention is driven by workflow state, not Kafka configuration.** Operators familiar with `retention.ms` tuning will find a Conductrix-specific knob in its place. This is an unusual shape for a Kafka-compatible surface and requires clear operator guide coverage.
- **Old-workflow replay is limited.** The `completion + 7 days` default may surprise consumers attempting archaeological replay of completed workflows. Increasing the grace period is configurable per workflow type.
- **Retention enforcement is metadata-driven, not purely time-based.** The engine must track workflow completion state to prune the Kafka view correctly. This is additional bookkeeping on the hot path of state transitions.

### Neutral

- **`ListOffsets` with `EARLIEST` returns a moving target.** As retention prunes completed workflows, the earliest visible offset on a partition advances. This matches Kafka's behavior for compacted or time-retained topics.
- **No log compaction on public topics in v1.** Compaction would require a keying scheme that conflicts with per-workflow-ID partitioning (keys would need to represent "state to compact to", not workflow identity). Deferred until a concrete use case justifies the design work.

## Open questions

- **Grace-period configurability.** Should retention grace period be a per-workflow-type registration parameter, a global engine setting, or both? Tentative direction: per-type override with a global default. Decided when the workflow-type registration API is formalized.
- **Garbage collection of the underlying EventLog.** The Kafka surface evicts records based on workflow lifecycle; the EventLog's own GC policy is independent. When may `conductrix-core` physically delete data for compacted workflows? Addressed in a future ADR on EventLog storage.
- **Out-of-band historical replay API.** Users needing access to events beyond the retention window will eventually want a non-Kafka-surface API (e.g. an HTTP endpoint that streams a workflow's full history from the EventLog). This is not a v1 commitment but shapes how the EventLog exposes read paths internally.

## Addendum — 2026-04-22: durability status of the initial RocksDB implementation

The first RocksDB-backed `EventLog` (`conductrix-core/eventlog/rocksdb/RocksDbEventLog`) ships **without** per-append fsync. `WriteOptions.setSync(true)` was attempted first and reproducibly destabilises the rocksdbjni native put path under concurrent load on Apple Silicon — SIGSEGV in `Java_org_rocksdb_RocksDB_put__JJ_3BII_3BII+0xe0`, observed against both rocksdbjni 8.11.4 and 9.7.4 from the contract's concurrent-append test. The implementation therefore uses WAL-buffered writes without explicit sync: durable across graceful close, **not** across process crash.

This does not weaken the decision recorded above. The commitment to fsync at workflow boundaries stands; its delivery is deferred until the state machine exposes boundary hints and a batched `db.flushWal(sync=true)` cadence replaces the per-append path. The gap is also flagged at the code level in `RocksDbEventLog`'s class Javadoc so the shortfall is visible to anyone reading the implementation without first reading this ADR.
