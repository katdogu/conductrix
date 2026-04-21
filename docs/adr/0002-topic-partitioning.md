# ADR-0002: Topic partitioning model

- **Status:** Accepted
- **Date:** 2026-04-21
- **Deciders:** Dogukan
- **Related:** [ADR-0001](0001-why-kafka-wire-protocol.md)

## Context

ADR-0001 commits Conductrix to exposing workflow events through a Kafka wire-protocol consumer surface. That decision leaves two concrete questions unanswered:

1. **Topic granularity.** Do workflow events share a single topic, split by workflow type, or split by workflow instance?
2. **Partition key.** Inside each topic, what key maps records to partitions?

Both choices matter because downstream consumers inherit the consequences directly: Kafka's ordering contract is per-partition, parallelism is bounded by partition count, and schema evolution is practically tracked per topic.

## Decision

**One topic per registered workflow type. Partition key is the workflow ID.**

### Topic naming

- **Public:** `conductrix.<workflow-type>.events`. One topic materialized per workflow type registered with the engine.
- **Reserved:** The `conductrix.` prefix is engine-managed. Workflow type names are validated at registration time and may not begin with `__` or collide with the reserved prefix.
- **Internal:** `__consumer_offsets` (required by the Kafka consumer-group protocol) and the `__conductrix.*` namespace for future engine-internal topics. `Metadata` responses advertise public topics by default; internals are returned only when the request explicitly lists them or uses a broker-internal flag.

### Partition count

- Declared at workflow-type registration time. **Default: 16.** Operators can override per type.
- **Immutable after registration in v1.** Changing partition count invalidates the `hash(workflowID) → partition` mapping for in-flight instances and breaks per-workflow ordering. Safe repartitioning (shadow topic, drain, cutover) is tooling work that does not exist yet and is not promised for v1.

### Partitioner

- Partition is computed as `positive(murmur2(utf8(workflowId))) % numPartitions`, matching the algorithm used by `kafka-clients`' default partitioner for keyed records (KIP-794's `BuiltInPartitioner` preserves the same hash for non-null keys).
- Record key on the wire is the UTF-8 encoding of the workflow ID string. This is a load-bearing contract: it means a downstream producer using the default Kafka partitioner with the same workflow ID as key will co-partition its records with Conductrix's event stream. That co-partitioning is a supported integration pattern.

## Alternatives considered

### (a) Single global event topic, partitioned by workflow ID

One topic — `conductrix.events` — carries every workflow type's events, partitioned by workflow ID. Rejected because:

- Every consumer must filter by workflow type, duplicating work downstream and polluting consumer metrics with records it does not care about.
- Schema evolution becomes a cross-cutting concern: a breaking change in one workflow type's event shape forces every subscriber of the topic to redeploy in lock-step.
- High-traffic workflow types influence rebalance timing and consumer-lag behavior for unrelated subscribers, coupling teams through shared partition assignments.

### (b) One topic per workflow instance

Each workflow instance materializes its own topic (`conductrix.<type>.<instance-id>`). Rejected because:

- Topic count scales linearly with workflow starts. Real deployments expect millions of starts; the Kafka metadata plane is not sized for that.
- Consumer-group rebalance time grows with `(topics × partitions)`; per-instance topics make rebalances pathological.
- Subscribers would need dynamic topic discovery. Pattern subscription exists but is a pull-based hack for this use case and incurs continuous metadata churn.

### (c) One topic per workflow type, with `partitions = 1`

Simpler: preserves schema locality, drops the partitioning question entirely. Rejected because:

- Consumer parallelism is hard-capped at 1 per workflow type. Acceptable as a per-type override for low-throughput workflows; unacceptable as the default.
- Provides no forward path for scale-out within a type.

### (d) Partition by tenant or region

Moot in v1 — Conductrix is explicitly single-tenant and single-region (see ADR-0001 non-goals). Revisit only if those constraints are lifted.

## Consequences

### Positive

- **Per-workflow ordering is guaranteed** by Kafka's per-partition ordering contract, since every event for a given workflow ID lands on the same partition.
- **Schema locality.** All records in `conductrix.<type>.events` share one event shape. A future Schema Registry integration has a natural subject mapping (one subject per topic, or `TopicNameStrategy`).
- **Familiar operator model.** Partition-count sizing reuses the heuristics operators already apply to Kafka — no bespoke mental model to learn.
- **Co-partitioning with user topics.** Matching the default Kafka partitioner means a downstream producer keyed by workflow ID lands on the same partition as the Conductrix event; side topics can be joined without shuffling.
- **Pattern subscription works.** A consumer wanting every workflow type's events can subscribe with `Pattern.compile("conductrix\\..+\\.events")`.

### Negative

- **Partition count is frozen at registration time.** The default (16) is therefore load-bearing. Workloads that outgrow it get no in-place scale-up in v1.
- **Type-level hotspots remain possible.** A dominant workflow type can saturate its own topic while siblings sit idle; there is no cross-type partition rebalancing.
- **Topic count grows with workflow type count.** Still bounded and far smaller than the per-instance alternative, but deployments registering hundreds of types should tune the default partition count downward.
- **Key encoding is a public contract.** UTF-8 of the workflow ID string must never change without a migration story, or existing consumers' co-partitioning assumptions break silently.
- **Partitioner compatibility is language-specific.** The Murmur2 scheme matches the `kafka-clients` Java default. Consumers using librdkafka (default: CRC32 `consistent_random`) or Sarama (default: FNV-1a) must explicitly configure a Murmur2-compatible partitioner to achieve the co-partitioning behavior described above. Client-side configuration requirements will be documented in the operator guide.

### Neutral

- **Internal topics follow the `__conductrix.*` convention**, mirroring Kafka's own `__consumer_offsets`. Registration-time validation forbids user types from colliding with the reserved prefix.
- **No compaction** is configured on public event topics in v1; retention is time-based. Workflow state is already durably materialized in the EventLog, so the Kafka surface is a projection, not the source of truth. Compaction-based state views are a possible follow-up.

## Open questions

- **Signal vs. state-transition topics.** Should workflow signals and state transitions share `conductrix.<type>.events` (distinguished by a `conductrix.event-type` header) or live on separate topics (`conductrix.<type>.signals`)? Tentative direction: single topic, header-discriminated. Decided in a later ADR on the signal model.
- **Retention of completed workflows.** Time-based retention drops completed workflows' tail events after a window; offset-based replay beyond the window is not supported. The precise relationship between workflow lifecycle and Kafka retention is addressed in [ADR-0003](0003-offset-semantics-and-retention.md).
- **Partition-count evolution.** A migration path for increasing `partitions` on an existing workflow type — without breaking ordering for in-flight instances — is deliberately deferred. The likely shape is: register a new type version, shadow-write, drain, cut over.
