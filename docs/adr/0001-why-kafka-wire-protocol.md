# ADR-0001: Why Kafka wire-protocol

- **Status:** Accepted
- **Date:** 2026-04-21
- **Deciders:** Dogukan

## Context

The durable-execution ecosystem has converged on two delivery surfaces: proprietary SDKs (Temporal gRPC, Inngest HTTP, Hatchet gRPC, DBOS library-mode) and Kafka ingress (Restate consumes from Kafka topics as an input channel). Neither model lets a downstream service observe workflow events using the Kafka client that team already runs in production. Restate is the closest comparable: it accepts Kafka as an input channel, but does not serve the Kafka wire protocol on the output side. To react to a Restate workflow's progress, a consumer must still integrate Restate's SDK or HTTP API.

Meanwhile, the set of systems that speak the Kafka wire protocol has grown — Redpanda, WarpStream, AutoMQ, Tansu — but all of them are brokers. None ship durable workflow semantics.

The two categories have not intersected. A durable workflow engine whose output surface is the Kafka wire protocol does not currently exist.

## Decision

Conductrix exposes workflow events through a **consumer-side subset of the Kafka wire protocol**. It is not a Kafka broker. The implemented request types are:

- `ApiVersions`
- `Metadata`
- `FindCoordinator`
- `JoinGroup`
- `SyncGroup`
- `Heartbeat`
- `LeaveGroup`
- `OffsetCommit`
- `OffsetFetch`
- `ListOffsets`
- `Fetch`

Explicitly out of scope:

- `Produce` — no ingress via Kafka. Workflows are started through the SDK.
- Transactional coordinator requests (`InitProducerId`, `AddPartitionsToTxn`, `TxnOffsetCommit`, `EndTxn`).
- ACL/authorization requests.
- Admin requests (topic creation, dynamic config) beyond what is required for `Metadata` discovery.

## Alternatives considered

### (a) Temporal-style gRPC SDK

Ship a proprietary gRPC client for every consuming service. Rejected because:

- Every downstream service pays an adoption cost — new dependency, new client lifecycle, new auth integration.
- Multi-language support becomes an ongoing maintenance burden. A Java-only v1 with gRPC effectively commits the project to "Java-only forever" unless client parity is maintained across languages.
- SDK distribution (versioning, upgrade cadence, breaking changes) is a product problem the project would inherit for free by choosing this path, and it is orthogonal to the engine itself.

### (b) Restate-style Kafka ingress

Consume from Kafka on the input side; use a proprietary channel on the output side. Rejected because:

- It solves only half of the adoption problem. Downstream services still have to integrate a non-Kafka channel to observe workflow progress.
- The output-side proprietary channel reintroduces every objection raised against (a).

### (c) HTTP webhooks

Deliver workflow events via HTTP callbacks. Rejected because:

- No replay: consumers cannot re-read historical events after an outage.
- No offsets or consumer groups: parallelism and failover must be invented per-consumer.
- No rebalance protocol: scaling consumers horizontally is ad hoc.
- No backpressure: the webhook model pushes; consumers must invent flow control.
- Every consumer ends up reimplementing the durability primitives that Kafka clients already provide. The cost shifts from the engine to every downstream service, which is exactly what we are trying to avoid.

### (d) Dual surface (SDK + Kafka)

Offer both a proprietary SDK and the Kafka wire surface for consumption. Rejected because:

- It divides engineering focus across two delivery contracts, doubling the compatibility surface we have to keep stable.
- It signals product indecision. Conductrix's identity is that Kafka *is* the consumer-side contract; shipping a competing SDK contradicts the thesis and erodes the niche that motivates the project in the first place.
- Consumers who need non-Kafka access can bridge trivially from a Kafka consumer; the reverse is not cheap.

## Consequences

### Positive

- **Zero adoption cost for downstream services.** They already run a Kafka client.
- **The protocol is public and stable.** Compatibility is tracked by the Kafka project, not by Conductrix alone.
- **The niche is unclaimed.** No other durable-execution system offers a Kafka wire-protocol consumer surface, and no Kafka-compatible broker offers durable workflow semantics.

### Negative

- **Consumer-group coordination has sharp edges.** Rebalance protocol correctness, member heartbeats, stale-member eviction, and cooperative vs. eager assignors are non-trivial to implement against the real-world behavior of production Kafka clients.
- **Client defaults affect perceived latency.** `fetch.max.wait.ms`, `fetch.min.bytes`, and consumer `poll` cadence all influence user-visible step latency. Documentation and sensible defaults will matter as much as engine throughput.
- **Mental-model risk.** Users may assume Conductrix is a Kafka broker replacement and attempt to `Produce` to it. The README and the server's error responses must make the non-goal explicit and unambiguous.

### Neutral

- **`Produce` API deferred.** Workflow inputs arrive through the SDK or (later) an HTTP endpoint, not via Kafka push. This is a deliberate asymmetry, not a bug.

## Open questions

- **Workflow event schema publication.** Topic naming convention vs. Schema Registry integration — to be decided in a later ADR.
- **Topic partitioning model.** Partitioning by workflow ID gives ordered per-workflow streams; partitioning by workflow type gives fan-in. Likely both, one as default and one as configurable — see ADR-0002.
- **Offset ↔ workflow state cursor mapping.** How a committed consumer offset relates to the workflow state machine's replay cursor is not yet specified — see ADR-0003.
