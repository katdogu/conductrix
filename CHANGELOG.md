# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.0.1-SNAPSHOT] — Project inception

### Added

- Initial repository scaffolding.
- Project thesis and niche positioning in `README.md`.
- High-level architecture sketch in `ARCHITECTURE.md`.
- `ADR-0001: Why Kafka wire-protocol`.
- Multi-module Maven layout: `conductrix-core`, `conductrix-kafka`, `conductrix-sdk-java`, `benchmarks`.
- Apache License 2.0.
- Basic CI (`mvn -B verify` on push and pull request to `main`).
- `ADR-0002: Topic partitioning model` — one topic per workflow type, partitioned by workflow ID, Kafka-default-partitioner-compatible hashing.
- `ADR-0003: Offset semantics and retention` — standard Kafka offsets with no coupling to workflow state; workflow-lifecycle-aware retention (active workflows retained, completed + grace period default 7 days); Kafka surface framed as a projection over the EventLog.
- `ADR-0004: Determinism contract for the Java SDK` — split of non-determinism sources into SDK-routed (time, random, UUID, sleep, I/O via activities, async) vs. forbidden (static mutable state, reflection to clocks/env, mid-workflow env reads, swallowed InterruptedException, locale-default parsing); replay-diff detection as v1 enforcement; `Workflow.getVersion` for in-flight workflow evolution; activities framed as at-least-once with idempotent handlers.
