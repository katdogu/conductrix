# ADR-0004: Determinism contract for the Java SDK

- **Status:** Accepted
- **Date:** 2026-04-22
- **Deciders:** Dogukan
- **Related:** [ADR-0001](0001-why-kafka-wire-protocol.md), [ADR-0003](0003-offset-semantics-and-retention.md)

## Context

Conductrix executes workflows by event sourcing: every non-deterministic observation (current time, random numbers, activity results, incoming signals) is appended to the EventLog as a recorded event, and recovery replays the workflow function against that log to rebuild in-memory state. The replay must be **bit-identical** to the original execution — if a second run diverges, the state machine has no way to tell which branch is real and the guarantee collapses.

This makes the full set of non-deterministic operations in Java a failure mode for naive user code. `System.currentTimeMillis()`, `Math.random()`, `UUID.randomUUID()`, `HashMap` iteration order, `Thread.sleep()`, network / DB / file I/O, `ForkJoinPool.commonPool()`, static mutable fields, environment variables — any of these observed directly from a workflow function breaks replay.

The SDK must either:

1. **Intercept** each source of non-determinism so the first execution records the result and replay returns the recorded value, or
2. **Forbid** it outright, with a mechanism to make the forbidden path visible at development or runtime.

This ADR pins down which sources are handled which way, the shape of the SDK primitives that do the intercepting, and the enforcement strategy for v1.

## Decision

### The contract

Workflow code — any method declared as a workflow entry point (exact annotation model deferred to the SDK skeleton ADR) — must be a pure function from `(workflow input, replayed event log)` to `(state, emitted events, scheduled activities)`. The SDK is responsible for making that purity reachable. The contract has three parts.

#### 1. Sources of non-determinism that MUST be routed through the SDK

These operations are recorded on first execution and replayed from the EventLog on recovery. Direct use inside workflow code is a contract violation; the SDK provides a replacement for each.

| Forbidden (in workflow code) | SDK replacement |
| --- | --- |
| `System.currentTimeMillis()`, `Instant.now()`, `LocalDateTime.now()`, `Clock.systemUTC().millis()` | `Workflow.currentTimeMillis()`, `Workflow.now()` |
| `Math.random()`, `ThreadLocalRandom.current()`, `new Random()` without a deterministic seed | `Workflow.random()` (seeded deterministically from the workflow ID) |
| `UUID.randomUUID()` | `Workflow.randomUUID()` (derived from `Workflow.random()`) |
| `Thread.sleep(ms)`, scheduled executors | `Workflow.sleep(Duration)` (registers a timer; resumes after the timer fires in recorded time) |
| Any network / DB / file / process I/O | Wrap as an **activity** (see below) |
| `ForkJoinPool.commonPool()`, `CompletableFuture.runAsync()`, `new Thread()` | `Workflow.async(...)` (deterministic scheduler; or activities for blocking work) |

#### 2. Sources of non-determinism that are FORBIDDEN outright

No SDK replacement; the workflow must structure itself so these never occur.

- **Static mutable state.** Static fields that accumulate state across workflow instances are shared mutable state. Instance fields are fine — they are rebuilt from the event log during replay; static fields are not.
- **Reflection-based access to clocks, randomness, environment, system properties.** No `Class.forName("java.lang.System").getMethod("currentTimeMillis")` escapes.
- **Reading `System.getenv()` / `System.getProperty()` mid-workflow.** Read these in the host process at startup and inject them as workflow input; they cannot change across replay.
- **Catching `InterruptedException` and swallowing it.** Interrupt propagation is how the SDK cancels waiting workflows; swallowing it breaks cancellation semantics.
- **Locale- or timezone-dependent parsing / formatting without explicit `Locale` / `ZoneId`.** Default locale differs across machines and would yield different results across replays running on different hosts.

#### 3. Iteration order

Collections with unspecified iteration order (`HashMap`, `HashSet`, unordered streams) must not be iterated directly inside workflow code. Use `LinkedHashMap` / `TreeMap` / `TreeSet`, or sort keys before iterating. The SDK provides `Workflow.sortedKeys(Map)` and `Workflow.sortedEntries(Map)` as ergonomic wrappers, but responsibility stays with the developer.

### The activity contract

An **activity** is a user-provided method executed outside the workflow's determinism envelope. Its input and output are recorded in the EventLog; on replay the recorded output is returned without re-invoking the activity.

- Activities are the only supported escape hatch for side effects (network, DB, file I/O, external services, non-deterministic computation).
- Activities have an explicit timeout and retry policy.
- Activities are **not** guaranteed to execute exactly once. At-least-once with idempotent handlers is the contract; this matches the engine-wide at-least-once semantics declared in the README's non-goals.
- Activity results must be serialisable by the configured codec (JSON in v1; binary later). Non-serialisable return values (thread handles, open file descriptors) are a registration-time error.

### Versioning: `Workflow.getVersion`

Long-running workflows outlive code changes. When a workflow's logic changes, in-flight instances must not see the new behaviour mid-execution — or replay would diverge from the originally recorded events. The SDK provides a Temporal-style versioning primitive:

```java
int v = Workflow.getVersion("add-notification-step", 0, 1);
if (v == 1) {
    // new branch
} else {
    // old branch
}
```

On first execution, `getVersion` records the highest supported version and returns it. On replay it returns the recorded version, so the same branch is taken as in the original execution. This is the supported mechanism for evolving workflow code; direct `if (some-feature-flag)` checks against external state are forbidden for the same reasons as reading environment variables.

### Enforcement in v1

**Replay-diff detection.** After each workflow decision, the SDK replays the workflow from the beginning against the recorded events and diffs the resulting event sequence. A divergence raises `DeterminismViolationException`, which fails the workflow task (retried) and surfaces the offending step to the operator.

This matches Temporal's mature approach and is the most robust because it catches violations empirically — including ones that no static analysis could catch (e.g. non-determinism introduced via a transitive dependency). Its cost is one replay per decision; this is the dominant performance characteristic of event-sourced workflow engines.

**Bytecode verification is deferred.** Static scanning for forbidden API calls (`System.currentTimeMillis`, `Math.random`, `UUID.randomUUID`, `new Thread`, etc.) would catch violations at registration time rather than at runtime. It is useful but incomplete (reflection, dynamic proxies, fields of injected services) and not required for correctness — replay-diff detection is the backstop. A follow-up ADR may add a bytecode verifier; this ADR does not promise one.

**No sandbox classloader, no `SecurityManager`.** Java 21 deprecates `SecurityManager` (JEP 411). Custom restricted classloaders are technically possible but (i) impose heavy integration cost on users, (ii) are regularly bypassed by libraries doing their own classloading, and (iii) do not improve on what replay-diff detection already catches. Not pursued.

## Alternatives considered

### (a) Annotation-only contract (no runtime enforcement)

The SDK exposes `Workflow.*` primitives and documents the forbidden list; violations surface only in production when replay goes wrong. **Rejected because** durable execution's entire value proposition is that crashes are safe to recover from. Silent determinism bugs invert that: a crash in a forbidden-path region corrupts the workflow irrecoverably. The cost of an undetected violation is too high to rely on developer discipline alone.

### (b) Bytecode verification as the sole enforcement

Scan every workflow class for forbidden calls at registration time and reject non-compliant ones. **Rejected as the only mechanism** because it is structurally incomplete: reflection, third-party jars, dynamic proxies, `MethodHandle` invocations, and many other paths sidestep static scans. Useful as a complementary check, not as a primary one.

### (c) Sandbox classloader / `SecurityManager`

Load workflow code in a restricted environment that blocks forbidden APIs at call time. **Rejected because** `SecurityManager` is deprecated in Java 21, custom restricted classloaders integrate poorly with existing Java applications (Spring, Hibernate, and most libraries do their own classloading), and the mechanism doesn't catch logical non-determinism (HashMap iteration, locale) — only API-call-level blocks.

### (d) Make everything an activity

Forbid all synchronous computation inside workflow code; require every step to be a wrapped activity. **Rejected because** it shifts the conceptual weight of a workflow from a readable method to a DAG of activities, which defeats the durable-execution category's distinguishing feature. Temporal, Cadence, and DBOS all reject this for the same reason.

## Consequences

### Positive

- **Replay-diff detection catches empirical violations**, including ones introduced by new transitive dependencies — the category most likely to regress silently.
- **Developers get a single mental model** (workflows are pure functions of input + recorded events; activities are the escape hatch) instead of a graph of implicit rules.
- **`Workflow.getVersion` gives a clear, supported path** for evolving workflow code without breaking in-flight instances.
- **Idempotent-handler contract on activities is honest** about what Conductrix guarantees (at-least-once) rather than promising exactly-once and quietly failing under network partitions.

### Negative

- **One full replay per workflow decision.** This is the core performance tax of event-sourced workflow engines. It bounds the step-transition p99 target; the README benchmark of `<500 ms` assumes this cost is paid on every decision.
- **Developers must learn the forbidden list.** Training and tooling (IDE plugins, compile-time warnings) are out of scope for v1; early users will hit violations at replay time.
- **No bytecode-level enforcement in v1** means a violation can ship to production and only manifest when a crash causes a replay-diff. This is mitigated by (i) replay-diff being the primary mechanism and (ii) activity results being recorded separately, so most I/O violations surface immediately.

### Neutral

- **The contract is Java-specific for v1.** ADR-0001 already restricts the SDK to Java; extending determinism guarantees to another language's memory/threading model is a separate problem per language.
- **Non-default locale / timezone** is a developer-discipline issue; the SDK cannot structurally prevent it without breaking otherwise-correct date/time usage. Documentation plus a convention (always pass an explicit `ZoneId` and `Locale.ROOT` to parsers/formatters) is the deliberate answer.

## Open questions

- **Exact `Workflow.*` API surface.** Method names, signatures, return types, and the annotation model for workflow methods and activity methods are pinned down in the SDK skeleton ADR (upcoming).
- **Side-effect marker vs. lightweight activity.** Temporal distinguishes "side effects" (one-shot recorded operations without timeout / retry) from activities; whether Conductrix ships both or folds them into activities is deferred.
- **Deterministic async scheduler.** `Workflow.async(...)` needs a coroutine-like primitive that is deterministic under replay. Options: a custom scheduler built on virtual threads (Project Loom) versus a continuation-passing-style transform. Decided alongside the SDK skeleton.
- **Replay-diff cost reduction.** If the `<500 ms` step-transition target proves hard to meet, incremental replay (diff only the latest step) is the obvious optimisation. The shape of that depends on the EventLog's read-path performance and belongs in a performance ADR, not this contract ADR.
