package dev.conductrix.core.eventlog;

import java.util.List;

/**
 * Durable, partitioned, append-only log of workflow events.
 *
 * <p>Contract is shared by every implementation (in-memory, RocksDB-backed, test doubles)
 * and enforced by {@code EventLogContract}. Sequence numbers are per-partition, dense,
 * and monotonic from zero, as required by the offset contract in ADR-0003.
 */
public interface EventLog {

    /**
     * Appends {@code event} to {@code partition} and returns the record with its assigned
     * sequence number. Implementations must guarantee dense monotonic sequences under
     * concurrent callers.
     */
    SequencedEvent append(Partition partition, WorkflowEvent event);

    /**
     * Reads up to {@code maxRecords} starting at {@code fromSequence} (inclusive).
     * Returns an empty list if the partition has no records at or after that sequence.
     * This is the backend for Kafka {@code Fetch} per ADR-0003.
     */
    List<SequencedEvent> readFrom(Partition partition, long fromSequence, int maxRecords);

    /**
     * Log-end-offset of {@code partition}: the sequence the next append will receive.
     * Backend for {@code ListOffsets LATEST}.
     */
    long latestSequence(Partition partition);

    /**
     * Earliest retained sequence of {@code partition}. Backend for {@code ListOffsets EARLIEST}.
     * Advances as retention prunes completed workflows (ADR-0003); always {@code 0} in v1.
     */
    long earliestSequence(Partition partition);
}
