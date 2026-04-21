package dev.conductrix.core.partitioning;

import dev.conductrix.core.eventlog.Partition;
import dev.conductrix.core.eventlog.WorkflowId;
import dev.conductrix.core.eventlog.WorkflowType;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Maps a {@link WorkflowId} to a {@link Partition} within a workflow type's topic.
 *
 * <p>The algorithm is {@code positive(murmur2(utf8(workflowId))) % numPartitions}, identical
 * to kafka-clients' default partitioner for keyed records. This equivalence is the load-bearing
 * invariant behind ADR-0002's co-partitioning claim: a downstream Kafka producer keyed by the
 * same workflow ID lands on the same partition as the Conductrix event stream.
 */
public final class PartitionRouter {

    private PartitionRouter() {
    }

    public static Partition route(WorkflowType type, WorkflowId id, int numPartitions) {
        Objects.requireNonNull(type, "type");
        Objects.requireNonNull(id, "id");
        if (numPartitions <= 0) {
            throw new IllegalArgumentException("numPartitions must be positive: " + numPartitions);
        }
        byte[] keyBytes = id.value().getBytes(StandardCharsets.UTF_8);
        int hash = MurmurHasher.murmur2(keyBytes);
        // Mask to 31 bits: Math.abs(Integer.MIN_VALUE) overflows back to Integer.MIN_VALUE,
        // which would yield a negative index after modulo. Matches Kafka's Utils.toPositive.
        int index = (hash & 0x7fffffff) % numPartitions;
        return new Partition(type, index);
    }
}
