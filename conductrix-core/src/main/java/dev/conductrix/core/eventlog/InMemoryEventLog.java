package dev.conductrix.core.eventlog;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Reference {@link EventLog} implementation. Intentionally not durable:
 * its role is to be the oracle the RocksDB-backed implementation is measured against
 * under the shared {@code EventLogContract} test suite.
 */
public final class InMemoryEventLog implements EventLog {

    private final Map<Partition, List<SequencedEvent>> partitions = new ConcurrentHashMap<>();

    @Override
    public SequencedEvent append(Partition partition, WorkflowEvent event) {
        Objects.requireNonNull(partition, "partition");
        Objects.requireNonNull(event, "event");
        List<SequencedEvent> store = partitions.computeIfAbsent(partition, p -> new ArrayList<>());
        synchronized (store) {
            long sequence = store.size();
            SequencedEvent sequenced = new SequencedEvent(partition, sequence, event);
            store.add(sequenced);
            return sequenced;
        }
    }

    @Override
    public List<SequencedEvent> readFrom(Partition partition, long fromSequence, int maxRecords) {
        Objects.requireNonNull(partition, "partition");
        if (fromSequence < 0) {
            throw new IllegalArgumentException("fromSequence must be non-negative: " + fromSequence);
        }
        if (maxRecords <= 0) {
            throw new IllegalArgumentException("maxRecords must be positive: " + maxRecords);
        }
        List<SequencedEvent> store = partitions.get(partition);
        if (store == null) {
            return List.of();
        }
        synchronized (store) {
            int size = store.size();
            int start = (int) Math.min(fromSequence, size);
            int end = (int) Math.min(start + (long) maxRecords, size);
            if (start >= end) {
                return List.of();
            }
            return List.copyOf(store.subList(start, end));
        }
    }

    @Override
    public long latestSequence(Partition partition) {
        Objects.requireNonNull(partition, "partition");
        List<SequencedEvent> store = partitions.get(partition);
        if (store == null) {
            return 0L;
        }
        synchronized (store) {
            return store.size();
        }
    }

    @Override
    public long earliestSequence(Partition partition) {
        Objects.requireNonNull(partition, "partition");
        return 0L;
    }
}
