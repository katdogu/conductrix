package dev.conductrix.core.eventlog;

import java.util.Objects;

public record SequencedEvent(Partition partition, long sequence, WorkflowEvent event) {

    public SequencedEvent {
        Objects.requireNonNull(partition, "partition");
        Objects.requireNonNull(event, "event");
        if (sequence < 0) {
            throw new IllegalArgumentException("sequence must be non-negative: " + sequence);
        }
    }
}
