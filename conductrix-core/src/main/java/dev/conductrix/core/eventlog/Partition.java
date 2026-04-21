package dev.conductrix.core.eventlog;

import java.util.Objects;

public record Partition(WorkflowType workflowType, int index) {

    public Partition {
        Objects.requireNonNull(workflowType, "workflowType");
        if (index < 0) {
            throw new IllegalArgumentException("partition index must be non-negative: " + index);
        }
    }
}
