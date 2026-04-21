package dev.conductrix.core.eventlog;

import java.time.Instant;
import java.util.Objects;

public record WorkflowEvent(WorkflowId workflowId, byte[] payload, Instant timestamp) {

    public WorkflowEvent {
        Objects.requireNonNull(workflowId, "workflowId");
        Objects.requireNonNull(payload, "payload");
        Objects.requireNonNull(timestamp, "timestamp");
    }
}
