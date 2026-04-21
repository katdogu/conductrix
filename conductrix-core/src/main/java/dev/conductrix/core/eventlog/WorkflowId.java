package dev.conductrix.core.eventlog;

import java.util.Objects;

public record WorkflowId(String value) {

    public WorkflowId {
        Objects.requireNonNull(value, "value");
        if (value.isEmpty()) {
            throw new IllegalArgumentException("workflow id must not be empty");
        }
    }
}
