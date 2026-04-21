package dev.conductrix.core.eventlog;

import java.util.Objects;
import java.util.regex.Pattern;

public record WorkflowType(String value) {

    private static final Pattern VALID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._-]*");

    public WorkflowType {
        Objects.requireNonNull(value, "value");
        if (!VALID.matcher(value).matches()) {
            throw new IllegalArgumentException("invalid workflow type: " + value);
        }
        // ADR-0002: the `conductrix.` prefix and any name starting with `__`
        // are reserved for engine-managed topics.
        if (value.startsWith("__") || value.startsWith("conductrix.")) {
            throw new IllegalArgumentException("workflow type uses reserved prefix: " + value);
        }
    }
}
