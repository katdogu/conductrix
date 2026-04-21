package dev.conductrix.core.eventlog;

class InMemoryEventLogTest extends EventLogContract {

    @Override
    protected EventLog newLog() {
        return new InMemoryEventLog();
    }
}
