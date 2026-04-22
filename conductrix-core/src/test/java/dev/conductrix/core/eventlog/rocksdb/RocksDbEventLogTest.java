package dev.conductrix.core.eventlog.rocksdb;

import dev.conductrix.core.eventlog.EventLog;
import dev.conductrix.core.eventlog.EventLogContract;
import dev.conductrix.core.eventlog.Partition;
import dev.conductrix.core.eventlog.SequencedEvent;
import dev.conductrix.core.eventlog.WorkflowEvent;
import dev.conductrix.core.eventlog.WorkflowId;
import dev.conductrix.core.eventlog.WorkflowType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RocksDbEventLogTest extends EventLogContract {

    @TempDir
    Path tempDir;

    private final List<RocksDbEventLog> opened = new ArrayList<>();

    @Override
    protected EventLog newLog() {
        try {
            Path dbPath = tempDir.resolve("db-" + opened.size());
            RocksDbEventLog log = RocksDbEventLog.open(dbPath);
            opened.add(log);
            return log;
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @AfterEach
    void closeAll() {
        for (RocksDbEventLog log : opened) {
            log.close();
        }
        opened.clear();
    }

    @Test
    void reopenRecoversNextSequenceAndEventContent() throws Exception {
        Path dbPath = tempDir.resolve("recovery-db");
        Partition p = new Partition(new WorkflowType("Order"), 0);
        WorkflowEvent first = event("w1", "hello");
        WorkflowEvent second = event("w2", "world");

        try (RocksDbEventLog log = RocksDbEventLog.open(dbPath)) {
            log.append(p, first);
            log.append(p, second);
            assertThat(log.latestSequence(p)).isEqualTo(2L);
        }

        try (RocksDbEventLog reopened = RocksDbEventLog.open(dbPath)) {
            assertThat(reopened.latestSequence(p)).isEqualTo(2L);

            SequencedEvent third = reopened.append(p, event("w3", "!"));
            assertThat(third.sequence()).isEqualTo(2L);
            assertThat(reopened.latestSequence(p)).isEqualTo(3L);

            List<SequencedEvent> all = reopened.readFrom(p, 0L, 10);
            assertThat(all).hasSize(3);
            assertThat(all.get(0).event().workflowId()).isEqualTo(new WorkflowId("w1"));
            assertThat(new String(all.get(0).event().payload(), StandardCharsets.UTF_8)).isEqualTo("hello");
            assertThat(all.get(1).event().workflowId()).isEqualTo(new WorkflowId("w2"));
            assertThat(all.get(2).event().workflowId()).isEqualTo(new WorkflowId("w3"));
        }
    }

    private static WorkflowEvent event(String workflowId, String body) {
        return new WorkflowEvent(
                new WorkflowId(workflowId),
                body.getBytes(StandardCharsets.UTF_8),
                Instant.parse("2026-04-22T00:00:00Z"));
    }
}
