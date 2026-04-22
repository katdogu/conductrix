package dev.conductrix.core.eventlog;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Behavioural contract every {@link EventLog} implementation must satisfy.
 * Subclass and override {@link #newLog()}.
 */
public abstract class EventLogContract {

    protected abstract EventLog newLog();

    private static final Instant T0 = Instant.parse("2026-04-21T00:00:00Z");

    private static WorkflowEvent event(String workflowId, String body) {
        return new WorkflowEvent(
                new WorkflowId(workflowId),
                body.getBytes(StandardCharsets.UTF_8),
                T0);
    }

    private static Partition partition(String type, int idx) {
        return new Partition(new WorkflowType(type), idx);
    }

    @Test
    void emptyPartitionReportsZeroOffsets() {
        EventLog log = newLog();
        Partition p = partition("Order", 0);
        assertThat(log.earliestSequence(p)).isZero();
        assertThat(log.latestSequence(p)).isZero();
        assertThat(log.readFrom(p, 0L, 10)).isEmpty();
    }

    @Test
    void appendAssignsDenseMonotonicSequences() {
        EventLog log = newLog();
        Partition p = partition("Order", 0);
        SequencedEvent a = log.append(p, event("w1", "a"));
        SequencedEvent b = log.append(p, event("w1", "b"));
        SequencedEvent c = log.append(p, event("w1", "c"));
        assertThat(a.sequence()).isZero();
        assertThat(b.sequence()).isEqualTo(1L);
        assertThat(c.sequence()).isEqualTo(2L);
        assertThat(log.latestSequence(p)).isEqualTo(3L);
    }

    @Test
    void readFromReturnsRecordsStartingAtSequence() {
        EventLog log = newLog();
        Partition p = partition("Order", 0);
        log.append(p, event("w1", "a"));
        log.append(p, event("w1", "b"));
        log.append(p, event("w1", "c"));

        List<SequencedEvent> fromStart = log.readFrom(p, 0L, 10);
        assertThat(fromStart).hasSize(3);
        assertThat(fromStart.get(0).sequence()).isZero();

        List<SequencedEvent> fromMid = log.readFrom(p, 1L, 10);
        assertThat(fromMid).hasSize(2);
        assertThat(fromMid.get(0).sequence()).isOne();
    }

    @Test
    void readFromHonoursMaxRecords() {
        EventLog log = newLog();
        Partition p = partition("Order", 0);
        for (int i = 0; i < 5; i++) {
            log.append(p, event("w" + i, "x"));
        }
        List<SequencedEvent> first2 = log.readFrom(p, 0L, 2);
        assertThat(first2).hasSize(2);
        assertThat(first2.get(0).sequence()).isZero();
        assertThat(first2.get(1).sequence()).isOne();
    }

    @Test
    void readFromPastTailReturnsEmpty() {
        EventLog log = newLog();
        Partition p = partition("Order", 0);
        log.append(p, event("w1", "a"));
        assertThat(log.readFrom(p, 1L, 10)).isEmpty();
        assertThat(log.readFrom(p, 99L, 10)).isEmpty();
    }

    @Test
    void partitionsAreIsolated() {
        EventLog log = newLog();
        Partition p0 = partition("Order", 0);
        Partition p1 = partition("Order", 1);
        Partition other = partition("Payment", 0);
        log.append(p0, event("w1", "a"));
        log.append(p0, event("w1", "b"));
        log.append(p1, event("w2", "x"));
        assertThat(log.latestSequence(p0)).isEqualTo(2L);
        assertThat(log.latestSequence(p1)).isEqualTo(1L);
        assertThat(log.latestSequence(other)).isZero();
    }

    @Test
    void readFromRejectsNegativeSequence() {
        EventLog log = newLog();
        Partition p = partition("Order", 0);
        assertThatThrownBy(() -> log.readFrom(p, -1L, 10))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void readFromRejectsNonPositiveMaxRecords() {
        EventLog log = newLog();
        Partition p = partition("Order", 0);
        assertThatThrownBy(() -> log.readFrom(p, 0L, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void concurrentAppendsProduceDenseContiguousSequences() throws Exception {
        EventLog log = newLog();
        Partition p = partition("Order", 0);
        int threads = 8;
        int perThread = 500;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch go = new CountDownLatch(1);
        try {
            IntStream.range(0, threads).forEach(t -> pool.submit(() -> {
                try {
                    go.await();
                    for (int i = 0; i < perThread; i++) {
                        log.append(p, event("w" + t, "v"));
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
            go.countDown();
            pool.shutdown();
            assertThat(pool.awaitTermination(10, TimeUnit.SECONDS)).isTrue();
        } finally {
            pool.shutdownNow();
        }
        int total = threads * perThread;
        assertThat(log.latestSequence(p)).isEqualTo(total);
        List<SequencedEvent> all = log.readFrom(p, 0L, total);
        assertThat(all).hasSize(total);
        for (int i = 0; i < total; i++) {
            assertThat(all.get(i).sequence()).isEqualTo((long) i);
        }
    }
}
