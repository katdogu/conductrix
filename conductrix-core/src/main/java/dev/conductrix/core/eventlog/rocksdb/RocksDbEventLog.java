package dev.conductrix.core.eventlog.rocksdb;

import dev.conductrix.core.eventlog.EventLog;
import dev.conductrix.core.eventlog.Partition;
import dev.conductrix.core.eventlog.SequencedEvent;
import dev.conductrix.core.eventlog.WorkflowEvent;
import dev.conductrix.core.eventlog.WorkflowId;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * RocksDB-backed {@link EventLog}. Persists to disk via a single default column family.
 *
 * <p>Durability: writes take RocksDB's default path — WAL-buffered, no explicit fsync per append.
 * ADR-0003 commits to "fsync at workflow boundary"; fulfilling that is deferred to a follow-up
 * that adds a batched-flush cadence driven by state-machine boundary hints. Per-append
 * {@code WriteOptions.setSync(true)} was attempted first and was found to destabilise the
 * rocksdbjni native put path under concurrent load on Apple Silicon (reproducible from the
 * contract's concurrent-append test); {@code db.flushWal(sync=true)} on a cadence is the planned
 * replacement once the state machine exists.
 *
 * <p>Sequence recovery: on first access to a partition after open, the next-sequence counter is
 * restored by seeking to the largest key under the partition prefix.
 */
public final class RocksDbEventLog implements EventLog, AutoCloseable {

    static {
        RocksDB.loadLibrary();
    }

    private final RocksDB db;
    private final Options options;
    private final ConcurrentHashMap<Partition, Object> locks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Partition, AtomicLong> nextSequence = new ConcurrentHashMap<>();

    private RocksDbEventLog(RocksDB db, Options options) {
        this.db = db;
        this.options = options;
    }

    public static RocksDbEventLog open(Path path) throws IOException, RocksDBException {
        Objects.requireNonNull(path, "path");
        Files.createDirectories(path);
        Options options = new Options().setCreateIfMissing(true);
        RocksDB db;
        try {
            db = RocksDB.open(options, path.toString());
        } catch (RocksDBException e) {
            options.close();
            throw e;
        }
        return new RocksDbEventLog(db, options);
    }

    @Override
    public SequencedEvent append(Partition partition, WorkflowEvent event) {
        Objects.requireNonNull(partition, "partition");
        Objects.requireNonNull(event, "event");
        Object lock = locks.computeIfAbsent(partition, p -> new Object());
        synchronized (lock) {
            AtomicLong counter = counterFor(partition);
            long sequence = counter.get();
            byte[] key = KeyCodec.encode(partition, sequence);
            byte[] value = encodeValue(event);
            try {
                db.put(key, value);
            } catch (RocksDBException e) {
                throw new RocksDbEventLogException("append failed for " + partition, e);
            }
            counter.incrementAndGet();
            return new SequencedEvent(partition, sequence, event);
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
        byte[] prefix = KeyCodec.partitionPrefix(partition);
        byte[] startKey = KeyCodec.encode(partition, fromSequence);
        List<SequencedEvent> out = new ArrayList<>();
        try (RocksIterator it = db.newIterator()) {
            it.seek(startKey);
            while (it.isValid() && out.size() < maxRecords) {
                byte[] key = it.key();
                if (!KeyCodec.hasPartitionPrefix(key, prefix)) {
                    break;
                }
                long sequence = KeyCodec.sequenceFromKey(key);
                WorkflowEvent event = decodeValue(it.value());
                out.add(new SequencedEvent(partition, sequence, event));
                it.next();
            }
        }
        return out;
    }

    @Override
    public long latestSequence(Partition partition) {
        Objects.requireNonNull(partition, "partition");
        return counterFor(partition).get();
    }

    @Override
    public long earliestSequence(Partition partition) {
        Objects.requireNonNull(partition, "partition");
        return 0L;
    }

    @Override
    public void close() {
        for (Map.Entry<Partition, Object> entry : locks.entrySet()) {
            synchronized (entry.getValue()) {
                // Drain in-flight appends by acquiring every per-partition lock before close.
            }
        }
        db.close();
        options.close();
    }

    private AtomicLong counterFor(Partition partition) {
        return nextSequence.computeIfAbsent(partition, this::recoverNextSequence);
    }

    private AtomicLong recoverNextSequence(Partition partition) {
        byte[] prefix = KeyCodec.partitionPrefix(partition);
        byte[] upperBound = KeyCodec.encode(partition, Long.MAX_VALUE);
        try (RocksIterator it = db.newIterator()) {
            it.seekForPrev(upperBound);
            if (it.isValid()) {
                byte[] key = it.key();
                if (KeyCodec.hasPartitionPrefix(key, prefix)) {
                    return new AtomicLong(KeyCodec.sequenceFromKey(key) + 1);
                }
            }
        }
        return new AtomicLong(0L);
    }

    private static byte[] encodeValue(WorkflowEvent event) {
        byte[] idBytes = event.workflowId().value().getBytes(StandardCharsets.UTF_8);
        byte[] payload = event.payload();
        ByteBuffer buf = ByteBuffer.allocate(Long.BYTES + Integer.BYTES + idBytes.length + payload.length);
        buf.putLong(event.timestamp().toEpochMilli());
        buf.putInt(idBytes.length);
        buf.put(idBytes);
        buf.put(payload);
        return buf.array();
    }

    private static WorkflowEvent decodeValue(byte[] value) {
        ByteBuffer buf = ByteBuffer.wrap(value);
        long epochMillis = buf.getLong();
        int idLen = buf.getInt();
        byte[] idBytes = new byte[idLen];
        buf.get(idBytes);
        byte[] payload = new byte[buf.remaining()];
        buf.get(payload);
        return new WorkflowEvent(
                new WorkflowId(new String(idBytes, StandardCharsets.UTF_8)),
                payload,
                Instant.ofEpochMilli(epochMillis));
    }

    public static final class RocksDbEventLogException extends RuntimeException {
        RocksDbEventLogException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}
