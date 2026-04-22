package dev.conductrix.core.eventlog.rocksdb;

import dev.conductrix.core.eventlog.Partition;
import dev.conductrix.core.eventlog.WorkflowType;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * RocksDB key layout for the event log:
 *
 * <pre>
 *   [type-length (2 BE) | type-bytes (UTF-8) | partition-index (4 BE) | sequence (8 BE)]
 * </pre>
 *
 * Fixed-width big-endian integers make the byte-lex order of keys match the natural
 * ordering of (workflowType, partitionIndex, sequence). Partition-scoped scans seek to
 * {@link #partitionPrefix(Partition)} and walk forward until the prefix no longer matches.
 */
final class KeyCodec {

    private static final int TYPE_LEN_BYTES = Short.BYTES;
    private static final int PARTITION_IDX_BYTES = Integer.BYTES;
    private static final int SEQUENCE_BYTES = Long.BYTES;

    private KeyCodec() {
    }

    static byte[] encode(Partition partition, long sequence) {
        byte[] prefix = partitionPrefix(partition);
        ByteBuffer buf = ByteBuffer.allocate(prefix.length + SEQUENCE_BYTES);
        buf.put(prefix);
        buf.putLong(sequence);
        return buf.array();
    }

    static byte[] partitionPrefix(Partition partition) {
        byte[] typeBytes = partition.workflowType().value().getBytes(StandardCharsets.UTF_8);
        if (typeBytes.length > Short.MAX_VALUE) {
            throw new IllegalArgumentException("workflow type too long: " + typeBytes.length);
        }
        ByteBuffer buf = ByteBuffer.allocate(TYPE_LEN_BYTES + typeBytes.length + PARTITION_IDX_BYTES);
        buf.putShort((short) typeBytes.length);
        buf.put(typeBytes);
        buf.putInt(partition.index());
        return buf.array();
    }

    static long sequenceFromKey(byte[] key) {
        if (key.length < SEQUENCE_BYTES) {
            throw new IllegalArgumentException("key too short for sequence suffix: " + key.length);
        }
        ByteBuffer buf = ByteBuffer.wrap(key, key.length - SEQUENCE_BYTES, SEQUENCE_BYTES);
        return buf.getLong();
    }

    static boolean hasPartitionPrefix(byte[] key, byte[] prefix) {
        if (key.length < prefix.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (key[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    static Partition decodePartition(byte[] key) {
        ByteBuffer buf = ByteBuffer.wrap(key);
        int typeLen = Short.toUnsignedInt(buf.getShort());
        byte[] typeBytes = new byte[typeLen];
        buf.get(typeBytes);
        int index = buf.getInt();
        return new Partition(new WorkflowType(new String(typeBytes, StandardCharsets.UTF_8)), index);
    }
}
