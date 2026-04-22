package dev.conductrix.core.eventlog.rocksdb;

import dev.conductrix.core.eventlog.Partition;
import dev.conductrix.core.eventlog.WorkflowType;
import org.junit.jupiter.api.Test;

import java.util.Comparator;
import java.util.List;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class KeyCodecTest {

    private static Partition partition(String type, int idx) {
        return new Partition(new WorkflowType(type), idx);
    }

    @Test
    void encodeThenDecodeSequenceRoundTrips() {
        long[] sequences = {0L, 1L, 42L, 1_000L, Integer.MAX_VALUE, Long.MAX_VALUE - 1, Long.MAX_VALUE};
        Partition p = partition("Order", 7);
        for (long seq : sequences) {
            byte[] key = KeyCodec.encode(p, seq);
            assertThat(KeyCodec.sequenceFromKey(key)).isEqualTo(seq);
        }
    }

    @Test
    void encodeThenDecodePartitionRoundTrips() {
        Partition[] cases = {
                partition("Order", 0),
                partition("Payment", 15),
                partition("a", 0),
                partition("with.dots.and-dashes_too", 999),
        };
        for (Partition p : cases) {
            byte[] key = KeyCodec.encode(p, 0L);
            assertThat(KeyCodec.decodePartition(key)).isEqualTo(p);
        }
    }

    @Test
    void partitionPrefixIsStrictPrefixOfFullKey() {
        Partition p = partition("Order", 3);
        byte[] prefix = KeyCodec.partitionPrefix(p);
        byte[] key = KeyCodec.encode(p, 1234L);
        assertThat(key.length).isEqualTo(prefix.length + Long.BYTES);
        assertThat(KeyCodec.hasPartitionPrefix(key, prefix)).isTrue();
    }

    @Test
    void prefixMismatchIsDetected() {
        byte[] orderPrefix = KeyCodec.partitionPrefix(partition("Order", 0));
        byte[] paymentKey = KeyCodec.encode(partition("Payment", 0), 0L);
        byte[] otherPartitionKey = KeyCodec.encode(partition("Order", 1), 0L);

        assertThat(KeyCodec.hasPartitionPrefix(paymentKey, orderPrefix)).isFalse();
        assertThat(KeyCodec.hasPartitionPrefix(otherPartitionKey, orderPrefix)).isFalse();
    }

    @Test
    void byteLexOrderMatchesNumericSequenceOrderWithinAPartition() {
        Partition p = partition("Order", 0);
        List<Long> sequences = IntStream.range(0, 256)
                .mapToObj(Long::valueOf)
                .toList();

        List<byte[]> keys = sequences.stream().map(seq -> KeyCodec.encode(p, seq)).toList();
        List<byte[]> sorted = keys.stream()
                .sorted(Comparator.comparing(KeyCodecTest::asUnsignedBytes, KeyCodecTest::lexCompare))
                .toList();

        // If byte-lex == numeric, the sorted order of keys yields sequences 0..255 in order.
        for (int i = 0; i < keys.size(); i++) {
            assertThat(KeyCodec.sequenceFromKey(sorted.get(i))).isEqualTo((long) i);
        }
    }

    @Test
    void largeSequenceValuesPreserveByteLexOrder() {
        Partition p = partition("Order", 0);
        // Straddle the signed-int boundary to confirm big-endian encoding keeps lex order.
        long[] sequences = {
                0L, 1L, 0xFFL, 0x100L,
                0xFFFF_FFFFL, 0x1_0000_0000L,
                Long.MAX_VALUE - 2, Long.MAX_VALUE - 1, Long.MAX_VALUE
        };
        byte[] prev = null;
        for (long seq : sequences) {
            byte[] cur = KeyCodec.encode(p, seq);
            if (prev != null) {
                assertThat(lexCompare(asUnsignedBytes(prev), asUnsignedBytes(cur)))
                        .as("lex order broke at sequence %d", seq)
                        .isNegative();
            }
            prev = cur;
        }
    }

    private static int[] asUnsignedBytes(byte[] bytes) {
        return IntStream.range(0, bytes.length).map(i -> bytes[i] & 0xFF).toArray();
    }

    private static int lexCompare(int[] a, int[] b) {
        int min = Math.min(a.length, b.length);
        for (int i = 0; i < min; i++) {
            int diff = a[i] - b[i];
            if (diff != 0) return diff;
        }
        return a.length - b.length;
    }
}
