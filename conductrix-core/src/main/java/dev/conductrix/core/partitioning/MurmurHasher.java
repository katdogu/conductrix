package dev.conductrix.core.partitioning;

/**
 * 32-bit Murmur2, matching the algorithm used by {@code org.apache.kafka.common.utils.Utils#murmur2}
 * — the hash Kafka's default partitioner applies to non-null record keys. Cross-checked against
 * the Kafka implementation in {@code MurmurHasherTest}.
 */
public final class MurmurHasher {

    private static final int SEED = 0x9747b28c;
    private static final int M = 0x5bd1e995;
    private static final int R = 24;

    private MurmurHasher() {
    }

    @SuppressWarnings("fallthrough")
    public static int murmur2(byte[] data) {
        int length = data.length;
        int h = SEED ^ length;
        int length4 = length / 4;

        for (int i = 0; i < length4; i++) {
            int i4 = i * 4;
            int k = (data[i4] & 0xff)
                    | ((data[i4 + 1] & 0xff) << 8)
                    | ((data[i4 + 2] & 0xff) << 16)
                    | ((data[i4 + 3] & 0xff) << 24);
            k *= M;
            k ^= k >>> R;
            k *= M;
            h *= M;
            h ^= k;
        }

        switch (length % 4) {
            case 3:
                h ^= (data[(length & ~3) + 2] & 0xff) << 16;
            case 2:
                h ^= (data[(length & ~3) + 1] & 0xff) << 8;
            case 1:
                h ^= (data[length & ~3] & 0xff);
                h *= M;
        }

        h ^= h >>> 13;
        h *= M;
        h ^= h >>> 15;

        return h;
    }
}
