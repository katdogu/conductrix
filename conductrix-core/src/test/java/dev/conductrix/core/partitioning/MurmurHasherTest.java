package dev.conductrix.core.partitioning;

import org.apache.kafka.common.utils.Utils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;

class MurmurHasherTest {

    @ParameterizedTest
    @ValueSource(strings = {
            "",                                             // empty (edge)
            "a",                                            // length % 4 == 1
            "ab",                                           // length % 4 == 2
            "abc",                                          // length % 4 == 3
            "abcd",                                         // length % 4 == 0
            "workflow-123",
            "a-much-longer-workflow-identifier-with-many-chars",
            "with-unicode-emoji-\uD83D\uDE80",             // multi-byte UTF-8
            "10000000-0000-0000-0000-000000000000"          // UUID-shaped
    })
    void murmur2MatchesKafkaForCuratedInputs(String input) {
        byte[] bytes = input.getBytes(StandardCharsets.UTF_8);
        assertThat(MurmurHasher.murmur2(bytes)).isEqualTo(Utils.murmur2(bytes));
    }

    @Test
    void murmur2MatchesKafkaForRandomInputs() {
        Random rng = new Random(42);
        for (int i = 0; i < 1000; i++) {
            int length = rng.nextInt(256);
            byte[] bytes = new byte[length];
            rng.nextBytes(bytes);
            assertThat(MurmurHasher.murmur2(bytes))
                    .as("iteration=%d length=%d", i, length)
                    .isEqualTo(Utils.murmur2(bytes));
        }
    }
}
