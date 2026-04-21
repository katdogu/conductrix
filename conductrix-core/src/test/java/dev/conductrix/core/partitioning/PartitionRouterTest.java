package dev.conductrix.core.partitioning;

import dev.conductrix.core.eventlog.Partition;
import dev.conductrix.core.eventlog.WorkflowId;
import dev.conductrix.core.eventlog.WorkflowType;
import org.apache.kafka.clients.producer.internals.BuiltInPartitioner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PartitionRouterTest {

    private static final WorkflowType TYPE = new WorkflowType("Order");

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 3, 7, 16, 32, 256})
    void partitionIndexMatchesKafkaBuiltInPartitioner(int numPartitions) {
        Random rng = new Random(42);
        for (int i = 0; i < 500; i++) {
            String id = "workflow-" + rng.nextInt();
            byte[] keyBytes = id.getBytes(StandardCharsets.UTF_8);
            int expected = BuiltInPartitioner.partitionForKey(keyBytes, numPartitions);
            Partition ours = PartitionRouter.route(TYPE, new WorkflowId(id), numPartitions);
            assertThat(ours.index())
                    .as("id=%s numPartitions=%d", id, numPartitions)
                    .isEqualTo(expected);
            assertThat(ours.workflowType()).isEqualTo(TYPE);
        }
    }

    @Test
    void routeWithSinglePartitionAlwaysReturnsZero() {
        for (int i = 0; i < 100; i++) {
            Partition p = PartitionRouter.route(TYPE, new WorkflowId("id-" + i), 1);
            assertThat(p.index()).isZero();
        }
    }

    @Test
    void routeIsDeterministic() {
        WorkflowId id = new WorkflowId("stable-id");
        Partition first = PartitionRouter.route(TYPE, id, 16);
        for (int i = 0; i < 10; i++) {
            assertThat(PartitionRouter.route(TYPE, id, 16)).isEqualTo(first);
        }
    }

    @Test
    void routeRejectsNonPositiveNumPartitions() {
        WorkflowId id = new WorkflowId("x");
        assertThatThrownBy(() -> PartitionRouter.route(TYPE, id, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PartitionRouter.route(TYPE, id, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void routeRejectsNulls() {
        WorkflowId id = new WorkflowId("x");
        assertThatThrownBy(() -> PartitionRouter.route(null, id, 4))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> PartitionRouter.route(TYPE, null, 4))
                .isInstanceOf(NullPointerException.class);
    }
}
