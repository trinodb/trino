/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.trino.execution.scheduler.faulttolerant;

import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.spi.connector.ConnectorPartitioningHandle;
import io.trino.sql.planner.MergePartitioningHandle;
import io.trino.sql.planner.Partitioning;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.PartitioningScheme;
import io.trino.testing.TestingTransactionHandle;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;
import java.util.function.IntSupplier;

import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_GROWTH_FACTOR;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_GROWTH_PERIOD;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MAX;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MIN;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_GROWTH_FACTOR;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_GROWTH_PERIOD;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MAX;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MIN;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_COMPUTE_TASK_TO_NODE_MIN_RATIO;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_WRITE_TASK_TARGET_MAX_COUNT;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_WRITE_TASK_TARGET_SIZE;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_WRITE_TASK_TO_NODE_MIN_RATIO;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_MAX_TASK_SPLIT_COUNT;
import static io.trino.SystemSessionProperties.FAULT_TOLERANT_EXECUTION_STANDARD_SPLIT_SIZE;
import static io.trino.sql.planner.SystemPartitioningHandle.ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.COORDINATOR_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_BROADCAST_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_PASSTHROUGH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SOURCE_DISTRIBUTION;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TestTaskSizing
{
    private static final IntSupplier UNEXPECTED_NODE_LOOKUP = () -> {
        throw new AssertionError("Sizing should not need the active node count");
    };

    private static final Session SESSION = testSessionBuilder()
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_GROWTH_PERIOD, "7")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_GROWTH_FACTOR, "1.25")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MIN, "32MB")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MAX, "64MB")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_GROWTH_PERIOD, "11")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_GROWTH_FACTOR, "2.5")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MIN, "128MB")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MAX, "256MB")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE, "40MB")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_COMPUTE_TASK_TO_NODE_MIN_RATIO, "0.5")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_WRITE_TASK_TARGET_SIZE, "80MB")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_WRITE_TASK_TO_NODE_MIN_RATIO, "1.125")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_WRITE_TASK_TARGET_MAX_COUNT, "2")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_STANDARD_SPLIT_SIZE, "16MB")
            .setSystemProperty(FAULT_TOLERANT_EXECUTION_MAX_TASK_SPLIT_COUNT, "123")
            .build();

    @Test
    void testSingleTaskIgnoresDistributedSizing()
    {
        Session session = Session.builder(SESSION)
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MAX, "1MB")
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MAX, "1MB")
                .build();
        for (PartitioningHandle partitioning : List.of(SINGLE_DISTRIBUTION, COORDINATOR_DISTRIBUTION)) {
            assertThat(TaskSizing.forStage(session, partitioning, UNEXPECTED_NODE_LOOKUP)).as("%s", partitioning).isEqualTo(new TaskSizing.Single());
        }
    }

    @Test
    void testArbitrarySizing()
    {
        TaskSizing.Arbitrary compute = new TaskSizing.Arbitrary(7, 1.25, toBytes(32), toBytes(64), toBytes(16), 123);
        for (PartitioningHandle partitioning : List.of(FIXED_ARBITRARY_DISTRIBUTION, SOURCE_DISTRIBUTION)) {
            assertThat(TaskSizing.forStage(SESSION, partitioning, UNEXPECTED_NODE_LOOKUP)).as("%s", partitioning).isEqualTo(compute);
        }
        assertThat(TaskSizing.forStage(SESSION, SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION, UNEXPECTED_NODE_LOOKUP))
                .isEqualTo(new TaskSizing.Arbitrary(11, 2.5, toBytes(128), toBytes(256), toBytes(16), 123));
    }

    @Test
    void testArbitrarySizingAllowsEqualMinimumAndMaximum()
    {
        Session session = Session.builder(SESSION)
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MAX, "32MB")
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MAX, "128MB")
                .build();
        assertThat(TaskSizing.forStage(session, FIXED_ARBITRARY_DISTRIBUTION, UNEXPECTED_NODE_LOOKUP))
                .isEqualTo(new TaskSizing.Arbitrary(7, 1.25, toBytes(32), toBytes(32), toBytes(16), 123));
        assertThat(TaskSizing.forStage(session, SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION, UNEXPECTED_NODE_LOOKUP))
                .isEqualTo(new TaskSizing.Arbitrary(11, 2.5, toBytes(128), toBytes(128), toBytes(16), 123));
    }

    @Test
    void testDistributedSizingRejectsInvertedArbitraryLimits()
    {
        assertRejectsInvertedArbitraryLimits(
                FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_COMPUTE_TASK_TARGET_SIZE_MAX,
                "fault_tolerant_execution_arbitrary_distribution_compute_task_target_size_max 1MB is smaller than fault_tolerant_execution_arbitrary_distribution_compute_task_target_size_min 32MB");
        assertRejectsInvertedArbitraryLimits(
                FAULT_TOLERANT_EXECUTION_ARBITRARY_DISTRIBUTION_WRITE_TASK_TARGET_SIZE_MAX,
                "fault_tolerant_execution_arbitrary_distribution_write_task_target_size_max 1MB is smaller than fault_tolerant_execution_arbitrary_distribution_write_task_target_size_min 128MB");
    }

    private static void assertRejectsInvertedArbitraryLimits(String maxProperty, String expectedMessage)
    {
        Session session = Session.builder(SESSION).setSystemProperty(maxProperty, "1MB").build();
        // Both arbitrary ranges are validated even when distributed sizing uses only one or neither.
        for (PartitioningHandle partitioning : List.of(FIXED_ARBITRARY_DISTRIBUTION, SCALED_WRITER_ROUND_ROBIN_DISTRIBUTION, FIXED_HASH_DISTRIBUTION)) {
            assertThatThrownBy(() -> TaskSizing.forStage(session, partitioning, UNEXPECTED_NODE_LOOKUP))
                    .as("%s for %s", maxProperty, partitioning)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(expectedMessage);
        }
    }

    @Test
    void testHashSizingForCompute()
    {
        assertThat(TaskSizing.forStage(SESSION, FIXED_HASH_DISTRIBUTION, () -> 3))
                .isEqualTo(new TaskSizing.Hash(toBytes(40), 2, Integer.MAX_VALUE));
    }

    @Test
    void testHashSizingForWriters()
    {
        MergePartitioningHandle merge = new MergePartitioningHandle(
                Optional.of(new PartitioningScheme(Partitioning.create(FIXED_HASH_DISTRIBUTION, List.of()), List.of())),
                Optional.empty());
        ConnectorPartitioningHandle connector = new ConnectorPartitioningHandle() {};
        TestingTransactionHandle transaction = TestingTransactionHandle.create();
        for (PartitioningHandle partitioning : List.of(
                SCALED_WRITER_HASH_DISTRIBUTION,
                new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(transaction), connector, false),
                new PartitioningHandle(Optional.of(TEST_CATALOG_HANDLE), Optional.of(transaction), connector, true),
                new PartitioningHandle(Optional.empty(), Optional.empty(), merge, false),
                new PartitioningHandle(Optional.empty(), Optional.empty(), merge, true))) {
            // The task-count bounds are targets, so sizing preserves the writer maximum even when the minimum exceeds it.
            assertThat(TaskSizing.forStage(SESSION, partitioning, () -> 3))
                    .as("%s", partitioning)
                    .isEqualTo(new TaskSizing.Hash(toBytes(80), 3, 2));
        }
    }

    @Test
    void testHashMinimumTaskCountBoundaries()
    {
        Session zeroRatio = Session.builder(SESSION)
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_COMPUTE_TASK_TO_NODE_MIN_RATIO, "0")
                .build();
        assertThat(TaskSizing.forStage(zeroRatio, FIXED_HASH_DISTRIBUTION, () -> 3))
                .isEqualTo(new TaskSizing.Hash(toBytes(40), 0, Integer.MAX_VALUE));
        assertThat(TaskSizing.forStage(SESSION, SCALED_WRITER_HASH_DISTRIBUTION, () -> 0))
                .isEqualTo(new TaskSizing.Hash(toBytes(80), 0, 2));

        Session unitRatio = Session.builder(SESSION)
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_COMPUTE_TASK_TO_NODE_MIN_RATIO, "1")
                .build();
        assertThat(TaskSizing.forStage(unitRatio, FIXED_HASH_DISTRIBUTION, () -> Integer.MAX_VALUE))
                .isEqualTo(new TaskSizing.Hash(toBytes(40), Integer.MAX_VALUE, Integer.MAX_VALUE));

        Session doubleRatio = Session.builder(SESSION)
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_COMPUTE_TASK_TO_NODE_MIN_RATIO, "2")
                .setSystemProperty(FAULT_TOLERANT_EXECUTION_HASH_DISTRIBUTION_WRITE_TASK_TO_NODE_MIN_RATIO, "2")
                .build();
        for (PartitioningHandle partitioning : List.of(FIXED_HASH_DISTRIBUTION, SCALED_WRITER_HASH_DISTRIBUTION)) {
            assertThatThrownBy(() -> TaskSizing.forStage(doubleRatio, partitioning, () -> Integer.MAX_VALUE))
                    .as("%s", partitioning)
                    .isInstanceOf(ArithmeticException.class);
        }
    }

    @Test
    void testUnexpectedPartitioning()
    {
        for (PartitioningHandle partitioning : List.of(FIXED_BROADCAST_DISTRIBUTION, FIXED_PASSTHROUGH_DISTRIBUTION, ARBITRARY_DISTRIBUTION)) {
            assertThatThrownBy(() -> TaskSizing.forStage(SESSION, partitioning, UNEXPECTED_NODE_LOOKUP))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Unexpected partitioning: " + partitioning);
        }
    }

    private static long toBytes(int mebibytes)
    {
        return DataSize.of(mebibytes, MEGABYTE).toBytes();
    }
}
