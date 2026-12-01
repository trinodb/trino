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

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSetMultimap;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Multimaps;
import com.google.common.collect.SetMultimap;
import com.google.common.collect.Sets;
import io.trino.connector.DefaultNodeManager;
import io.trino.execution.scheduler.StableHostAddressProvider;
import io.trino.execution.scheduler.StableHostAddressProviderConfig;
import io.trino.metadata.Split;
import io.trino.node.TestingInternalNodeManager;
import io.trino.spi.HostAddress;
import io.trino.spi.SplitWeight;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.execution.scheduler.faulttolerant.SplitAssigner.SINGLE_SOURCE_PARTITION_ID;
import static io.trino.node.TestingInternalNodeManager.CURRENT_NODE;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static java.lang.Math.min;
import static java.util.Collections.shuffle;
import static java.util.Comparator.comparingInt;
import static java.util.Objects.requireNonNull;
import static org.assertj.core.api.Assertions.assertThat;

public class TestArbitraryDistributionSplitAssigner
{
    private static final int FUZZ_TESTING_INVOCATION_COUNT = 100;

    private static final long STANDARD_SPLIT_SIZE_IN_BYTES = 1;

    private static final StableHostAddressProvider CONSISTENT_HASHING_ADDRESS_PROVIDER = new StableHostAddressProvider(new DefaultNodeManager(CURRENT_NODE, TestingInternalNodeManager.createDefault(), false), new StableHostAddressProviderConfig());

    private static final PlanNodeId PARTITIONED_1 = new PlanNodeId("partitioned-1");
    private static final PlanNodeId PARTITIONED_2 = new PlanNodeId("partitioned-2");
    private static final PlanNodeId REPLICATED_1 = new PlanNodeId("replicated-1");
    private static final PlanNodeId REPLICATED_2 = new PlanNodeId("replicated-2");

    private static final HostAddress HOST_1 = HostAddress.fromParts("localhost", 8081);
    private static final HostAddress HOST_2 = HostAddress.fromParts("localhost", 8082);
    private static final HostAddress HOST_3 = HostAddress.fromParts("localhost", 8083);

    @Test
    public void testEmpty()
    {
        // single partitioned source
        SplitAssigner splitAssigner = createSplitAssigner(ImmutableSet.of(PARTITIONED_1), ImmutableSet.of(), 100, false);
        SplitAssignerTester tester = new SplitAssignerTester();
        tester.update(splitAssigner.assign(PARTITIONED_1, ImmutableListMultimap.of(), true));
        assertThat(tester.isNoMoreSplits(0, PARTITIONED_1)).isTrue();
        tester.update(splitAssigner.finish());
        List<TaskDescriptor> taskDescriptors = tester.getTaskDescriptors().orElseThrow();
        assertThat(taskDescriptors).hasSize(1);
        assertTaskDescriptor(taskDescriptors.get(0), 0, ImmutableListMultimap.of());

        // single replicated source
        splitAssigner = createSplitAssigner(ImmutableSet.of(), ImmutableSet.of(REPLICATED_1), 100, false);
        tester = new SplitAssignerTester();
        tester.update(splitAssigner.assign(REPLICATED_1, ImmutableListMultimap.of(), true));
        assertThat(tester.isNoMoreSplits(0, REPLICATED_1)).isTrue();
        tester.update(splitAssigner.finish());
        taskDescriptors = tester.getTaskDescriptors().orElseThrow();
        assertThat(taskDescriptors).hasSize(1);
        assertTaskDescriptor(taskDescriptors.get(0), 0, ImmutableListMultimap.of());

        // partitioned and replicates source
        splitAssigner = createSplitAssigner(ImmutableSet.of(PARTITIONED_1), ImmutableSet.of(REPLICATED_1), 100, true);
        tester = new SplitAssignerTester();
        tester.update(splitAssigner.assign(REPLICATED_1, ImmutableListMultimap.of(), true));
        assertThat(tester.isNoMoreSplits(0, PARTITIONED_1)).isFalse();
        assertThat(tester.isNoMoreSplits(0, REPLICATED_1)).isFalse();
        tester.update(splitAssigner.assign(PARTITIONED_1, ImmutableListMultimap.of(), true));
        assertThat(tester.isNoMoreSplits(0, PARTITIONED_1)).isTrue();
        assertThat(tester.isNoMoreSplits(0, REPLICATED_1)).isTrue();
        tester.update(splitAssigner.finish());
        taskDescriptors = tester.getTaskDescriptors().orElseThrow();
        assertThat(taskDescriptors).hasSize(1);
        assertTaskDescriptor(taskDescriptors.get(0), 0, ImmutableListMultimap.of());

        splitAssigner = createSplitAssigner(ImmutableSet.of(PARTITIONED_1), ImmutableSet.of(REPLICATED_1), 100, true);
        tester = new SplitAssignerTester();
        tester.update(splitAssigner.assign(PARTITIONED_1, ImmutableListMultimap.of(), true));
        assertThat(tester.isNoMoreSplits(0, PARTITIONED_1)).isFalse();
        assertThat(tester.isNoMoreSplits(0, REPLICATED_1)).isFalse();
        tester.update(splitAssigner.assign(REPLICATED_1, ImmutableListMultimap.of(), true));
        assertThat(tester.isNoMoreSplits(0, PARTITIONED_1)).isTrue();
        assertThat(tester.isNoMoreSplits(0, REPLICATED_1)).isTrue();
        tester.update(splitAssigner.finish());
        taskDescriptors = tester.getTaskDescriptors().orElseThrow();
        assertThat(taskDescriptors).hasSize(1);
        assertTaskDescriptor(taskDescriptors.get(0), 0, ImmutableListMultimap.of());

        splitAssigner = createSplitAssigner(ImmutableSet.of(PARTITIONED_1, PARTITIONED_2), ImmutableSet.of(REPLICATED_1, REPLICATED_2), 100, true);
        tester = new SplitAssignerTester();
        tester.update(splitAssigner.assign(REPLICATED_1, ImmutableListMultimap.of(), true));
        tester.update(splitAssigner.assign(PARTITIONED_1, ImmutableListMultimap.of(), true));
        tester.update(splitAssigner.assign(PARTITIONED_2, ImmutableListMultimap.of(), true));
        assertThat(tester.isNoMoreSplits(0, PARTITIONED_1)).isFalse();
        assertThat(tester.isNoMoreSplits(0, REPLICATED_1)).isFalse();
        assertThat(tester.isNoMoreSplits(0, PARTITIONED_2)).isFalse();
        assertThat(tester.isNoMoreSplits(0, REPLICATED_2)).isFalse();
        tester.update(splitAssigner.assign(REPLICATED_2, ImmutableListMultimap.of(), true));
        assertThat(tester.isNoMoreSplits(0, PARTITIONED_1)).isTrue();
        assertThat(tester.isNoMoreSplits(0, REPLICATED_1)).isTrue();
        assertThat(tester.isNoMoreSplits(0, PARTITIONED_2)).isTrue();
        assertThat(tester.isNoMoreSplits(0, REPLICATED_2)).isTrue();

        tester.update(splitAssigner.finish());
        taskDescriptors = tester.getTaskDescriptors().orElseThrow();
        assertThat(taskDescriptors).hasSize(1);
        assertTaskDescriptor(taskDescriptors.get(0), 0, ImmutableListMultimap.of());
    }

    @Test
    public void testNoHostRequirement()
    {
        // no splits
        testAssigner(
                ImmutableSet.of(PARTITIONED_1),
                ImmutableSet.of(),
                ImmutableList.of(new SplitBatch(PARTITIONED_1, ImmutableList.of(), true)),
                1,
                false);

        // single partitioned source
        testAssigner(
                ImmutableSet.of(PARTITIONED_1),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1)), true)),
                // one split per partition
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1), createSplit(2)), true)),
                1,
                false);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1), createSplit(2)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(3), createSplit(4)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(5)), true)),
                // two splits per partition
                2,
                true);

        // multiple partitioned sources
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(2)), true)),
                1,
                false);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(2), createSplit(3)), false),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(4)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(5)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(6)), true)),
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(1)), true),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(2), createSplit(3)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(4)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(5)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(6)), true)),
                2,
                false);

        // single replicated source
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1)), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(3)), true)),
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1),
                ImmutableList.of(
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(1)), false),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(3)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(4)), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(5)), true)),
                1,
                false);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(2)), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(3)), true)),
                2,
                false);

        // multiple replicates sources
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1, REPLICATED_2),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1)), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2)), true),
                        new SplitBatch(REPLICATED_2, ImmutableList.of(createSplit(3)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(4)), true)),
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1, REPLICATED_2),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1)), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(3)), true),
                        new SplitBatch(REPLICATED_2, ImmutableList.of(createSplit(4)), true)),
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1, REPLICATED_2),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1)), false),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2), createSplit(3), createSplit(4), createSplit(5)), false),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(6), createSplit(7)), false),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(8), createSplit(9)), false),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(10), createSplit(11), createSplit(12), createSplit(13)), false),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(14), createSplit(15)), false),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(16), createSplit(17), createSplit(18), createSplit(19)), true),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(20)), false),
                        new SplitBatch(REPLICATED_2, ImmutableList.of(createSplit(21), createSplit(22)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(23)), true),
                        new SplitBatch(REPLICATED_2, ImmutableList.of(createSplit(24), createSplit(25)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(26), createSplit(27)), true)),
                3,
                true);
    }

    @Test
    public void testWithHostRequirement()
    {
        // single partitioned source
        testAssigner(
                ImmutableSet.of(PARTITIONED_1),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_1))), true)),
                // one split per partition
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_1, HOST_2))), true)),
                // one split per partition
                1,
                false);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_1, HOST_2)), createSplit(2, ImmutableList.of(HOST_2))), true)),
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_1, HOST_2))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(2, ImmutableList.of(HOST_1))), true)),
                // two splits per partition
                2,
                false);

        testAssigner(
                ImmutableSet.of(PARTITIONED_1),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_1, HOST_2)), createSplit(2, ImmutableList.of(HOST_1, HOST_2))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(3, ImmutableList.of(HOST_3)), createSplit(4, ImmutableList.of(HOST_1))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(5)), true)),
                // two splits per partition
                2,
                true);

        // multiple partitioned sources
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_3))), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(2, ImmutableList.of(HOST_3))), true)),
                1,
                false);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_3))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(2, ImmutableList.of(HOST_3)), createSplit(3, ImmutableList.of(HOST_2))), false),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(4, ImmutableList.of(HOST_1))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(5)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(6, ImmutableList.of(HOST_3))), true)),
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_1, HOST_2))), true),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(2), createSplit(3, ImmutableList.of(HOST_3))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(4, ImmutableList.of(HOST_1, HOST_2))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(5, ImmutableList.of(HOST_3))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(6, ImmutableList.of(HOST_1, HOST_2))), true)),
                2,
                false);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_1, HOST_2))), true),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(2), createRemoteAccessibleSplit(3, ImmutableList.of(HOST_3))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createRemoteAccessibleSplit(4, ImmutableList.of(HOST_1, HOST_2))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(5, ImmutableList.of(HOST_3))), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(6, ImmutableList.of(HOST_1, HOST_2))), true)),
                2,
                false);

        // single replicated source
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_3))), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(3, ImmutableList.of(HOST_2))), true)),
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1),
                ImmutableList.of(
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(1)), false),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(3, ImmutableList.of(HOST_3))), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(4, ImmutableList.of(HOST_3))), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(5)), true)),
                1,
                false);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_1))), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(2, ImmutableList.of(HOST_2))), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(3)), true)),
                2,
                true);

        // multiple replicates sources
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1, REPLICATED_2),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_1))), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2)), true),
                        new SplitBatch(REPLICATED_2, ImmutableList.of(createSplit(3)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(4, ImmutableList.of(HOST_1))), true)),
                1,
                false);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1, REPLICATED_2),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_2))), true),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(3, ImmutableList.of(HOST_2))), true),
                        new SplitBatch(REPLICATED_2, ImmutableList.of(createSplit(4)), true)),
                1,
                true);
        testAssigner(
                ImmutableSet.of(PARTITIONED_1, PARTITIONED_2),
                ImmutableSet.of(REPLICATED_1, REPLICATED_2),
                ImmutableList.of(
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1, ImmutableList.of(HOST_2))), false),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(2), createSplit(3), createSplit(4), createSplit(5)), false),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(6, ImmutableList.of(HOST_2, HOST_3)), createSplit(7)), false),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(8), createSplit(9, ImmutableList.of(HOST_2, HOST_3))), false),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(10), createSplit(11), createSplit(12), createSplit(13)), false),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(14), createSplit(15, ImmutableList.of(HOST_1, HOST_3))), false),
                        new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(16), createSplit(17), createSplit(18), createSplit(19)), true),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(20, ImmutableList.of(HOST_1, HOST_3))), false),
                        new SplitBatch(REPLICATED_2, ImmutableList.of(createSplit(21), createSplit(22)), false),
                        new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(23, ImmutableList.of(HOST_2, HOST_3))), true),
                        new SplitBatch(REPLICATED_2, ImmutableList.of(createSplit(24), createSplit(25)), true),
                        new SplitBatch(PARTITIONED_2, ImmutableList.of(createSplit(26), createSplit(27, ImmutableList.of(HOST_1, HOST_3))), true)),
                3,
                false);
    }

    @Test
    public void fuzzTestingNoHostRequirement()
    {
        for (int i = 0; i < FUZZ_TESTING_INVOCATION_COUNT; i++) {
            fuzzTesting(false);
        }
    }

    @Test
    public void fuzzTestingWithHostRequirement()
    {
        for (int i = 0; i < FUZZ_TESTING_INVOCATION_COUNT; i++) {
            fuzzTesting(true);
        }
    }

    @Test
    public void fuzzTestingWithSpreading()
    {
        for (int i = 0; i < FUZZ_TESTING_INVOCATION_COUNT; i++) {
            fuzzTestingWithSpreading(ThreadLocalRandom.current().nextBoolean());
        }
    }

    @Test
    public void testAdaptiveTaskSizing()
    {
        Set<PlanNodeId> partitionedSources = ImmutableSet.of(PARTITIONED_1);
        List<SplitBatch> batches = ImmutableList.of(
                new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1), createSplit(2), createSplit(3)), false),
                new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(4), createSplit(5), createSplit(6)), false),
                new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(7), createSplit(8), createSplit(9)), true));
        SplitAssigner splitAssigner = new ArbitraryDistributionSplitAssigner(
                Optional.of(TEST_CATALOG_HANDLE),
                partitionedSources,
                ImmutableSet.of(),
                1,
                1.2,
                1,
                4,
                STANDARD_SPLIT_SIZE_IN_BYTES,
                5,
                1,
                CONSISTENT_HASHING_ADDRESS_PROVIDER);
        SplitAssignerTester tester = new SplitAssignerTester();
        for (SplitBatch batch : batches) {
            PlanNodeId planNodeId = batch.getPlanNodeId();
            List<Split> splits = batch.getSplits();
            boolean noMoreSplits = batch.isNoMoreSplits();
            tester.update(splitAssigner.assign(planNodeId, createSplitsMultimap(splits), noMoreSplits));
            tester.checkContainsSplits(planNodeId, splits, false);
        }
        tester.update(splitAssigner.finish());
        List<TaskDescriptor> taskDescriptors = tester.getTaskDescriptors().orElseThrow();
        assertThat(taskDescriptors).hasSize(4);

        TaskDescriptor taskDescriptor0 = taskDescriptors.get(0);
        assertTaskDescriptor(
                taskDescriptor0,
                taskDescriptor0.getPartitionId(),
                ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .put(PARTITIONED_1, createSplit(1))
                        .build());
        TaskDescriptor taskDescriptor1 = taskDescriptors.get(1);
        assertTaskDescriptor(
                taskDescriptor1,
                taskDescriptor1.getPartitionId(),
                ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .put(PARTITIONED_1, createSplit(2))
                        .put(PARTITIONED_1, createSplit(3))
                        .build());
        TaskDescriptor taskDescriptor2 = taskDescriptors.get(2);
        assertTaskDescriptor(
                taskDescriptor2,
                taskDescriptor2.getPartitionId(),
                ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .put(PARTITIONED_1, createSplit(4))
                        .put(PARTITIONED_1, createSplit(5))
                        .put(PARTITIONED_1, createSplit(6))
                        .build());
        TaskDescriptor taskDescriptor3 = taskDescriptors.get(3);
        assertTaskDescriptor(
                taskDescriptor3,
                taskDescriptor3.getPartitionId(),
                ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .put(PARTITIONED_1, createSplit(7))
                        .put(PARTITIONED_1, createSplit(8))
                        .put(PARTITIONED_1, createSplit(9))
                        .build());
    }

    @Test
    public void testAdaptiveTaskSizingRounding()
    {
        Set<PlanNodeId> partitionedSources = ImmutableSet.of(PARTITIONED_1);
        List<SplitBatch> batches = ImmutableList.of(
                new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(1), createSplit(2), createSplit(3)), false),
                new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(4), createSplit(5), createSplit(6)), false),
                new SplitBatch(PARTITIONED_1, ImmutableList.of(createSplit(7), createSplit(8), createSplit(9)), true));
        SplitAssigner splitAssigner = new ArbitraryDistributionSplitAssigner(
                Optional.of(TEST_CATALOG_HANDLE),
                partitionedSources,
                ImmutableSet.of(),
                1,
                1.3,
                100,
                400,
                100,
                5,
                1,
                CONSISTENT_HASHING_ADDRESS_PROVIDER);
        SplitAssignerTester tester = new SplitAssignerTester();
        for (SplitBatch batch : batches) {
            PlanNodeId planNodeId = batch.getPlanNodeId();
            List<Split> splits = batch.getSplits();
            boolean noMoreSplits = batch.isNoMoreSplits();
            tester.update(splitAssigner.assign(planNodeId, createSplitsMultimap(splits), noMoreSplits));
            tester.checkContainsSplits(planNodeId, splits, false);
        }
        tester.update(splitAssigner.finish());
        List<TaskDescriptor> taskDescriptors = tester.getTaskDescriptors().orElseThrow();
        assertThat(taskDescriptors).hasSize(5);

        // target size 100, round to 100
        TaskDescriptor taskDescriptor0 = taskDescriptors.get(0);
        assertTaskDescriptor(
                taskDescriptor0,
                taskDescriptor0.getPartitionId(),
                ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .put(PARTITIONED_1, createSplit(1))
                        .build());

        // target size 130, round to 100
        TaskDescriptor taskDescriptor1 = taskDescriptors.get(1);
        assertTaskDescriptor(
                taskDescriptor1,
                taskDescriptor1.getPartitionId(),
                ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .put(PARTITIONED_1, createSplit(2))
                        .build());

        // target size 169, round to 200
        TaskDescriptor taskDescriptor2 = taskDescriptors.get(2);
        assertTaskDescriptor(
                taskDescriptor2,
                taskDescriptor2.getPartitionId(),
                ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .put(PARTITIONED_1, createSplit(3))
                        .put(PARTITIONED_1, createSplit(4))
                        .build());

        // target size 220, round to 200
        TaskDescriptor taskDescriptor3 = taskDescriptors.get(3);
        assertTaskDescriptor(
                taskDescriptor3,
                taskDescriptor3.getPartitionId(),
                ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .put(PARTITIONED_1, createSplit(5))
                        .put(PARTITIONED_1, createSplit(6))
                        .build());

        // target size 286, round to 300
        TaskDescriptor taskDescriptor4 = taskDescriptors.get(4);
        assertTaskDescriptor(
                taskDescriptor4,
                taskDescriptor4.getPartitionId(),
                ImmutableListMultimap.<PlanNodeId, Split>builder()
                        .put(PARTITIONED_1, createSplit(7))
                        .put(PARTITIONED_1, createSplit(8))
                        .put(PARTITIONED_1, createSplit(9))
                        .build());
    }

    @Test
    public void testStageSmallerThanTargetTaskSize()
    {
        // the input of the whole stage fits into a single task
        List<SplitBatch> batches = ImmutableList.of(
                new SplitBatch(PARTITIONED_1, createSplits(1, 4, SplitWeight.standard()), false),
                new SplitBatch(PARTITIONED_1, createSplits(5, 8, SplitWeight.standard()), true));

        assertThat(assignSplitIds(ImmutableSet.of(), batches))
                .containsExactly(splitIdRange(1, 8));

        // spread over 4 tasks
        assertThat(assignSplitIds(ImmutableSet.of(), batches, 4))
                .containsExactly(ImmutableSet.of(1, 5), ImmutableSet.of(2, 6), ImmutableSet.of(3, 7), ImmutableSet.of(4, 8));

        // a task holds at least a single split
        assertThat(assignSplitIds(ImmutableSet.of(), batches, 16))
                .containsExactly(ImmutableSet.of(1), ImmutableSet.of(2), ImmutableSet.of(3), ImmutableSet.of(4), ImmutableSet.of(5), ImmutableSet.of(6), ImmutableSet.of(7), ImmutableSet.of(8));
    }

    @Test
    public void testStageOfSmallSplits()
    {
        // each split is a tenth of the standard split size
        List<SplitBatch> batches = ImmutableList.of(
                new SplitBatch(PARTITIONED_1, createSplits(1, 20, SplitWeight.fromProportion(0.1)), true));

        assertThat(assignSplitIds(ImmutableSet.of(), batches))
                .containsExactly(splitIdRange(1, 20));

        // a task holds at least a standard split worth of data
        assertThat(assignSplitIds(ImmutableSet.of(), batches, 4))
                .containsExactly(splitIdRange(1, 10), splitIdRange(11, 20));
    }

    @Test
    public void testStageLargerThanTargetTaskSize()
    {
        List<SplitBatch> batches = ImmutableList.of(
                new SplitBatch(PARTITIONED_1, createSplits(1, 40, SplitWeight.standard()), true));

        assertThat(assignSplitIds(ImmutableSet.of(), batches))
                .containsExactly(splitIdRange(1, 8), splitIdRange(9, 16), splitIdRange(17, 24), splitIdRange(25, 32), splitIdRange(33, 40));

        // the tasks the stage is spread over are filled up to the target size, so the task count does not change
        assertThat(assignSplitIds(ImmutableSet.of(), batches, 4))
                .containsExactly(
                        ImmutableSet.of(1, 5, 9, 13, 17, 21, 25, 29),
                        ImmutableSet.of(2, 6, 10, 14, 18, 22, 26, 30),
                        ImmutableSet.of(3, 7, 11, 15, 19, 23, 27, 31),
                        ImmutableSet.of(4, 8, 12, 16, 20, 24, 28, 32),
                        splitIdRange(33, 40));
    }

    @Test
    public void testStageLargerThanTargetTaskSizeButFewerTasksThanWorkers()
    {
        // 16 standard splits and a target task of 8 standard splits make 2 tasks, fewer than the 4 workers
        List<SplitBatch> batches = ImmutableList.of(
                new SplitBatch(PARTITIONED_1, createSplits(1, 16, SplitWeight.standard()), true));

        assertThat(assignSplitIds(ImmutableSet.of(), batches, 4))
                .containsExactly(
                        ImmutableSet.of(1, 5, 9, 13),
                        ImmutableSet.of(2, 6, 10, 14),
                        ImmutableSet.of(3, 7, 11, 15),
                        ImmutableSet.of(4, 8, 12, 16));
    }

    @Test
    public void testStageWithReplicatedSource()
    {
        List<SplitBatch> batches = ImmutableList.of(
                new SplitBatch(REPLICATED_1, ImmutableList.of(createSplit(101), createSplit(102)), true),
                new SplitBatch(PARTITIONED_1, createSplits(1, 8, SplitWeight.standard()), true));

        assertThat(assignSplitIds(ImmutableSet.of(REPLICATED_1), batches))
                .containsExactly(ImmutableSet.of(1, 2, 3, 4, 5, 6, 7, 8, 101, 102));

        // every task gets the replicated splits
        assertThat(assignSplitIds(ImmutableSet.of(REPLICATED_1), batches, 4))
                .containsExactly(
                        ImmutableSet.of(1, 5, 101, 102),
                        ImmutableSet.of(2, 6, 101, 102),
                        ImmutableSet.of(3, 7, 101, 102),
                        ImmutableSet.of(4, 8, 101, 102));
    }

    @Test
    public void testSelectOpenPartitionWithoutSpreading()
    {
        // a split goes to the least loaded open partition which can accept it, the first one on a tie
        assertThat(selectOpenPartitionId(ImmutableList.of(), 100, false)).isEmpty();
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 700)), 100, false)).contains(0);
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 500), openPartition(1, 300), openPartition(2, 300)), 100, false)).contains(1);

        // without spreading, a partition holding more than a standard split worth of data is shared
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 300)), 100, false)).contains(0);

        // the split exceeds the target size
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 701)), 100, false)).isEmpty();

        // the split exceeds the split count limit
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 10, 10, 10, 10)), 100, false)).isEmpty();
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 500), openPartition(1, 10, 10, 10, 10)), 100, false)).contains(0);
    }

    @Test
    public void testSelectOpenPartitionWithSpreading()
    {
        assertThat(selectOpenPartitionId(ImmutableList.of(), 100, true)).isEmpty();

        // a partition holding less than a standard split worth of data is shared
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 99)), 100, true)).contains(0);
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 300), openPartition(1, 50)), 100, true)).contains(1);

        // once the least loaded partition holds a standard split worth of data, the split goes to a new partition
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 100)), 100, true)).isEmpty();
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 300), openPartition(1, 100)), 100, true)).isEmpty();

        // the target size and the split count limit still apply
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 50)), 751, true)).isEmpty();
        assertThat(selectOpenPartitionId(ImmutableList.of(openPartition(0, 10, 10, 10, 10)), 10, true)).isEmpty();
    }

    /**
     * Selects an open partition of a stage whose task is full with 800 bytes or 4 splits, with a standard split size of 100 bytes.
     */
    private static Optional<Integer> selectOpenPartitionId(List<ArbitraryDistributionSplitAssigner.PartitionAssignment> openPartitions, long splitSizeInBytes, boolean spreading)
    {
        return ArbitraryDistributionSplitAssigner.selectOpenPartition(openPartitions, splitSizeInBytes, 800, 4, spreading, 100)
                .map(ArbitraryDistributionSplitAssigner.PartitionAssignment::getPartitionId);
    }

    private static ArbitraryDistributionSplitAssigner.PartitionAssignment openPartition(int partitionId, long... splitSizesInBytes)
    {
        ArbitraryDistributionSplitAssigner.PartitionAssignment partitionAssignment = new ArbitraryDistributionSplitAssigner.PartitionAssignment(partitionId);
        for (long splitSizeInBytes : splitSizesInBytes) {
            partitionAssignment.assignSplit(splitSizeInBytes);
        }
        return partitionAssignment;
    }

    /**
     * Assigns the batches without spreading the stage.
     */
    private static List<Set<Integer>> assignSplitIds(Set<PlanNodeId> replicatedSources, List<SplitBatch> batches)
    {
        return assignSplitIds(replicatedSources, batches, 1);
    }

    /**
     * Assigns the batches to a stage whose task is full with 8 standard splits and returns the split ids of each task, ordered by partition id.
     */
    private static List<Set<Integer>> assignSplitIds(Set<PlanNodeId> replicatedSources, List<SplitBatch> batches, int minTaskCount)
    {
        long standardSplitSizeInBytes = 100;
        long targetPartitionSizeInBytes = 8 * standardSplitSizeInBytes;
        SplitAssigner splitAssigner = new ArbitraryDistributionSplitAssigner(
                Optional.of(TEST_CATALOG_HANDLE),
                ImmutableSet.of(PARTITIONED_1),
                replicatedSources,
                Integer.MAX_VALUE,
                1.0,
                targetPartitionSizeInBytes,
                targetPartitionSizeInBytes,
                standardSplitSizeInBytes,
                Integer.MAX_VALUE,
                minTaskCount,
                CONSISTENT_HASHING_ADDRESS_PROVIDER);
        SplitAssignerTester tester = new SplitAssignerTester();
        for (SplitBatch batch : batches) {
            tester.update(splitAssigner.assign(batch.getPlanNodeId(), createSplitsMultimap(batch.getSplits()), batch.isNoMoreSplits()));
            tester.checkContainsSplits(batch.getPlanNodeId(), batch.getSplits(), replicatedSources.contains(batch.getPlanNodeId()));
        }
        tester.update(splitAssigner.finish());
        return tester.getTaskDescriptors().orElseThrow().stream()
                .sorted(comparingInt(TaskDescriptor::getPartitionId))
                .map(TestArbitraryDistributionSplitAssigner::splitIds)
                .collect(toImmutableList());
    }

    private static Set<Integer> splitIds(TaskDescriptor taskDescriptor)
    {
        return taskDescriptor.getSplits().getSplitsFlat().values().stream()
                .map(TestingConnectorSplit::getSplitId)
                .collect(toImmutableSet());
    }

    private static Set<Integer> splitIdRange(int firstId, int lastId)
    {
        return IntStream.rangeClosed(firstId, lastId)
                .boxed()
                .collect(toImmutableSet());
    }

    private void fuzzTesting(boolean withHostRequirements)
    {
        RandomStage stage = createRandomStage(withHostRequirements);
        int splitsPerPartition = ThreadLocalRandom.current().nextInt(3);
        testAssigner(stage.partitionedSources(), stage.replicatedSources(), stage.batches(), splitsPerPartition, ThreadLocalRandom.current().nextBoolean());
    }

    private void fuzzTestingWithSpreading(boolean withHostRequirements)
    {
        RandomStage stage = createRandomStage(withHostRequirements);
        int minTaskCount = ThreadLocalRandom.current().nextInt(2, 16);
        SplitAssigner splitAssigner = createSplitAssigner(
                stage.partitionedSources(),
                stage.replicatedSources(),
                ThreadLocalRandom.current().nextInt(1, 10),
                ThreadLocalRandom.current().nextBoolean(),
                minTaskCount);
        SplitAssignerTester tester = new SplitAssignerTester();
        ListMultimap<PlanNodeId, Split> replicatedSplits = ArrayListMultimap.create();
        int partitionedSplitCount = 0;
        for (SplitBatch batch : stage.batches()) {
            boolean replicated = stage.replicatedSources().contains(batch.getPlanNodeId());
            if (replicated) {
                replicatedSplits.putAll(batch.getPlanNodeId(), batch.getSplits());
            }
            else {
                partitionedSplitCount += batch.getSplits().size();
            }
            tester.update(splitAssigner.assign(batch.getPlanNodeId(), createSplitsMultimap(batch.getSplits()), batch.isNoMoreSplits()));
            tester.checkContainsSplits(batch.getPlanNodeId(), batch.getSplits(), replicated);
        }
        tester.update(splitAssigner.finish());

        List<TaskDescriptor> taskDescriptors = tester.getTaskDescriptors().orElseThrow();
        int assignedPartitionedSplitCount = 0;
        for (TaskDescriptor taskDescriptor : taskDescriptors) {
            ListMultimap<PlanNodeId, Split> partitionedSplits = Multimaps.filterKeys(taskDescriptor.getSplits().getSplitsFlat(), stage.partitionedSources()::contains);
            assignedPartitionedSplitCount += partitionedSplits.size();
            // every task gets all replicated splits, and its node requirements match its splits
            assertTaskDescriptor(
                    taskDescriptor,
                    taskDescriptor.getPartitionId(),
                    ImmutableListMultimap.<PlanNodeId, Split>builder()
                            .putAll(replicatedSplits)
                            .putAll(partitionedSplits)
                            .build());
        }
        // every partitioned split is assigned to exactly one task
        assertThat(assignedPartitionedSplitCount).isEqualTo(partitionedSplitCount);
        if (partitionedSplitCount == 0) {
            // a single partition is always created
            assertThat(taskDescriptors).hasSize(1);
        }
        else {
            // the stage is spread over the min task count, but every task holds a partitioned split
            assertThat(taskDescriptors).hasSizeBetween(min(minTaskCount, partitionedSplitCount), partitionedSplitCount);
        }
    }

    private RandomStage createRandomStage(boolean withHostRequirements)
    {
        Set<PlanNodeId> partitionedSources = new HashSet<>();
        Set<PlanNodeId> replicatedSources = new HashSet<>();
        partitionedSources.add(PARTITIONED_1);
        if (ThreadLocalRandom.current().nextBoolean()) {
            partitionedSources.add(PARTITIONED_2);
        }
        if (ThreadLocalRandom.current().nextDouble() > 0.2) {
            replicatedSources.add(REPLICATED_1);
        }
        if (ThreadLocalRandom.current().nextDouble() > 0.5) {
            replicatedSources.add(REPLICATED_2);
        }
        Set<PlanNodeId> allSources = ImmutableSet.<PlanNodeId>builder()
                .addAll(partitionedSources)
                .addAll(replicatedSources)
                .build();

        List<SplitBatch> batches = new ArrayList<>();
        Map<PlanNodeId, Integer> splitCount = allSources.stream()
                .collect(Collectors.toMap(Function.identity(), _ -> ThreadLocalRandom.current().nextInt(100)));

        AtomicInteger nextSplitId = new AtomicInteger();
        while (!splitCount.isEmpty()) {
            List<PlanNodeId> remainingSources = ImmutableList.copyOf(splitCount.keySet());
            PlanNodeId source = remainingSources.get(ThreadLocalRandom.current().nextInt(remainingSources.size()));
            int batchSize = ThreadLocalRandom.current().nextInt(5);
            int remaining = splitCount.compute(source, (_, value) -> value - batchSize);
            if (remaining <= 0) {
                splitCount.remove(source);
            }
            List<Split> splits = IntStream.range(0, batchSize)
                    .mapToObj(_ -> generateSplit(nextSplitId, replicatedSources.contains(source), withHostRequirements))
                    .collect(toImmutableList());
            batches.add(new SplitBatch(source, splits, remaining <= 0));
        }
        return new RandomStage(partitionedSources, replicatedSources, batches);
    }

    private record RandomStage(Set<PlanNodeId> partitionedSources, Set<PlanNodeId> replicatedSources, List<SplitBatch> batches)
    {
        private RandomStage
        {
            partitionedSources = ImmutableSet.copyOf(partitionedSources);
            replicatedSources = ImmutableSet.copyOf(replicatedSources);
            batches = ImmutableList.copyOf(batches);
        }
    }

    private Split generateSplit(AtomicInteger nextSplitId, boolean replicated, boolean withHostRequirements)
    {
        if (replicated || !withHostRequirements || ThreadLocalRandom.current().nextDouble() > 0.5) {
            return createSplit(nextSplitId.getAndIncrement());
        }
        List<HostAddress> allHosts = new ArrayList<>();
        allHosts.add(HOST_1);
        allHosts.add(HOST_2);
        allHosts.add(HOST_3);
        shuffle(allHosts);
        List<HostAddress> addresses = ImmutableList.copyOf(allHosts.subList(0, ThreadLocalRandom.current().nextInt(1, allHosts.size())));
        return createSplit(nextSplitId.getAndIncrement(), addresses);
    }

    private static void testAssigner(
            Set<PlanNodeId> partitionedSources,
            Set<PlanNodeId> replicatedSources,
            List<SplitBatch> batches,
            int partitionedSplitsPerPartition,
            boolean verifyMaxTaskSplitCount)
    {
        SplitAssigner splitAssigner = createSplitAssigner(partitionedSources, replicatedSources, partitionedSplitsPerPartition, verifyMaxTaskSplitCount);
        SplitAssignerTester tester = new SplitAssignerTester();
        ListMultimap<PlanNodeId, Split> expectedReplicatedSplits = ArrayListMultimap.create();
        Map<Integer, ListMultimap<PlanNodeId, Split>> expectedPartitionedSplits = new HashMap<>();
        Set<PlanNodeId> finishedReplicatedSources = new HashSet<>();
        Map<Entry<Optional<HostAddress>, Boolean>, PartitionAssignment> currentSplitAssignments = new HashMap<>();
        AtomicInteger nextPartitionId = new AtomicInteger();
        for (SplitBatch batch : batches) {
            PlanNodeId planNodeId = batch.getPlanNodeId();
            List<Split> splits = batch.getSplits();
            boolean noMoreSplits = batch.isNoMoreSplits();
            boolean replicated = replicatedSources.contains(planNodeId);
            if (replicated) {
                expectedReplicatedSplits.putAll(planNodeId, splits);
                if (noMoreSplits) {
                    finishedReplicatedSources.add(planNodeId);
                }
            }
            else {
                for (Split split : splits) {
                    boolean remotelyAccessible = split.isRemotelyAccessible();
                    Optional<HostAddress> hostRequirement = Optional.empty();
                    if (!split.getAddresses().isEmpty()) {
                        int splitCount = Integer.MAX_VALUE;
                        for (HostAddress hostAddress : split.getConnectorSplit().getAddresses()) {
                            int currentSplitCount = addUpSplits(hostAddress, currentSplitAssignments);
                            if (currentSplitCount < splitCount) {
                                splitCount = currentSplitCount;
                                hostRequirement = Optional.of(hostAddress);
                            }
                        }
                    }
                    PartitionAssignment currentAssignment = currentSplitAssignments.get(Map.entry(hostRequirement, remotelyAccessible));
                    if (currentAssignment != null && currentAssignment.getSplits().size() + 1 > partitionedSplitsPerPartition) {
                        expectedPartitionedSplits.computeIfAbsent(currentAssignment.getPartitionId(), _ -> ArrayListMultimap.create()).putAll(currentAssignment.getSplits());
                        currentSplitAssignments.remove(Map.entry(hostRequirement, remotelyAccessible));
                    }
                    currentSplitAssignments
                            .computeIfAbsent(Map.entry(hostRequirement, remotelyAccessible), _ -> new PartitionAssignment(nextPartitionId.getAndIncrement()))
                            .getSplits()
                            .put(planNodeId, split);
                }
            }
            tester.update(splitAssigner.assign(planNodeId, createSplitsMultimap(splits), noMoreSplits));
            tester.checkContainsSplits(planNodeId, splits, replicated);

            if (finishedReplicatedSources.containsAll(replicatedSources)) {
                Set<Integer> openAssignments = currentSplitAssignments.values().stream()
                        .map(PartitionAssignment::getPartitionId)
                        .collect(toImmutableSet());
                for (int partitionId = 0; partitionId < nextPartitionId.get(); partitionId++) {
                    if (!openAssignments.contains(partitionId)) {
                        assertThat(tester.isSealed(partitionId)).isTrue();
                    }
                }
            }
        }
        tester.update(splitAssigner.finish());
        for (PartitionAssignment assignment : currentSplitAssignments.values()) {
            expectedPartitionedSplits.computeIfAbsent(assignment.getPartitionId(), _ -> ArrayListMultimap.create()).putAll(assignment.getSplits());
        }
        List<TaskDescriptor> taskDescriptors = tester.getTaskDescriptors().orElseThrow();
        int expectedPartitionCount = nextPartitionId.get();
        if (expectedPartitionCount == 0) {
            // a single partition is always created
            assertThat(taskDescriptors).hasSize(1);
            TaskDescriptor taskDescriptor = taskDescriptors.get(0);
            assertTaskDescriptor(
                    taskDescriptor,
                    taskDescriptor.getPartitionId(),
                    ImmutableListMultimap.copyOf(expectedReplicatedSplits));
        }
        else {
            assertThat(taskDescriptors).hasSize(expectedPartitionCount);
            for (TaskDescriptor taskDescriptor : taskDescriptors) {
                assertTaskDescriptor(
                        taskDescriptor,
                        taskDescriptor.getPartitionId(),
                        ImmutableListMultimap.<PlanNodeId, Split>builder()
                                .putAll(expectedReplicatedSplits)
                                .putAll(expectedPartitionedSplits.getOrDefault(taskDescriptor.getPartitionId(), ImmutableListMultimap.of()))
                                .build());
            }
        }
    }

    private static int addUpSplits(HostAddress address, Map<Entry<Optional<HostAddress>, Boolean>, PartitionAssignment> assignments)
    {
        PartitionAssignment assignment1 = assignments.get(Map.entry(Optional.of(address), true));
        PartitionAssignment assignment2 = assignments.get(Map.entry(Optional.of(address), false));
        return (assignment1 == null ? 0 : assignment1.getSplits().size()) + (assignment2 == null ? 0 : assignment2.getSplits().size());
    }

    private static Split createSplit(int id)
    {
        return new Split(TEST_CATALOG_HANDLE, new TestingConnectorSplit(id, OptionalInt.empty(), Optional.empty()));
    }

    private static Split createSplit(int id, List<HostAddress> addresses)
    {
        return new Split(TEST_CATALOG_HANDLE, new TestingConnectorSplit(id, OptionalInt.empty(), Optional.of(addresses)));
    }

    private static List<Split> createSplits(int firstId, int lastId, SplitWeight splitWeight)
    {
        return IntStream.rangeClosed(firstId, lastId)
                .mapToObj(id -> createSplit(id, splitWeight))
                .collect(toImmutableList());
    }

    private static Split createSplit(int id, SplitWeight splitWeight)
    {
        return new Split(TEST_CATALOG_HANDLE, new TestingConnectorSplit(id, OptionalInt.empty(), Optional.empty())
        {
            @Override
            public SplitWeight getSplitWeight()
            {
                return splitWeight;
            }
        });
    }

    private static Split createRemoteAccessibleSplit(int id, List<HostAddress> addresses)
    {
        return new Split(TEST_CATALOG_HANDLE, new TestingConnectorSplit(id, OptionalInt.empty(), Optional.of(addresses))
        {
            @Override
            public boolean isRemotelyAccessible()
            {
                return true;
            }
        });
    }

    private static ListMultimap<Integer, Split> createSplitsMultimap(List<Split> splits)
    {
        int nextPartitionId = 0;
        ImmutableListMultimap.Builder<Integer, Split> result = ImmutableListMultimap.builder();
        for (Split split : splits) {
            result.put(nextPartitionId++, split);
        }
        return result.build();
    }

    private static void assertTaskDescriptor(
            TaskDescriptor taskDescriptor,
            int expectedPartitionId,
            ListMultimap<PlanNodeId, Split> expectedSplits)
    {
        assertThat(taskDescriptor.getPartitionId()).isEqualTo(expectedPartitionId);
        taskDescriptor.getSplits().getPlanNodeIds().forEach(planNodeId -> {
            // we expect single source partition for arbitrary distributed tasks
            assertThat(taskDescriptor.getSplits().getSplits(planNodeId).keySet()).isEqualTo(ImmutableSet.of(SINGLE_SOURCE_PARTITION_ID));
        });
        assertSplitsEqual(taskDescriptor.getSplits().getSplitsFlat(), expectedSplits);
        NodeRequirements taskNodeRequirements = taskDescriptor.getNodeRequirements();
        Set<HostAddress> hostRequirement = null;
        for (Split split : taskDescriptor.getSplits().getSplitsFlat().values()) {
            if (!split.getAddresses().isEmpty()) {
                if (hostRequirement == null) {
                    hostRequirement = ImmutableSet.copyOf(split.getAddresses());
                }
                else {
                    hostRequirement = Sets.intersection(hostRequirement, ImmutableSet.copyOf(split.getAddresses()));
                }
                // The split's remote-accessible flag should be recorded in NodeRequirements, and we don't mix remote accessible and non-remote accessible splits in the same task.
                assertThat(taskNodeRequirements.isRemotelyAccessible()).as("%s", split).isEqualTo(split.isRemotelyAccessible());
            }
        }
        assertThat(taskNodeRequirements.getCatalogHandle()).isEqualTo(Optional.of(TEST_CATALOG_HANDLE));
        if (hostRequirement != null) {
            assertThat(taskNodeRequirements.getAddress()).isPresent();
            assertThat(hostRequirement).contains(taskNodeRequirements.getAddress().orElseThrow());
        }
        else {
            assertThat(taskNodeRequirements.getAddress()).isEmpty();
        }
    }

    private static void assertSplitsEqual(ListMultimap<PlanNodeId, Split> actual, ListMultimap<PlanNodeId, Split> expected)
    {
        SetMultimap<PlanNodeId, Integer> actualSplitIds = ImmutableSetMultimap.copyOf(Multimaps.transformValues(actual, TestingConnectorSplit::getSplitId));
        SetMultimap<PlanNodeId, Integer> expectedSplitIds = ImmutableSetMultimap.copyOf(Multimaps.transformValues(expected, TestingConnectorSplit::getSplitId));
        assertThat(actualSplitIds).isEqualTo(expectedSplitIds);
    }

    private static ArbitraryDistributionSplitAssigner createSplitAssigner(
            Set<PlanNodeId> partitionedSources,
            Set<PlanNodeId> replicatedSources,
            int partitionedSplitsPerPartition,
            boolean verifyMaxTaskSplitCount)
    {
        return createSplitAssigner(partitionedSources, replicatedSources, partitionedSplitsPerPartition, verifyMaxTaskSplitCount, 1);
    }

    private static ArbitraryDistributionSplitAssigner createSplitAssigner(
            Set<PlanNodeId> partitionedSources,
            Set<PlanNodeId> replicatedSources,
            int partitionedSplitsPerPartition,
            boolean verifyMaxTaskSplitCount,
            int minTaskCount)
    {
        long targetPartitionSizeInBytes = Long.MAX_VALUE;
        int maxTaskSplitCount = Integer.MAX_VALUE;
        // make sure both limits are tested
        if (verifyMaxTaskSplitCount) {
            maxTaskSplitCount = partitionedSplitsPerPartition;
        }
        else {
            targetPartitionSizeInBytes = STANDARD_SPLIT_SIZE_IN_BYTES * partitionedSplitsPerPartition;
        }
        return new ArbitraryDistributionSplitAssigner(
                Optional.of(TEST_CATALOG_HANDLE),
                partitionedSources,
                replicatedSources,
                Integer.MAX_VALUE,
                1.0,
                targetPartitionSizeInBytes,
                targetPartitionSizeInBytes,
                STANDARD_SPLIT_SIZE_IN_BYTES,
                maxTaskSplitCount,
                minTaskCount,
                CONSISTENT_HASHING_ADDRESS_PROVIDER);
    }

    private static class SplitBatch
    {
        private final PlanNodeId planNodeId;
        private final List<Split> splits;
        private final boolean noMoreSplits;

        public SplitBatch(PlanNodeId planNodeId, List<Split> splits, boolean noMoreSplits)
        {
            this.planNodeId = requireNonNull(planNodeId, "planNodeId is null");
            this.splits = ImmutableList.copyOf(requireNonNull(splits, "splits is null"));
            this.noMoreSplits = noMoreSplits;
        }

        public PlanNodeId getPlanNodeId()
        {
            return planNodeId;
        }

        public List<Split> getSplits()
        {
            return splits;
        }

        public boolean isNoMoreSplits()
        {
            return noMoreSplits;
        }
    }

    private static class PartitionAssignment
    {
        private final int partitionId;
        private final ListMultimap<PlanNodeId, Split> splits = ArrayListMultimap.create();

        private PartitionAssignment(int partitionId)
        {
            this.partitionId = partitionId;
        }

        public int getPartitionId()
        {
            return partitionId;
        }

        public ListMultimap<PlanNodeId, Split> getSplits()
        {
            return splits;
        }
    }
}
