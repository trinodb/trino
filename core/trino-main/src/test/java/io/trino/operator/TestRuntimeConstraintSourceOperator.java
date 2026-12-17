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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.operator.RuntimeConstraintSourceConsumer.Observation;
import io.trino.operator.RuntimeConstraintSourceOperator.Channel;
import io.trino.spi.Page;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.ValueSet;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import org.assertj.core.api.AbstractLongAssert;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createEmptyLongsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.spi.predicate.Range.range;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
class TestRuntimeConstraintSourceOperator
{
    private static final int DEFAULT_MAX_DISTINCT_VALUES = 100;
    private static final DataSize DEFAULT_MAX_FILTER_SIZE = DataSize.of(10, KILOBYTE);
    private static final int DEFAULT_MIN_MAX_COLLECTION_LIMIT = 1_000_000;

    private final TypeOperators typeOperators = new TypeOperators();
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;

    @BeforeAll
    void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    }

    @AfterAll
    void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    void testCollectsDistinctValuesPerChannel()
            throws Exception
    {
        RecordingConsumer consumer = new RecordingConsumer();
        List<Channel> channels = ImmutableList.of(new Channel(BIGINT, 0), new Channel(VARCHAR, 2));
        try (Operator operator = createCollector(consumer, channels, DEFAULT_MAX_DISTINCT_VALUES, DEFAULT_MAX_FILTER_SIZE, DEFAULT_MIN_MAX_COLLECTION_LIMIT)) {
            assertThat(operator).isInstanceOf(RuntimeConstraintSourceOperator.class);
            // channel 1 is not a join channel and must not be collected
            addAndPassThrough(operator, new Page(
                    createLongsBlock(1L, 2L, null, 2L),
                    createLongsBlock(100L, 200L, 300L, 400L),
                    createStringsBlock("a", "b", "a", "c")));
            assertThat(consumer.partitions()).isEmpty();
            assertMemory(operator).isPositive();

            operator.finish();
            // finish() may be called multiple times
            operator.finish();
            assertThat(operator.isFinished()).isTrue();

            // nulls are reported through the observation, not through the domains
            assertThat(consumer.partitions()).containsExactly(new Partition(
                    ImmutableList.of(
                            Domain.multipleValues(BIGINT, ImmutableList.of(1L, 2L)),
                            Domain.multipleValues(VARCHAR, ImmutableList.of(utf8Slice("a"), utf8Slice("b"), utf8Slice("c")))),
                    new Observation(true, ImmutableList.of(true, false))));
            assertMemory(operator).isZero();
        }
    }

    @Test
    void testFallsBackToMinMaxWhenTooManyDistinctValues()
            throws Exception
    {
        RecordingConsumer consumer = new RecordingConsumer();
        List<Channel> channels = ImmutableList.of(new Channel(BIGINT, 0));
        try (Operator operator = createCollector(consumer, channels, 3, DEFAULT_MAX_FILTER_SIZE, DEFAULT_MIN_MAX_COLLECTION_LIMIT)) {
            // 10 distinct values exceed the limit of 3, so the distinct values are replaced by a min/max range
            addAndPassThrough(operator, new Page(createLongSequenceBlock(0, 10)));
            addAndPassThrough(operator, new Page(createLongsBlock(-5L, null, 4L)));
            assertThat(consumer.partitions()).isEmpty();
            assertMemory(operator).isPositive();

            operator.finish();

            assertThat(consumer.partitions()).containsExactly(new Partition(
                    ImmutableList.of(Domain.create(ValueSet.ofRanges(range(BIGINT, -5L, true, 9L, true)), false)),
                    new Observation(true, ImmutableList.of(true))));
            assertMemory(operator).isZero();
        }
    }

    @Test
    void testContributesAllWhenDistinctOverflowsAfterMinMaxRowLimit()
            throws Exception
    {
        RecordingConsumer consumer = new RecordingConsumer();
        List<Channel> channels = ImmutableList.of(new Channel(BIGINT, 0), new Channel(BIGINT, 1));
        try (Operator operator = createCollector(consumer, channels, 3, DEFAULT_MAX_FILTER_SIZE, 5)) {
            // 4 rows: within the min/max row limit of 5 and within 3 distinct values per channel
            addAndPassThrough(operator, new Page(
                    createLongsBlock(1L, 2L, 3L, 1L),
                    createLongsBlock(1L, 2L, 3L, 3L)));
            assertThat(consumer.partitions()).isEmpty();
            assertMemory(operator).isPositive();

            // 6 rows in total pass the min/max row limit, and both channels exceed 3 distinct values,
            // so no channel collects anything anymore
            addAndPassThrough(operator, new Page(
                    createLongsBlock(4L, 5L),
                    createLongsBlock(null, 7L)));
            assertThat(consumer.partitions()).containsExactly(new Partition(
                    ImmutableList.of(Domain.all(BIGINT), Domain.all(BIGINT)),
                    new Observation(true, ImmutableList.of(false, true))));
            assertMemory(operator).isZero();

            // later input passes through without collecting, and finish contributes nothing more
            addAndPassThrough(operator, new Page(
                    createLongsBlock(8L, 9L),
                    createLongsBlock(8L, 9L)));
            assertMemory(operator).isZero();
            operator.finish();
            assertThat(operator.isFinished()).isTrue();
            assertThat(consumer.partitions()).hasSize(1);
        }
    }

    @Test
    void testContributesAllWhenMinMaxRowLimitPassedAfterDistinctOverflow()
            throws Exception
    {
        RecordingConsumer consumer = new RecordingConsumer();
        List<Channel> channels = ImmutableList.of(new Channel(BIGINT, 0));
        try (Operator operator = createCollector(consumer, channels, 2, DEFAULT_MAX_FILTER_SIZE, 5)) {
            // 4 distinct values exceed the limit of 2: collection continues as min/max
            addAndPassThrough(operator, new Page(createLongsBlock(1L, 2L, 3L, 4L)));
            assertThat(consumer.partitions()).isEmpty();
            assertMemory(operator).isPositive();

            // passing the min/max row limit disables min/max, which was the last thing being collected
            addAndPassThrough(operator, new Page(createLongsBlock(5L, 6L)));
            assertThat(consumer.partitions()).containsExactly(new Partition(
                    ImmutableList.of(Domain.all(BIGINT)),
                    new Observation(true, ImmutableList.of(false))));
            assertMemory(operator).isZero();

            operator.finish();
            assertThat(consumer.partitions()).hasSize(1);
        }
    }

    @Test
    void testDistinctOverflowWithoutMinMaxSupportContributesAll()
            throws Exception
    {
        RecordingConsumer consumer = new RecordingConsumer();
        // DOUBLE never collects min/max, so exceeding the distinct-value limit ends collection immediately
        List<Channel> channels = ImmutableList.of(new Channel(DOUBLE, 0));
        try (Operator operator = createCollector(consumer, channels, 3, DEFAULT_MAX_FILTER_SIZE, DEFAULT_MIN_MAX_COLLECTION_LIMIT)) {
            addAndPassThrough(operator, new Page(createDoubleSequenceBlock(0, 10)));
            assertThat(consumer.partitions()).containsExactly(new Partition(
                    ImmutableList.of(Domain.all(DOUBLE)),
                    new Observation(true, ImmutableList.of(false))));
            assertMemory(operator).isZero();

            operator.finish();
            assertThat(consumer.partitions()).hasSize(1);
        }
    }

    @Test
    void testSizeLimitExceeded()
            throws Exception
    {
        List<Channel> channels = ImmutableList.of(new Channel(VARCHAR, 0));
        Page page = new Page(createStringsBlock("b", "a", null, "c"));

        // with min/max collection enabled, exceeding the size limit falls back to a range
        RecordingConsumer minMaxConsumer = new RecordingConsumer();
        try (Operator operator = createCollector(minMaxConsumer, channels, DEFAULT_MAX_DISTINCT_VALUES, DataSize.ofBytes(1), DEFAULT_MIN_MAX_COLLECTION_LIMIT)) {
            addAndPassThrough(operator, page);
            assertThat(minMaxConsumer.partitions()).isEmpty();

            operator.finish();
            assertThat(minMaxConsumer.partitions()).containsExactly(new Partition(
                    ImmutableList.of(Domain.create(ValueSet.ofRanges(range(VARCHAR, utf8Slice("a"), true, utf8Slice("c"), true)), false)),
                    new Observation(true, ImmutableList.of(true))));
            assertMemory(operator).isZero();
        }

        // with min/max collection disabled, exceeding the size limit ends collection with all values
        RecordingConsumer noMinMaxConsumer = new RecordingConsumer();
        try (Operator operator = createCollector(noMinMaxConsumer, channels, DEFAULT_MAX_DISTINCT_VALUES, DataSize.ofBytes(1), 0)) {
            addAndPassThrough(operator, page);
            assertThat(noMinMaxConsumer.partitions()).containsExactly(new Partition(
                    ImmutableList.of(Domain.all(VARCHAR)),
                    new Observation(true, ImmutableList.of(true))));
            assertMemory(operator).isZero();

            operator.finish();
            assertThat(noMinMaxConsumer.partitions()).hasSize(1);
        }
    }

    @Test
    void testMemoryLimitExceededAtConstruction()
            throws Exception
    {
        RecordingConsumer consumer = new RecordingConsumer();
        List<Channel> channels = ImmutableList.of(new Channel(BIGINT, 0), new Channel(VARCHAR, 1));
        // the initial hash tables of the domain builders need far more than 10 bytes
        OperatorContext operatorContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.ofBytes(10))
                .addPipelineContext(0, true, true, false)
                .addDriverContext()
                .addOperatorContext(0, new PlanNodeId("test"), RuntimeConstraintSourceOperator.class.getSimpleName());
        try (Operator operator = RuntimeConstraintSourceOperator.createCollector(
                operatorContext,
                consumer,
                channels,
                DEFAULT_MAX_DISTINCT_VALUES,
                DEFAULT_MAX_FILTER_SIZE,
                DEFAULT_MIN_MAX_COLLECTION_LIMIT,
                typeOperators)) {
            assertThat(operator).isNotInstanceOf(RuntimeConstraintSourceOperator.class);
            assertThat(consumer.partitions()).containsExactly(new Partition(
                    ImmutableList.of(Domain.all(BIGINT), Domain.all(VARCHAR)),
                    new Observation(false, ImmutableList.of(false, false))));

            // the fallback operator passes pages through and contributes nothing more
            addAndPassThrough(operator, new Page(createLongsBlock(1L, 2L), createStringsBlock("a", "b")));
            operator.finish();
            assertThat(operator.isFinished()).isTrue();
            assertThat(consumer.partitions()).hasSize(1);
        }
    }

    @Test
    void testCloseBeforeFinishContributesNothing()
            throws Exception
    {
        RecordingConsumer consumer = new RecordingConsumer();
        List<Channel> channels = ImmutableList.of(new Channel(BIGINT, 0));
        Operator operator = createCollector(consumer, channels, DEFAULT_MAX_DISTINCT_VALUES, DEFAULT_MAX_FILTER_SIZE, DEFAULT_MIN_MAX_COLLECTION_LIMIT);
        addAndPassThrough(operator, new Page(createLongsBlock(1L, 2L, 3L)));
        assertMemory(operator).isPositive();

        operator.close();

        assertThat(consumer.partitions()).isEmpty();
        assertMemory(operator).isZero();
    }

    @Test
    void testEmptyInputContributesNone()
            throws Exception
    {
        RecordingConsumer consumer = new RecordingConsumer();
        List<Channel> channels = ImmutableList.of(new Channel(BIGINT, 0));
        try (Operator operator = createCollector(consumer, channels, DEFAULT_MAX_DISTINCT_VALUES, DEFAULT_MAX_FILTER_SIZE, DEFAULT_MIN_MAX_COLLECTION_LIMIT)) {
            // a page without rows is not an input row
            addAndPassThrough(operator, new Page(createEmptyLongsBlock()));
            operator.finish();
            assertThat(operator.isFinished()).isTrue();

            assertThat(consumer.partitions()).hasSize(1);
            Partition partition = consumer.partitions().getFirst();
            assertThat(partition.domains()).hasSize(1);
            assertThat(partition.domains().getFirst().isNone()).isTrue();
            assertThat(partition.observation()).isEqualTo(new Observation(false, ImmutableList.of(false)));
            assertMemory(operator).isZero();
        }
    }

    private Operator createCollector(
            RuntimeConstraintSourceConsumer consumer,
            List<Channel> channels,
            int maxDistinctValues,
            DataSize maxFilterSize,
            int minMaxCollectionLimit)
    {
        OperatorContext operatorContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION)
                .addPipelineContext(0, true, true, false)
                .addDriverContext()
                .addOperatorContext(0, new PlanNodeId("test"), RuntimeConstraintSourceOperator.class.getSimpleName());
        return RuntimeConstraintSourceOperator.createCollector(
                operatorContext,
                consumer,
                channels,
                maxDistinctValues,
                maxFilterSize,
                minMaxCollectionLimit,
                typeOperators);
    }

    private static void addAndPassThrough(Operator operator, Page page)
    {
        assertThat(operator.needsInput()).isTrue();
        operator.addInput(page);
        assertThat(operator.needsInput()).isFalse();
        assertThat(operator.getOutput()).isSameAs(page);
        assertThat(operator.getOutput()).isNull();
    }

    private static AbstractLongAssert<?> assertMemory(Operator operator)
    {
        return assertThat(operator.getOperatorContext().getOperatorMemoryContext().getUserMemory());
    }

    private record Partition(List<Domain> domains, Observation observation) {}

    private static final class RecordingConsumer
            implements RuntimeConstraintSourceConsumer
    {
        private final List<Partition> partitions = new ArrayList<>();

        @Override
        public void addPartition(List<Domain> domains, Observation observation)
        {
            partitions.add(new Partition(ImmutableList.copyOf(domains), observation));
        }

        @Override
        public void setPartitionCount(int partitionCount) {}

        @Override
        public boolean isDomainCollectionComplete()
        {
            return false;
        }

        public List<Partition> partitions()
        {
            return ImmutableList.copyOf(partitions);
        }
    }
}
