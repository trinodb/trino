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
package io.trino.operator.join.nonspilling;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.operator.DriverContext;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorContext;
import io.trino.operator.PagesIndex;
import io.trino.operator.TaskContext;
import io.trino.operator.join.LookupSource;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOfBooleanArray;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.operator.InterpretedHashGenerator.createChannelsHashGenerator;
import static io.trino.operator.join.nonspilling.HashBuilderOperator.State.CLOSED;
import static io.trino.operator.join.nonspilling.HashBuilderOperator.State.CONSUMING_INPUT;
import static io.trino.operator.join.nonspilling.HashBuilderOperator.State.LOOKUP_SOURCE_BUILT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.data.Offset.offset;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestHashBuilderOperator
{
    private ExecutorService executor;
    private ScheduledExecutorService scheduledExecutor;

    @BeforeAll
    public void setUp()
    {
        executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
        scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    }

    @AfterAll
    public void tearDown()
    {
        if (executor != null) {
            executor.shutdownNow();
            executor = null;
        }
        if (scheduledExecutor != null) {
            scheduledExecutor.shutdownNow();
            scheduledExecutor = null;
        }
    }

    @Test
    public void test()
    {
        long memoryPoolSizeInBytes = DataSize.of(1, MEGABYTE).toBytes();
        TaskContext taskContext = TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .setMemoryPoolSize(DataSize.ofBytes(memoryPoolSizeInBytes))
                .build();
        DriverContext driverContext = taskContext
                .addPipelineContext(0, false, false, false)
                .addDriverContext();
        OperatorContext operatorContext = driverContext
                .addOperatorContext(0, new PlanNodeId("0"), HashBuilderOperator.class.getName());
        OperatorContext anotherOperatorContext = driverContext
                .addOperatorContext(1, new PlanNodeId("1"), "another operator");
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        PartitionedLookupSourceFactory lookupSourceFactory = new PartitionedLookupSourceFactory(
                types,
                ImmutableList.of(BIGINT),
                ImmutableList.of(BIGINT),
                1,
                false,
                new NullSafeHashCompiler(new TypeOperators()));
        try (HashBuilderOperator operator = new HashBuilderOperator(
                operatorContext,
                lookupSourceFactory,
                0,
                ImmutableList.of(0),
                ImmutableList.of(1),
                OptionalInt.empty(),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                10_000,
                new PagesIndex.TestingFactory(false),
                defaultHashArraySizeSupplier(),
                // sync memory usage to delegate memory pool more frequently
                4096)) {
            assertThat(operator.getState()).isEqualTo(CONSUMING_INPUT);

            ListenableFuture<Void> whenBuildFinishes = lookupSourceFactory.whenBuildFinishes();
            assertThat(whenBuildFinishes).isNotDone();

            for (int i = 0; i < 100; i++) {
                assertThat(operator.isBlocked()).isDone();
                assertThat(operator.needsInput()).isTrue();
                operator.addInput(somePage(types));
            }

            assertThat(operator.isFinished()).isFalse();
            assertThat(operator.getState()).isEqualTo(CONSUMING_INPUT);

            anotherOperatorContext.localUserMemoryContext().setBytes(memoryPoolSizeInBytes);

            operator.finish();

            // not enough memory to create lookup source
            assertThat(operator.getState()).isEqualTo(CONSUMING_INPUT);
            assertThat(operator.isFinished()).isFalse();
            assertThat(whenBuildFinishes).isNotDone();
            assertThat(operatorContext.isWaitingForMemory()).isNotDone();

            // still not enough memory to create lookup source
            operator.finish();
            assertThat(operator.getState()).isEqualTo(CONSUMING_INPUT);
            assertThat(operator.isFinished()).isFalse();
            assertThat(whenBuildFinishes).isNotDone();
            assertThat(operatorContext.isWaitingForMemory()).isNotDone();

            anotherOperatorContext.localUserMemoryContext().setBytes(0);

            operator.finish();

            assertThat(operator.getState()).isEqualTo(LOOKUP_SOURCE_BUILT);
            assertThat(operator.isFinished()).isFalse();
            assertThat(whenBuildFinishes).isDone();
            assertThat(operator.isBlocked()).isNotDone();

            lookupSourceFactory.destroy();
            assertThat(operator.isBlocked()).isDone();

            assertThat(operator.getState()).isEqualTo(LOOKUP_SOURCE_BUILT);

            operator.finish();

            assertThat(operator.getState()).isEqualTo(CLOSED);
            assertThat(operator.isFinished()).isTrue();
        }
        finally {
            operatorContext.destroy();
        }
    }

    @Test
    public void testEmptyPartitionDoesNotAllocatePagesIndex()
    {
        TaskContext taskContext = TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .setMemoryPoolSize(DataSize.of(1, MEGABYTE))
                .build();
        DriverContext driverContext = taskContext
                .addPipelineContext(0, false, false, false)
                .addDriverContext();
        OperatorContext operatorContext = driverContext
                .addOperatorContext(0, new PlanNodeId("0"), HashBuilderOperator.class.getName());
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        PartitionedLookupSourceFactory lookupSourceFactory = new PartitionedLookupSourceFactory(
                types,
                ImmutableList.of(BIGINT),
                ImmutableList.of(BIGINT),
                2,
                // cover outer join matched-position tracking over an empty partition
                true,
                new NullSafeHashCompiler(new TypeOperators()));
        AtomicInteger pagesIndexCreations = new AtomicInteger();
        PagesIndex.TestingFactory delegateFactory = new PagesIndex.TestingFactory(false);
        PagesIndex.Factory trackingFactory = (indexTypes, expectedPositions) -> {
            pagesIndexCreations.incrementAndGet();
            return delegateFactory.newPagesIndex(indexTypes, expectedPositions);
        };

        OperatorContext nonEmptyOperatorContext = driverContext
                .addOperatorContext(1, new PlanNodeId("1"), HashBuilderOperator.class.getName());
        try (HashBuilderOperator emptyPartition = new HashBuilderOperator(
                operatorContext,
                lookupSourceFactory,
                0,
                ImmutableList.of(0),
                ImmutableList.of(1),
                OptionalInt.empty(),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                10_000,
                trackingFactory,
                defaultHashArraySizeSupplier(),
                4096);
                HashBuilderOperator nonEmptyPartition = new HashBuilderOperator(
                        nonEmptyOperatorContext,
                        lookupSourceFactory,
                        1,
                        ImmutableList.of(0),
                        ImmutableList.of(1),
                        OptionalInt.empty(),
                        Optional.empty(),
                        OptionalInt.empty(),
                        ImmutableList.of(),
                        10_000,
                        trackingFactory,
                        defaultHashArraySizeSupplier(),
                        4096)) {
            assertThat(pagesIndexCreations.get()).isEqualTo(0);

            emptyPartition.finish();
            assertThat(emptyPartition.getState()).isEqualTo(LOOKUP_SOURCE_BUILT);
            assertThat(pagesIndexCreations.get()).isEqualTo(0);
            assertThat(operatorContext.getOperatorMemoryContext().getUserMemory()).isEqualTo(0);

            nonEmptyPartition.addInput(somePage(types, 5));
            assertThat(pagesIndexCreations.get()).isEqualTo(1);
            nonEmptyPartition.finish();
            assertThat(nonEmptyPartition.getState()).isEqualTo(LOOKUP_SOURCE_BUILT);

            ListenableFuture<LookupSource> lookupSourceFuture = lookupSourceFactory.createLookupSource();
            assertThat(lookupSourceFuture).isDone();
            try (LookupSource lookupSource = lookupSourceFuture.resultNow()) {
                assertThat(lookupSource.isEmpty()).isFalse();
                assertThat(lookupSource.getJoinPositionCount()).isEqualTo(5);
            }

            lookupSourceFactory.destroy();
            emptyPartition.finish();
            nonEmptyPartition.finish();
            assertThat(emptyPartition.isFinished()).isTrue();
            assertThat(nonEmptyPartition.isFinished()).isTrue();
        }
        finally {
            operatorContext.destroy();
            nonEmptyOperatorContext.destroy();
        }
    }

    // Outer join build reserves memory for the visited-position flags of its partition.
    @Test
    public void testOuterJoinAccountsForOuterPositionTracker()
    {
        int pageCount = 100;
        int positionsPerPage = 1024;
        long innerJoinReservation = userMemoryReservationAfterBuild(false, pageCount, positionsPerPage);
        long outerJoinReservation = userMemoryReservationAfterBuild(true, pageCount, positionsPerPage);
        assertThat(outerJoinReservation - innerJoinReservation)
                .isCloseTo(sizeOfBooleanArray(pageCount * positionsPerPage), offset(4096L));
    }

    private long userMemoryReservationAfterBuild(boolean outer, int pageCount, int positionsPerPage)
    {
        TaskContext taskContext = TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .setMemoryPoolSize(DataSize.of(64, MEGABYTE))
                .build();
        DriverContext driverContext = taskContext
                .addPipelineContext(0, false, false, false)
                .addDriverContext();
        OperatorContext operatorContext = driverContext
                .addOperatorContext(0, new PlanNodeId("0"), HashBuilderOperator.class.getName());
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        PartitionedLookupSourceFactory lookupSourceFactory = new PartitionedLookupSourceFactory(
                types,
                ImmutableList.of(BIGINT),
                ImmutableList.of(BIGINT),
                1,
                outer,
                new NullSafeHashCompiler(new TypeOperators()));
        try (HashBuilderOperator operator = new HashBuilderOperator(
                operatorContext,
                lookupSourceFactory,
                0,
                ImmutableList.of(0),
                ImmutableList.of(1),
                OptionalInt.empty(),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                10_000,
                new PagesIndex.TestingFactory(false),
                defaultHashArraySizeSupplier(),
                4096)) {
            for (int i = 0; i < pageCount; i++) {
                operator.addInput(somePage(types, positionsPerPage));
            }
            operator.finish();
            assertThat(operator.getState()).isEqualTo(LOOKUP_SOURCE_BUILT);
            long reservation = operatorContext.getOperatorMemoryContext().getUserMemory();
            lookupSourceFactory.destroy();
            operator.finish();
            return reservation;
        }
        finally {
            operatorContext.destroy();
        }
    }

    @Test
    public void testCarriedHashesFollowIndexPages()
    {
        BuildMemory carried = buildCompactedIndex(true);
        BuildMemory recomputed = buildCompactedIndex(false);
        // the index holds the carried hashes until the lookup source is built, which releases them
        assertThat(carried.indexBytes()).isGreaterThan(recomputed.indexBytes());
        assertThat(carried.lookupSourceBytes()).isEqualTo(recomputed.lookupSourceBytes());
    }

    /**
     * Builds a lookup source from an empty page and pages the index compacts under memory
     * pressure, checks that the lookup source finds every build row, and returns the memory held
     * before and after the build.
     */
    private BuildMemory buildCompactedIndex(boolean carryHashes)
    {
        long memoryPoolSizeInBytes = DataSize.of(1, MEGABYTE).toBytes();
        TaskContext taskContext = TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .setMemoryPoolSize(DataSize.ofBytes(memoryPoolSizeInBytes))
                .build();
        DriverContext driverContext = taskContext
                .addPipelineContext(0, false, false, false)
                .addDriverContext();
        OperatorContext operatorContext = driverContext
                .addOperatorContext(0, new PlanNodeId("0"), HashBuilderOperator.class.getName());
        OperatorContext anotherOperatorContext = driverContext
                .addOperatorContext(1, new PlanNodeId("1"), "another operator");
        List<Type> types = ImmutableList.of(VARCHAR);
        PartitionedLookupSourceFactory lookupSourceFactory = new PartitionedLookupSourceFactory(types, types, types, 1, false, new NullSafeHashCompiler(new TypeOperators()));
        Slice oversizedSlice = Slices.allocate(100000);
        oversizedSlice.setByte(0, 'x');
        List<Page> pages = ImmutableList.of(
                new Page(new VariableWidthBlock(1, oversizedSlice, new int[] {0, 1}, Optional.empty())),
                new Page(createStringsBlock()),
                new Page(createStringsBlock("a", "b")));

        try (HashBuilderOperator operator = new HashBuilderOperator(
                operatorContext,
                lookupSourceFactory,
                0,
                ImmutableList.of(0),
                ImmutableList.of(0),
                carryHashes ? OptionalInt.of(1) : OptionalInt.empty(),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                10_000,
                new PagesIndex.TestingFactory(false),
                defaultHashArraySizeSupplier(),
                1)) {
            // a full memory pool makes the index compact
            anotherOperatorContext.localUserMemoryContext().setBytes(memoryPoolSizeInBytes);
            for (Page page : pages) {
                operator.addInput(carryHashes ? withCarriedHashes(page) : page);
            }
            long indexBytes = operatorContext.localUserMemoryContext().getBytes();
            assertThat(indexBytes).isLessThan(oversizedSlice.length());
            anotherOperatorContext.localUserMemoryContext().setBytes(0);

            operator.finish();
            assertThat(operator.getState()).isEqualTo(LOOKUP_SOURCE_BUILT);
            Page probe = new Page(createStringsBlock("x", "a", "b", "c"));
            try (LookupSource lookupSource = lookupSourceFactory.createLookupSource().resultNow()) {
                assertThat(lookupSource.getJoinPosition(0, probe, probe)).isNotNegative();
                assertThat(lookupSource.getJoinPosition(1, probe, probe)).isNotNegative();
                assertThat(lookupSource.getJoinPosition(2, probe, probe)).isNotNegative();
                assertThat(lookupSource.getJoinPosition(3, probe, probe)).isNegative();
            }
            return new BuildMemory(indexBytes, operatorContext.localUserMemoryContext().getBytes());
        }
        finally {
            operatorContext.destroy();
        }
    }

    private record BuildMemory(long indexBytes, long lookupSourceBytes) {}

    private static Page withCarriedHashes(Page page)
    {
        // the hashes the local exchange computes to partition the build rows
        long[] hashes = new long[page.getPositionCount()];
        createChannelsHashGenerator(ImmutableList.of(VARCHAR), new int[] {0}, new NullSafeHashCompiler(new TypeOperators())).hash(page, 0, page.getPositionCount(), hashes);
        return page.appendColumn(new LongArrayBlock(hashes.length, Optional.empty(), hashes));
    }

    private static Page somePage(List<Type> types)
    {
        return somePage(types, 7);
    }

    private static Page somePage(List<Type> types, int positionCount)
    {
        int[] initialValues = new int[types.size()];
        Arrays.setAll(initialValues, i -> 100 * i);
        return createSequencePage(types, positionCount, initialValues);
    }
}
