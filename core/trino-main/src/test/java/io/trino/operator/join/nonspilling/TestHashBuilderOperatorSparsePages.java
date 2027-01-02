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
import io.airlift.units.DataSize;
import io.trino.operator.DriverContext;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorContext;
import io.trino.operator.PagesIndex;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Supplier;

import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

/**
 * Tests that the join build does not hold on to pages that retain far more memory than their data,
 * for example the few rows a selective filter keeps from a large page.
 */
@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestHashBuilderOperatorSparsePages
{
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, BIGINT);
    private static final int RETAINED_POSITIONS = 8192;
    private static final int POSITIONS = 16;
    private static final DataSize MEMORY_POOL_SIZE = DataSize.of(64, MEGABYTE);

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
    public void testSparsePagesAreCompacted()
    {
        int pageCount = 100;
        assertThat(pageCount * sparsePage().getRetainedSizeInBytes()).isGreaterThan(DataSize.of(12, MEGABYTE).toBytes());

        for (boolean eagerCompact : new boolean[] {false, true}) {
            long reservation = buildReservation(eagerCompact, DataSize.of(256, MEGABYTE), pageCount, TestHashBuilderOperatorSparsePages::sparsePage);
            assertThat(reservation).isLessThan(DataSize.of(512, KILOBYTE).toBytes());
        }
    }

    @Test
    public void testSparseDictionaryPagesAreCompacted()
    {
        int pageCount = 100;
        for (boolean uniqueIds : new boolean[] {true, false}) {
            assertThat(pageCount * dictionaryPage(uniqueIds).getRetainedSizeInBytes()).isGreaterThan(DataSize.of(12, MEGABYTE).toBytes());

            for (boolean eagerCompact : new boolean[] {false, true}) {
                long reservation = buildReservation(eagerCompact, DataSize.of(256, MEGABYTE), pageCount, () -> dictionaryPage(uniqueIds));
                assertThat(reservation).isLessThan(DataSize.of(512, KILOBYTE).toBytes());
            }
        }
    }

    // Pages that retain less than 4 KB per block more than their data are not compacted as they arrive.
    // The build compacts them when its own reservation would exceed the query memory limit.
    @Test
    public void testBuildCompactsWhenItsReservationExceedsQueryLimit()
    {
        int pageCount = 2000;
        DataSize queryMaxMemory = DataSize.of(4, MEGABYTE);
        Supplier<Page> pages = () -> createSequencePage(TYPES, 256, 0, 100).getRegion(0, POSITIONS);
        assertThat(pageCount * pages.get().getRetainedSizeInBytes()).isGreaterThan(queryMaxMemory.toBytes());

        long reservation = buildReservation(false, queryMaxMemory, pageCount, pages);

        assertThat(reservation).isLessThan(queryMaxMemory.toBytes());
    }

    // The build does not hold memory that compaction would release, so the reservation of another operator
    // does not exceed the query memory limit
    @Test
    public void testAnotherOperatorReservesMemoryAfterBuild()
    {
        for (boolean eagerCompact : new boolean[] {false, true}) {
            assertThatCode(() -> reserveInAnotherOperatorAfterBuild(eagerCompact))
                    .doesNotThrowAnyException();
        }
    }

    private void reserveInAnotherOperatorAfterBuild(boolean eagerCompact)
    {
        // 25 sparse pages retain about 3.3MB for about 7kB of data
        int pageCount = 25;
        DriverContext driverContext = TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .setQueryMaxMemory(DataSize.of(4, MEGABYTE))
                .setMemoryPoolSize(MEMORY_POOL_SIZE)
                .build()
                .addPipelineContext(0, false, false, false)
                .addDriverContext();
        OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("0"), HashBuilderOperator.class.getName());
        OperatorContext anotherOperatorContext = driverContext.addOperatorContext(1, new PlanNodeId("1"), "another operator");
        PartitionedLookupSourceFactory lookupSourceFactory = lookupSourceFactory();
        try (HashBuilderOperator operator = hashBuilderOperator(operatorContext, lookupSourceFactory, eagerCompact)) {
            for (int i = 0; i < pageCount; i++) {
                operator.addInput(sparsePage());
            }
            try {
                anotherOperatorContext.localUserMemoryContext().setBytes(DataSize.of(1, MEGABYTE).toBytes());
            }
            finally {
                anotherOperatorContext.localUserMemoryContext().setBytes(0);
                lookupSourceFactory.destroy();
            }
        }
        finally {
            anotherOperatorContext.destroy();
            operatorContext.destroy();
        }
    }

    private long buildReservation(boolean eagerCompact, DataSize queryMaxMemory, int pageCount, Supplier<Page> pages)
    {
        DriverContext driverContext = TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .setQueryMaxMemory(queryMaxMemory)
                .setMemoryPoolSize(MEMORY_POOL_SIZE)
                .build()
                .addPipelineContext(0, false, false, false)
                .addDriverContext();
        OperatorContext operatorContext = driverContext.addOperatorContext(0, new PlanNodeId("0"), HashBuilderOperator.class.getName());
        PartitionedLookupSourceFactory lookupSourceFactory = lookupSourceFactory();
        try (HashBuilderOperator operator = hashBuilderOperator(operatorContext, lookupSourceFactory, eagerCompact)) {
            for (int i = 0; i < pageCount; i++) {
                operator.addInput(pages.get());
            }
            long reservation = operatorContext.getOperatorMemoryContext().getUserMemory();
            lookupSourceFactory.destroy();
            return reservation;
        }
        finally {
            operatorContext.destroy();
        }
    }

    private static PartitionedLookupSourceFactory lookupSourceFactory()
    {
        return new PartitionedLookupSourceFactory(
                TYPES,
                ImmutableList.of(BIGINT),
                ImmutableList.of(BIGINT),
                1,
                false,
                new NullSafeHashCompiler(new TypeOperators()));
    }

    private static HashBuilderOperator hashBuilderOperator(OperatorContext operatorContext, PartitionedLookupSourceFactory lookupSourceFactory, boolean eagerCompact)
    {
        return new HashBuilderOperator(
                operatorContext,
                lookupSourceFactory,
                0,
                ImmutableList.of(0),
                ImmutableList.of(1),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                10_000,
                new PagesIndex.TestingFactory(eagerCompact),
                defaultHashArraySizeSupplier(),
                // sync memory usage to delegate memory pool more frequently
                4096);
    }

    // A dictionary block over a few entries of a large dictionary, with an ids array of exactly the position count
    private static Page dictionaryPage(boolean uniqueIds)
    {
        Page dictionary = createSequencePage(TYPES, RETAINED_POSITIONS, 0, 100);
        int[] ids = new int[POSITIONS];
        for (int i = 0; i < POSITIONS; i++) {
            ids[i] = uniqueIds ? i : i / 2;
        }
        Block[] blocks = new Block[TYPES.size()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = DictionaryBlock.create(POSITIONS, dictionary.getBlock(channel), ids);
        }
        return new Page(blocks);
    }

    // A region of a page keeps the arrays of the whole page reachable
    private static Page sparsePage()
    {
        return createSequencePage(TYPES, RETAINED_POSITIONS, 0, 100).getRegion(0, POSITIONS);
    }
}
