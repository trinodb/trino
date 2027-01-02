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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.RowPagesBuilder;
import io.trino.execution.v2.OrderByOperator.SpillPlan;
import io.trino.execution.v2.V2DriverHarness.MergedStreams;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PagesIndex;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.operator.WindowFunctionDefinition;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.window.AggregationWindowFunctionSupplier;
import io.trino.operator.window.FirstValueFunction;
import io.trino.operator.window.FrameInfo;
import io.trino.operator.window.PartitionerSupplier;
import io.trino.operator.window.ReflectionWindowFunctionSupplier;
import io.trino.operator.window.WindowPartition;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.metrics.Metric;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedRow;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.Slices.allocate;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.CompressionCodec.NONE;
import static io.trino.execution.v2.TestV2OrderByOperator.count;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.V2DriverHarness.batches;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.operator.WindowFunctionDefinition.window;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.GROUP;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.FrameExclusion.TIES;
import static io.trino.sql.planner.plan.WindowFrameType.GROUPS;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.util.Arrays.fill;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;

@Timeout(30)
final class TestV2WindowOperator
{
    private static final PlanNodeId ID = new PlanNodeId("window");
    private static final PagesIndex.Factory INDEX_FACTORY = new PagesIndex.TestingFactory(false);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final FrameInfo DEFAULT_FRAME = new FrameInfo(
            RANGE, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), NO_OTHERS);

    // A value, its partition and its order within the partition, and a payload
    private static final List<Type> SPILL_TYPES = ImmutableList.of(BIGINT, BIGINT, BIGINT, VARCHAR);
    private static final List<Type> SPILL_RESULT_TYPES = ImmutableList.of(BIGINT, BIGINT, BIGINT, VARCHAR, BIGINT, BIGINT);
    private static final List<Integer> SPILL_PARTITIONS = ImmutableList.of(1);
    private static final List<Integer> SPILL_ORDER = ImmutableList.of(2);
    private static final PageWithPositionComparator SPILL_COMPARATOR = new OrderingCompiler(new TypeOperators()).compilePageWithPositionComparator(
            ImmutableList.of(BIGINT, BIGINT),
            WindowOperator.sortKeyChannels(SPILL_PARTITIONS, SPILL_ORDER),
            WindowOperator.sortKeyOrders(SPILL_PARTITIONS, ImmutableList.of(ASC_NULLS_LAST)));
    private static final int SPILL_ROWS_PER_PAGE = 1024;
    private static final int LARGE_PARTITION_ROWS = 6000;
    // Funds a merge pass of two runs as well as a run write
    private static final long HEADROOM = DataSize.of(16, MEGABYTE).toBytes();

    private static final List<Type> PREFIX_TYPES = ImmutableList.of(BIGINT, BIGINT, BIGINT);
    private static final List<Type> PREFIX_RESULT_TYPES = ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT);
    // Grouped on the first column, and sorted on the second within each group
    private static final List<Page> PRE_SORTED_PAGES = rowPagesBuilder(PREFIX_TYPES)
            .row(2L, 10L, 1L)
            .row(2L, 10L, 5L)
            .row(2L, 15L, 2L)
            .row(2L, 15L, 9L)
            .row(1L, 20L, 3L)
            .build();
    // Grouped on the first column across and within batches
    private static final List<Page> MULTI_BATCH_PAGES = rowPagesBuilder(PREFIX_TYPES)
            .row(2L, 20L, 1L)
            .row(2L, 10L, 2L)
            .pageBreak()
            .row(2L, 20L, 3L)
            .row(1L, 10L, 4L)
            .pageBreak()
            .row(1L, 10L, 5L)
            .build();

    private final V2DriverHarness harness = V2DriverHarness.create();
    private final SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
    private final MaintenanceHeadroom headroom = new MaintenanceHeadroom(HEADROOM);

    @TempDir
    private Path spillPath;

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @Test
    void testGeneralizedFrames()
            throws Exception
    {
        // Columns: [val, part, sortKey, offset, rangeStart, rangeEnd]
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, BIGINT);
        List<Page> input = rowPagesBuilder(types)
                .row(10L, 2L, 10L, 1L, 5L, 15L)
                .row(20L, 2L, 10L, 1L, 5L, 15L)
                .row(30L, 2L, 20L, 1L, 15L, 25L)
                .pageBreak()
                .row(100L, 1L, 10L, 1L, 5L, 15L)
                .row(200L, 1L, 12L, 1L, 7L, 17L)
                .build();

        FrameInfo rowsBounded = new FrameInfo(ROWS, PRECEDING, Optional.of(3), Optional.empty(), UNBOUNDED_FOLLOWING, Optional.empty(), Optional.empty(), Optional.of(2), Optional.of(ASC_NULLS_LAST), NO_OTHERS);
        FrameInfo rangeBounded = new FrameInfo(RANGE, PRECEDING, Optional.of(4), Optional.of(2), FOLLOWING, Optional.of(5), Optional.of(2), Optional.of(2), Optional.of(ASC_NULLS_LAST), NO_OTHERS);
        FrameInfo groupsBounded = new FrameInfo(GROUPS, PRECEDING, Optional.of(3), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.of(2), Optional.of(ASC_NULLS_LAST), NO_OTHERS);
        FrameInfo excludeGroup = new FrameInfo(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), UNBOUNDED_FOLLOWING, Optional.empty(), Optional.empty(), Optional.of(2), Optional.of(ASC_NULLS_LAST), GROUP);
        FrameInfo excludeTies = new FrameInfo(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), UNBOUNDED_FOLLOWING, Optional.empty(), Optional.empty(), Optional.of(2), Optional.of(ASC_NULLS_LAST), TIES);

        // Input is pre-grouped on partition=1 (2 before 1) and pre-sorted on sortKey=2: must preserve partition arrival order.
        OperatorFactory operator = WindowOperator.createOperatorFactory(
                1,
                ID,
                types,
                ImmutableList.of(1),
                ImmutableList.of(1),
                ImmutableList.of(2),
                ImmutableList.of(ASC_NULLS_LAST),
                1,
                ImmutableList.of(
                        aggregate("sum", BIGINT, rowsBounded),
                        aggregate("sum", BIGINT, rangeBounded),
                        aggregate("sum", BIGINT, groupsBounded),
                        aggregate("sum", BIGINT, excludeGroup),
                        aggregate("sum", BIGINT, excludeTies)),
                INDEX_FACTORY,
                Optional.empty());
        List<Type> resultTypes = ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, BIGINT);
        assertSameDataInOrder(
                resultTypes,
                run(input, operator),
                rowPagesBuilder(resultTypes)
                        .row(10L, 2L, 10L, 1L, 5L, 15L, 60L, 30L, 30L, 30L, 40L)
                        .row(20L, 2L, 10L, 1L, 5L, 15L, 60L, 30L, 30L, 30L, 50L)
                        .row(30L, 2L, 20L, 1L, 15L, 25L, 50L, 30L, 60L, 30L, 60L)
                        .row(100L, 1L, 10L, 1L, 5L, 15L, 300L, 300L, 100L, 200L, 300L)
                        .row(200L, 1L, 12L, 1L, 7L, 17L, 300L, 300L, 300L, 100L, 300L)
                        .build());
    }

    @Test
    void testVaryingGroupsOffset()
            throws Exception
    {
        // Columns: [partition, sortKey, offset], where every other bound moves back
        int rows = 1000;
        FrameInfo frame = new FrameInfo(GROUPS, PRECEDING, Optional.of(2), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.of(1), Optional.of(ASC_NULLS_LAST), NO_OTHERS);
        OperatorFactory operator = WindowOperator.createOperatorFactory(
                1,
                ID,
                PREFIX_TYPES,
                ImmutableList.of(0),
                ImmutableList.of(),
                ImmutableList.of(1),
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                ImmutableList.of(aggregate("sum", BIGINT, frame)),
                INDEX_FACTORY,
                Optional.empty());
        RowPagesBuilder input = rowPagesBuilder(PREFIX_TYPES);
        RowPagesBuilder expected = rowPagesBuilder(PREFIX_RESULT_TYPES);
        for (long partition = 0; partition < 3; partition++) {
            for (long row = 0; row < rows; row++) {
                long offset = row % 2 == 0 ? 0 : rows / 2;
                input.row(partition, row, offset);
                long first = Math.max(0, row - offset);
                // the sum of the first column
                expected.row(partition, row, offset, partition * (row - first + 1));
            }
        }
        assertSameDataInOrder(PREFIX_RESULT_TYPES, run(input.build(), operator), expected.build());
        harness.assertReservation(0);
    }

    @Test
    void testGlobalUnorderedWindow()
            throws Exception
    {
        // Global unordered OVER () skips sort (no partition or sort keys) and preserves arrival order.
        OperatorFactory globalUnordered = WindowOperator.createOperatorFactory(
                2,
                ID,
                ImmutableList.of(BIGINT),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                0,
                ImmutableList.of(aggregate("sum", BIGINT, DEFAULT_FRAME)),
                INDEX_FACTORY,
                Optional.empty());
        List<Type> globalTypes = ImmutableList.of(BIGINT, BIGINT);
        assertSameDataInOrder(
                globalTypes,
                run(rowPagesBuilder(ImmutableList.of(BIGINT)).row(30L).row(10L).row(20L).build(), globalUnordered),
                rowPagesBuilder(globalTypes).row(30L, 60L).row(10L, 60L).row(20L, 60L).build());
    }

    @Test
    void testPartialPreSortedPrefix()
            throws Exception
    {
        // Partial pre-sorted prefix sorts only the remaining sort key within each presorted group.
        OperatorFactory partialPrefix = WindowOperator.createOperatorFactory(
                3,
                ID,
                PREFIX_TYPES,
                ImmutableList.of(0),
                ImmutableList.of(0),
                ImmutableList.of(1, 2),
                ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_LAST),
                1,
                ImmutableList.of(aggregate("sum", BIGINT, new FrameInfo(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.of(1), Optional.of(ASC_NULLS_LAST), NO_OTHERS))),
                INDEX_FACTORY,
                Optional.empty());
        // Two presorted sortKey values (10 then 15) inside partition 2 ensure the prefix is respected.
        List<Page> prefixExpected = rowPagesBuilder(PREFIX_RESULT_TYPES)
                .row(2L, 10L, 5L, 2L)
                .row(2L, 10L, 1L, 4L)
                .row(2L, 15L, 9L, 6L)
                .row(2L, 15L, 2L, 8L)
                .row(1L, 20L, 3L, 1L)
                .build();
        assertSameDataInOrder(PREFIX_RESULT_TYPES, run(PRE_SORTED_PAGES, partialPrefix), prefixExpected);
    }

    @Test
    void testPartialPreGrouping()
            throws Exception
    {
        List<Page> multiBatchExpected = rowPagesBuilder(PREFIX_RESULT_TYPES)
                .row(2L, 10L, 2L, 2L)
                .row(2L, 20L, 1L, 2L)
                .row(2L, 20L, 3L, 4L)
                .row(1L, 10L, 4L, 1L)
                .row(1L, 10L, 5L, 2L)
                .build();
        assertSameDataInOrder(PREFIX_RESULT_TYPES, run(MULTI_BATCH_PAGES, partialPreGroupedSum()), multiBatchExpected);
        List<Page> borrowedOut = new ArrayList<>();
        harness.submit(
                source(_ -> output -> {
                    for (Page page : MULTI_BATCH_PAGES) {
                        output.emitFinal(fromPage(page));
                    }
                }),
                ImmutableList.of(partialPreGroupedSum()),
                sink(2, _ -> collectPages(borrowedOut))).awaitSuccess();
        assertSameDataInOrder(PREFIX_RESULT_TYPES, borrowedOut, multiBatchExpected);
    }

    @Test
    void testMetrics()
            throws Exception
    {
        // The first column is pre-grouped, so each of its two values gets its own index
        DriverContext driver = harness.task().addPipelineContext(0, true, true, false).addDriverContext();
        harness.submit(driver, values(MULTI_BATCH_PAGES), ImmutableList.of(partialPreGroupedSum()), collect(2, new ArrayList<>()), Optional.empty()).awaitSuccess();

        Map<String, Metric<?>> metrics = driver.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(((TDigestHistogram) metrics.get("Index size distribution (bytes)")).getTotal()).isEqualTo(2);
        assertDistribution(metrics, "Index rows distribution", 2, 2, 3);
        assertDistribution(metrics, "Indexes per driver distribution", 1, 2, 2);
        assertDistribution(metrics, "Partition rows distribution", 3, 1, 2);
    }

    private static void assertDistribution(Map<String, Metric<?>> metrics, String name, long count, double min, double max)
    {
        TDigestHistogram distribution = (TDigestHistogram) metrics.get(name);
        assertThat(distribution.getTotal()).isEqualTo(count);
        assertThat(distribution.getMin()).isEqualTo(min);
        assertThat(distribution.getMax()).isEqualTo(max);
    }

    @Test
    void testStopDuringPreGroupedFlush()
            throws Exception
    {
        // Downstream stop during a mid-input pre-grouped flush stops before the third page and frees inputCopy.
        List<Page> stoppedOut = new ArrayList<>();
        int[] emittedPages = {0};
        harness.submit(
                source(_ -> output -> {
                    for (Page page : MULTI_BATCH_PAGES) {
                        emittedPages[0]++;
                        if (!output.emitFinal(fromPage(page))) {
                            return;
                        }
                    }
                }),
                ImmutableList.of(partialPreGroupedSum()),
                sink(2, _ -> batch -> {
                    collectPages(stoppedOut).emit(batch);
                    return false;
                })).awaitSuccess();
        assertThat(emittedPages[0]).isEqualTo(2);
        assertSameDataInOrder(
                PREFIX_RESULT_TYPES,
                stoppedOut,
                rowPagesBuilder(PREFIX_RESULT_TYPES).row(2L, 10L, 2L, 2L).row(2L, 20L, 1L, 2L).row(2L, 20L, 3L, 4L).build());
    }

    @Test
    void testCustomPartitioner()
            throws Exception
    {
        // Custom PartitionerSupplier with projected outputChannels, measureTypes, and per-partition memory.
        PartitionerSupplier customPartitioner = _ -> (pagesIndex, partitionStart, partitionEnd, outputChannels, _, _, _, _, partitionMemory) -> {
            partitionMemory.newLocalMemoryContext("custom").setBytes(1024);
            return new WindowPartition()
            {
                private int current = partitionStart;

                @Override
                public boolean hasNext()
                {
                    return current < partitionEnd;
                }

                @Override
                public void processNextRows(PageBuilder pageBuilder, int maxRows)
                {
                    pageBuilder.declarePosition();
                    pagesIndex.appendTo(outputChannels[0], current, pageBuilder.getBlockBuilder(0));
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(1), partitionEnd - partitionStart);
                    current++;
                }
            };
        };
        OperatorFactory custom = WindowOperator.createOperatorFactory(
                4,
                ID,
                PREFIX_TYPES,
                ImmutableList.of(0),
                ImmutableList.of(0),
                ImmutableList.of(0),
                ImmutableList.of(),
                ImmutableList.of(),
                0,
                ImmutableList.of(),
                ImmutableList.of(BIGINT),
                customPartitioner,
                INDEX_FACTORY,
                Optional.empty());
        assertSameDataInOrder(
                ImmutableList.of(BIGINT, BIGINT),
                run(PRE_SORTED_PAGES, custom),
                rowPagesBuilder(BIGINT, BIGINT).row(2L, 4L).row(2L, 4L).row(2L, 4L).row(2L, 4L).row(1L, 1L).build());
    }

    @Test
    void testGlobalRankRequiresOneReader()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT);
        var input = rowPagesBuilder(types).row(3L).row(1L).pageBreak().row(1L).row(2L).build();
        var window = globalRank(1, types, 0);
        var exchange = exchange(SINGLE_DISTRIBUTION, ImmutableList.of(), ImmutableList.of());
        assertThat(exchange.getBufferCount()).isOne();
        var producers = harness.pipeline(true, false);
        try (var writer = LocalExchangeEndpoints.sink(1, ID, exchange, identity())) {
            for (Page page : input) {
                var source = values(ImmutableList.of(page));
                TestingExchangeDriver.submit(harness.scheduler(), producers.addDriverContext(), source, writer, source::close).awaitSuccess();
            }
        }
        List<Page> gathered = new ArrayList<>();
        harness.submit(LocalExchangeEndpoints.source(0, ID, exchange), ImmutableList.of(window), sink(2, _ -> collectPages(gathered))).awaitSuccess();
        List<Type> resultTypes = ImmutableList.of(BIGINT, BIGINT);
        assertSameDataInOrder(resultTypes, gathered, rowPagesBuilder(resultTypes).row(1L, 1L).row(1L, 1L).row(2L, 3L).row(3L, 4L).build());

        // Independent readers preserve all four rows but give 2 and 3 the same rank.
        List<Page> split = new ArrayList<>();
        for (Page page : input) {
            split.addAll(run(ImmutableList.of(page), window));
        }
        assertSameDataInOrder(resultTypes, split, rowPagesBuilder(resultTypes).row(1L, 1L).row(3L, 2L).row(1L, 1L).row(2L, 2L).build());
    }

    private LocalExchange exchange(PartitioningHandle partitioning, List<Integer> channels, List<Type> types)
    {
        var hash = new NullSafeHashCompiler(new TypeOperators());
        return new LocalExchange(
                new PartitionFunctionProvider(hash, _ -> {
                    throw new AssertionError("Unexpected connector partitioning");
                }),
                harness.task().getSession(),
                4,
                partitioning,
                OptionalInt.empty(),
                channels,
                types,
                DataSize.of(1, MEGABYTE),
                harness.task().aggregateUserMemoryContext(),
                hash,
                DataSize.of(32, MEGABYTE),
                () -> harness.task().getMemoryReservation().toBytes());
    }

    @Test
    void testOneReaderPerPartition()
            throws Exception
    {
        var exchange = exchange(FIXED_HASH_DISTRIBUTION, ImmutableList.of(1), ImmutableList.of(BIGINT));
        List<Type> types = ImmutableList.of(BIGINT, BIGINT);
        var input = rowPagesBuilder(types);
        // Every page carries a different subtotal for the same 128 keys.
        for (int subtotal : ImmutableList.of(10, 20, 30)) {
            for (int key = 0; key < 128; key++) {
                input.row(key + subtotal, key);
            }
            input.pageBreak();
        }

        var source = values(input.build());
        var writer = LocalExchangeEndpoints.sink(1, ID, exchange, identity());
        var producer = harness.pipeline(true, false).addDriverContext();
        TestingExchangeDriver.submit(harness.scheduler(), producer, source, writer, () -> {
            source.close();
            writer.close();
        }).awaitSuccess();

        var window = aggregates(types);
        var pipeline = harness.pipeline(false, true);
        Map<Long, Integer> owners = new HashMap<>();
        int rows = 0;
        try (var reader = LocalExchangeEndpoints.source(0, ID, exchange)) {
            for (int driver = 0; driver < 4; driver++) {
                List<Page> output = new ArrayList<>();
                var sink = sink(2, _ -> collectPages(output));
                TestingExchangeDriver.submit(harness.scheduler(), pipeline.addDriverContext(), reader, ImmutableList.of(window), sink, sink::close).awaitSuccess();
                assertThat(output).isNotEmpty();
                for (Page page : output) {
                    for (int position = 0; position < page.getPositionCount(); position++) {
                        long key = BIGINT.getLong(page.getBlock(1), position);
                        owners.putIfAbsent(key, driver);
                        assertThat(owners.get(key)).isEqualTo(driver);
                        assertThat(BIGINT.getLong(page.getBlock(2), position)).isEqualTo(3 * key + 60);
                        assertThat(DOUBLE.getDouble(page.getBlock(3), position)).isEqualTo(key + 20);
                        rows++;
                    }
                }
            }
        }
        assertThat(owners).hasSize(128);
        assertThat(rows).isEqualTo(384);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPartitionSpansOutputPages(boolean stop)
            throws Exception
    {
        // The second page of input sorts first. The one partition must
        // continue across output pages without restarting its rank.
        var key = RunLengthEncodedBlock.create(VARCHAR, allocate(2048), 512);
        var input = ImmutableList.of(
                new Page(createLongSequenceBlock(512, 1024), key),
                new Page(createLongSequenceBlock(0, 512), key));
        List<Page> output = new ArrayList<>();
        var window = rank(ImmutableList.of(BIGINT, VARCHAR), ImmutableList.of(1), ASC_NULLS_LAST);
        harness.submit(input, ImmutableList.of(window), _ -> batch -> {
            output.add(requireNonNull(batch.stablePage()));
            return !stop;
        }).awaitSuccess();
        int rows = 0;
        for (Page page : output) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                assertThat(BIGINT.getLong(page.getBlock(0), position)).isEqualTo(rows);
                assertThat(BIGINT.getLong(page.getBlock(2), position)).isEqualTo(rows + 1);
                rows++;
            }
        }
        if (stop) {
            assertThat(output).hasSize(1);
            assertThat(rows).isBetween(1, 1023);
        }
        else {
            assertThat(output.size()).isGreaterThan(1);
            assertThat(rows).isEqualTo(1024);
        }
    }

    private enum Outcome
    {
        CANCEL_INDEX,
        CANCEL_RESULT,
        CANCEL_OUTPUT,
        FAIL_OUTPUT,
        RESUME,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testMemoryDuringIndexAndLastPage(Outcome outcome)
            throws Exception
    {
        assertWindowMemory(ImmutableList.of(1), outcome);
    }

    @ParameterizedTest
    @EnumSource(value = Outcome.class, names = {"CANCEL_OUTPUT", "RESUME"})
    void testGlobalRankBlockedOutput(Outcome outcome)
            throws Exception
    {
        assertWindowMemory(ImmutableList.of(), outcome);
    }

    private void assertWindowMemory(List<Integer> partitions, Outcome outcome)
            throws Exception
    {
        int positions = 256;
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        var keys = createLongSequenceBlock(0, 4096).getRegion(1, positions);
        var payload = allocate(512);
        Page input = new Page(keys, RunLengthEncodedBlock.create(VARCHAR, payload, positions));
        PagesIndex reference = INDEX_FACTORY.newPagesIndex(types, 10_000);
        // Only the slack-heavy key region is compacted; compact RLE columns stay uncopied.
        reference.addPage(new Page(keys.copyRegion(0, positions), input.getBlock(1)));
        long indexBytes = reference.getEstimatedSize().toBytes();
        reference.clear();

        // Materializing the repeated value makes the result larger than
        // the input. Both pressure points can be reached independently.
        List<Type> resultTypes = ImmutableList.of(BIGINT, VARCHAR, BIGINT);
        var builder = new PageBuilder(resultTypes);
        for (int row = 1; row <= positions; row++) {
            builder.declarePosition();
            BIGINT.writeLong(builder.getBlockBuilder(0), row);
            VARCHAR.writeSlice(builder.getBlockBuilder(1), payload);
            BIGINT.writeLong(builder.getBlockBuilder(2), row);
        }
        Page expected = builder.build();
        builder.reset();
        long inputBytes = input.getRetainedSizeInBytes();
        long resultBytes = indexBytes + builder.getRetainedSizeInBytes() + expected.getRetainedSizeInBytes();
        assertThat(resultBytes).isGreaterThan(indexBytes + inputBytes);

        boolean growing = outcome == Outcome.CANCEL_INDEX;
        long blockedBytes = growing ? indexBytes + inputBytes : resultBytes;
        LifetimeScenario.Outcome scenarioOutcome = switch (outcome) {
            case CANCEL_INDEX, CANCEL_RESULT -> LifetimeScenario.Outcome.CANCEL_MEMORY;
            case CANCEL_OUTPUT -> LifetimeScenario.Outcome.CANCEL_OUTPUT;
            case FAIL_OUTPUT -> LifetimeScenario.Outcome.FAIL;
            case RESUME -> LifetimeScenario.Outcome.FINISH;
        };
        LifetimeScenario.of(harness, rank(types, partitions, ASC_NULLS_LAST))
                .input(ImmutableList.of(input))
                .pressure(blockedBytes)
                .at(MEMORY, blocked -> {
                    var operators = blocked.driver().driver().getV2Accounting().operators();
                    assertThat(input.getBlock(0)).isSameAs(keys);
                    assertThat(blocked.sink().pending()).isNull();
                    assertThat(blocked.driver().operatorBytes(0)).isEqualTo(growing ? inputBytes : 0);
                    assertThat(blocked.driver().operatorBytes(1)).isEqualTo(growing ? indexBytes : resultBytes);
                    assertThat(operators.get(1).outputPositions()).isZero();
                    assertThat(blocked.driver().driver().getMemoryUsage()).isEqualTo(blockedBytes);
                    assertThat(harness.memoryPool().getFreeBytes()).isZero();
                })
                .at(OUTPUT, blocked -> harness.runPeer(() -> {
                    Page page = blocked.sink().pending();
                    assertPageEquals(resultTypes, page, expected);
                    assertThat(((LongArrayBlock) page.getBlock(0)).getRawValues()).isNotSameAs(((LongArrayBlock) keys).getRawValues());
                    assertThat(blocked.driver().emittingOperatorBytes(1)).isEqualTo(expected.getRetainedSizeInBytes());
                    assertThat(blocked.driver().operatorBytes(1)).isEqualTo(resultBytes);
                    harness.assertReservation(resultBytes);
                }))
                .run(scenarioOutcome);
    }

    @ParameterizedTest
    @EnumSource(value = Outcome.class, names = {"CANCEL_RESULT", "RESUME"})
    void testFirstValueJumpTableMemoryPressure(Outcome outcome)
            throws Exception
    {
        int pageRows = 512;
        int pageCount = 16;
        int positions = pageRows * pageCount;
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT);
        ImmutableList.Builder<Page> inputPages = ImmutableList.builder();
        PagesIndex reference = INDEX_FACTORY.newPagesIndex(types, 10_000);
        for (int pageIndex = 0; pageIndex < pageCount; pageIndex++) {
            int baseRow = pageIndex * pageRows;
            Long[] nullableValues = new Long[pageRows];
            if (pageIndex == 0) {
                nullableValues[0] = 77L;
            }
            int[] backwardOffsets = new int[pageRows];
            for (int i = 0; i < pageRows; i++) {
                int row = baseRow + i;
                backwardOffsets[i] = row >= 2 ? row : 0;
            }
            Page page = new Page(
                    createLongSequenceBlock(baseRow, baseRow + pageRows).copyRegion(0, pageRows),
                    createLongsBlock(Arrays.asList(nullableValues)).copyRegion(0, pageRows),
                    createLongsBlock(backwardOffsets).copyRegion(0, pageRows));
            inputPages.add(page);
            reference.addPage(page);
        }
        List<Page> input = inputPages.build();
        long indexBytes = reference.getEstimatedSize().toBytes();
        reference.clear();
        long jumpTableBytes = sizeOfIntArray(positions);
        // Ensure indexing completes without blocking so pressure triggers specifically on jump table allocation.
        assertThat(jumpTableBytes).isGreaterThan(input.getLast().getRetainedSizeInBytes());

        FrameInfo dynamicPrecedingFrame = new FrameInfo(
                ROWS,
                PRECEDING,
                Optional.of(2),
                Optional.empty(),
                CURRENT_ROW,
                Optional.empty(),
                Optional.empty(),
                Optional.of(0),
                Optional.of(ASC_NULLS_LAST),
                NO_OTHERS);
        WindowFunctionDefinition firstValue = window(
                new ReflectionWindowFunctionSupplier(1, FirstValueFunction.class),
                BIGINT,
                dynamicPrecedingFrame,
                true,
                ImmutableList.of(),
                1);
        OperatorFactory window = WindowOperator.createOperatorFactory(
                1,
                ID,
                types,
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST),
                1,
                ImmutableList.of(firstValue),
                INDEX_FACTORY,
                Optional.empty());

        long blockedBytes = indexBytes + jumpTableBytes;
        LifetimeScenario.Outcome scenarioOutcome = outcome == Outcome.CANCEL_RESULT
                ? LifetimeScenario.Outcome.CANCEL_MEMORY
                : LifetimeScenario.Outcome.FINISH;
        LifetimeScenario.of(harness, window)
                .input(input)
                .pressure(blockedBytes)
                .at(MEMORY, blocked -> {
                    assertThat(blocked.sink().pending()).isNull();
                    assertThat(blocked.driver().operatorBytes(0)).isZero();
                    assertThat(blocked.driver().operatorBytes(1)).isEqualTo(blockedBytes);
                    assertThat(blocked.driver().driver().getV2Accounting().memoryLease().peakSlotBytes("FirstValueFunction")).isEqualTo(jumpTableBytes);
                    assertThat(harness.memoryPool().getFreeBytes()).isZero();
                })
                .at(OUTPUT, blocked -> harness.runPeer(() -> {
                    Page page = blocked.sink().pending();
                    assertThat(page.getPositionCount()).isEqualTo(positions);
                    assertThat(BIGINT.getLong(page.getBlock(3), 0)).isEqualTo(77L);
                    assertThat(page.getBlock(3).isNull(1)).isTrue();
                    assertThat(BIGINT.getLong(page.getBlock(3), 2)).isEqualTo(77L);
                    assertThat(BIGINT.getLong(page.getBlock(3), positions - 1)).isEqualTo(77L);
                }))
                .run(scenarioOutcome);
    }

    @Test
    void testFirstValueJumpTableEarlyStopReleasesMemory()
            throws Exception
    {
        int positions = 8_192;
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR, BIGINT, BIGINT);
        List<String> nullableStrings = new ArrayList<>(Collections.nCopies(positions, null));
        nullableStrings.set(0, "x".repeat(512));
        int[] backwardOffsets = new int[positions];
        for (int row = 2; row < positions; row++) {
            backwardOffsets[row] = row;
        }
        // A second group flushes the first during emit, before the driver closes the operator.
        int[] groups = new int[positions];
        groups[positions - 1] = 1;
        Page input = new Page(
                createLongSequenceBlock(0, positions),
                createStringsBlock(nullableStrings),
                createLongsBlock(backwardOffsets),
                createLongsBlock(groups));

        FrameInfo dynamicPrecedingFrame = new FrameInfo(
                ROWS,
                PRECEDING,
                Optional.of(2),
                Optional.empty(),
                CURRENT_ROW,
                Optional.empty(),
                Optional.empty(),
                Optional.of(0),
                Optional.of(ASC_NULLS_LAST),
                NO_OTHERS);
        WindowFunctionDefinition firstValue = window(
                new ReflectionWindowFunctionSupplier(1, FirstValueFunction.class),
                VARCHAR,
                dynamicPrecedingFrame,
                true,
                ImmutableList.of(),
                1);
        OperatorFactory window = WindowOperator.createOperatorFactory(
                1,
                ID,
                types,
                ImmutableList.of(3),
                ImmutableList.of(3),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST),
                1,
                ImmutableList.of(firstValue),
                INDEX_FACTORY,
                Optional.empty());

        List<Page> emitted = new ArrayList<>();
        harness.submit(
                source(context -> output -> {
                    assertThat(output.emitFinal(fromPage(input))).isFalse();
                    var accounting = context.driverContext().getV2Accounting();
                    assertThat(accounting.operators().get(1).operatorMemory().usedBytesOpaque()).isZero();
                }),
                ImmutableList.of(window),
                sink(2, context -> batch -> {
                    assertThat(context.driverContext().getV2Accounting().memoryLease().peakSlotBytes("FirstValueFunction")).isEqualTo(sizeOfIntArray(positions - 1));
                    emitted.add(requireNonNull(batch.stablePage()));
                    return false;
                })).awaitSuccess();
        assertThat(emitted).hasSize(1);
        assertThat(emitted.getFirst().getPositionCount()).isLessThan(positions);
        assertThat(harness.task().getMemoryReservation().toBytes()).isZero();
        assertThat(harness.memoryPool().getReservedBytes()).isZero();
    }

    @Test
    void testBatchInputDetachesOnceAndChargesSharedLeavesOnce()
            throws Exception
    {
        RowType rowType = RowType.anonymous(ImmutableList.of(BIGINT, BIGINT));
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, rowType);
        AtomicReference<PagesIndex> captured = new AtomicReference<>();
        PagesIndex.Factory capturingFactory = (indexTypes, expectedPositions) -> {
            PagesIndex pagesIndex = INDEX_FACTORY.newPagesIndex(indexTypes, expectedPositions);
            captured.set(pagesIndex);
            return pagesIndex;
        };
        OperatorFactory window = WindowOperator.createOperatorFactory(
                1,
                ID,
                types,
                ImmutableList.of(1),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                0,
                ImmutableList.of(aggregate("sum", BIGINT, DEFAULT_FRAME)),
                capturingFactory,
                Optional.empty());

        int rows = 1024;
        long[] values = IntStream.range(0, rows).mapToLong(i -> i + 1L).toArray();
        long[] partitions = IntStream.range(0, rows).mapToLong(i -> i % 4L).toArray();
        Block valueBlock = new LongArrayBlock(rows, Optional.empty(), values);
        Block partitionBlock = new LongArrayBlock(rows, Optional.empty(), partitions);
        AtomicReference<Long> chargedAfterEmit = new AtomicReference<>();
        AtomicReference<Long> rawIndexAfterEmit = new AtomicReference<>();
        AtomicReference<Boolean> leavesSharedInIndex = new AtomicReference<>();

        var source = new EndpointFactory<Source>(0, ID, "batch", context -> output -> {
            assertThat(output.demand()).isEqualTo(Long.MAX_VALUE);
            Batch batch = Batch.source(rows, 2, _ -> false, channel -> channel == 0 ? valueBlock : partitionBlock);
            try {
                // Expose [value, partition, ROW(value, partition)] so both leaves alias inside the row.
                output.emitFinal(batch.project(2, new int[] {0, 1, 2}, new Batch.Column[] {Batch.projectRow(0, 1)}));
            }
            finally {
                batch.release();
            }
            fill(values, -1L);
            fill(partitions, -2L);
            PagesIndex pagesIndex = captured.get();
            chargedAfterEmit.set(context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
            rawIndexAfterEmit.set(pagesIndex.getEstimatedSize().toBytes());
            RowBlock storedRow = (RowBlock) pagesIndex.getChannel(2).getFirst();
            leavesSharedInIndex.set(storedRow.getFieldBlock(0) == pagesIndex.getChannel(0).getFirst()
                    && storedRow.getFieldBlock(1) == pagesIndex.getChannel(1).getFirst());
        });
        List<Page> results = new ArrayList<>();
        harness.submit(source, ImmutableList.of(window), collect(2, results)).awaitSuccess();

        assertThat(leavesSharedInIndex).hasValue(true);
        long sharedBytes = valueBlock.getRetainedSizeInBytes() + partitionBlock.getRetainedSizeInBytes();
        assertThat(chargedAfterEmit.get()).isEqualTo(rawIndexAfterEmit.get() - sharedBytes);

        // Each partition p in 0..3 has 256 values (p+1, p+5, ..., p+1021).
        long[] expectedSums = new long[4];
        for (int i = 0; i < rows; i++) {
            expectedSums[i % 4] += i + 1L;
        }
        int totalRows = 0;
        for (Page page : results) {
            RowBlock rowBlock = (RowBlock) page.getBlock(2);
            for (int i = 0; i < page.getPositionCount(); i++) {
                long value = BIGINT.getLong(page.getBlock(0), i);
                long partition = BIGINT.getLong(page.getBlock(1), i);
                assertThat(partition).isBetween(0L, 3L);
                assertThat(BIGINT.getLong(rowBlock.getFieldBlock(0), i)).isEqualTo(value);
                assertThat(BIGINT.getLong(rowBlock.getFieldBlock(1), i)).isEqualTo(partition);
                assertThat(BIGINT.getLong(page.getBlock(3), i)).isEqualTo(expectedSums[(int) partition]);
                totalRows++;
            }
        }
        assertThat(totalRows).isEqualTo(rows);
    }

    @Test
    void testStableCompactPageRetainedWithoutCopying()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        AtomicReference<PagesIndex> captured = new AtomicReference<>();
        PagesIndex.Factory capturingFactory = (indexTypes, expectedPositions) -> {
            PagesIndex pagesIndex = INDEX_FACTORY.newPagesIndex(indexTypes, expectedPositions);
            captured.set(pagesIndex);
            return pagesIndex;
        };
        OperatorFactory window = rank(1, types, ImmutableList.of(1), 0, ASC_NULLS_LAST, capturingFactory);

        int rows = 256;
        Block keys = createLongSequenceBlock(0, rows);
        Block dictionary = createStringsBlock("alpha".repeat(16), "beta".repeat(16), "gamma".repeat(16), "delta".repeat(16));
        Block payload = DictionaryBlock.create(rows, dictionary, IntStream.range(0, rows).map(i -> i % 4).toArray());
        Page page = new Page(keys, payload);
        AtomicReference<Boolean> retainedDirectly = new AtomicReference<>();

        var source = new EndpointFactory<Source>(0, ID, "values", context -> output -> {
            assertThat(context.emitOwned(output, page)).isTrue();
            PagesIndex pagesIndex = captured.get();
            retainedDirectly.set(pagesIndex.getChannel(0).getFirst() == keys && pagesIndex.getChannel(1).getFirst() == payload);
        });
        List<Page> results = new ArrayList<>();
        harness.submit(source, ImmutableList.of(window), collect(2, results)).awaitSuccess();

        assertThat(retainedDirectly).hasValue(true);
        assertThat(results.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(rows);
    }

    @Test
    void testSpillUnderTightBudgetMergesInPasses()
            throws Exception
    {
        // The budget holds about a third of the input, so most partitions with a few rows, and every
        // peer group of the large partition, land in several runs. A fan-in of two merges the runs pairwise.
        List<Page> input = partitionedRows(22_000);
        TaskContext budgeted = harness.budgetedTask(DataSize.of(7680, KILOBYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> output = new ArrayList<>();
        harness.submit(spilling, values(input), ImmutableList.of(spillingWindow(2)), collect(2, output), Optional.empty()).awaitSuccess();

        assertEqualsIgnoreOrder(rows(output), rows(inMemory(input)));
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        // At least two passes merge runs into runs before the final merge reads what remains.
        assertThat(count(metrics, "Spill merge passes")).isGreaterThanOrEqualTo(3);
        assertThat(count(metrics, "Spill runs written")).isGreaterThan(count(metrics, "Spill merge passes"));
        // Each partition counts once, even one that a batch of merged partitions carries over to the next
        assertDistribution(metrics, "Partition rows distribution", 22_001, 1, LARGE_PARTITION_ROWS);
        assertThat(count(metrics, "Spill reclaims")).isZero();
        assertSpillReleased(budgeted);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testDrainWithinShare(boolean withinShare)
            throws Exception
    {
        // The input fits the budget without spilling. Nothing can reclaim the index while it drains, so it
        // drains in memory only when it fits the driver's share next to its output. Otherwise, though the
        // budget holds it, it becomes one run, which funds the final merge and room to evaluate partitions.
        List<Page> input = partitionedRows(5_500);
        PagesIndex reference = INDEX_FACTORY.newPagesIndex(SPILL_TYPES, 10_000);
        input.forEach(reference::addPage);
        long indexBytes = reference.getEstimatedSize().toBytes();
        reference.clear();
        assertThat(indexBytes).isBetween(DataSize.of(6, MEGABYTE).toBytes(), DataSize.of(8, MEGABYTE).toBytes());
        long drainBytes = indexBytes + 2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
        // A lone driver's share is half the budget.
        long budget = withinShare ? 2 * drainBytes : drainBytes + DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
        TaskContext budgeted = harness.budgetedTask(DataSize.ofBytes(budget), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> output = new ArrayList<>();
        harness.submit(spilling, values(input), ImmutableList.of(spillingWindow(2)), collect(2, output), Optional.empty()).awaitSuccess();

        assertEqualsIgnoreOrder(rows(output), rows(inMemory(input)));
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(count(metrics, "Spill runs written")).isEqualTo(withinShare ? 0 : 1);
        assertSpillReleased(budgeted);
    }

    @Test
    void testBudgetShrinkEvacuatesAndGrowthResumes()
            throws Exception
    {
        TaskContext budgeted = harness.budgetedTask(DataSize.of(32, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DynamicQueryBudget budget = budgeted.getQueryContext().getDynamicQueryBudget().orElseThrow();
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> input = partitionedRows(4_000);
        int half = input.size() / 2;
        SettableFuture<Void> rest = SettableFuture.create();
        var source = V2DriverHarness.source(context -> output -> {
            for (Page page : input.subList(0, half)) {
                output.emitPage(page);
            }
            context.await(rest, SOURCE);
            for (Page page : input.subList(half, input.size())) {
                output.emitPage(page);
            }
        });
        List<Page> output = new ArrayList<>();
        TestingExchangeDriver running = harness.submit(spilling, source, ImmutableList.of(spillingWindow(2)), collect(2, output), Optional.empty());

        running.assertBlocked(SOURCE);
        assertThat(budget.usedBytes()).isPositive();
        // Evacuate the query: the parked driver writes its index to a run and gives the memory back.
        budget.setBudget(0, EVACUATION);
        assertEventually(() -> {
            assertThat(budget.usedBytes()).isZero();
            assertThat(listFiles(spillPath)).hasSize(1);
        });
        running.assertBlocked(SOURCE);

        // The rest of the input stays in memory and merges with the run.
        budget.setBudget(DataSize.of(32, MEGABYTE).toBytes(), ROUTINE);
        rest.set(null);
        running.awaitSuccess();

        assertEqualsIgnoreOrder(rows(output), rows(inMemory(input)));
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(count(metrics, "Spill reclaims")).isEqualTo(1);
        assertThat(count(metrics, "Spill evacuations")).isEqualTo(1);
        assertThat(count(metrics, "Spill runs written")).isEqualTo(1);
        assertSpillReleased(budgeted);
    }

    private enum Ending
    {
        CANCEL,
        FAIL,
        STOP,
    }

    @ParameterizedTest
    @EnumSource(Ending.class)
    void testEndDuringSpilledFinalMerge(Ending ending)
            throws Exception
    {
        TaskContext budgeted = harness.budgetedTask(DataSize.of(7680, KILOBYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        RuntimeException failure = new RuntimeException("Failed downstream");
        AtomicInteger batches = new AtomicInteger();
        TestingExchangeDriver running = harness.submit(spilling, values(partitionedRows(22_000)), ImmutableList.of(spillingWindow(2)), sink(2, context -> _ -> {
            batches.incrementAndGet();
            assertThat(spillSpace.getCurrentBytes()).isPositive();
            return switch (ending) {
                case CANCEL -> {
                    context.await(SettableFuture.create(), OUTPUT);
                    yield true;
                }
                case FAIL -> throw failure;
                case STOP -> false;
            };
        }), Optional.empty());
        switch (ending) {
            case CANCEL -> {
                running.assertBlocked(OUTPUT);
                running.cancel();
            }
            case FAIL -> running.assertFailedWith(failure);
            case STOP -> running.awaitSuccess();
        }

        assertThat(batches).hasValue(1);
        assertSpillReleased(budgeted);
    }

    @Test
    void testReclaimWhileBorrowedCopyWaits()
            throws Exception
    {
        TaskContext budgeted = harness.budgetedTask(DataSize.of(32, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DynamicQueryBudget budget = budgeted.getQueryContext().getDynamicQueryBudget().orElseThrow();
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        // Each partition has rows in both batches, which are larger than the slack a driver can hold in its lease
        int rows = 16 * SPILL_ROWS_PER_PAGE;
        List<Page> input = IntStream.range(0, 2)
                .mapToObj(batch -> page(IntStream.range(0, rows).mapToObj(row -> new long[] {batch * rows + row, row % 1000, row % 3}).collect(toImmutableList())))
                .collect(toImmutableList());
        // A peer holds the rest of the budget from the end of the first batch to the end of the second.
        // The copy of the second waits, and only the rows of the first can make room for it.
        AtomicLong peerBytes = new AtomicLong();
        var source = batches(TestingBatchSource.of(input).onRelease(() -> {
            if (peerBytes.compareAndSet(0, DataSize.of(32, MEGABYTE).toBytes() - budget.usedBytes())) {
                assertThat(budget.reserveOrWait(budgeted.getTaskId(), "peer", peerBytes.get())).isDone();
            }
            else {
                budget.free(budgeted.getTaskId(), "peer", peerBytes.get());
            }
        }));
        List<Page> output = new ArrayList<>();
        harness.submit(spilling, source, ImmutableList.of(spillingWindow(2)), collect(2, output), Optional.empty()).awaitSuccess();

        assertEqualsIgnoreOrder(rows(output), rows(inMemory(input)));
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(count(metrics, "Spill reclaims")).isEqualTo(1);
        assertThat(count(metrics, "Spill runs written")).isEqualTo(1);
        assertSpillReleased(budgeted);
    }

    @Test
    void testDriversFinishingTogetherLeaveRoomDownstream()
            throws Exception
    {
        // Four drivers share one window, each over whole partitions of a few rows, and finish their
        // input together. Each index outgrows its share, so every driver spills. One consumer merges
        // their outputs, and the pages it buffers count against the query budget.
        int drivers = 4;
        List<List<Page>> inputs = partitionedRowsByDriver(drivers, 48_000);
        try (V2DriverHarness parallel = V2DriverHarness.create(DataSize.of(32, MEGABYTE), TEST_SESSION, drivers);
                MergedStreams merged = V2DriverHarness.mergedStreams(2, drivers, 2, 1)) {
            TaskContext budgeted = parallel.budgetedTask(DataSize.of(40, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
            PipelineContext pipeline = budgeted.addPipelineContext(0, true, true, false);
            OperatorFactory window = spillingWindow(2);
            SettableFuture<Void> end = SettableFuture.create();
            List<TestingExchangeDriver> running = new ArrayList<>();
            for (List<Page> pages : inputs) {
                var source = V2DriverHarness.source(context -> output -> {
                    for (Page page : pages) {
                        output.emitPage(page);
                    }
                    context.await(end, SOURCE);
                });
                running.add(parallel.submit(pipeline.addDriverContext(), source, ImmutableList.of(window), merged.factory(), Optional.empty()));
            }
            for (TestingExchangeDriver driver : running) {
                driver.assertBlocked(SOURCE);
            }
            end.set(null);
            for (TestingExchangeDriver driver : running) {
                driver.done().get(30, SECONDS);
            }

            List<Page> output = new ArrayList<>();
            for (int stream = 0; stream < drivers; stream++) {
                output.addAll(merged.taken(stream));
            }
            assertEqualsIgnoreOrder(rows(output), rows(inMemory(inputs.stream().flatMap(List::stream).collect(toImmutableList()))));
            for (TestingExchangeDriver driver : running) {
                assertThat(count(driver.driver().getOperatorStats().get(1).getMetrics().getMetrics(), "Spill runs written")).isPositive();
            }
            assertSpillReleased(budgeted);
        }
    }

    @Test
    void testPreGroupedPartialPartitionSpill()
            throws Exception
    {
        // Two coarse pre-groups (2 then 1), each with ungrouped sub-partitions that spill mid-chunk
        // and merge on the ungrouped partition + order keys while reusing the single merge allocation.
        List<long[]> allRows = new ArrayList<>();
        Random random = new Random(42);
        for (long preGroup : ImmutableList.of(2L, 1L)) {
            List<long[]> chunk = new ArrayList<>();
            for (int sub = 0; sub < 8_000; sub++) {
                for (int r = 0; r < 4; r++) {
                    chunk.add(new long[] {preGroup, sub, r % 2});
                }
            }
            Collections.shuffle(chunk, random);
            allRows.addAll(chunk);
        }
        List<Page> input = pages(allRows);
        FrameInfo frame = new FrameInfo(
                RANGE, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.of(2), Optional.of(ASC_NULLS_LAST), NO_OTHERS);
        var rank = FUNCTIONS.resolveFunction("rank", ImmutableList.of());
        var supplier = FUNCTIONS.getPlannerContext().getFunctionManager().getWindowFunctionSupplier(rank);
        List<WindowFunctionDefinition> functions = ImmutableList.of(window(supplier, BIGINT, frame, false, ImmutableList.of()), aggregate("sum", BIGINT, frame));

        LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        OperatorFactory spilling = WindowOperator.createOperatorFactory(
                1,
                ID,
                SPILL_TYPES,
                ImmutableList.of(0, 1),
                ImmutableList.of(0),
                SPILL_ORDER,
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                functions,
                INDEX_FACTORY,
                Optional.of(new SpillPlan(storage, () -> SPILL_COMPARATOR, 2)));
        OperatorFactory memoryOnly = WindowOperator.createOperatorFactory(
                1,
                ID,
                SPILL_TYPES,
                ImmutableList.of(0, 1),
                ImmutableList.of(0),
                SPILL_ORDER,
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                functions,
                INDEX_FACTORY,
                Optional.empty());

        TaskContext budgeted = harness.budgetedTask(DataSize.of(6, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext driver = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> spilledOut = new ArrayList<>();
        harness.submit(driver, values(input), ImmutableList.of(spilling), collect(2, spilledOut), Optional.empty()).awaitSuccess();

        TaskContext roomy = harness.budgetedTask(DataSize.of(256, MEGABYTE), DataSize.of(512, MEGABYTE), headroom, spillSpace);
        List<Page> expectedOut = new ArrayList<>();
        harness.submit(roomy.addPipelineContext(0, true, true, false).addDriverContext(), values(input), ImmutableList.of(memoryOnly), collect(2, expectedOut), Optional.empty()).awaitSuccess();

        assertEqualsIgnoreOrder(rows(spilledOut), rows(expectedOut));
        assertThat(rows(spilledOut).getFirst().getField(0)).isEqualTo(2L);
        assertThat(rows(spilledOut).getLast().getField(0)).isEqualTo(1L);
        Map<String, Metric<?>> metrics = driver.getOperatorStats().get(1).getMetrics().getMetrics();
        // A flush writes at most one run for its pre-group
        assertThat(count(metrics, "Spill runs written")).isGreaterThan(2);
        assertSpillReleased(budgeted);
    }

    // A running sum over partitions of the first two channels, whose input is grouped on the first
    private static OperatorFactory partialPreGroupedSum()
    {
        return WindowOperator.createOperatorFactory(
                5,
                ID,
                PREFIX_TYPES,
                ImmutableList.of(0, 1),
                ImmutableList.of(0),
                ImmutableList.of(2),
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                ImmutableList.of(aggregate("sum", BIGINT, DEFAULT_FRAME)),
                INDEX_FACTORY,
                Optional.empty());
    }

    // rank() and a running sum of the first channel, over partitions of the second channel ordered by the third
    private static OperatorFactory rankAndSum(Optional<SpillPlan> spill)
    {
        FrameInfo frame = new FrameInfo(
                RANGE, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.of(2), Optional.of(ASC_NULLS_LAST), NO_OTHERS);
        var rank = FUNCTIONS.resolveFunction("rank", ImmutableList.of());
        var supplier = FUNCTIONS.getPlannerContext().getFunctionManager().getWindowFunctionSupplier(rank);
        return WindowOperator.createOperatorFactory(
                1,
                ID,
                SPILL_TYPES,
                SPILL_PARTITIONS,
                ImmutableList.of(),
                SPILL_ORDER,
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                ImmutableList.of(window(supplier, BIGINT, frame, false, ImmutableList.of()), aggregate("sum", BIGINT, frame)),
                INDEX_FACTORY,
                spill);
    }

    private OperatorFactory spillingWindow(int maxMergeFanIn)
    {
        LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        return rankAndSum(Optional.of(new SpillPlan(storage, () -> SPILL_COMPARATOR, maxMergeFanIn)));
    }

    // The same window over the same input, in memory under a budget it never reaches
    private List<Page> inMemory(List<Page> input)
            throws Exception
    {
        TaskContext roomy = harness.budgetedTask(DataSize.of(256, MEGABYTE), DataSize.of(512, MEGABYTE), headroom, spillSpace);
        DriverContext driver = roomy.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> output = new ArrayList<>();
        harness.submit(driver, values(input), ImmutableList.of(rankAndSum(Optional.empty())), collect(2, output), Optional.empty()).awaitSuccess();
        return output;
    }

    private void assertSpillReleased(TaskContext budgeted)
            throws Exception
    {
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(budgeted.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(HEADROOM);
    }

    // Partitions of one to eight rows in a random order, each whole partition read by one driver
    private static List<List<Page>> partitionedRowsByDriver(int drivers, int partitions)
    {
        List<long[]> rows = new ArrayList<>();
        for (int partition = 0; partition < partitions; partition++) {
            for (int row = 0; row < 1 + partition % 8; row++) {
                rows.add(new long[] {rows.size(), partition, row % 3});
            }
        }
        Collections.shuffle(rows, new Random(42));
        return IntStream.range(0, drivers)
                .mapToObj(driver -> pages(rows.stream().filter(row -> row[1] % drivers == driver).collect(toImmutableList())))
                .collect(toImmutableList());
    }

    // Many partitions of one to eight rows and one large partition in the middle, in a random order.
    // Each partition orders its rows with ties: the large one in peer groups of 64 rows.
    private static List<Page> partitionedRows(int smallPartitions)
    {
        List<long[]> rows = new ArrayList<>();
        int large = smallPartitions / 2;
        for (int partition = 0; partition <= smallPartitions; partition++) {
            int count = partition == large ? LARGE_PARTITION_ROWS : 1 + partition % 8;
            for (int row = 0; row < count; row++) {
                rows.add(new long[] {rows.size(), partition, partition == large ? row / 64 : row % 3});
            }
        }
        Collections.shuffle(rows, new Random(42));
        return pages(rows);
    }

    private static List<Page> pages(List<long[]> rows)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int start = 0; start < rows.size(); start += SPILL_ROWS_PER_PAGE) {
            pages.add(page(rows.subList(start, Math.min(start + SPILL_ROWS_PER_PAGE, rows.size()))));
        }
        return pages.build();
    }

    private static Page page(List<long[]> rows)
    {
        Block[] blocks = new Block[SPILL_TYPES.size()];
        for (int channel = 0; channel < 3; channel++) {
            int field = channel;
            blocks[channel] = createLongsBlock(rows.stream().map(row -> row[field]).collect(toImmutableList()));
        }
        blocks[3] = createStringsBlock(rows.stream().map(row -> "%0200d".formatted(row[0])).collect(toImmutableList()));
        // Compact blocks, so the window retains them as they are.
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = blocks[channel].copyRegion(0, rows.size());
        }
        return new Page(rows.size(), blocks);
    }

    private static List<MaterializedRow> rows(List<Page> pages)
    {
        return toMaterializedResult(SPILL_RESULT_TYPES, pages).getMaterializedRows();
    }

    private List<Page> run(List<Page> input, OperatorFactory... operators)
            throws Exception
    {
        List<Page> output = new ArrayList<>();
        harness.submit(input, ImmutableList.copyOf(operators), _ -> collectPages(output)).awaitSuccess();
        return output;
    }

    private static OperatorFactory globalRank(int operatorId, List<Type> types, int sortChannel)
    {
        return rank(operatorId, types, ImmutableList.of(), sortChannel, ASC_NULLS_LAST);
    }

    private static OperatorFactory rank(List<Type> types, List<Integer> partitions, SortOrder order)
    {
        return rank(1, types, partitions, 0, order);
    }

    private static OperatorFactory rank(int operatorId, List<Type> types, List<Integer> partitions, int sortChannel, SortOrder order)
    {
        return rank(operatorId, types, partitions, sortChannel, order, INDEX_FACTORY);
    }

    private static OperatorFactory rank(int operatorId, List<Type> types, List<Integer> partitions, int sortChannel, SortOrder order, PagesIndex.Factory pagesIndexFactory)
    {
        var function = FUNCTIONS.resolveFunction("rank", ImmutableList.of());
        var supplier = FUNCTIONS.getPlannerContext().getFunctionManager().getWindowFunctionSupplier(function);
        FrameInfo frame = new FrameInfo(
                RANGE, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.of(sortChannel), Optional.of(order), NO_OTHERS);
        var rank = window(supplier, BIGINT, frame, false, ImmutableList.of());
        return WindowOperator.createOperatorFactory(
                operatorId, ID, types, partitions, ImmutableList.of(), ImmutableList.of(sortChannel), ImmutableList.of(order), 0, ImmutableList.of(rank), pagesIndexFactory, Optional.empty());
    }

    private static OperatorFactory aggregates(List<Type> types)
    {
        return WindowOperator.createOperatorFactory(
                1,
                ID,
                types,
                ImmutableList.of(1),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                0,
                ImmutableList.of(aggregate("sum", types.getFirst(), DEFAULT_FRAME), aggregate("avg", types.getFirst(), DEFAULT_FRAME)),
                INDEX_FACTORY,
                Optional.empty());
    }

    private static WindowFunctionDefinition aggregate(String name, Type type, FrameInfo frame)
    {
        var function = FUNCTIONS.resolveFunction(name, fromTypes(type));
        var implementation = FUNCTIONS.getPlannerContext().getFunctionManager().getAggregationImplementation(function);
        var supplier = new AggregationWindowFunctionSupplier(function.signature(), implementation, function.functionNullability());
        return window(supplier, function.signature().getReturnType(), frame, false, ImmutableList.of(), 0);
    }
}
