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
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.RowPagesBuilder;
import io.trino.execution.v2.ColumnarWindow.ColumnarFunction;
import io.trino.execution.v2.OrderByOperator.SpillPlan;
import io.trino.execution.v2.V2DriverHarness.MergedStreams;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatSortBuffer;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PagesIndex;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.operator.WindowFunctionDefinition;
import io.trino.operator.exchange.LocalExchange;
import io.trino.operator.window.AggregationWindowFunctionSupplier;
import io.trino.operator.window.FrameInfo;
import io.trino.operator.window.PartitionerSupplier;
import io.trino.operator.window.RegularPartitionerSupplier;
import io.trino.operator.window.WindowPartition;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.function.FunctionId;
import io.trino.spi.metrics.Metric;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.sql.gen.OrderingCompiler;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.PartitioningHandle;
import io.trino.sql.planner.plan.FrameBoundType;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.WindowFrameType;
import io.trino.testing.MaterializedRow;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static com.google.common.base.Throwables.getCausalChain;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.slice.Slices.allocate;
import static io.airlift.slice.Slices.utf8Slice;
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
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TinyintType.TINYINT;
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
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2WindowOperator
{
    private static final PlanNodeId ID = new PlanNodeId("window");
    private static final PagesIndex.Factory INDEX_FACTORY = new PagesIndex.TestingFactory(false);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final FlatSortCodecCompiler FLAT_SORTS = new FlatSortCodecCompiler(new TypeOperators());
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
    // Grouped on the first column across and within batches. Groups 3 and 4 start and end in the second batch.
    private static final List<Page> MULTI_BATCH_PAGES = rowPagesBuilder(PREFIX_TYPES)
            .row(2L, 20L, 1L)
            .row(2L, 10L, 2L)
            .pageBreak()
            .row(2L, 20L, 3L)
            .row(3L, 10L, 6L)
            .row(3L, 5L, 8L)
            .row(3L, 10L, 7L)
            .row(4L, 10L, 9L)
            .row(1L, 10L, 4L)
            .pageBreak()
            .row(1L, 10L, 5L)
            .build();

    // Two partition keys, two order keys, and a payload and eight arguments of columnar functions
    private static final List<Type> COLUMNAR_TYPES = ImmutableList.of(
            BIGINT, VARCHAR, INTEGER, DOUBLE, VARCHAR, BIGINT, DOUBLE, createDecimalType(10, 2), createDecimalType(38, 2), DATE, INTEGER, SMALLINT, TINYINT);
    private static final List<FrameInfo> GROWING_FRAMES = ImmutableList.of(
            growingFrame(ROWS, CURRENT_ROW),
            growingFrame(RANGE, CURRENT_ROW),
            growingFrame(GROUPS, CURRENT_ROW),
            growingFrame(ROWS, UNBOUNDED_FOLLOWING),
            growingFrame(RANGE, UNBOUNDED_FOLLOWING),
            growingFrame(GROUPS, UNBOUNDED_FOLLOWING));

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
        OperatorFactory operator = windowFactory(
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
                ImmutableList.of(),
                INDEX_FACTORY,
                Optional.empty(),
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
        OperatorFactory operator = windowFactory(
                PREFIX_TYPES,
                ImmutableList.of(0),
                ImmutableList.of(),
                ImmutableList.of(1),
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                ImmutableList.of(aggregate("sum", BIGINT, frame)),
                ImmutableList.of(),
                INDEX_FACTORY,
                Optional.empty(),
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
        OperatorFactory globalUnordered = windowFactory(
                ImmutableList.of(BIGINT),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                0,
                ImmutableList.of(aggregate("sum", BIGINT, DEFAULT_FRAME)),
                ImmutableList.of(),
                INDEX_FACTORY,
                Optional.empty(),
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
        OperatorFactory partialPrefix = windowFactory(
                PREFIX_TYPES,
                ImmutableList.of(0),
                ImmutableList.of(0),
                ImmutableList.of(1, 2),
                ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_LAST),
                1,
                ImmutableList.of(aggregate("sum", BIGINT, new FrameInfo(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.of(1), Optional.of(ASC_NULLS_LAST), NO_OTHERS))),
                ImmutableList.of(),
                INDEX_FACTORY,
                Optional.empty(),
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

    @ParameterizedTest
    @EnumSource(value = Evaluation.class, names = {"INDEX", "FLAT"})
    void testPartialPreGrouping(Evaluation evaluation)
            throws Exception
    {
        List<Page> multiBatchExpected = rowPagesBuilder(PREFIX_RESULT_TYPES)
                .row(2L, 10L, 2L, 2L)
                .row(2L, 20L, 1L, 2L)
                .row(2L, 20L, 3L, 4L)
                .row(3L, 5L, 8L, 3L)
                .row(3L, 10L, 6L, 3L)
                .row(3L, 10L, 7L, 6L)
                .row(4L, 10L, 9L, 4L)
                .row(1L, 10L, 4L, 1L)
                .row(1L, 10L, 5L, 2L)
                .build();
        assertSameDataInOrder(PREFIX_RESULT_TYPES, run(MULTI_BATCH_PAGES, partialPreGroupedSum(evaluation)), multiBatchExpected);
        // Group 2 continues in the second batch, after the run-length encoded key of the first is overwritten.
        Page first = MULTI_BATCH_PAGES.getFirst();
        List<Page> borrowed = ImmutableList.<Page>builder()
                .add(new Page(RunLengthEncodedBlock.create(BIGINT, 2L, first.getPositionCount()), first.getBlock(1), first.getBlock(2)))
                .addAll(MULTI_BATCH_PAGES.subList(1, MULTI_BATCH_PAGES.size()))
                .build();
        assertSameDataInOrder(PREFIX_RESULT_TYPES, runBorrowed(borrowed, partialPreGroupedSum(evaluation)), multiBatchExpected);
    }

    @ParameterizedTest
    @EnumSource(value = Evaluation.class, names = {"INDEX", "FLAT_COLUMNAR_SUM"})
    void testMetrics(Evaluation evaluation)
            throws Exception
    {
        // The first column is pre-grouped. The groups that continue in another batch get an index, or sorted rows
        // evaluated by column, each. The two groups of one batch share one.
        DriverContext driver = harness.task().addPipelineContext(0, true, true, false).addDriverContext();
        harness.submit(driver, values(MULTI_BATCH_PAGES), ImmutableList.of(partialPreGroupedSum(evaluation)), collect(2, new ArrayList<>()), Optional.empty()).awaitSuccess();

        Map<String, Metric<?>> metrics = driver.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(((TDigestHistogram) metrics.get("Index size distribution (bytes)")).getTotal()).isEqualTo(3);
        assertDistribution(metrics, "Index rows distribution", 3, 2, 4);
        assertDistribution(metrics, "Indexes per driver distribution", 1, 3, 3);
        assertDistribution(metrics, "Partition rows distribution", 6, 1, 2);
    }

    private static void assertDistribution(Map<String, Metric<?>> metrics, String name, long count, double min, double max)
    {
        TDigestHistogram distribution = (TDigestHistogram) metrics.get(name);
        assertThat(distribution.getTotal()).isEqualTo(count);
        assertThat(distribution.getMin()).isEqualTo(min);
        assertThat(distribution.getMax()).isEqualTo(max);
    }

    @ParameterizedTest
    @CsvSource({"INDEX, 1", "INDEX, 2", "FLAT_COLUMNAR_SUM, 2"})
    void testStopDuringPreGroupedFlush(Evaluation evaluation, int pages)
            throws Exception
    {
        // Downstream stop during a mid-input pre-grouped flush, or the evaluation of the groups of one
        // page that follows it, stops before the third page and frees inputCopy.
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
                ImmutableList.of(partialPreGroupedSum(evaluation)),
                sink(2, _ -> batch -> {
                    collectPages(stoppedOut).emit(batch);
                    return stoppedOut.size() < pages;
                })).awaitSuccess();
        assertThat(emittedPages[0]).isEqualTo(2);
        RowPagesBuilder expected = rowPagesBuilder(PREFIX_RESULT_TYPES).row(2L, 10L, 2L, 2L).row(2L, 20L, 1L, 2L).row(2L, 20L, 3L, 4L);
        if (pages == 2) {
            expected.row(3L, 5L, 8L, 3L).row(3L, 10L, 6L, 3L).row(3L, 10L, 7L, 6L).row(4L, 10L, 9L, 4L);
        }
        assertSameDataInOrder(PREFIX_RESULT_TYPES, stoppedOut, expected.build());
        harness.assertReservation(0);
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
                ImmutableList.of(),
                INDEX_FACTORY,
                Optional.empty(),
                Optional.empty());
        assertSameDataInOrder(
                ImmutableList.of(BIGINT, BIGINT),
                run(MULTI_BATCH_PAGES, custom),
                rowPagesBuilder(BIGINT, BIGINT).row(2L, 3L).row(2L, 3L).row(2L, 3L).row(3L, 3L).row(3L, 3L).row(3L, 3L).row(4L, 1L).row(1L, 2L).row(1L, 2L).build());
    }

    @Test
    void testColumnarFunctionsMatchRegularPartitions()
            throws Exception
    {
        // Two partition keys, two order keys with ties, a payload that spreads the largest partition over several
        // sorted pages, and a nullable argument of each type
        List<Type> types = COLUMNAR_TYPES;
        List<Page> input = encodedPages(columnarInput(types));
        ColumnarCase rowFunctions = columnarCase(ImmutableList.of(growingFrame(ROWS, CURRENT_ROW)));
        ColumnarCase functions = columnarCase(GROWING_FRAMES);

        for (List<Integer> order : ImmutableList.of(ImmutableList.of(2, 3), ImmutableList.<Integer>of())) {
            List<Integer> partitions = ImmutableList.of(0, 1);
            CompiledSort flatSort = FLAT_SORTS.compile(
                    types,
                    WindowOperator.sortKeyChannels(partitions, order),
                    WindowOperator.sortKeyOrders(partitions, nCopies(order.size(), ASC_NULLS_LAST))).orElseThrow();
            assertColumnarMatchesRegular(types, input, partitions, order, functions, Optional.of(flatSort));
            // Rows in an index are evaluated by column only when no function waits for a peer group or partition.
            assertColumnarMatchesRegular(types, input, partitions, order, rowFunctions, Optional.empty());
            assertColumnarMatchesRegular(types, input, ImmutableList.of(), order, rowFunctions, Optional.empty());
        }
    }

    @Test
    void testColumnarFunctionsMatchRegularPartitionsForGroupedInput()
            throws Exception
    {
        // The same rows arrive grouped by partition or its first key, and sorted or not. Most groups start and end in
        // one page, and their rows are evaluated by column even when they are in an index. Reading one row at a time
        // evaluates each group on its own.
        List<Type> types = COLUMNAR_TYPES;
        List<Integer> allChannels = IntStream.range(0, types.size()).boxed().collect(toImmutableList());
        ColumnarCase functions = columnarCase(GROWING_FRAMES);
        List<WindowFunctionDefinition> rowNumber = functions.functions().subList(0, 1);
        List<Page> grouped = encodedPages(run(encodedPages(columnarInput(types)), columnarWindow(types, ImmutableList.of(0, 1), ImmutableList.of(2, 3), rowNumber, ImmutableList.of(), Optional.empty())).stream()
                .map(page -> page.getColumns(Ints.toArray(allChannels)))
                .collect(toImmutableList()));
        List<Page> singleRows = grouped.stream()
                .flatMap(page -> IntStream.range(0, page.getPositionCount()).mapToObj(page::getSingleValuePage))
                .collect(toImmutableList());
        List<Type> resultTypes = functions.resultTypes(types);
        for (int preSortedPrefix = 0; preSortedPrefix <= 2; preSortedPrefix++) {
            OperatorFactory regular = groupedWindow(ImmutableList.of(0, 1), preSortedPrefix, functions.functions(), ImmutableList.of(), Optional.empty());
            OperatorFactory columnar = groupedWindow(ImmutableList.of(0, 1), preSortedPrefix, functions.functions(), functions.columnar(), Optional.empty());
            List<Page> expected = run(singleRows, regular);
            assertSameDataInOrder(resultTypes, run(grouped, regular), expected);
            assertSameDataInOrder(resultTypes, run(grouped, columnar), expected);
            assertSameDataInOrder(resultTypes, runBorrowed(grouped, columnar), expected);
        }
        Optional<CompiledSort> ungroupedSort = FLAT_SORTS.compile(types, ImmutableList.of(1, 2, 3), nCopies(3, ASC_NULLS_LAST));
        assertSameDataInOrder(
                resultTypes,
                runBorrowed(grouped, groupedWindow(ImmutableList.of(0), 0, functions.functions(), functions.columnar(), ungroupedSort)),
                run(grouped, groupedWindow(ImmutableList.of(0), 0, functions.functions(), ImmutableList.of(), ungroupedSort)));
    }

    @Test
    void testExpandingGroupsStayInIndex()
            throws Exception
    {
        // The middle group starts and ends in the page, and its sum waits for all its rows. Sorting expands their
        // dictionary to 16 MB, which must leave a page at a time while the index has the only copy of all of them.
        int rows = 1000;
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, VARCHAR);
        Block strings = createStringsBlock("a".repeat(16 * 1024), "b".repeat(16 * 1024));
        Page input = new Page(
                createLongsBlock(IntStream.range(0, rows).mapToObj(row -> row == 0 ? 0L : row == rows - 1 ? 2L : 1L).collect(toImmutableList())),
                createLongsBlock(IntStream.range(0, rows).mapToObj(row -> (long) -row).collect(toImmutableList())),
                DictionaryBlock.create(rows, strings, IntStream.range(0, rows).map(row -> row % 2).toArray()));
        FrameInfo frame = growingFrame(ROWS, UNBOUNDED_FOLLOWING);
        OperatorFactory operator = windowFactory(
                types,
                ImmutableList.of(0),
                ImmutableList.of(0),
                ImmutableList.of(1),
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                ImmutableList.of(aggregate("sum", BIGINT, frame)),
                ImmutableList.of(columnar("sum", ImmutableList.of(0), frame, BIGINT).orElseThrow()),
                INDEX_FACTORY,
                Optional.empty(),
                Optional.empty());
        AtomicInteger outputRows = new AtomicInteger();
        AtomicLong peakBytes = new AtomicLong();
        harness.submit(values(ImmutableList.of(input)), ImmutableList.of(operator), sink(2, context -> batch -> {
            outputRows.addAndGet(batch.positionCount());
            peakBytes.accumulateAndGet(windowBytes(context), Math::max);
            return true;
        })).awaitSuccess();

        assertThat(outputRows).hasValue(rows);
        PagesIndex reference = INDEX_FACTORY.newPagesIndex(types, 10_000);
        reference.addPage(input);
        assertThat(peakBytes.get()).isLessThan(reference.getEstimatedSize().toBytes() + 4L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
    }

    @Test
    void testOtherFunctionsNeedRegularPartitions()
    {
        // A function of the same name that is not the built-in one, such as a plugin's overload, needs a regular partition.
        FrameInfo rows = growingFrame(ROWS, CURRENT_ROW);
        ResolvedFunction max = FUNCTIONS.resolveFunction("max", fromTypes(BIGINT));
        ResolvedFunction pluginMax = new ResolvedFunction(
                max.signature(),
                max.catalogHandle(),
                new FunctionId("plugin_max"),
                max.functionKind(),
                max.deterministic(),
                max.neverFails(),
                max.functionNullability(),
                max.typeDependencies(),
                max.functionDependencies());
        assertThat(ColumnarWindow.columnarFunction(max, ImmutableList.of(5), rows)).isPresent();
        assertThat(ColumnarWindow.columnarFunction(pluginMax, ImmutableList.of(5), rows)).isEmpty();
        // So does a double minimum or maximum, which orders NaN, and a frame that does not only grow.
        assertThat(columnar("max", ImmutableList.of(6), rows, DOUBLE)).isEmpty();
        assertThat(columnar("sum", ImmutableList.of(5), new FrameInfo(ROWS, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), GROUP), BIGINT)).isEmpty();
        assertThat(columnar("sum", ImmutableList.of(5), new FrameInfo(ROWS, CURRENT_ROW, Optional.empty(), Optional.empty(), UNBOUNDED_FOLLOWING, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), NO_OTHERS), BIGINT)).isEmpty();
    }

    // The same functions for evaluation by column and in regular partitions
    private record ColumnarCase(List<WindowFunctionDefinition> functions, List<ColumnarFunction> columnar)
    {
        private List<Type> resultTypes(List<Type> types)
        {
            return ImmutableList.<Type>builder()
                    .addAll(types)
                    .addAll(functions.stream().map(WindowFunctionDefinition::getType).collect(toImmutableList()))
                    .build();
        }
    }

    // The rankings, and every aggregate function of each argument in COLUMNAR_TYPES over each frame
    private static ColumnarCase columnarCase(List<FrameInfo> frames)
    {
        ImmutableList.Builder<WindowFunctionDefinition> functions = ImmutableList.builder();
        ImmutableList.Builder<ColumnarFunction> columnar = ImmutableList.builder();
        for (String name : ImmutableList.of("row_number", "rank", "dense_rank")) {
            functions.add(ranking(name, frames.getFirst()));
            columnar.add(columnar(name, ImmutableList.of(), frames.getFirst()).orElseThrow());
        }
        for (FrameInfo frame : frames) {
            functions.add(aggregate("count", ImmutableList.of(), frame));
            columnar.add(columnar("count", ImmutableList.of(), frame).orElseThrow());
            for (int channel = 4; channel < COLUMNAR_TYPES.size(); channel++) {
                Type type = COLUMNAR_TYPES.get(channel);
                List<String> names = switch (channel) {
                    case 4 -> ImmutableList.of("count");
                    case 5, 7, 8 -> ImmutableList.of("count", "sum", "avg", "min", "max");
                    case 6 -> ImmutableList.of("count", "sum", "avg");
                    default -> ImmutableList.of("count", "min", "max");
                };
                for (String name : names) {
                    functions.add(aggregate(name, ImmutableList.of(channel), frame, type));
                    columnar.add(columnar(name, ImmutableList.of(channel), frame, type).orElseThrow());
                }
            }
        }
        return new ColumnarCase(functions.build(), columnar.build());
    }

    private void assertColumnarMatchesRegular(
            List<Type> types,
            List<Page> input,
            List<Integer> partitions,
            List<Integer> order,
            ColumnarCase functions,
            Optional<CompiledSort> compiledSort)
            throws Exception
    {
        assertSameDataInOrder(
                functions.resultTypes(types),
                run(input, columnarWindow(types, partitions, order, functions.functions(), functions.columnar(), compiledSort)),
                run(input, columnarWindow(types, partitions, order, functions.functions(), ImmutableList.of(), compiledSort)));
    }

    @ParameterizedTest
    @CsvSource({"0, 2, false", "1, 4, false", "1, 4, true"})
    void testColumnarPagesBoundFunctionValues(int columns, int functionCount, boolean waiting)
            throws Exception
    {
        // The rows of a page without columns, or with one narrow column, have more function values than fit an output
        // page. They run through an index, or in a flat sort buffer, where every page waits for the partition to end.
        int rows = 150_000;
        List<Type> types = nCopies(columns, waiting ? BIGINT : TINYINT);
        Page input = new Page(rows, types.stream().map(type -> RunLengthEncodedBlock.create(type, 1L, rows)).toArray(Block[]::new));
        FrameInfo frame = growingFrame(ROWS, waiting ? UNBOUNDED_FOLLOWING : CURRENT_ROW);
        Optional<CompiledSort> flatSort = waiting ? FLAT_SORTS.compile(types, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)) : Optional.empty();
        List<ColumnarFunction> columnarFunctions = nCopies(functionCount, columnar("count", ImmutableList.of(), frame).orElseThrow());
        OperatorFactory operator = columnarWindow(
                types,
                waiting ? ImmutableList.of(0) : ImmutableList.of(),
                ImmutableList.of(),
                nCopies(functionCount, aggregate("count", ImmutableList.of(), frame)),
                columnarFunctions,
                flatSort);
        List<Page> output = new ArrayList<>();
        List<Long> operatorBytes = new ArrayList<>();
        harness.submit(values(ImmutableList.of(input)), ImmutableList.of(operator), sink(2, context -> batch -> {
            operatorBytes.add(windowBytes(context));
            return output.add(requireNonNull(batch.stablePage()));
        })).awaitSuccess();

        int row = 0;
        for (Page page : output) {
            assertThat(page.getChannelCount()).isEqualTo(columns + functionCount);
            Page values = page.getColumns(IntStream.range(columns, columns + functionCount).toArray());
            assertThat(values.getRetainedSizeInBytes()).isLessThanOrEqualTo(DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
            for (int position = 0; position < page.getPositionCount(); position++) {
                row++;
                for (int function = 0; function < functionCount; function++) {
                    assertThat(BIGINT.getLong(values.getBlock(function), position)).isEqualTo(waiting ? rows : row);
                }
            }
        }
        assertThat(row).isEqualTo(rows);
        if (waiting) {
            // The pages that wait share the blocks of the sorted pages, which count once next to the buffer
            FlatSortBuffer reference = new FlatSortBuffer(flatSort.orElseThrow());
            reference.addPage(input);
            long waitingBytes = reference.retainedSizeInBytes() + (1L + functionCount) * Long.BYTES * rows;
            assertThat(operatorBytes.getFirst()).isBetween(waitingBytes, waitingBytes + DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        }
        else {
            // The first rows leave while the index, the sorted page they share with the rows that follow, and room for
            // the next sorted page stay charged, next to their function values and two flags and positions of each row
            PagesIndex reference = INDEX_FACTORY.newPagesIndex(types, 10_000);
            reference.addPage(input);
            long sortedPageBytes = output.getFirst().getColumns(IntStream.range(0, columns).toArray()).getRetainedSizeInBytes();
            int firstRows = output.getFirst().getPositionCount();
            assertThat(firstRows).isLessThan(rows);
            assertThat(operatorBytes.getFirst()).isGreaterThanOrEqualTo(reference.getEstimatedSize().toBytes()
                    + 2 * sortedPageBytes
                    + ColumnarWindow.valueBytes(columnarFunctions, firstRows)
                    + 2L * firstRows * (Byte.BYTES + Integer.BYTES));
        }
    }

    @Test
    void testColumnarOverflowMatchesRegularPartitions()
            throws Exception
    {
        // The one peer group of each partition passes the limit of its sum, and the decimal sum also 128 bits. In the
        // first partition it comes back, so only a frame that ends within the group has a sum out of range.
        DecimalType decimal = createDecimalType(38, 2);
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, BIGINT, decimal);
        List<Page> transientOverflow = ImmutableList.of(overflowPage(types, 1, 1, 1, -1, -1));
        List<Page> overflow = ImmutableList.of(overflowPage(types, 1, 1, 1));
        String bigintError = "bigint addition overflow: 4611686018427387904 + 4611686018427387904";
        FrameInfo rows = growingFrame(ROWS, CURRENT_ROW);
        FrameInfo peers = growingFrame(RANGE, CURRENT_ROW);
        FrameInfo partition = growingFrame(RANGE, UNBOUNDED_FOLLOWING);

        // A bigint sum fails at the row that overflows, whatever follows it.
        for (FrameInfo frame : ImmutableList.of(rows, peers, partition)) {
            assertSameFailure(types, transientOverflow, "sum", 2, frame, bigintError);
            assertSameFailure(types, overflow, "sum", 3, frame, "Decimal overflow");
            // The average is in range when the sum is not.
            assertSameResult(types, overflow, "avg", 3, frame);
        }
        assertSameFailure(types, transientOverflow, "sum", 3, rows, "Decimal overflow");
        assertSameResult(types, transientOverflow, "sum", 3, peers);
        assertSameResult(types, transientOverflow, "sum", 3, partition);
    }

    private void assertSameResult(List<Type> types, List<Page> input, String name, int channel, FrameInfo frame)
            throws Exception
    {
        assertColumnarMatchesRegular(
                types,
                input,
                ImmutableList.of(0),
                ImmutableList.of(1),
                new ColumnarCase(
                        ImmutableList.of(aggregate(name, ImmutableList.of(channel), frame, types.get(channel))),
                        ImmutableList.of(columnar(name, ImmutableList.of(channel), frame, types.get(channel)).orElseThrow())),
                overflowSort(types));
    }

    private void assertSameFailure(List<Type> types, List<Page> input, String name, int channel, FrameInfo frame, String message)
    {
        List<WindowFunctionDefinition> functions = ImmutableList.of(aggregate(name, ImmutableList.of(channel), frame, types.get(channel)));
        ColumnarFunction columnar = columnar(name, ImmutableList.of(channel), frame, types.get(channel)).orElseThrow();
        for (List<ColumnarFunction> columnarFunctions : ImmutableList.of(ImmutableList.<ColumnarFunction>of(), ImmutableList.of(columnar))) {
            assertThatThrownBy(() -> run(input, columnarWindow(types, ImmutableList.of(0), ImmutableList.of(1), functions, columnarFunctions, overflowSort(types))))
                    .satisfies(failure -> assertThat(getCausalChain(failure)).anySatisfy(cause -> assertThat(cause).isInstanceOf(TrinoException.class).hasMessage(message)));
        }
    }

    private static Optional<CompiledSort> overflowSort(List<Type> types)
    {
        return FLAT_SORTS.compile(types, ImmutableList.of(0, 1), ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_LAST));
    }

    // One peer group of rows with large values of these signs
    private static Page overflowPage(List<Type> types, int... signs)
    {
        PageBuilder builder = new PageBuilder(types);
        for (int sign : signs) {
            builder.declarePosition();
            BIGINT.writeLong(builder.getBlockBuilder(0), 1);
            BIGINT.writeLong(builder.getBlockBuilder(1), 1);
            BIGINT.writeLong(builder.getBlockBuilder(2), sign * (Long.MAX_VALUE / 2 + 1));
            types.get(3).writeObject(builder.getBlockBuilder(3), Int128.valueOf((sign < 0 ? "-" : "") + "60000000000000000000000000000000000000"));
        }
        return builder.build();
    }

    // Half of the rows are in one partition. The double argument is finite there, and elsewhere only negative
    // zeros, infinite, or any value, depending on the partition.
    private static List<Page> columnarInput(List<Type> types)
    {
        Random random = new Random(7);
        double[] orders = {0.0, -0.0, 1.5, Double.NaN};
        double[] specials = {1.5, -0.0, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY, 0.1};
        Slice payload = allocate(3000);
        List<Page> pages = new ArrayList<>();
        for (int page = 0; page < 3; page++) {
            PageBuilder builder = new PageBuilder(types);
            for (int row = 0; row < 1000; row++) {
                builder.declarePosition();
                boolean large = random.nextBoolean();
                long partition = large ? 0 : random.nextInt(40);
                for (int channel = 0; channel < types.size(); channel++) {
                    BlockBuilder output = builder.getBlockBuilder(channel);
                    if (random.nextInt(5) == 0 && !(large && channel < 2)) {
                        output.appendNull();
                        continue;
                    }
                    long value = random.nextLong(-1_000_000, 1_000_000);
                    switch (channel) {
                        case 0 -> BIGINT.writeLong(output, partition);
                        case 1 -> VARCHAR.writeSlice(output, utf8Slice(large || random.nextBoolean() ? "" : "key"));
                        case 2 -> INTEGER.writeLong(output, random.nextInt(6));
                        case 3 -> DOUBLE.writeDouble(output, orders[random.nextInt(orders.length)]);
                        case 4 -> VARCHAR.writeSlice(output, payload);
                        case 6 -> DOUBLE.writeDouble(output, switch ((int) partition % 4) {
                            case 0 -> value * 0.1;
                            case 1 -> -0.0;
                            case 2 -> Double.POSITIVE_INFINITY;
                            default -> specials[random.nextInt(specials.length)];
                        });
                        case 8 -> types.get(channel).writeObject(output, Int128.valueOf(value * 1_000_000_000_000L));
                        case 11 -> SMALLINT.writeLong(output, value % Short.MAX_VALUE);
                        case 12 -> TINYINT.writeLong(output, value % Byte.MAX_VALUE);
                        default -> types.get(channel).writeLong(output, value);
                    }
                }
            }
            pages.add(builder.build());
        }
        return pages;
    }

    // The same rows with dictionaries for every column of the second page, and for the third page
    // run-length encoded values after the partition keys
    private static List<Page> encodedPages(List<Page> pages)
    {
        ImmutableList.Builder<Page> encoded = ImmutableList.builder();
        for (int i = 0; i < pages.size(); i++) {
            Page page = pages.get(i);
            int positions = page.getPositionCount();
            int[] reversed = IntStream.range(0, positions).map(position -> positions - 1 - position).toArray();
            Block[] blocks = new Block[page.getChannelCount()];
            for (int channel = 0; channel < blocks.length; channel++) {
                Block block = page.getBlock(channel);
                blocks[channel] = switch (i % 3) {
                    case 1 -> DictionaryBlock.create(positions, block.copyPositions(reversed, 0, positions), reversed);
                    case 2 -> channel < 2 ? block : RunLengthEncodedBlock.create(block.getSingleValueBlock(0), positions);
                    default -> block;
                };
            }
            encoded.add(new Page(positions, blocks));
        }
        return encoded.build();
    }

    @Test
    void testGlobalRankRequiresOneReader()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT);
        var input = rowPagesBuilder(types).row(3L).row(1L).pageBreak().row(1L).row(2L).build();
        var window = globalRank(types, 0);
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
        OperatorFactory window = windowFactory(
                types,
                ImmutableList.of(1),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                0,
                ImmutableList.of(aggregate("sum", BIGINT, DEFAULT_FRAME)),
                ImmutableList.of(),
                capturingFactory,
                Optional.empty(),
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
            chargedAfterEmit.set(windowBytes(context));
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
        OperatorFactory window = rank(types, ImmutableList.of(1), 0, ASC_NULLS_LAST, capturingFactory);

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

    @ParameterizedTest
    @EnumSource(value = Evaluation.class, names = {"INDEX", "FLAT", "FLAT_COLUMNAR_SUM"})
    void testSpillUnderTightBudgetMergesInPasses(Evaluation evaluation)
            throws Exception
    {
        // The budget holds about a third of the input, so most partitions with a few rows, and every
        // peer group of the large partition, land in several runs. A fan-in of two merges the runs pairwise.
        List<Page> input = partitionedRows(22_000);
        TaskContext budgeted = harness.budgetedTask(DataSize.of(7680, KILOBYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> output = new ArrayList<>();
        harness.submit(spilling, values(input), ImmutableList.of(spillingWindow(2, evaluation)), collect(2, output), Optional.empty()).awaitSuccess();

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

    // How a window over the spill rows sorts and evaluates them: in an index or a flat sort buffer, in regular partitions
    // or by column, and with a sum, which waits for its peer group, or only rankings
    private enum Evaluation
    {
        INDEX(false, false, true),
        INDEX_RANKINGS(false, false, false),
        INDEX_COLUMNAR_SUM(false, true, true),
        FLAT(true, false, true),
        FLAT_COLUMNAR_SUM(true, true, true),
        FLAT_COLUMNAR_RANKINGS(true, true, false);

        private final boolean flat;
        private final boolean columnar;
        private final boolean sum;

        Evaluation(boolean flat, boolean columnar, boolean sum)
        {
            this.flat = flat;
            this.columnar = columnar;
            this.sum = sum;
        }

        private long evaluationBytes(long copyBytes, int rows)
        {
            // Next to the rows, which can all be in one peer group
            long outputBytes = 2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
            return switch (this) {
                // In place
                case INDEX, INDEX_RANKINGS, INDEX_COLUMNAR_SUM -> outputBytes;
                case FLAT -> copyBytes + outputBytes;
                // The values of both functions, with their null bits, wait with the copy
                case FLAT_COLUMNAR_SUM -> copyBytes + 2L * 9 * rows + outputBytes;
                // The room of a batch of partitions
                case FLAT_COLUMNAR_RANKINGS -> 5L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
            };
        }
    }

    @ParameterizedTest
    @CsvSource({
            "INDEX, true",
            "INDEX, false",
            "INDEX_COLUMNAR_SUM, true",
            "FLAT, true",
            "FLAT, false",
            "FLAT_COLUMNAR_SUM, true",
            "FLAT_COLUMNAR_SUM, false",
            "FLAT_COLUMNAR_RANKINGS, true",
            "FLAT_COLUMNAR_RANKINGS, false",
    })
    void testDrainWithinShare(Evaluation evaluation, boolean withinShare)
            throws Exception
    {
        // The input fits the budget without spilling. Nothing can reclaim the rows while they drain, so they
        // drain in memory only when they fit the driver's share next to their evaluation. Otherwise, though the
        // budget holds them, they become one run, which funds the final merge and room to evaluate partitions.
        // Almost all rows are in one peer group.
        int inputRows = 30_000;
        List<Page> input = pages(IntStream.range(0, inputRows).mapToObj(row -> new long[] {row, row % 100 == 0 ? row + 1 : 0, 0}).collect(toImmutableList()));
        long rowBytes;
        long drainBytes;
        if (evaluation.flat) {
            FlatSortBuffer reference = new FlatSortBuffer(spillFlatSort());
            input.forEach(reference::addPage);
            rowBytes = reference.retainedSizeInBytes();
            drainBytes = rowBytes + Math.max(reference.maxSortScratchBytes(), evaluation.evaluationBytes(reference.estimateCopyBytes(), inputRows));
            reference.release();
        }
        else {
            PagesIndex reference = INDEX_FACTORY.newPagesIndex(SPILL_TYPES, 10_000);
            input.forEach(reference::addPage);
            rowBytes = reference.getEstimatedSize().toBytes();
            reference.clear();
            drainBytes = rowBytes + evaluation.evaluationBytes(rowBytes, inputRows);
        }
        assertThat(rowBytes).isBetween(DataSize.of(6, MEGABYTE).toBytes(), DataSize.of(10, MEGABYTE).toBytes());
        // A lone driver's share is half the budget.
        long budget = 2 * (withinShare ? drainBytes : drainBytes - DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        TaskContext budgeted = harness.budgetedTask(DataSize.ofBytes(budget), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> output = new ArrayList<>();
        List<Long> operatorBytes = new ArrayList<>();
        List<Long> pageBytes = new ArrayList<>();
        harness.submit(spilling, values(input), ImmutableList.of(spillingWindow(2, evaluation)), sink(2, context -> batch -> {
            operatorBytes.add(windowBytes(context));
            pageBytes.add(requireNonNull(batch.stablePage()).getRetainedSizeInBytes());
            return output.add(TestingBatches.copy(batch));
        }), Optional.empty()).awaitSuccess();

        assertEqualsIgnoreOrder(rows(output), rows(inMemory(input, evaluation.sum ? Evaluation.INDEX : Evaluation.INDEX_RANKINGS)));
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(count(metrics, "Spill runs written")).isEqualTo(withinShare ? 0 : 1);
        if (withinShare && evaluation.flat && evaluation.columnar) {
            // The rows stay charged next to the page being delivered, and all pages but the last wait for the sum
            List<Long> evaluated = evaluation.sum ? pageBytes.subList(0, pageBytes.size() - 1) : pageBytes.subList(0, 1);
            assertThat(evaluated).isNotEmpty();
            assertThat(operatorBytes.getFirst()).isGreaterThanOrEqualTo(rowBytes + evaluated.stream().mapToLong(Long::longValue).sum());
        }
        assertSpillReleased(budgeted);
    }

    private static long windowBytes(ExecutionContext context)
    {
        return context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque();
    }

    @Test
    void testOneRowFirstPageStaysInMemory()
            throws Exception
    {
        // The budget holds both pages. The buffer's first allocations are not the cost of the one row they hold.
        TaskContext budgeted = harness.budgetedTask(DataSize.of(16, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> input = ImmutableList.of(page(ImmutableList.of(new long[] {0, 0, 0})), partitionedRows(5_500).getFirst());
        List<Page> output = new ArrayList<>();
        harness.submit(spilling, values(input), ImmutableList.of(spillingWindow(2, Evaluation.FLAT)), collect(2, output), Optional.empty()).awaitSuccess();

        assertEqualsIgnoreOrder(rows(output), rows(inMemory(input)));
        assertThat(count(spilling.getOperatorStats().get(1).getMetrics().getMetrics(), "Spill runs written")).isZero();
        assertSpillReleased(budgeted);
    }

    @ParameterizedTest
    @EnumSource(value = Evaluation.class, names = {"INDEX", "FLAT"})
    void testBudgetShrinkEvacuatesAndGrowthResumes(Evaluation evaluation)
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
        TestingExchangeDriver running = harness.submit(spilling, source, ImmutableList.of(spillingWindow(2, evaluation)), collect(2, output), Optional.empty());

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
    @CsvSource({"CANCEL, INDEX", "FAIL, INDEX", "STOP, INDEX", "CANCEL, FLAT_COLUMNAR_SUM", "FAIL, FLAT_COLUMNAR_SUM", "STOP, FLAT_COLUMNAR_SUM"})
    void testEndDuringSpilledFinalMerge(Ending ending, Evaluation evaluation)
            throws Exception
    {
        TaskContext budgeted = harness.budgetedTask(DataSize.of(7680, KILOBYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        RuntimeException failure = new RuntimeException("Failed downstream");
        AtomicInteger batches = new AtomicInteger();
        TestingExchangeDriver running = harness.submit(spilling, values(partitionedRows(22_000)), ImmutableList.of(spillingWindow(2, evaluation)), sink(2, context -> _ -> {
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
        harness.submit(spilling, source, ImmutableList.of(spillingWindow(2, Evaluation.INDEX)), collect(2, output), Optional.empty()).awaitSuccess();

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
            OperatorFactory window = spillingWindow(2, Evaluation.INDEX);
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPreGroupedPartialPartitionSpill(boolean flat)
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
        OperatorFactory spilling = windowFactory(
                SPILL_TYPES,
                ImmutableList.of(0, 1),
                ImmutableList.of(0),
                SPILL_ORDER,
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                functions,
                ImmutableList.of(),
                INDEX_FACTORY,
                flat ? Optional.of(spillFlatSort()) : Optional.empty(),
                Optional.of(new SpillPlan(storage, () -> SPILL_COMPARATOR, 2)));
        OperatorFactory memoryOnly = windowFactory(
                SPILL_TYPES,
                ImmutableList.of(0, 1),
                ImmutableList.of(0),
                SPILL_ORDER,
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                functions,
                ImmutableList.of(),
                INDEX_FACTORY,
                Optional.empty(),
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

    // A running sum over partitions of the first two channels, whose input is grouped on the first,
    // with the rows of each pre-group sorted and evaluated in this way
    private static OperatorFactory partialPreGroupedSum(Evaluation evaluation)
    {
        return windowFactory(
                PREFIX_TYPES,
                ImmutableList.of(0, 1),
                ImmutableList.of(0),
                ImmutableList.of(2),
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                ImmutableList.of(aggregate("sum", BIGINT, DEFAULT_FRAME)),
                evaluation.columnar ? ImmutableList.of(columnar("sum", ImmutableList.of(0), DEFAULT_FRAME, BIGINT).orElseThrow()) : ImmutableList.of(),
                INDEX_FACTORY,
                evaluation.flat ? FLAT_SORTS.compile(PREFIX_TYPES, ImmutableList.of(1, 2), ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_LAST)) : Optional.empty(),
                Optional.empty());
    }

    // rank() and a running sum of the first channel, or dense_rank(), over partitions of the second channel ordered by the third
    private static OperatorFactory spillableWindow(Optional<SpillPlan> spill, Evaluation evaluation)
    {
        FrameInfo frame = new FrameInfo(
                RANGE, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.of(2), Optional.of(ASC_NULLS_LAST), NO_OTHERS);
        ImmutableList.Builder<ColumnarFunction> columnarFunctions = ImmutableList.builder();
        ImmutableList.Builder<WindowFunctionDefinition> functions = ImmutableList.builder();
        functions.add(ranking("rank", frame));
        functions.add(evaluation.sum ? aggregate("sum", BIGINT, frame) : ranking("dense_rank", frame));
        if (evaluation.columnar) {
            columnarFunctions.add(columnar("rank", ImmutableList.of(), frame).orElseThrow());
            columnarFunctions.add((evaluation.sum ? columnar("sum", ImmutableList.of(0), frame, BIGINT) : columnar("dense_rank", ImmutableList.of(), frame)).orElseThrow());
        }
        return windowFactory(
                SPILL_TYPES,
                SPILL_PARTITIONS,
                ImmutableList.of(),
                SPILL_ORDER,
                ImmutableList.of(ASC_NULLS_LAST),
                0,
                functions.build(),
                columnarFunctions.build(),
                INDEX_FACTORY,
                evaluation.flat ? Optional.of(spillFlatSort()) : Optional.empty(),
                spill);
    }

    // Sorts the spill rows as the window merges its runs
    private static CompiledSort spillFlatSort()
    {
        return FLAT_SORTS.compile(SPILL_TYPES, WindowOperator.sortKeyChannels(SPILL_PARTITIONS, SPILL_ORDER), WindowOperator.sortKeyOrders(SPILL_PARTITIONS, ImmutableList.of(ASC_NULLS_LAST))).orElseThrow();
    }

    private OperatorFactory spillingWindow(int maxMergeFanIn, Evaluation evaluation)
    {
        LocalSpillStorage storage = new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false);
        return spillableWindow(Optional.of(new SpillPlan(storage, () -> SPILL_COMPARATOR, maxMergeFanIn)), evaluation);
    }

    // The same window over the same input, in memory under a budget it never reaches
    private List<Page> inMemory(List<Page> input)
            throws Exception
    {
        return inMemory(input, Evaluation.INDEX);
    }

    private List<Page> inMemory(List<Page> input, Evaluation evaluation)
            throws Exception
    {
        TaskContext roomy = harness.budgetedTask(DataSize.of(256, MEGABYTE), DataSize.of(512, MEGABYTE), headroom, spillSpace);
        DriverContext driver = roomy.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> output = new ArrayList<>();
        harness.submit(driver, values(input), ImmutableList.of(spillableWindow(Optional.empty(), evaluation)), collect(2, output), Optional.empty()).awaitSuccess();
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

    // Runs over borrowed batches whose long and double values are overwritten once each batch is released
    private List<Page> runBorrowed(List<Page> input, OperatorFactory operator)
            throws Exception
    {
        List<Page> copies = input.stream().map(TestV2WindowOperator::detach).collect(toImmutableList());
        Iterator<Page> released = copies.iterator();
        var source = batches(TestingBatchSource.of(copies).onRelease(() -> {
            Page page = released.next();
            for (int channel = 0; channel < page.getChannelCount(); channel++) {
                if (page.getBlock(channel).getUnderlyingValueBlock() instanceof LongArrayBlock values) {
                    fill(values.getRawValues(), -1);
                }
            }
        }));
        List<Page> output = new ArrayList<>();
        harness.submit(source, ImmutableList.of(operator), sink(2, _ -> collectPages(output))).awaitSuccess();
        return output;
    }

    // A copy that shares no array with the page, not even the value of a run-length encoded block
    private static Page detach(Page page)
    {
        int[] positions = IntStream.range(0, page.getPositionCount()).toArray();
        Block[] blocks = new Block[page.getChannelCount()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = BatchCopy.copy(page.getBlock(channel), positions, 0, positions.length);
        }
        return new Page(positions.length, blocks);
    }

    private static OperatorFactory globalRank(List<Type> types, int sortChannel)
    {
        return rank(types, ImmutableList.of(), sortChannel, ASC_NULLS_LAST, INDEX_FACTORY);
    }

    private static OperatorFactory rank(List<Type> types, List<Integer> partitions, SortOrder order)
    {
        return rank(types, partitions, 0, order, INDEX_FACTORY);
    }

    private static OperatorFactory rank(List<Type> types, List<Integer> partitions, int sortChannel, SortOrder order, PagesIndex.Factory pagesIndexFactory)
    {
        FrameInfo frame = new FrameInfo(
                RANGE, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), CURRENT_ROW, Optional.empty(), Optional.empty(), Optional.of(sortChannel), Optional.of(order), NO_OTHERS);
        return windowFactory(
                types,
                partitions,
                ImmutableList.of(),
                ImmutableList.of(sortChannel),
                ImmutableList.of(order),
                0,
                ImmutableList.of(ranking("rank", frame)),
                ImmutableList.of(),
                pagesIndexFactory,
                Optional.empty(),
                Optional.empty());
    }

    // A window over partitions of the first two channels ordered by the next two, whose input is grouped and sorted on some of them
    private static OperatorFactory groupedWindow(
            List<Integer> preGrouped,
            int preSortedPrefix,
            List<WindowFunctionDefinition> functions,
            List<ColumnarFunction> columnarFunctions,
            Optional<CompiledSort> compiledSort)
    {
        return windowFactory(
                COLUMNAR_TYPES,
                ImmutableList.of(0, 1),
                preGrouped,
                ImmutableList.of(2, 3),
                ImmutableList.of(ASC_NULLS_LAST, ASC_NULLS_LAST),
                preSortedPrefix,
                functions,
                columnarFunctions,
                INDEX_FACTORY,
                compiledSort,
                Optional.empty());
    }

    private static OperatorFactory columnarWindow(
            List<Type> types,
            List<Integer> partitions,
            List<Integer> order,
            List<WindowFunctionDefinition> functions,
            List<ColumnarFunction> columnarFunctions,
            Optional<CompiledSort> compiledSort)
    {
        return windowFactory(
                types,
                partitions,
                ImmutableList.of(),
                order,
                nCopies(order.size(), ASC_NULLS_LAST),
                0,
                functions,
                columnarFunctions,
                INDEX_FACTORY,
                compiledSort,
                Optional.empty());
    }

    // A window over all input channels, which regular partitions evaluate when the columnar functions are empty
    private static OperatorFactory windowFactory(
            List<Type> types,
            List<Integer> partitions,
            List<Integer> preGrouped,
            List<Integer> order,
            List<SortOrder> sortOrders,
            int preSortedPrefix,
            List<WindowFunctionDefinition> functions,
            List<ColumnarFunction> columnarFunctions,
            PagesIndex.Factory pagesIndexFactory,
            Optional<CompiledSort> compiledSort,
            Optional<SpillPlan> spill)
    {
        return WindowOperator.createOperatorFactory(
                1,
                ID,
                types,
                IntStream.range(0, types.size()).boxed().collect(toImmutableList()),
                partitions,
                preGrouped,
                order,
                sortOrders,
                preSortedPrefix,
                functions,
                ImmutableList.of(),
                new RegularPartitionerSupplier(),
                columnarFunctions,
                pagesIndexFactory,
                compiledSort,
                spill);
    }

    private static OperatorFactory aggregates(List<Type> types)
    {
        return windowFactory(
                types,
                ImmutableList.of(1),
                ImmutableList.of(),
                ImmutableList.of(),
                ImmutableList.of(),
                0,
                ImmutableList.of(aggregate("sum", types.getFirst(), DEFAULT_FRAME), aggregate("avg", types.getFirst(), DEFAULT_FRAME)),
                ImmutableList.of(),
                INDEX_FACTORY,
                Optional.empty(),
                Optional.empty());
    }

    private static FrameInfo growingFrame(WindowFrameType type, FrameBoundType end)
    {
        return new FrameInfo(type, UNBOUNDED_PRECEDING, Optional.empty(), Optional.empty(), end, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(), NO_OTHERS);
    }

    private static Optional<ColumnarFunction> columnar(String name, List<Integer> channels, FrameInfo frame, Type... types)
    {
        var function = FUNCTIONS.resolveFunction(name, fromTypes(types));
        return ColumnarWindow.columnarFunction(function, channels, frame);
    }

    private static WindowFunctionDefinition ranking(String name, FrameInfo frame)
    {
        var function = FUNCTIONS.resolveFunction(name, ImmutableList.of());
        return window(FUNCTIONS.getPlannerContext().getFunctionManager().getWindowFunctionSupplier(function), BIGINT, frame, false, ImmutableList.of());
    }

    private static WindowFunctionDefinition aggregate(String name, Type type, FrameInfo frame)
    {
        return aggregate(name, ImmutableList.of(0), frame, type);
    }

    private static WindowFunctionDefinition aggregate(String name, List<Integer> channels, FrameInfo frame, Type... types)
    {
        var function = FUNCTIONS.resolveFunction(name, fromTypes(types));
        var implementation = FUNCTIONS.getPlannerContext().getFunctionManager().getAggregationImplementation(function);
        var supplier = new AggregationWindowFunctionSupplier(function.signature(), implementation, function.functionNullability());
        return window(supplier, function.signature().getReturnType(), frame, false, ImmutableList.of(), channels);
    }
}
