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
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.RowPagesBuilder;
import io.trino.execution.v2.FailingSpillStorage.SpillFailure;
import io.trino.execution.v2.OrderByOperator.SpillPlan;
import io.trino.execution.v2.V2DriverHarness.MergedStreams;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.memory.MemoryPool;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatSortBuffer;
import io.trino.operator.FlatSortCodecCompiler;
import io.trino.operator.FlatSortCodecCompiler.CompiledSort;
import io.trino.operator.PageWithPositionComparator;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexOrdering;
import io.trino.operator.PipelineContext;
import io.trino.operator.TaskContext;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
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
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static com.google.common.util.concurrent.Uninterruptibles.awaitUninterruptibly;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.allocate;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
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
import static io.trino.execution.v2.memory.ReclaimPriority.EVACUATION;
import static io.trino.execution.v2.memory.ReclaimPriority.ROUTINE;
import static io.trino.memory.MemoryPoolListener.onMemoryReserved;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_FIRST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateTimeEncoding.packTimeWithTimeZone;
import static io.trino.spi.type.DateTimeEncoding.unpackTimeNanos;
import static io.trino.spi.type.TimeWithTimeZoneType.TIME_TZ_NANOS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEventually;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.Arrays.fill;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2OrderByOperator
{
    private static final List<Type> TYPES = ImmutableList.of(BIGINT, VARCHAR, VARCHAR);
    private static final PagesIndexOrdering ORDERING = new OrderingCompiler(new TypeOperators()).compilePagesIndexOrdering(
            ImmutableList.of(VARCHAR, BIGINT),
            ImmutableList.of(1, 0),
            ImmutableList.of(DESC_NULLS_LAST, ASC_NULLS_FIRST));
    private static final PagesIndex.Factory INDEX_FACTORY = new PagesIndex.TestingFactory(false);
    private static final OperatorFactory SORT = OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), TYPES, ORDERING, INDEX_FACTORY, Optional.empty());
    private static final FlatSortCodecCompiler FLAT_SORTS = new FlatSortCodecCompiler(new TypeOperators());
    private static final OperatorFactory FLAT_SORT = OrderByOperator.createOperatorFactory(
            1,
            new PlanNodeId("sort"),
            TYPES,
            FLAT_SORTS.compile(TYPES, ImmutableList.of(1, 0), ImmutableList.of(DESC_NULLS_LAST, ASC_NULLS_FIRST)).orElseThrow(),
            Optional.empty());

    private static final List<Type> SPILL_TYPES = ImmutableList.of(BIGINT, VARCHAR);
    private static final PagesIndexOrdering BY_KEY = new OrderingCompiler(new TypeOperators()).compilePagesIndexOrdering(
            ImmutableList.of(BIGINT),
            ImmutableList.of(0),
            ImmutableList.of(ASC_NULLS_FIRST));
    private static final PageWithPositionComparator BY_KEY_COMPARATOR = new OrderingCompiler(new TypeOperators()).compilePageWithPositionComparator(
            ImmutableList.of(BIGINT),
            ImmutableList.of(0),
            ImmutableList.of(ASC_NULLS_FIRST));
    private static final CompiledSort BY_KEY_FLAT = FLAT_SORTS.compile(SPILL_TYPES, ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST)).orElseThrow();
    // A TIME WITH TIME ZONE key has no sort key prefix, so the flat sort compares rows, with working memory for every row.
    private static final Type COMPARED_KEY = TIME_TZ_NANOS;
    private static final CompiledSort BY_COMPARED_FLAT = FLAT_SORTS.compile(ImmutableList.of(COMPARED_KEY), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST)).orElseThrow();
    private static final PageWithPositionComparator BY_COMPARED_COMPARATOR = new OrderingCompiler(new TypeOperators()).compilePageWithPositionComparator(
            ImmutableList.of(COMPARED_KEY),
            ImmutableList.of(0),
            ImmutableList.of(ASC_NULLS_LAST));
    private static final int SPILL_ROWS_PER_PAGE = 1024;
    // Funds a merge pass of two runs as well as a run write
    private static final long HEADROOM = DataSize.of(16, MEGABYTE).toBytes();

    private final V2DriverHarness harness = V2DriverHarness.create();
    private final TaskContext task = harness.task();
    private final DriverContext driver = harness.newDriver();
    private final SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
    private final MaintenanceHeadroom headroom = new MaintenanceHeadroom(HEADROOM);

    @TempDir
    private Path spillPath;

    @AfterEach
    void tearDown()
    {
        harness.close();
        assertThat(driver.getMemoryUsage()).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testStopDuringFlush(boolean stop)
            throws Exception
    {
        Page first = orders("P", 0);
        Page second = orders("P", first.getPositionCount());
        Page third = orders("F", 0);
        List<Page> result = new ArrayList<>();
        submit(FLAT_SORT, ImmutableList.of(third, second, first), _ -> new Sink()
        {
            @Override
            public boolean emit(Batch batch)
            {
                result.add(requireNonNull(batch.stablePage()));
                return !stop;
            }

            @Override
            public void finish()
            {
                assertThat(stop).isFalse();
                // The rows must be released before any downstream flush can block.
                assertThat(driver.getMemoryUsage()).isZero();
            }
        }).awaitSuccess();
        if (stop) {
            assertThat(result).singleElement().satisfies(page -> {
                assertThat(page.getPositionCount()).isBetween(1, first.getPositionCount());
                assertPageEquals(TYPES, page, first.getRegion(0, page.getPositionCount()));
            });
        }
        else {
            assertThat(result).hasSizeGreaterThan(1);
            assertSameDataInOrder(TYPES, result, ImmutableList.of(first, second, third));
        }
    }

    private static Page orders(String status, int start)
    {
        // The repeated payload expands when materialized, forcing output page
        // boundaries inside runs of equal leading keys.
        int positions = 1024;
        return new Page(
                createLongSequenceBlock(start, start + positions),
                RunLengthEncodedBlock.create(VARCHAR, utf8Slice(status), positions),
                RunLengthEncodedBlock.create(VARCHAR, allocate(DEFAULT_MAX_PAGE_SIZE_IN_BYTES / positions), positions));
    }

    private enum Outcome
    {
        CANCEL_INDEX_MEMORY,
        CANCEL_RESULT_MEMORY,
        CANCEL_OUTPUT,
        DRAIN,
    }

    @ParameterizedTest
    @EnumSource(Outcome.class)
    void testRetainedInputAndLastResult(Outcome outcome)
            throws Exception
    {
        int positions = 256;
        // Compact a region without modifying its producer. Materializing the repeated
        // payload makes the result larger than the input, so either wait is reachable.
        var keys = createLongSequenceBlock(0, 4096).getRegion(1, positions);
        Page input = new Page(
                keys,
                RunLengthEncodedBlock.create(VARCHAR, utf8Slice("O"), positions),
                RunLengthEncodedBlock.create(VARCHAR, allocate(512), positions));
        PagesIndex reference = INDEX_FACTORY.newPagesIndex(TYPES, 10_000);
        // Only the slack-heavy key region is compacted; compact RLE columns stay uncopied.
        reference.addPage(new Page(keys.copyRegion(0, positions), input.getBlock(1), input.getBlock(2)));
        long indexBytes = reference.getEstimatedSize().toBytes();
        long resultBytes = reference.getSortedPages().next().getRetainedSizeInBytes();
        reference.clear();
        long inputBytes = input.getRetainedSizeInBytes();
        assertThat(resultBytes).isGreaterThan(inputBytes);

        var pool = harness.memoryPool();
        var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        boolean growing = outcome == Outcome.CANCEL_INDEX_MEMORY;
        long blockedBytes = indexBytes + (growing ? inputBytes : resultBytes);
        pressure.setBytes(pool.getFreeBytes() - blockedBytes);
        var credit = SettableFuture.<Void>create();
        var pending = new AtomicReference<Page>();
        try {
            // The pages index keeps compact input blocks and copies only slack-heavy ones.
            var running = submit(SORT, ImmutableList.of(input), context -> batch -> {
                Page page = requireNonNull(batch.stablePage());
                pending.set(page);
                context.await(credit, OUTPUT);
                assertThat(BIGINT.getLong(page.getBlock(0), positions - 1)).isEqualTo(positions);
                return true;
            });
            running.assertBlocked(MEMORY);
            var operators = driver.getV2Accounting().operators();
            assertThat(input.getBlock(0)).isSameAs(keys);
            assertThat(operators.getFirst().operatorMemory().usedBytesOpaque()).isEqualTo(growing ? inputBytes : 0);
            assertThat(operators.get(1).operatorMemory().usedBytesOpaque()).isEqualTo(growing ? indexBytes : blockedBytes);
            assertThat(operators.get(1).outputPositions()).isZero();
            assertThat(driver.getMemoryUsage()).isEqualTo(blockedBytes);
            assertThat(pool.getFreeBytes()).isZero();
            assertThat(pending).hasValue(null);

            if (outcome == Outcome.CANCEL_OUTPUT || outcome == Outcome.DRAIN) {
                pressure.setBytes(0);
                running.assertBlocked(OUTPUT);
                // Inspect from a peer that needs the same scheduler slot.
                harness.runPeer(() -> {
                    Page page = pending.get();
                    assertThat(page.getRetainedSizeInBytes()).isEqualTo(resultBytes);
                    assertThat(((LongArrayBlock) page.getBlock(0)).getRawValues()).isNotSameAs(((LongArrayBlock) keys).getRawValues());
                    assertThat(operators.get(1).outputPositions()).isEqualTo(positions);
                    assertThat(operators.get(1).operatorMemory().emitSlotBytesOpaque()).isEqualTo(resultBytes);
                    assertThat(operators.get(1).operatorMemory().usedBytesOpaque()).isEqualTo(indexBytes + resultBytes);
                    assertThat(operators.getLast().operatorMemory().primarySlotBytesOpaque()).isZero();
                    assertThat(task.getMemoryReservation().toBytes()).isEqualTo(indexBytes + resultBytes);
                    assertThat(pool.getReservedBytes()).isEqualTo(indexBytes + resultBytes);
                });
            }
            if (outcome == Outcome.DRAIN) {
                credit.set(null);
                running.awaitSuccess();
            }
            else {
                running.cancel();
                credit.set(null);
            }
            assertThat(pool.getReservedBytes()).isEqualTo(pressure.getBytes());
        }
        finally {
            pressure.close();
        }
    }

    @Test
    void testBatchInputDetachesOnceAndChargesSharedLeavesOnce()
            throws Exception
    {
        RowType rowType = RowType.anonymous(ImmutableList.of(BIGINT, BIGINT));
        List<Type> types = ImmutableList.of(BIGINT, BIGINT, rowType);
        PagesIndexOrdering ordering = new OrderingCompiler(new TypeOperators()).compilePagesIndexOrdering(
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_FIRST));
        AtomicReference<PagesIndex> captured = new AtomicReference<>();
        PagesIndex.Factory capturingFactory = (indexTypes, expectedPositions) -> {
            PagesIndex pagesIndex = INDEX_FACTORY.newPagesIndex(indexTypes, expectedPositions);
            captured.set(pagesIndex);
            return pagesIndex;
        };
        OperatorFactory sort = OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), types, ordering, capturingFactory, Optional.empty());

        int rows = 1024;
        long[] leftValues = IntStream.range(0, rows).mapToLong(i -> rows - i).toArray();
        long[] rightValues = IntStream.range(0, rows).mapToLong(i -> i * 10L).toArray();
        Block leftBlock = new LongArrayBlock(rows, Optional.empty(), leftValues);
        Block rightBlock = new LongArrayBlock(rows, Optional.empty(), rightValues);
        AtomicReference<Long> chargedAfterEmit = new AtomicReference<>();
        AtomicReference<Long> rawIndexAfterEmit = new AtomicReference<>();
        AtomicReference<Boolean> leavesSharedInIndex = new AtomicReference<>();

        var source = V2DriverHarness.source(context -> output -> {
            assertThat(output.demand()).isEqualTo(Long.MAX_VALUE);
            Batch batch = Batch.source(rows, 2, _ -> false, channel -> channel == 0 ? leftBlock : rightBlock);
            try {
                // Expose [left, right, ROW(left, right)] so both leaves alias inside the row.
                output.emitFinal(batch.project(2, new int[] {0, 1, 2}, new Batch.Column[] {Batch.projectRow(0, 1)}));
            }
            finally {
                batch.release();
            }
            fill(leftValues, -1L);
            fill(rightValues, -2L);
            PagesIndex pagesIndex = captured.get();
            chargedAfterEmit.set(context.driverContext().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
            rawIndexAfterEmit.set(pagesIndex.getEstimatedSize().toBytes());
            RowBlock storedRow = (RowBlock) pagesIndex.getChannel(2).getFirst();
            leavesSharedInIndex.set(storedRow.getFieldBlock(0) == pagesIndex.getChannel(0).getFirst()
                    && storedRow.getFieldBlock(1) == pagesIndex.getChannel(1).getFirst());
        });
        List<Page> results = new ArrayList<>();
        harness.submit(driver, source, ImmutableList.of(sort), V2DriverHarness.collect(2, results), Optional.empty()).awaitSuccess();

        // Leaves stay shared in PagesIndex (no second compact copy) and are charged once, not twice.
        assertThat(leavesSharedInIndex).hasValue(true);
        long sharedBytes = leftBlock.getRetainedSizeInBytes() + rightBlock.getRetainedSizeInBytes();
        assertThat(chargedAfterEmit.get()).isEqualTo(rawIndexAfterEmit.get() - sharedBytes);

        // Mutated reader buffers must not corrupt the sorted output.
        assertThat(results).isNotEmpty();
        int rowIndex = 0;
        for (Page page : results) {
            RowBlock rowBlock = (RowBlock) page.getBlock(2);
            for (int i = 0; i < page.getPositionCount(); i++) {
                long expectedLeft = rowIndex + 1L;
                long expectedRight = (rows - 1 - rowIndex) * 10L;
                assertThat(BIGINT.getLong(page.getBlock(0), i)).isEqualTo(expectedLeft);
                assertThat(BIGINT.getLong(page.getBlock(1), i)).isEqualTo(expectedRight);
                assertThat(BIGINT.getLong(rowBlock.getFieldBlock(0), i)).isEqualTo(expectedLeft);
                assertThat(BIGINT.getLong(rowBlock.getFieldBlock(1), i)).isEqualTo(expectedRight);
                rowIndex++;
            }
        }
        assertThat(rowIndex).isEqualTo(rows);
    }

    @Test
    void testStableCompactPageRetainedWithoutCopying()
            throws Exception
    {
        List<Type> types = ImmutableList.of(BIGINT, VARCHAR);
        PagesIndexOrdering ordering = new OrderingCompiler(new TypeOperators()).compilePagesIndexOrdering(
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_FIRST));
        AtomicReference<PagesIndex> captured = new AtomicReference<>();
        PagesIndex.Factory capturingFactory = (indexTypes, expectedPositions) -> {
            PagesIndex pagesIndex = INDEX_FACTORY.newPagesIndex(indexTypes, expectedPositions);
            captured.set(pagesIndex);
            return pagesIndex;
        };
        OperatorFactory sort = OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), types, ordering, capturingFactory, Optional.empty());

        int rows = 256;
        Block keys = createLongSequenceBlock(0, rows);
        Block dictionary = createStringsBlock("alpha".repeat(16), "beta".repeat(16), "gamma".repeat(16), "delta".repeat(16));
        Block payload = DictionaryBlock.create(rows, dictionary, IntStream.range(0, rows).map(i -> i % 4).toArray());
        Page page = new Page(keys, payload);
        AtomicReference<Boolean> retainedDirectly = new AtomicReference<>();

        var source = V2DriverHarness.source(context -> output -> {
            assertThat(context.emitOwned(output, page)).isTrue();
            PagesIndex pagesIndex = captured.get();
            retainedDirectly.set(pagesIndex.getChannel(0).getFirst() == keys && pagesIndex.getChannel(1).getFirst() == payload);
        });
        List<Page> results = new ArrayList<>();
        harness.submit(driver, source, ImmutableList.of(sort), V2DriverHarness.collect(2, results), Optional.empty()).awaitSuccess();

        assertThat(retainedDirectly).hasValue(true);
        assertSameDataInOrder(types, results, ImmutableList.of(page));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testSpillUnderTightBudgetMergesInPasses(boolean flat)
            throws Exception
    {
        // The budget holds about a fifth of the input, and a fan-in of two merges the runs pairwise.
        TaskContext budgeted = harness.budgetedTask(DataSize.of(3, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> input = shuffledKeys(100);
        List<Page> output = new ArrayList<>();
        OperatorFactory sort = flat ? spillingFlatSort(newDirectExecutorService(), 2) : spillingIndexSort(newDirectExecutorService(), 2);
        harness.submit(spilling, V2DriverHarness.values(input), ImmutableList.of(sort), V2DriverHarness.collect(2, output), Optional.empty())
                .awaitSuccess();

        assertSameDataInOrder(SPILL_TYPES, output, ImmutableList.of(keyPage(LongStream.range(0, 100L * SPILL_ROWS_PER_PAGE).toArray())));
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        // At least two passes merge runs into runs before the final merge reads what remains.
        assertThat(count(metrics, "Spill merge passes")).isGreaterThanOrEqualTo(3);
        assertThat(count(metrics, "Spill runs written")).isGreaterThan(count(metrics, "Spill merge passes"));
        assertThat(count(metrics, "Spill reclaims")).isZero();
        assertSpillReleased(budgeted);
    }

    @Test
    void testStopDuringFinalMergeReportsReads()
            throws Exception
    {
        TaskContext budgeted = harness.budgetedTask(DataSize.of(32, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        harness.submit(spilling, V2DriverHarness.values(shuffledKeys(300)), ImmutableList.of(spillingFlatSort(newDirectExecutorService(), 8)), V2DriverHarness.sink(2, _ -> _ -> false), Optional.empty())
                .awaitSuccess();

        // The runs fit one final merge, so every byte read belongs to the merge that stopped after a page.
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(count(metrics, "Spill runs written")).isPositive();
        assertThat(metrics).doesNotContainKey("Spill merge passes");
        assertThat(count(metrics, "Spill disk bytes read")).isPositive();
        assertSpillReleased(budgeted);
    }

    @Test
    void testStopDuringSpilledFinalMerge()
            throws Exception
    {
        TaskContext budgeted = harness.budgetedTask(DataSize.of(3, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        AtomicInteger batches = new AtomicInteger();
        harness.submit(spilling, V2DriverHarness.values(shuffledKeys(100)), ImmutableList.of(spillingFlatSort(newDirectExecutorService(), 2)), V2DriverHarness.sink(2, _ -> _ -> {
            batches.incrementAndGet();
            assertThat(spillSpace.getCurrentBytes()).isPositive();
            return false;
        }), Optional.empty()).awaitSuccess();

        assertThat(batches).hasValue(1);
        assertSpillReleased(budgeted);
    }

    @ParameterizedTest
    @EnumSource(value = SpillFailure.class, names = {"APPEND", "SEAL"})
    void testSpillWriteFailure(SpillFailure point)
            throws Exception
    {
        TaskContext budgeted = harness.budgetedTask(DataSize.of(3, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        SpillPlan plan = spillPlan(newDirectExecutorService(), () -> BY_KEY_COMPARATOR, 2);
        FailingSpillStorage storage = new FailingSpillStorage(plan.storage(), point);
        storage.arm();
        OperatorFactory sort = OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), SPILL_TYPES, BY_KEY_FLAT, Optional.of(new SpillPlan(storage, plan.comparator(), plan.maxMergeFanIn())));
        harness.submit(spilling, V2DriverHarness.values(shuffledKeys(100)), ImmutableList.of(sort), V2DriverHarness.sink(2, _ -> _ -> true), Optional.empty())
                .assertFailedWith(storage.failure());
        assertSpillReleased(budgeted);
    }

    @ParameterizedTest
    @CsvSource({"true, true", "true, false", "false, true", "false, false"})
    void testDrainWithinShare(boolean flat, boolean withinShare)
            throws Exception
    {
        // The input fits the budget without spilling. Nothing can reclaim the rows while they drain, so they
        // drain in memory only when they fit the driver's share next to the delivered pages, which keep
        // their builder's spare capacity. Otherwise, though the budget holds them, they become one run.
        List<Page> input = shuffledKeys(20);
        long drainBytes;
        if (flat) {
            FlatSortBuffer reference = new FlatSortBuffer(BY_KEY_FLAT);
            input.forEach(reference::addPage);
            drainBytes = reference.retainedSizeInBytes() + 2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
            reference.release();
        }
        else {
            // Compact the input, so the sort retains it as the reference index does.
            input.forEach(Page::compact);
            PagesIndex reference = INDEX_FACTORY.newPagesIndex(SPILL_TYPES, 10_000);
            input.forEach(reference::addPage);
            drainBytes = reference.getEstimatedSize().toBytes() + 2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
            reference.clear();
        }
        // A lone driver's share is half the budget.
        long budget = withinShare ? 2 * drainBytes : drainBytes + DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
        TaskContext budgeted = harness.budgetedTask(DataSize.ofBytes(budget), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> output = new ArrayList<>();
        OperatorFactory sort = flat ? spillingFlatSort(newDirectExecutorService(), 2) : spillingIndexSort(newDirectExecutorService(), 2);
        harness.submit(spilling, V2DriverHarness.values(input), ImmutableList.of(sort), V2DriverHarness.collect(2, output), Optional.empty())
                .awaitSuccess();

        assertSameDataInOrder(SPILL_TYPES, output, ImmutableList.of(keyPage(LongStream.range(0, 20L * SPILL_ROWS_PER_PAGE).toArray())));
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(count(metrics, "Spill runs written")).isEqualTo(withinShare ? 0 : 1);
        assertThat(count(metrics, "Spill merge passes")).isEqualTo(withinShare ? 0 : 1);
        assertSpillReleased(budgeted);
    }

    @Test
    void testOneRowFirstPageStaysInMemory()
            throws Exception
    {
        // The budget holds both pages. The buffer's first allocations are not the cost of the one row they hold.
        TaskContext budgeted = harness.budgetedTask(DataSize.of(8, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> input = ImmutableList.of(keyPage(new long[] {SPILL_ROWS_PER_PAGE}), shuffledKeys(1).getFirst());
        List<Page> output = new ArrayList<>();
        harness.submit(spilling, V2DriverHarness.values(input), ImmutableList.of(spillingFlatSort(newDirectExecutorService(), 2)), V2DriverHarness.collect(2, output), Optional.empty())
                .awaitSuccess();

        assertSameDataInOrder(SPILL_TYPES, output, ImmutableList.of(keyPage(LongStream.rangeClosed(0, SPILL_ROWS_PER_PAGE).toArray())));
        assertThat(count(spilling.getOperatorStats().get(1).getMetrics().getMetrics(), "Spill runs written")).isZero();
        assertSpillReleased(budgeted);
    }

    @Test
    void testCancelDuringSpillWrite()
            throws Exception
    {
        CountDownLatch writeStarted = new CountDownLatch(1);
        CountDownLatch writeReleased = new CountDownLatch(1);
        // Hold every write before it runs, so the first one is in flight when the driver is canceled.
        ExecutorService gatedIo = new ThreadPoolExecutor(1, 1, 0, SECONDS, new LinkedBlockingQueue<>(), daemonThreadsNamed("test-gated-io-%s"))
        {
            @Override
            protected void beforeExecute(Thread thread, Runnable task)
            {
                writeStarted.countDown();
                awaitUninterruptibly(writeReleased);
            }
        };
        try {
            TaskContext budgeted = harness.budgetedTask(DataSize.of(3, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
            DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
            TestingExchangeDriver running = harness.submit(
                    spilling,
                    V2DriverHarness.values(shuffledKeys(40)),
                    ImmutableList.of(spillingFlatSort(listeningDecorator(gatedIo), 2)),
                    V2DriverHarness.sink(2, _ -> _ -> true),
                    Optional.empty());

            assertThat(writeStarted.await(10, SECONDS)).isTrue();
            // The next full buffer waits for the first write, holding a headroom ticket.
            running.assertBlocked(MEMORY);
            assertThat(headroom.availableBytes()).isLessThan(HEADROOM);
            running.owner().get(10, SECONDS).cancel();

            // Closing waits for the write in flight before deleting the partial run.
            assertThat(listFiles(spillPath)).hasSize(1);
            assertThat(running.done().isDone()).isFalse();
            writeReleased.countDown();
            assertThatThrownBy(() -> running.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
            assertSpillReleased(budgeted);
        }
        finally {
            writeReleased.countDown();
            gatedIo.shutdownNow();
        }
    }

    @ParameterizedTest
    @EnumSource(ReclaimPriority.class)
    void testBudgetShrinkSpillsAndGrowthResumes(ReclaimPriority priority)
            throws Exception
    {
        TaskContext budgeted = harness.budgetedTask(DataSize.of(32, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DynamicQueryBudget budget = budgeted.getQueryContext().getDynamicQueryBudget().orElseThrow();
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        List<Page> input = shuffledKeys(20);
        SettableFuture<Void> rest = SettableFuture.create();
        var source = V2DriverHarness.source(context -> output -> {
            for (Page page : input.subList(0, 10)) {
                output.emitPage(page);
            }
            context.await(rest, SOURCE);
            for (Page page : input.subList(10, 20)) {
                output.emitPage(page);
            }
        });
        List<Page> output = new ArrayList<>();
        TestingExchangeDriver running = harness.submit(spilling, source, ImmutableList.of(spillingFlatSort(newDirectExecutorService(), 2)), V2DriverHarness.collect(2, output), Optional.empty());

        running.assertBlocked(SOURCE);
        assertThat(budget.usedBytes()).isPositive();
        // Shrink the budget to zero: the parked driver writes its rows to a run and gives the memory back.
        budget.setBudget(0, priority);
        assertEventually(() -> {
            assertThat(budget.usedBytes()).isZero();
            assertThat(listFiles(spillPath)).hasSize(1);
        });
        running.assertBlocked(SOURCE);

        budget.setBudget(DataSize.of(32, MEGABYTE).toBytes(), ROUTINE);
        rest.set(null);
        running.awaitSuccess();

        assertSameDataInOrder(SPILL_TYPES, output, ImmutableList.of(keyPage(LongStream.range(0, 20L * SPILL_ROWS_PER_PAGE).toArray())));
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(count(metrics, "Spill reclaims")).isEqualTo(1);
        // Only a shrink at evacuation priority counts as an evacuation.
        assertThat(count(metrics, "Spill evacuations")).isEqualTo(priority == EVACUATION ? 1 : 0);
        assertThat(count(metrics, "Spill runs written")).isEqualTo(1);
        assertSpillReleased(budgeted);
    }

    @Test
    void testReclaimWhileBorrowedCopyWaits()
            throws Exception
    {
        TaskContext budgeted = harness.budgetedTask(DataSize.of(32, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
        DynamicQueryBudget budget = budgeted.getQueryContext().getDynamicQueryBudget().orElseThrow();
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        // Batches larger than the slack a driver can hold in its lease
        long rows = 32 * SPILL_ROWS_PER_PAGE;
        List<Page> input = ImmutableList.of(
                keyPage(LongStream.range(0, rows).map(row -> 2 * row + 1).toArray()),
                keyPage(LongStream.range(0, rows).map(row -> 2 * row).toArray()));
        // A peer holds the rest of the budget from the end of the first batch to the end of the second.
        // The copy of the second waits, and only the rows of the first can make room for it.
        AtomicLong peerBytes = new AtomicLong();
        var source = V2DriverHarness.batches(TestingBatchSource.of(input).onRelease(() -> {
            if (peerBytes.compareAndSet(0, DataSize.of(32, MEGABYTE).toBytes() - budget.usedBytes())) {
                assertThat(budget.reserveOrWait(budgeted.getTaskId(), "peer", peerBytes.get())).isDone();
            }
            else {
                budget.free(budgeted.getTaskId(), "peer", peerBytes.get());
            }
        }));
        List<Page> output = new ArrayList<>();
        harness.submit(spilling, source, ImmutableList.of(spillingIndexSort(newDirectExecutorService(), 2)), V2DriverHarness.collect(2, output), Optional.empty()).awaitSuccess();

        assertSameDataInOrder(SPILL_TYPES, output, ImmutableList.of(keyPage(LongStream.range(0, 2 * rows).toArray())));
        Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(count(metrics, "Spill reclaims")).isEqualTo(1);
        assertThat(count(metrics, "Spill runs written")).isEqualTo(1);
        assertSpillReleased(budgeted);
    }

    @Test
    void testDriversFinishingTogetherLeaveRoomDownstream()
            throws Exception
    {
        // Four drivers share one sort and finish their input together. Each driver's rows outgrow its share,
        // so every driver spills. One consumer merges their outputs, and the pages it buffers count against
        // the query budget.
        int drivers = 4;
        int pagesPerDriver = 100;
        List<Page> input = shuffledKeys(drivers * pagesPerDriver);
        try (V2DriverHarness parallel = V2DriverHarness.create(DataSize.of(32, MEGABYTE), TEST_SESSION, drivers);
                MergedStreams merged = V2DriverHarness.mergedStreams(2, drivers, 2, 0)) {
            TaskContext budgeted = parallel.budgetedTask(DataSize.of(24, MEGABYTE), DataSize.of(64, MEGABYTE), headroom, spillSpace);
            PipelineContext pipeline = budgeted.addPipelineContext(0, true, true, false);
            OperatorFactory sort = spillingFlatSort(newDirectExecutorService(), 2);
            SettableFuture<Void> end = SettableFuture.create();
            List<TestingExchangeDriver> running = new ArrayList<>();
            for (int driver = 0; driver < drivers; driver++) {
                List<Page> pages = input.subList(driver * pagesPerDriver, (driver + 1) * pagesPerDriver);
                var source = V2DriverHarness.source(context -> output -> {
                    for (Page page : pages) {
                        output.emitPage(page);
                    }
                    context.await(end, SOURCE);
                });
                running.add(parallel.submit(pipeline.addDriverContext(), source, ImmutableList.of(sort), merged.factory(), Optional.empty()));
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
                List<Page> pages = merged.taken(stream);
                assertThat(keys(pages)).isSorted();
                output.addAll(pages);
            }
            assertThat(keys(output).stream().sorted().toList()).isEqualTo(LongStream.range(0, (long) drivers * pagesPerDriver * SPILL_ROWS_PER_PAGE).boxed().toList());
            for (TestingExchangeDriver driver : running) {
                assertThat(count(driver.driver().getOperatorStats().get(1).getMetrics().getMetrics(), "Spill runs written")).isPositive();
            }
            assertSpillReleased(budgeted);
        }
    }

    private enum Input
    {
        EMPTY(0),
        ONE_ROW(1),
        PAGES(900),
        BORROWED_DICTIONARIES(900),
        RUN_LENGTH_ENCODED(900);

        private final int rows;

        Input(int rows)
        {
            this.rows = rows;
        }
    }

    // Rows are unique in their keys or equal in every column, so every correct sort orders them alike.
    private record SortCase(String name, List<Type> types, List<Integer> keys, List<SortOrder> orders, IntFunction<Object[]> row)
    {
        @Override
        public String toString()
        {
            return name;
        }
    }

    // The flat sort buffer's own tests cover its sort algorithms, such as the radix sort these few rows
    // never reach. This table covers the operator's handling of its input: every sort case runs on
    // ordinary pages, and one case runs on every input.
    static Stream<Arguments> testFlatSortMatchesPagesIndex()
    {
        SortCase multiKey = new SortCase("multi-key", ImmutableList.of(BIGINT, VARCHAR, BIGINT), ImmutableList.of(0, 2), ImmutableList.of(ASC_NULLS_LAST, DESC_NULLS_FIRST), key -> new Object[] {key % 7L, "p" + key, key / 7L});
        List<SortCase> cases = new ArrayList<>(ImmutableList.of(
                new SortCase("bigint", ImmutableList.of(BIGINT, VARCHAR), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_LAST), key -> new Object[] {(long) key, "v" + key}),
                multiKey,
                new SortCase("long common prefix", ImmutableList.of(VARCHAR), ImmutableList.of(0), ImmutableList.of(DESC_NULLS_LAST), key -> new Object[] {"x".repeat(100) + key}),
                new SortCase("compared", ImmutableList.of(COMPARED_KEY, BIGINT), ImmutableList.of(0), ImmutableList.of(ASC_NULLS_FIRST), key -> key % 11 == 0
                        ? new Object[] {null, -1L}
                        : new Object[] {packTimeWithTimeZone(key, 0), (long) key})));
        for (SortOrder order : SortOrder.values()) {
            cases.add(new SortCase("nullable " + order, ImmutableList.of(BIGINT, BIGINT), ImmutableList.of(0), ImmutableList.of(order), key -> key % 5 == 0
                    ? new Object[] {null, null}
                    : new Object[] {(long) key, (long) -key}));
        }
        return Stream.concat(
                cases.stream().map(sortCase -> Arguments.of(sortCase, Input.PAGES)),
                Stream.of(Input.values()).filter(input -> input != Input.PAGES).map(input -> Arguments.of(multiKey, input)));
    }

    @ParameterizedTest
    @MethodSource
    void testFlatSortMatchesPagesIndex(SortCase sortCase, Input input)
            throws Exception
    {
        List<Type> keyTypes = sortCase.keys().stream().map(sortCase.types()::get).collect(toImmutableList());
        CompiledSort compiledSort = FLAT_SORTS.compile(sortCase.types(), sortCase.keys(), sortCase.orders()).orElseThrow();
        List<Page> flat = sortAll(OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), sortCase.types(), compiledSort, Optional.empty()), sortCase, input);
        // The pages index is the fallback for a sort whose flat code cannot be generated.
        PagesIndexOrdering ordering = new OrderingCompiler(new TypeOperators()).compilePagesIndexOrdering(keyTypes, sortCase.keys(), sortCase.orders());
        List<Page> index = sortAll(OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), sortCase.types(), ordering, INDEX_FACTORY, Optional.empty()), sortCase, input);

        assertThat(flat.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(input.rows);
        assertSameDataInOrder(sortCase.types(), flat, index);
    }

    private List<Page> sortAll(OperatorFactory sort, SortCase sortCase, Input input)
            throws Exception
    {
        RowPagesBuilder rows = rowPagesBuilder(sortCase.types());
        for (int row = 0; row < input.rows; row++) {
            if (row % 300 == 0) {
                rows.pageBreak();
            }
            rows.row(sortCase.row().apply(row * 7919 % input.rows));
        }
        List<Page> pages = rows.build();
        if (input == Input.RUN_LENGTH_ENCODED) {
            // Every row of a page repeats its first row.
            pages = pages.stream()
                    .map(page -> new Page(page.getPositionCount(), IntStream.range(0, page.getChannelCount())
                            .mapToObj(channel -> RunLengthEncodedBlock.create(page.getBlock(channel).getSingleValueBlock(0), page.getPositionCount()))
                            .toArray(Block[]::new)))
                    .toList();
        }
        EndpointFactory<Source> source = V2DriverHarness.values(pages);
        if (input == Input.BORROWED_DICTIONARIES) {
            // Each batch borrows dictionary ids that its reader overwrites once the batch is released.
            List<int[]> ids = new ArrayList<>();
            List<Page> borrowed = new ArrayList<>();
            for (Page page : pages) {
                int positions = page.getPositionCount();
                int[] pageIds = IntStream.range(0, positions).map(position -> positions - 1 - position).toArray();
                ids.add(pageIds);
                Block[] blocks = new Block[page.getChannelCount()];
                for (int channel = 0; channel < blocks.length; channel++) {
                    blocks[channel] = DictionaryBlock.create(positions, page.getBlock(channel), pageIds);
                }
                borrowed.add(new Page(positions, blocks));
            }
            AtomicInteger released = new AtomicInteger();
            source = V2DriverHarness.batches(TestingBatchSource.of(borrowed).onRelease(() -> fill(ids.get(released.getAndIncrement()), 0)));
        }
        DriverContext sorting = harness.newDriver();
        List<Page> output = new ArrayList<>();
        harness.submit(sorting, source, ImmutableList.of(sort), V2DriverHarness.collect(2, output), Optional.empty()).awaitSuccess();
        assertThat(sorting.getMemoryUsage()).isZero();
        return output;
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFlatSortSpillsNearCap(boolean reclaim)
            throws Exception
    {
        // The sort's working memory is more than the room a drain keeps for its output pages.
        int rows = 768 * 1024;
        List<Page> input = comparedKeys(rows);
        FlatSortBuffer reference = new FlatSortBuffer(BY_COMPARED_FLAT);
        input.forEach(reference::addPage);
        long retained = reference.retainedSizeInBytes();
        long scratch = reference.maxSortScratchBytes();
        reference.release();
        assertThat(scratch).isGreaterThan(2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES);

        // A lone driver's share, half the budget, holds the rows and the output pages.
        long budgetBytes = 2 * retained + DataSize.of(8, MEGABYTE).toBytes();
        TaskContext budgeted = harness.budgetedTask(DataSize.ofBytes(budgetBytes), DataSize.of(256, MEGABYTE), headroom, spillSpace);
        DynamicQueryBudget budget = budgeted.getQueryContext().getDynamicQueryBudget().orElseThrow();
        DriverContext spilling = budgeted.addPipelineContext(0, true, true, false).addDriverContext();
        // Unless the budget reclaims the rows, a peer leaves room for them and the output pages, but
        // not for the sort's working memory next to them, so the rows spill as they arrive.
        long peerBytes = reclaim ? 0 : budgetBytes - retained - 2L * DEFAULT_MAX_PAGE_SIZE_IN_BYTES - 64 * 1024;
        assertThat(budget.reserveOrWait(budgeted.getTaskId(), "peer", peerBytes)).isDone();
        try {
            SettableFuture<Void> end = SettableFuture.create();
            var source = V2DriverHarness.source(context -> output -> {
                for (Page page : input) {
                    output.emitPage(page);
                }
                context.await(end, SOURCE);
            });
            OperatorFactory sort = OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), ImmutableList.of(COMPARED_KEY), BY_COMPARED_FLAT, Optional.of(spillPlan(newDirectExecutorService(), () -> BY_COMPARED_COMPARATOR, 2)));
            List<Page> output = new ArrayList<>();
            // The old sort grew query memory while holding a headroom ticket, which fails the driver.
            TestingExchangeDriver running = harness.submit(spilling, source, ImmutableList.of(sort), V2DriverHarness.collect(2, output), Optional.empty());
            running.assertBlocked(SOURCE);
            if (reclaim) {
                // The reclaim sorts within the storage charge, so the query's memory does not grow.
                MemoryPool pool = budgeted.getQueryContext().getMemoryPool();
                long held = pool.getQueryMemoryReservation(budgeted.getTaskId().queryId());
                AtomicLong peak = new AtomicLong();
                pool.addListener(onMemoryReserved(reserved -> peak.accumulateAndGet(reserved.getQueryMemoryReservation(budgeted.getTaskId().queryId()), Math::max)));
                budget.setBudget(0, ROUTINE);
                assertEventually(() -> assertThat(budget.usedBytes()).isZero());
                assertThat(peak.get()).isLessThanOrEqualTo(held);
                budget.setBudget(budgetBytes, ROUTINE);
            }
            else {
                // The rows spilled while they arrived, before the input ended.
                assertThat(listFiles(spillPath)).isNotEmpty();
            }
            end.set(null);
            running.awaitSuccess();

            long[] keys = output.stream()
                    .flatMapToLong(page -> IntStream.range(0, page.getPositionCount()).mapToLong(position -> unpackTimeNanos(COMPARED_KEY.getLong(page.getBlock(0), position))))
                    .toArray();
            assertThat(keys).isEqualTo(LongStream.range(0, rows).toArray());
            Map<String, Metric<?>> metrics = spilling.getOperatorStats().get(1).getMetrics().getMetrics();
            assertThat(count(metrics, "Spill reclaims")).isEqualTo(reclaim ? 1 : 0);
            assertThat(count(metrics, "Spill runs written")).isPositive();
        }
        finally {
            budget.free(budgeted.getTaskId(), "peer", peerBytes);
        }
        assertSpillReleased(budgeted);
    }

    @Test
    void testFlatSortFailsAtLimitWithoutRoomToSort()
            throws Exception
    {
        List<Page> input = comparedKeys(128 * 1024);
        FlatSortBuffer reference = new FlatSortBuffer(BY_COMPARED_FLAT);
        input.forEach(reference::addPage);
        long retained = reference.retainedSizeInBytes();
        long limit = retained + reference.maxSortScratchBytes() / 2;
        reference.release();

        // Without spill the rows fit the limit, but the sort's working memory next to them does not.
        ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-order-by-limit-%s"));
        try {
            TaskContext limited = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.ofBytes(limit), DataSize.ofBytes(limit));
            DriverContext sorting = limited.addPipelineContext(0, true, true, false).addDriverContext();
            OperatorFactory sort = OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), ImmutableList.of(COMPARED_KEY), BY_COMPARED_FLAT, Optional.empty());
            var source = V2DriverHarness.values(input);
            var sink = V2DriverHarness.sink(2, _ -> _ -> true);
            try (source; sink) {
                assertTrinoExceptionThrownBy(() -> Driver.run(sorting, V2DriverHarness.syncControl(), source, ImmutableList.of(sort), sink, Optional.empty(), () -> {}))
                        .isInstanceOf(ExceededMemoryLimitException.class)
                        .hasErrorCode(EXCEEDED_LOCAL_MEMORY_LIMIT);
            }
            assertThat(sorting.getOperatorStats().get(1).getPeakUserMemoryReservation().toBytes()).isGreaterThanOrEqualTo(retained);
            assertThat(sorting.getMemoryUsage()).isZero();
            assertThat(limited.getMemoryReservation().toBytes()).isZero();
        }
        finally {
            executor.shutdownNow();
        }
    }

    // TIME WITH TIME ZONE keys in UTC whose nanos are a permutation of the row numbers
    private static List<Page> comparedKeys(int rows)
    {
        int pageRows = 8192;
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        for (int start = 0; start < rows; start += pageRows) {
            long[] keys = LongStream.range(start, start + pageRows).map(row -> packTimeWithTimeZone(row * 7919 % rows, 0)).toArray();
            pages.add(new Page(new LongArrayBlock(pageRows, Optional.empty(), keys)));
        }
        return pages.build();
    }

    private static List<Long> keys(List<Page> pages)
    {
        List<Long> keys = new ArrayList<>();
        for (Page page : pages) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                keys.add(BIGINT.getLong(page.getBlock(0), position));
            }
        }
        return keys;
    }

    private OperatorFactory spillingFlatSort(ListeningExecutorService io, int maxMergeFanIn)
    {
        return OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), SPILL_TYPES, BY_KEY_FLAT, Optional.of(spillPlan(io, () -> BY_KEY_COMPARATOR, maxMergeFanIn)));
    }

    private OperatorFactory spillingIndexSort(ListeningExecutorService io, int maxMergeFanIn)
    {
        return OrderByOperator.createOperatorFactory(1, new PlanNodeId("sort"), SPILL_TYPES, BY_KEY, INDEX_FACTORY, Optional.of(spillPlan(io, () -> BY_KEY_COMPARATOR, maxMergeFanIn)));
    }

    private SpillPlan spillPlan(ListeningExecutorService io, Supplier<PageWithPositionComparator> comparator, int maxMergeFanIn)
    {
        return new SpillPlan(new LocalSpillStorage(io, TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, NONE, false), comparator, maxMergeFanIn);
    }

    private void assertSpillReleased(TaskContext budgeted)
            throws Exception
    {
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(budgeted.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(HEADROOM);
    }

    static long count(Map<String, Metric<?>> metrics, String name)
    {
        return metrics.containsKey(name) ? ((LongCount) metrics.get(name)).getTotal() : 0;
    }

    // Unique keys in a random order, each with a payload derived from its key
    private static List<Page> shuffledKeys(int pages)
    {
        List<Long> keys = new ArrayList<>(LongStream.range(0, (long) pages * SPILL_ROWS_PER_PAGE).boxed().toList());
        Collections.shuffle(keys, new Random(42));
        ImmutableList.Builder<Page> input = ImmutableList.builder();
        for (int page = 0; page < pages; page++) {
            input.add(keyPage(keys.subList(page * SPILL_ROWS_PER_PAGE, (page + 1) * SPILL_ROWS_PER_PAGE).stream().mapToLong(Long::longValue).toArray()));
        }
        return input.build();
    }

    private static Page keyPage(long[] keys)
    {
        return new Page(
                createLongsBlock(LongStream.of(keys).boxed().collect(toImmutableList())),
                createStringsBlock(LongStream.of(keys).mapToObj(key -> "%0100d".formatted(key)).collect(toImmutableList())));
    }

    private TestingExchangeDriver submit(OperatorFactory sort, List<Page> pages, Function<ExecutionContext, Sink> createSink)
    {
        return harness.submit(driver, V2DriverHarness.values(pages), ImmutableList.of(sort), V2DriverHarness.sink(2, createSink), Optional.empty());
    }
}
