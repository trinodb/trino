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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ForwardingListeningExecutorService;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.ListeningExecutorService;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.slice.XxHash64;
import io.airlift.stats.TestingGcMonitor;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskState;
import io.trino.execution.TaskStateMachine;
import io.trino.execution.buffer.CompressionCodec;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.execution.v2.MemoryPressureFixture.Charge;
import io.trino.execution.v2.MemoryPressureFixture.ChargeRecorder;
import io.trino.execution.v2.memory.DriverMemoryLease;
import io.trino.execution.v2.memory.DynamicQueryBudget;
import io.trino.execution.v2.memory.DynamicQueryBudget.BudgetMode;
import io.trino.execution.v2.memory.MaintenanceHeadroom;
import io.trino.execution.v2.memory.ReclaimPriority;
import io.trino.execution.v2.memory.SpillableOwner;
import io.trino.execution.v2.memory.V2OperatorMemory.Slot;
import io.trino.execution.v2.scheduler.DriverScheduler;
import io.trino.execution.v2.spill.LocalSpillStorage;
import io.trino.execution.v2.spill.SpillRunHandle;
import io.trino.execution.v2.spill.SpillRunReader;
import io.trino.execution.v2.spill.SpillRunWriter;
import io.trino.execution.v2.spill.SpillStorage;
import io.trino.memory.MemoryPool;
import io.trino.memory.QueryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.DriverYieldScanner;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.TaskContext;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.operator.aggregation.partial.PartialAggregationController;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.QueryId;
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.metrics.Metric;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.BigintType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.SpillSpaceTracker;
import io.trino.spiller.SpillerStats;
import io.trino.sql.gen.lambda.BinaryFunctionInterface;
import io.trino.sql.planner.plan.AggregationNode.Step;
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
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static com.google.common.io.MoreFiles.listFiles;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static com.google.common.util.concurrent.MoreExecutors.listeningDecorator;
import static com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.CompressionCodec.LZ4;
import static io.trino.execution.v2.ExecutionContext.MEMORY_BUDGET_WAIT_TIME_METRIC;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.TestingHashAggregation.hashAggregation;
import static io.trino.execution.v2.V2DriverHarness.executionContext;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.execution.v2.V2DriverHarness.syncControl;
import static io.trino.execution.v2.V2DriverHarness.values;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.Assert.assertEventually;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.Executors.newSingleThreadExecutor;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.params.provider.Arguments.arguments;

@Timeout(60)
final class TestV2HashAggregationSpill
{
    private static final PlanNodeId PLAN_NODE_ID = new PlanNodeId("hash_agg_spill");
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(TYPE_OPERATORS);
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, HASH_COMPILER);
    private static final FusedAggregationCompiler FUSED_AGGREGATION_COMPILER = new FusedAggregationCompiler();
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final TestingAggregationFunction COUNT = FUNCTIONS.getAggregateFunction("count", ImmutableList.of());
    private static final TestingAggregationFunction SUM_BIGINT = FUNCTIONS.getAggregateFunction("sum", fromTypes(BIGINT));
    private static final TestingAggregationFunction AVG_DOUBLE = FUNCTIONS.getAggregateFunction("avg", fromTypes(DOUBLE));
    private static final TestingAggregationFunction MIN_VARCHAR = FUNCTIONS.getAggregateFunction("min", fromTypes(VARCHAR));
    private static final TestingAggregationFunction MAX_VARCHAR = FUNCTIONS.getAggregateFunction("max", fromTypes(VARCHAR));
    private static final TestingAggregationFunction ARRAY_AGG_VARCHAR = FUNCTIONS.getAggregateFunction("array_agg", fromTypes(VARCHAR));
    private static final ArrayType VARCHAR_ARRAY_TYPE = new ArrayType(VARCHAR);
    private static final MapType MAP_TYPE = new MapType(VARCHAR, BIGINT, TYPE_OPERATORS);
    private static final RowType ROW_TYPE = RowType.anonymousRow(BIGINT, VARCHAR);
    private static final List<Type> ARRAY_AGG_INPUT_TYPES = ImmutableList.of(BIGINT, VARCHAR);
    private static final List<AggregatorFactory> ARRAY_AGG = ImmutableList.of(
            ARRAY_AGG_VARCHAR.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()));
    private static final String LARGE_VALUE = "x".repeat(4_096);

    @TempDir
    private Path spillPath;

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-hashagg-spill-%s"));

    @AfterEach
    void tearDown()
    {
        executor.shutdownNow();
    }

    @Test
    void testPartialFlushesDownstreamOnBudgetHitWithoutDiskIo()
            throws Exception
    {
        List<Page> input = buildMultiBatchInput(18, 800, 14_000);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), rawAggregators(SINGLE), input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());

        // Huge maxPartialMemory (64 MiB), tight query budget (2 MiB): PARTIAL must flush downstream without spilling
        TaskContext partialTask = createV2Task("partial_budget_hit", DataSize.of(2, MEGABYTE), headroom, spillSpace);
        OperatorFactory partialFactory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                PARTIAL,
                rawAggregators(PARTIAL),
                100,
                DataSize.of(64, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        List<Page> partialPages = new ArrayList<>();
        AtomicInteger earlyEmits = new AtomicInteger();
        Map<String, Metric<?>> partialMetrics;
        DriverContext partialDriver = partialTask.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext partialContext = executionContext(partialDriver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        try (Operator operator = partialFactory.createOperator(partialContext)) {
            for (Page page : input) {
                assertThat(operator.process(fromPage(page), batch -> {
                    earlyEmits.incrementAndGet();
                    partialPages.add(TestingBatches.copy(batch));
                    return true;
                })).isTrue();
            }
            operator.finish(batch -> {
                partialPages.add(TestingBatches.copy(batch));
                return true;
            });
        }
        finally {
            partialMetrics = partialContext.stats().toOperatorStats().getMetrics().getMetrics();
            assertThat(partialDriver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(partialContext);
        }

        // Flushed early on budget hit with zero disk I/O and no spill metrics
        assertThat(earlyEmits.get()).isGreaterThan(0);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(partialMetrics).doesNotContainKeys("Spill count", "Spill runs written");

        // Also run INTERMEDIATE under tight budget -> flushes downstream without disk I/O
        TaskContext intermediateTask = createV2Task("intermediate_budget_hit", DataSize.of(2, MEGABYTE), headroom, spillSpace);
        OperatorFactory intermediateFactory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                INTERMEDIATE,
                intermediateAggregators(INTERMEDIATE, 2),
                100,
                DataSize.of(64, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);
        List<Page> intermediatePages = runOperator(intermediateTask, intermediateFactory, partialPages).pages();
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();

        // Finalize and verify exact parity against unspilled SINGLE
        List<Page> actual = runUnspilled(FINAL, keyTypes, ImmutableList.of(0, 1), intermediateAggregators(FINAL, 2), intermediatePages);
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, actual).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());
    }

    @Test
    void testFirstBuilderCachesHashesOnlyWhenSpillable()
            throws Exception
    {
        // A single VARCHAR key does not cache hashes unless spillable=true (GroupByHash.shouldCacheHashValue).
        // Verify builder #1 caches hashes when the operator can spill, and leaves the FAIL_AT_BUDGET and PARTIAL
        // layouts unchanged.
        int groups = 16_384;
        List<Page> input = buildMultiBatchInput(16, 1024, groups);
        DataSize queryBudget = DataSize.of(256, MEGABYTE);
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());

        long failsAtBudget = measureFirstBuilderMemoryBytes(
                createV2Task("hash_cache_fails_at_budget", queryBudget, headroom, spillSpace, BudgetMode.FAIL_AT_BUDGET),
                SINGLE,
                storage,
                input);
        long spilling = measureFirstBuilderMemoryBytes(
                createV2Task("hash_cache_spilling", queryBudget, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET),
                SINGLE,
                storage,
                input);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();

        long partial = measureFirstBuilderMemoryBytes(
                createV2Task("hash_cache_partial", queryBudget, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET),
                PARTIAL,
                storage,
                input);

        assertThat(spilling - failsAtBudget).isGreaterThanOrEqualTo((long) groups * Long.BYTES);
        assertThat(partial).isEqualTo(failsAtBudget);
    }

    @ParameterizedTest
    @MethodSource("hashGrowth")
    void testReservedHeadroomCoversOnlyHashGrowth(Type keyType, Block keys, Block newKeys, int expectedGroups, boolean countAndSum)
            throws Exception
    {
        TaskContext task = createV2Task("hash_growth", DataSize.of(256, MEGABYTE), new MaintenanceHeadroom(0), new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        List<AggregatorFactory> aggregations = countAndSum
                ? ImmutableList.of(COUNT.createAggregatorFactory(PARTIAL, ImmutableList.of(), OptionalInt.empty()), SUM_BIGINT.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty()))
                : ImmutableList.of();
        try (Operator operator = groupedKeys(keyType, expectedGroups, aggregations).createOperator(context)) {
            assertThat(operator.process(fromPage(new Page(keys)), _ -> true)).isTrue();

            // The operator reserves the headroom before it loads the keys, and the hash grows after that
            AtomicLong reserved = new AtomicLong();
            Batch batch = batchOf(newKeys.getPositionCount(), _ -> {
                reserved.set(context.stats().operatorMemory().usedBytesOpaque());
                return newKeys;
            });
            assertThat(operator.process(batch, _ -> true)).isTrue();
            assertThat(context.stats().operatorMemory().peakBytesOpaque()).isEqualTo(reserved.get());

            // With no new groups, a batch of this partial step stays within the driver's lease cushion, so the query pool
            // sees no reservation
            MemoryPool pool = task.getQueryContext().getMemoryPool();
            long poolReserved = pool.getReservedBytes();
            AtomicInteger poolReservations = new AtomicInteger();
            pool.addListener(_ -> poolReservations.incrementAndGet());
            for (int i = 0; i < 3; i++) {
                assertThat(operator.process(fromPage(new Page(newKeys)), _ -> true)).isTrue();
            }
            assertThat(poolReservations.get()).isZero();
            assertThat(pool.getReservedBytes()).isEqualTo(poolReserved);
        }
        finally {
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
    }

    private static List<Arguments> hashGrowth()
    {
        // The first keys fill a table of 65,536 slots nearly up to its limit, which is 7/8 for doubles and 3/4 for integers. The
        // integers are too far apart for a dense table, except when there is only a null at first. In the last case the table
        // has room for every key and the second batch repeats them, 100,000 positions whose flat state rows, were they all new
        // groups, would outgrow the driver's 1 MiB lease cushion.
        return ImmutableList.of(
                arguments(DOUBLE, createDoubleSequenceBlock(0, 56_000), createDoubleSequenceBlock(56_000, 60_000), 100, false),
                arguments(INTEGER, createDistantIntegers(0, 48_000), createDistantIntegers(48_000, 52_000), 100, false),
                arguments(INTEGER, new IntArrayBlock(1, Optional.of(new long[1]), new int[1]), createDistantIntegers(0, 4_000), 100, false),
                arguments(BIGINT, createDistantLongs(0, 1_000), new LongArrayBlock(100_000, Optional.empty(), range(0, 100_000).mapToLong(i -> i % 1_000 * 40_000L).toArray()), 100_000, true));
    }

    private static Block createDistantIntegers(int start, int end)
    {
        return new IntArrayBlock(end - start, Optional.empty(), range(start, end).map(i -> i * 40_000).toArray());
    }

    private static Block createDistantLongs(int start, int end)
    {
        return new LongArrayBlock(end - start, Optional.empty(), range(start, end).mapToLong(i -> i * 40_000L).toArray());
    }

    @Test
    void testStateRowsChargedBeforeTheyGrowAndRefusalSpillsAfterPage()
            throws Exception
    {
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("rows_growth_spill", DataSize.of(32, MEGABYTE), headroom, spillSpace);
        DynamicQueryBudget budget = task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        // Flat state rows of count and sum, 17 bytes each, and a table sized for every key, so the hash never grows
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                SINGLE,
                ImmutableList.of(
                        COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                        SUM_BIGINT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                20_000,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                createStorage(LZ4, false));
        var pipeline = task.addPipelineContext(0, true, true, false);
        DriverMemoryLease peerLease = task.getV2TaskMemory().newDriverLease(() -> false);
        Slot peerSlot = peerLease.newOperatorMemory().allocateSlot("Peer");
        DriverContext driver = pipeline.addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        List<Page> output = new ArrayList<>();
        try (MemoryPressureFixture pressure = MemoryPressureFixture.on(task);
                Operator operator = factory.createOperator(context)) {
            HashAggregationOperator aggregation = (HashAggregationOperator) operator;
            // The first page creates slab 0 for 1,000 rows, and the second, of the same keys, reserves the flush headroom.
            assertThat(operator.process(fromPage(new Page(createDistantLongs(0, 1_000))), _ -> true)).isTrue();
            assertThat(operator.process(fromPage(new Page(createDistantLongs(0, 1_000))), _ -> true)).isTrue();

            // Leave the query 200 KiB, too little for a lease cushion, so every charge above the reservation reaches the pool
            context.memoryLease().trimToExact();
            peerLease.updateSlot(peerSlot, budget.budgetBytes() - budget.usedBytes() - DataSize.of(200, KILOBYTE).toBytes());
            peerLease.trimToExact();

            List<Long> chargedBuilderBytes = new ArrayList<>();
            ChargeRecorder recorder = pressure.record(context.stats(), HashAggregationOperator.class, 0)
                    .onCharge((_, _) -> chargedBuilderBytes.add(aggregation.builderBytes()));
            long flushHeadroom = DataSize.of(1, MEGABYTE).toBytes();

            // 5,000 new groups grow slab 0 to 6,000 rows, charged with the page's group ids between the hash and the allocation
            long before = aggregation.builderBytes();
            assertThat(operator.process(fromPage(new Page(createDistantLongs(1_000, 6_000))), _ -> true)).isTrue();
            long charged = before + sizeOfByteArray(6_000 * 17) + sizeOfIntArray(5_000);
            assertThat(recorder.charges()).containsExactly(new Charge(
                    "tryReserveOrShrink",
                    roundUp64KiB(before + sizeOfIntArray(5_000) + flushHeadroom),
                    roundUp64KiB(charged + flushHeadroom)));
            assertThat(chargedBuilderBytes).containsExactly(charged);
            assertThat(aggregation.builderBytes()).isEqualTo(before + sizeOfByteArray(6_000 * 17) - sizeOfByteArray(1_000 * 17));

            // 5,000 more need slab 0 to grow to 11,000 rows, a charge the query refuses, so the builder spills right after the page
            long beforeRefusal = aggregation.builderBytes();
            assertThat(context.stats().operatorMemory().usedBytesOpaque()).isEqualTo(roundUp64KiB(beforeRefusal + sizeOfIntArray(5_000) + flushHeadroom));
            assertThat(spillRunsWritten(context)).isZero();
            assertThat(operator.process(fromPage(new Page(createDistantLongs(6_000, 11_000))), _ -> true)).isTrue();
            assertThat(recorder.charges()).hasSize(1);
            assertThat(spillRunsWritten(context)).isEqualTo(1);

            peerLease.updateSlot(peerSlot, 0);
            operator.finish(batch -> TestingBatches.withAcquired(batch, acquired -> {
                output.add(TestingBatches.copy(acquired));
                return true;
            }));
        }
        finally {
            V2DriverHarness.closeLeaseAfterRelease(context);
            peerLease.close();
        }
        // every key counted once per page that held it
        Map<Long, Long> counts = new HashMap<>();
        for (Page page : output) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                long key = BIGINT.getLong(page.getBlock(0), position);
                assertThat(BIGINT.getLong(page.getBlock(2), position)).isEqualTo(key * BIGINT.getLong(page.getBlock(1), position));
                assertThat(counts.put(key / 40_000, BIGINT.getLong(page.getBlock(1), position))).isNull();
            }
        }
        assertThat(counts).hasSize(11_000);
        for (long group = 0; group < 11_000; group++) {
            assertThat(counts.get(group)).isEqualTo(group < 1_000 ? 2 : 1);
        }
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    private static long spillRunsWritten(ExecutionContext context)
    {
        Metric<?> runs = context.stats().toOperatorStats().getMetrics().getMetrics().get("Spill runs written");
        return runs == null ? 0 : ((LongCount) runs).getTotal();
    }

    private static long roundUp64KiB(long bytes)
    {
        return bytes == 0 ? 0 : ((bytes + 65_535L) & ~65_535L);
    }

    @ParameterizedTest
    @EnumSource(BudgetMode.class)
    void testChargesCopiedKeys(BudgetMode budgetMode)
            throws Exception
    {
        TaskContext task = createV2Task("copied_keys", DataSize.of(256, MEGABYTE), new MaintenanceHeadroom(0), new SpillSpaceTracker(DataSize.of(1, GIGABYTE)), budgetMode);
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        try (Operator operator = groupedKeys(BIGINT, 90_000, ImmutableList.of()).createOperator(context)) {
            // The hash has room for all the rows, so it does not grow after the first keys
            assertThat(operator.process(fromPage(new Page(new LongArrayBlock(50_000, Optional.empty(), range(0, 50_000).mapToLong(i -> i * 40_000L).toArray()))), _ -> true)).isTrue();
            long retained = context.stats().operatorMemory().usedBytesOpaque();

            // The keys are known, so this batch adds nothing but the hash's copy of them
            int rows = 32_768;
            assertThat(operator.process(fromPage(new Page(DictionaryBlock.create(rows, createLongsBlock(0, 40_000), new int[rows]))), _ -> true)).isTrue();
            assertThat(context.stats().operatorMemory().peakBytesOpaque()).isGreaterThanOrEqualTo(retained + (long) rows * Long.BYTES);
        }
        finally {
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
    }

    private static OperatorFactory groupedKeys(Type keyType, int expectedGroups, List<AggregatorFactory> aggregations)
    {
        return hashAggregation(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(keyType),
                ImmutableList.of(0),
                PARTIAL,
                aggregations,
                expectedGroups,
                DataSize.of(256, MEGABYTE),
                HASH_STRATEGY_COMPILER);
    }

    private static long measureFirstBuilderMemoryBytes(TaskContext task, Step step, LocalSpillStorage storage, List<Page> input)
    {
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(VARCHAR),
                ImmutableList.of(0),
                step,
                ImmutableList.of(COUNT.createAggregatorFactory(step, ImmutableList.of(), OptionalInt.empty())),
                100,
                DataSize.of(256, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        try (Operator operator = factory.createOperator(context)) {
            for (Page page : input) {
                assertThat(operator.process(fromPage(page), _ -> true)).isTrue();
            }
            return driver.getMemoryUsage();
        }
        finally {
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
    }

    @Test
    void testPartialCapFiresOnlyUnderPressure()
            throws Exception
    {
        // With 4 active PARTIAL operators in a 32 MiB query and 25% headroom (24 MiB ceiling):
        // - Below 50% usage, PARTIAL flushes at the exact same batch indices as stock (FAIL_AT_BUDGET, 4 MiB).
        // - At 50% non-PARTIAL usage (16 MiB), available PARTIAL budget is 8 MiB (2 MiB/driver < 4 MiB),
        //   then returns to stock's exact flush cadence once usage drops back below half.
        // - As non-PARTIAL usage grows (20 MiB -> 4 MiB / 4 = 1 MiB/driver), PARTIAL tightens further.
        // - A transient spike on batch 1 flushes immediately without permanently latching reduced flushes.
        List<Page> input = buildMultiBatchInput(48, 900, 43_200);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        DataSize maxPartialMemory = DataSize.of(4, MEGABYTE);
        DataSize queryBudget = DataSize.of(32, MEGABYTE);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());

        List<Integer> stockFlushBatches = recordPartialFlushBatches(
                createV2Task("partial_cap_stock_ref", queryBudget, headroom, spillSpace, BudgetMode.FAIL_AT_BUDGET),
                keyTypes,
                maxPartialMemory,
                storage,
                4,
                input,
                0L,
                -1,
                false).flushBatches();

        List<Integer> ampleFlushBatches = recordPartialFlushBatches(
                createV2Task("partial_cap_ample", queryBudget, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET),
                keyTypes,
                maxPartialMemory,
                storage,
                4,
                input,
                0L,
                -1,
                false).flushBatches();

        // Under an ample budget with zero pressure, PARTIAL flushes at the exact same batches as stock.
        assertThat(stockFlushBatches).isNotEmpty();
        assertThat(ampleFlushBatches).isEqualTo(stockFlushBatches);

        // When query usage reaches 50% of the budget (16 MiB of 32 MiB) without refusing tryReserve,
        // PARTIAL dynamically flushes at the 2 MiB cap, and returns to stock's exact cadence once
        // usage falls back below 50%.
        PartialFlushRun transientHalfBudget = recordPartialFlushBatches(
                createV2Task("partial_cap_half_budget", queryBudget, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET),
                keyTypes,
                maxPartialMemory,
                storage,
                4,
                input,
                DataSize.of(16, MEGABYTE).toBytes(),
                12,
                false);
        int releaseBatch = transientHalfBudget.peerReleasedAfterBatch();
        int postReleaseStart = transientHalfBudget.postReleaseStartBatch();
        assertThat(releaseBatch).isBetween(12, input.size() - 12);

        List<Integer> flushesWhileHigh = transientHalfBudget.flushBatches().stream()
                .filter(batch -> batch <= releaseBatch)
                .toList();
        List<Integer> stockBeforeRelease = stockFlushBatches.stream()
                .filter(batch -> batch <= releaseBatch)
                .toList();
        assertThat(flushesWhileHigh.size()).isGreaterThan(stockBeforeRelease.size());

        // Match stock's exact flush cadence starting from the first batch accumulated into the fresh table.
        List<Page> postReleaseInput = input.subList(postReleaseStart, input.size());
        List<Integer> stockTailFlushes = recordPartialFlushBatches(
                createV2Task("partial_cap_stock_tail", queryBudget, headroom, spillSpace, BudgetMode.FAIL_AT_BUDGET),
                keyTypes,
                maxPartialMemory,
                storage,
                4,
                postReleaseInput,
                0L,
                -1,
                false).flushBatches();
        List<Integer> postReleaseOffsets = transientHalfBudget.flushBatches().stream()
                .filter(batch -> batch > releaseBatch)
                .map(batch -> batch - postReleaseStart)
                .toList();
        assertThat(stockTailFlushes).isNotEmpty();
        assertThat(postReleaseOffsets).isEqualTo(stockTailFlushes);

        List<Integer> steadyHalfBudgetFlushes = recordPartialFlushBatches(
                createV2Task("partial_cap_steady_half", queryBudget, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET),
                keyTypes,
                maxPartialMemory,
                storage,
                4,
                input,
                DataSize.of(16, MEGABYTE).toBytes(),
                -1,
                false).flushBatches();
        List<Integer> tighterPeerFlushes = recordPartialFlushBatches(
                createV2Task("partial_cap_tighter_peer", queryBudget, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET),
                keyTypes,
                maxPartialMemory,
                storage,
                4,
                input,
                DataSize.of(20, MEGABYTE).toBytes(),
                -1,
                false).flushBatches();
        assertThat(tighterPeerFlushes.size()).isGreaterThan(steadyHalfBudgetFlushes.size());

        PartialFlushRun transientSpike = recordPartialFlushBatches(
                createV2Task("partial_cap_transient_spike", queryBudget, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET),
                keyTypes,
                maxPartialMemory,
                storage,
                4,
                input,
                0L,
                -1,
                true);
        List<Integer> transientSpikeFlushes = transientSpike.flushBatches();
        assertThat(transientSpikeFlushes).contains(1);

        // After the transient batch-1 spike clears, PARTIAL returns to stock's exact flush cadence instead of latching.
        int postSpikeStart = transientSpike.postReleaseStartBatch();
        List<Page> postSpikeInput = input.subList(postSpikeStart, input.size());
        List<Integer> stockPostSpikeFlushes = recordPartialFlushBatches(
                createV2Task("partial_cap_stock_post_spike", queryBudget, headroom, spillSpace, BudgetMode.FAIL_AT_BUDGET),
                keyTypes,
                maxPartialMemory,
                storage,
                4,
                postSpikeInput,
                0L,
                -1,
                false).flushBatches();
        List<Integer> postSpikeOffsets = transientSpikeFlushes.stream()
                .filter(batch -> batch > 1)
                .map(batch -> batch - postSpikeStart)
                .toList();
        assertThat(stockPostSpikeFlushes).isNotEmpty();
        assertThat(postSpikeOffsets).isEqualTo(stockPostSpikeFlushes);

        // FlatHash rehashes at 7/8 fill, not 3/4, and the headroom comes from the hash itself.
        // Under an 8 MiB share (32 - 8 headroom - 16 peer), 16,000 wide groups (~7 MiB) cross both
        // 12,288 and 14,336 without flushing mid-input.
        List<Integer> flatHashRehashFlushes = recordPartialFlushBatches(
                createV2Task("partial_flathash_rehash_projection", queryBudget, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET),
                keyTypes,
                DataSize.of(16, MEGABYTE),
                storage,
                1,
                buildMultiBatchInput(16, 1_000, 16_000),
                DataSize.of(16, MEGABYTE).toBytes(),
                -1,
                false).flushBatches();
        assertThat(flatHashRehashFlushes).isEmpty();
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    @Test
    void testPartialColdStartCapsFactoryTotalAtThreeEighths()
    {
        // Three PARTIAL drivers in a 32 MiB query with 4 MiB non-PARTIAL usage:
        // 3/8 cap gives factoryBudget = 12 MiB (share = 4 MiB) vs old budget/2 = 16 MiB (share = 5.33 MiB).
        // Preload two drivers to ~5.0 MiB each (< 16 MiB half-budget gate, so 0 flushes), then grow
        // driver 2 while well below its 4 MiB individual share: both the 3/8 ceiling and the factory-total
        // check are required for driver 2 to flush once the factory total crosses 12 MiB.
        List<Page> input = buildMultiBatchInput(18, 900, 16_200);
        TaskContext task = createV2Task("partial_cold_start_cap", DataSize.of(32, MEGABYTE), new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes()), new SpillSpaceTracker(DataSize.of(1, GIGABYTE)));
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(VARCHAR, BIGINT),
                ImmutableList.of(0, 1),
                PARTIAL,
                rawAggregators(PARTIAL),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                createStorage(LZ4, false));

        var pipeline = task.addPipelineContext(0, true, true, false);
        DriverContext[] drivers = new DriverContext[3];
        ExecutionContext[] contexts = new ExecutionContext[3];
        Operator[] operators = new Operator[3];
        for (int i = 0; i < 3; i++) {
            drivers[i] = pipeline.addDriverContext();
            contexts[i] = executionContext(drivers[i], 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
            operators[i] = factory.createOperator(contexts[i]);
        }
        LocalMemoryContext otherMemory = task.aggregateUserMemoryContext().newLocalMemoryContext("other");
        try {
            otherMemory.setBytes(DataSize.of(4, MEGABYTE).toBytes());
            long preloadTarget = DataSize.of(5_000, KILOBYTE).toBytes();
            for (int d = 0; d < 2; d++) {
                for (Page page : input) {
                    if (drivers[d].getMemoryUsage() >= preloadTarget) {
                        break;
                    }
                    assertThat(operators[d].process(fromPage(page), _ -> {
                        throw new AssertionError("Unexpected flush below 50% budget gate");
                    })).isTrue();
                }
                assertThat(drivers[d].getMemoryUsage()).isBetween(preloadTarget, DataSize.of(5_800, KILOBYTE).toBytes());
            }
            AtomicInteger driver2Flushes = new AtomicInteger();
            for (Page page : input) {
                if (driver2Flushes.get() > 0 || drivers[2].getMemoryUsage() >= DataSize.of(2_200, KILOBYTE).toBytes()) {
                    break;
                }
                assertThat(operators[2].process(fromPage(page), _ -> {
                    driver2Flushes.incrementAndGet();
                    return true;
                })).isTrue();
            }
            assertThat(driver2Flushes.get()).isGreaterThan(0);
        }
        finally {
            otherMemory.setBytes(0);
            for (int i = 0; i < 3; i++) {
                operators[i].close();
                assertThat(drivers[i].getMemoryUsage()).isZero();
                V2DriverHarness.closeLeaseAfterRelease(contexts[i]);
            }
        }
    }

    @Test
    void testPartialAdaptiveBypassUnderSpillBudget()
            throws Exception
    {
        List<Page> input = buildMultiBatchInput(12, 800, 9_600);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), rawAggregators(SINGLE), input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("partial_adaptive_bypass", DataSize.of(8, MEGABYTE), headroom, spillSpace);
        DataSize partialLimit = DataSize.of(128, KILOBYTE);
        PartialAggregationController controller = new PartialAggregationController(partialLimit, 0.8);
        OperatorFactory factory = HashAggregationOperator.createOperatorFactory(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                ImmutableSet.of(),
                OptionalInt.empty(),
                PARTIAL,
                rawAggregators(PARTIAL),
                100,
                partialLimit,
                HASH_STRATEGY_COMPILER,
                FUSED_AGGREGATION_COMPILER,
                createStorage(LZ4, false),
                Optional.of(controller),
                false);

        RunResult result = runOperator(task, factory, input);
        assertThat(controller.isPartialAggregationDisabled()).isTrue();
        assertThat(((LongCount) result.metrics().get("Input rows processed without partial aggregation enabled")).getTotal()).isPositive();
        assertThat(result.metrics()).doesNotContainKeys("Spill count", "Spill runs written");
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());

        List<Page> actual = runUnspilled(FINAL, keyTypes, ImmutableList.of(0, 1), intermediateAggregators(FINAL, 2), result.pages());
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, actual).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());
    }

    @ParameterizedTest
    @CsvSource({
            // Below the 1 MiB floor with headroom remaining: no budget flush, controller stays enabled.
            "26624, 10, 100,   200, false, false",
            // At the 1 MiB budget share (>= 512 KiB builder): budget flushes feed the controller and trigger bypass.
            "20480, 16, 900, 14400, true,  true",
            // Near the cap wall (< 512 KiB remaining): tiny emergency budget flushes stay isolated from the controller.
            "32568, 20, 300,  6000, true,  false",
    })
    void testPartialBudgetShareFloorAndControllerFeedback(
            int peerKibibytes,
            int batches,
            int rowsPerBatch,
            int distinctGroups,
            boolean expectBudgetFlushes,
            boolean expectPartialDisabled)
            throws Exception
    {
        List<Page> input = buildMultiBatchInput(batches, rowsPerBatch, distinctGroups);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), rawAggregators(SINGLE), input);
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("partial_floor_" + peerKibibytes, DataSize.of(32, MEGABYTE), headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET);
        PartialAggregationController controller = new PartialAggregationController(DataSize.of(128, KILOBYTE), 0.8);
        OperatorFactory factory = HashAggregationOperator.createOperatorFactory(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                ImmutableSet.of(),
                OptionalInt.empty(),
                PARTIAL,
                rawAggregators(PARTIAL),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                FUSED_AGGREGATION_COMPILER,
                createStorage(LZ4, false),
                Optional.of(controller),
                false);

        var pipeline = task.addPipelineContext(0, true, true, false);
        List<ExecutionContext> peerContexts = new ArrayList<>();
        List<Operator> peerOperators = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ExecutionContext peerContext = executionContext(pipeline.addDriverContext(), 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
            peerContexts.add(peerContext);
            peerOperators.add(factory.createOperator(peerContext));
        }
        DriverContext driver = pipeline.addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        LocalMemoryContext peerMemory = task.aggregateUserMemoryContext().newLocalMemoryContext("peer");
        List<Page> emitted = new ArrayList<>();
        int earlyFlushes = 0;
        try (Operator operator = factory.createOperator(context)) {
            peerMemory.setBytes(DataSize.of(peerKibibytes, KILOBYTE).toBytes());
            for (Page page : input) {
                boolean[] flushed = {false};
                assertThat(operator.process(fromPage(page), batch -> TestingBatches.withAcquired(batch, acquired -> {
                    flushed[0] = true;
                    emitted.add(TestingBatches.copy(acquired));
                    return true;
                }))).isTrue();
                if (flushed[0]) {
                    earlyFlushes++;
                }
            }
            operator.finish(batch -> TestingBatches.withAcquired(batch, acquired -> {
                emitted.add(TestingBatches.copy(acquired));
                return true;
            }));
        }
        finally {
            peerMemory.setBytes(0);
            peerOperators.forEach(Operator::close);
            peerContexts.forEach(V2DriverHarness::closeLeaseAfterRelease);
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        assertThat(earlyFlushes > 0).isEqualTo(expectBudgetFlushes);
        assertThat(controller.isPartialAggregationDisabled()).isEqualTo(expectPartialDisabled);
        long disabledRows = ((LongCount) context.stats().toOperatorStats().getMetrics().getMetrics()
                .get("Input rows processed without partial aggregation enabled")).getTotal();
        assertThat(disabledRows > 0).isEqualTo(expectPartialDisabled);
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());

        List<Page> actual = runUnspilled(FINAL, keyTypes, ImmutableList.of(0, 1), intermediateAggregators(FINAL, 2), emitted);
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, actual).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());
    }

    @Test
    void testPartialBudgetShareFloorUnderLeasedPeers()
            throws Exception
    {
        List<Page> input = buildMultiBatchInput(10, 100, 200);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        DataSize cap = DataSize.of(32, MEGABYTE);
        TaskContext task = createV2Task("partial_floor_leased_peers", cap, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET);
        PartialAggregationController controller = new PartialAggregationController(DataSize.of(128, KILOBYTE), 0.8);
        OperatorFactory factory = HashAggregationOperator.createOperatorFactory(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                ImmutableSet.of(),
                OptionalInt.empty(),
                PARTIAL,
                rawAggregators(PARTIAL),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                FUSED_AGGREGATION_COMPILER,
                createStorage(LZ4, false),
                Optional.of(controller),
                false);

        var pipeline = task.addPipelineContext(0, true, true, false);
        // Four leased peers hold 24 MiB of live data plus idle lease cushions past half the 32 MiB cap.
        List<DriverMemoryLease> peerLeases = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            DriverMemoryLease peerLease = task.getV2TaskMemory().newDriverLease(() -> false);
            Slot slot = peerLease.newOperatorMemory().allocateSlot("LeasedPeer");
            peerLease.updateSlot(slot, DataSize.of(6, MEGABYTE).toBytes());
            peerLeases.add(peerLease);
        }
        assertThat(peerLeases.stream().mapToLong(lease -> lease.leasedBytesOpaque() - lease.usedBytesOpaque()).sum()).isPositive();

        DriverContext driver = pipeline.addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        int earlyFlushes = 0;
        try (Operator operator = factory.createOperator(context)) {
            for (Page page : input) {
                boolean[] flushed = {false};
                assertThat(operator.process(fromPage(page), _ -> {
                    flushed[0] = true;
                    return true;
                })).isTrue();
                if (flushed[0]) {
                    earlyFlushes++;
                }
            }
            operator.finish(_ -> true);
        }
        finally {
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
            peerLeases.forEach(DriverMemoryLease::close);
        }
        // Small (<1 MiB) partial builder stays protected by the 1 MiB partial-budget floor despite leased peers.
        assertThat(earlyFlushes).isZero();
        assertThat(controller.isPartialAggregationDisabled()).isFalse();
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    @Test
    void testSpillableFlushHeadroomHeldAcrossBatchesWithoutBudgetChurn()
            throws Exception
    {
        Page repeated = buildMultiBatchInput(1, 100, 100).getFirst();
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("flush_headroom_no_churn", DataSize.of(4, MEGABYTE), headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET);
        MemoryPool pool = task.getQueryContext().getMemoryPool();
        DynamicQueryBudget budget = task.getQueryContext().getDynamicQueryBudget().orElseThrow();
        OperatorFactory factory = HashAggregationOperator.createOperatorFactory(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(VARCHAR, BIGINT),
                ImmutableList.of(0, 1),
                ImmutableSet.of(),
                OptionalInt.empty(),
                SINGLE,
                rawAggregators(SINGLE),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                FUSED_AGGREGATION_COMPILER,
                createStorage(LZ4, false),
                Optional.empty(),
                false);

        var pipeline = task.addPipelineContext(0, true, true, false);
        DriverMemoryLease peerLease = task.getV2TaskMemory().newDriverLease(() -> false);
        Slot peerSlot = peerLease.newOperatorMemory().allocateSlot("Peer");
        // Leave tight headroom (< 256 KiB after builder + 1 MiB flush headroom) so the driver lease runs with zero cushion.
        peerLease.updateSlot(peerSlot, DataSize.of(2800, KILOBYTE).toBytes());
        peerLease.trimToExact();

        DriverContext driver = pipeline.addDriverContext();
        AtomicReference<SpillableOwner> registeredOwner = new AtomicReference<>();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), capturingReclaimControl(registeredOwner));
        AtomicInteger steadyReservations = new AtomicInteger();
        try (Operator operator = factory.createOperator(context);
                UncheckedCloseable _ = budget.registerOwner(registeredOwner.get(), (_, _) -> {})) {
            // Warm up batches 1-2 so the builder and 1 MiB flush headroom are established.
            assertThat(operator.process(fromPage(repeated), _ -> true)).isTrue();
            assertThat(operator.process(fromPage(repeated), _ -> true)).isTrue();
            long residentBytes = driver.getMemoryUsage();
            assertThat(budget.reclaimableBytes()).isEqualTo(residentBytes);

            pool.addListener(_ -> steadyReservations.incrementAndGet());
            for (int i = 0; i < 25; i++) {
                assertThat(operator.process(fromPage(repeated), _ -> true)).isTrue();
            }
            assertThat(steadyReservations.get()).isZero();
            assertThat(residentBytes).isGreaterThan(DataSize.of(1, MEGABYTE).toBytes());
            assertThat(budget.reclaimableBytes()).isEqualTo(residentBytes);

            // Spill releases both the builder and held flush headroom, matching reclaimableBytes exactly.
            assertThat(registeredOwner.get().reclaim(Long.MAX_VALUE)).isEqualTo(residentBytes);
            assertThat(driver.getMemoryUsage()).isZero();
            assertThat(budget.reclaimableBytes()).isZero();
            operator.finish(_ -> true);
        }
        finally {
            V2DriverHarness.closeLeaseAfterRelease(context);
            peerLease.close();
        }
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(budget.reclaimableBytes()).isZero();
        assertNoLeaks(spillSpace, headroom, pool);
    }

    private static PartialFlushRun recordPartialFlushBatches(
            TaskContext task,
            List<Type> keyTypes,
            DataSize maxPartialMemory,
            LocalSpillStorage storage,
            int activePeerCount,
            List<Page> input,
            long peerHeldBytes,
            int releasePeerAfterFirstFlushAtOrAfterBatch,
            boolean triggerRefusedReserveOnFirstBatch)
    {
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                PARTIAL,
                rawAggregators(PARTIAL),
                100,
                maxPartialMemory,
                HASH_STRATEGY_COMPILER,
                storage);

        var pipeline = task.addPipelineContext(0, true, true, false);
        List<ExecutionContext> peerContexts = new ArrayList<>();
        List<Operator> peerOperators = new ArrayList<>();
        for (int i = 1; i < activePeerCount; i++) {
            DriverContext peerDriver = pipeline.addDriverContext();
            ExecutionContext peerContext = executionContext(peerDriver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
            peerContexts.add(peerContext);
            peerOperators.add(factory.createOperator(peerContext));
        }

        List<Integer> flushBatches = new ArrayList<>();
        int peerReleasedAfterBatch = -1;
        int postReleaseStartBatch = -1;
        DriverContext driver = pipeline.addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        LocalMemoryContext pressureMemory = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
        try (Operator operator = factory.createOperator(context)) {
            long currentPeerHeldBytes = peerHeldBytes;
            if (currentPeerHeldBytes > 0) {
                pressureMemory.setBytes(currentPeerHeldBytes);
            }
            for (int batchIndex = 0; batchIndex < input.size(); batchIndex++) {
                if (triggerRefusedReserveOnFirstBatch && batchIndex == 1) {
                    // Temporarily fill the query budget on batch 1 so PARTIAL flushes immediately,
                    // then release so later batches run with ample free memory and verify no latch remains.
                    pressureMemory.setBytes(DataSize.of(31, MEGABYTE).toBytes());
                }
                int currentBatch = batchIndex;
                boolean[] flushed = {false};
                assertThat(operator.process(fromPage(input.get(batchIndex)), _ -> {
                    flushed[0] = true;
                    return true;
                })).isTrue();
                if (triggerRefusedReserveOnFirstBatch && batchIndex == 1) {
                    pressureMemory.setBytes(currentPeerHeldBytes);
                    postReleaseStartBatch = ((HashAggregationOperator) operator).isBuilderReleased() ? currentBatch + 1 : currentBatch;
                }
                if (flushed[0]) {
                    flushBatches.add(currentBatch);
                    if (currentPeerHeldBytes > 0
                            && releasePeerAfterFirstFlushAtOrAfterBatch >= 0
                            && currentBatch >= releasePeerAfterFirstFlushAtOrAfterBatch) {
                        currentPeerHeldBytes = 0;
                        pressureMemory.setBytes(0);
                        peerReleasedAfterBatch = currentBatch;
                        postReleaseStartBatch = ((HashAggregationOperator) operator).isBuilderReleased() ? currentBatch + 1 : currentBatch;
                    }
                }
            }
            operator.finish(_ -> true);
        }
        finally {
            pressureMemory.setBytes(0);
            for (Operator peer : peerOperators) {
                peer.close();
            }
            for (ExecutionContext peerContext : peerContexts) {
                V2DriverHarness.closeLeaseAfterRelease(peerContext);
            }
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        return new PartialFlushRun(flushBatches, peerReleasedAfterBatch, postReleaseStartBatch);
    }

    @ParameterizedTest
    @CsvSource({
            "SINGLE, LZ4,  true",
            "SINGLE, NONE, false",
            "FINAL,  LZ4,  true",
    })
    void testFinalAndSingleSpillManyRunsUnderTightBudget(Step step, CompressionCodec codec, boolean encryption)
            throws Exception
    {
        // Spread repeated groups across all 24 batches so combining across runs is required for correctness.
        List<Page> rawInput = buildMultiBatchInput(24, 900, 12_000);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), rawAggregators(SINGLE), rawInput);

        List<Page> stepInput = step == SINGLE
                ? rawInput
                : runPartialBatches(keyTypes, rawInput);
        List<AggregatorFactory> aggregators = step == SINGLE
                ? rawAggregators(SINGLE)
                : intermediateAggregators(FINAL, 2);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(codec, encryption);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        // Tight 4 MiB budget forces multiple level-0 bucketed runs; all 16 buckets fit at level 0 with 0 extra passes.
        TaskContext task = createV2Task("spill_" + step + "_" + codec, DataSize.of(4, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                step,
                aggregators,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        RunResult result = runOperator(task, factory, stepInput);
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, result.pages()).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());

        // Exact API-CONTRACT.md metric vocabulary
        Map<String, Metric<?>> metrics = result.metrics();
        long spillCount = Math.round(((TDigestHistogram) metrics.get("Spill count")).getMax());
        assertThat(spillCount).isGreaterThanOrEqualTo(3L);
        assertThat(metrics).containsKeys(
                "Spill wall time (s)",
                "Spill data size (MB)",
                "Unspill count",
                "Unspill wall time (s)",
                "Unspill data size (MB)");
        assertThat(((LongCount) metrics.get("Spill runs written")).getTotal()).isEqualTo(spillCount);
        long diskBytesWritten = ((LongCount) metrics.get("Spill disk bytes written")).getTotal();
        long diskBytesRead = ((LongCount) metrics.get("Spill disk bytes read")).getTotal();
        assertThat(diskBytesWritten).isPositive();
        assertThat(diskBytesRead).isEqualTo(diskBytesWritten);
        assertThat(metrics).doesNotContainKeys("Spill merge passes", "Spill max merge fan-in", "Spill max recursion depth");
        assertThat(((LongCount) metrics.get("Spill reclaims")).getTotal()).isZero();
        assertThat(((LongCount) metrics.get("Spill evacuations")).getTotal()).isZero();

        // Zero leaks on disk, spill space, headroom, and memory pool
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @ParameterizedTest
    @CsvSource({"true", "false"})
    void testSpillWithNonOrderableMapAndRowKeys(boolean withAggregators)
            throws Exception
    {
        List<Page> input = buildMapAndRowKeyInput(30, 800, 18_000);
        List<Type> keyTypes = ImmutableList.of(MAP_TYPE, ROW_TYPE);
        List<AggregatorFactory> aggregators = withAggregators
                ? ImmutableList.of(
                COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                SUM_BIGINT.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()))
                : ImmutableList.of();
        List<Type> outputTypes = withAggregators
                ? ImmutableList.of(MAP_TYPE, ROW_TYPE, BIGINT, BIGINT)
                : ImmutableList.of(MAP_TYPE, ROW_TYPE);

        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), aggregators, input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, true);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("map_row_spill_" + withAggregators, DataSize.of(4, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                SINGLE,
                aggregators,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        RunResult result = runOperator(task, factory, input);
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, result.pages()).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());

        assertThat(((LongCount) result.metrics().get("Spill runs written")).getTotal()).isGreaterThanOrEqualTo(2L);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @Test
    void testSpillWithSingleBigintNullAndZeroHashCollision()
            throws Exception
    {
        // LongGroupByHash hashes both NULL and 0 to BigintType.hash(0); both must stay distinct across spilled runs.
        List<Type> inputTypes = ImmutableList.of(BIGINT, BIGINT, VARCHAR);
        List<Page> input = new ArrayList<>();
        String pad = "z".repeat(160);
        for (int b = 0; b < 30; b++) {
            PageBuilder pageBuilder = new PageBuilder(900, inputTypes);
            for (int r = 0; r < 900; r++) {
                long seq = (long) b * 900 + r;
                long group = (seq * 4099L) % 22_000;
                pageBuilder.declarePosition();
                if (group == 0) {
                    pageBuilder.getBlockBuilder(0).appendNull();
                }
                else if (group == 1) {
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(0), 0L);
                }
                else {
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(0), group);
                }
                BIGINT.writeLong(pageBuilder.getBlockBuilder(1), (seq % 13) + 1);
                VARCHAR.writeString(pageBuilder.getBlockBuilder(2), "v_" + (group % 100) + "_" + pad);
            }
            input.add(pageBuilder.build());
        }

        List<Type> keyTypes = ImmutableList.of(BIGINT);
        List<AggregatorFactory> aggregators = ImmutableList.of(
                COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                SUM_BIGINT.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                MAX_VARCHAR.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()));
        List<Type> outputTypes = ImmutableList.of(BIGINT, BIGINT, BIGINT, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0), aggregators, input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("bigint_null_zero_collision", DataSize.of(4, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0),
                SINGLE,
                aggregators,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        RunResult result = runOperator(task, factory, input);
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, result.pages()).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());

        assertThat(((LongCount) result.metrics().get("Spill runs written")).getTotal()).isGreaterThanOrEqualTo(2L);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(task.getQueryContext().getMemoryPool().getReservedBytes()).isZero();
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void testSmallFinalTableUnderTightFreeMemoryFinishesWithoutOverReserving(boolean reclaimed)
            throws Exception
    {
        // Four active SINGLE drivers in a 16 MiB query have a 2 MiB share; 15 MiB pinned leaves 1 MiB free.
        // Without reclaim, a tiny table drains in memory instead of spilling; after reclaim, final merge
        // reserves only run-sized reader overhead plus actual builder/output bytes (failing both 2 MiB and 1.5 MiB floors).
        List<Page> input = buildMultiBatchInput(1, 200, 200);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), rawAggregators(SINGLE), input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("small_final_" + reclaimed, DataSize.of(16, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                SINGLE,
                rawAggregators(SINGLE),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        var pipeline = task.addPipelineContext(0, true, true, false);
        List<ExecutionContext> peerContexts = new ArrayList<>();
        List<Operator> peerOperators = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ExecutionContext peerContext = executionContext(pipeline.addDriverContext(), 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
            peerContexts.add(peerContext);
            peerOperators.add(factory.createOperator(peerContext));
        }

        AtomicReference<SpillableOwner> registeredOwner = new AtomicReference<>();
        DriverControl control = reclaimed ? capturingReclaimControl(registeredOwner) : syncControl();
        List<Page> actual = new ArrayList<>();
        DriverContext driver = pipeline.addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), control);
        LocalMemoryContext peerMemory = task.aggregateUserMemoryContext().newLocalMemoryContext("peer");
        try (Operator operator = factory.createOperator(context)) {
            assertThat(operator.process(fromPage(input.getFirst()), _ -> true)).isTrue();
            if (reclaimed) {
                assertThat(registeredOwner.get()).isNotNull();
                assertThat(registeredOwner.get().reclaim(Long.MAX_VALUE)).isPositive();
                assertThat(driver.getMemoryUsage()).isZero();
            }
            peerMemory.setBytes(DataSize.of(15, MEGABYTE).toBytes());
            operator.finish(batch -> {
                actual.add(TestingBatches.copy(batch));
                return true;
            });
        }
        finally {
            peerMemory.setBytes(0);
            for (Operator peer : peerOperators) {
                peer.close();
            }
            for (ExecutionContext peerContext : peerContexts) {
                V2DriverHarness.closeLeaseAfterRelease(peerContext);
            }
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }

        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, actual).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());
        Map<String, Metric<?>> metrics = context.stats().toOperatorStats().getMetrics().getMetrics();
        long peakBytes = context.stats().toOperatorStats().getPeakUserMemoryReservation().toBytes();
        if (reclaimed) {
            assertThat(((LongCount) metrics.get("Spill runs written")).getTotal()).isEqualTo(1L);
            assertThat(peakBytes).isLessThan(DataSize.of(512, KILOBYTE).toBytes());
        }
        else {
            assertThat(metrics).doesNotContainKeys("Spill count", "Spill runs written");
            assertThat(peakBytes).isLessThan(DataSize.of(2560, KILOBYTE).toBytes());
        }
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    private static DriverControl capturingReclaimControl(AtomicReference<SpillableOwner> registeredOwner)
    {
        return new DriverControl()
        {
            @Override
            public void checkpoint()
            {
                syncControl().checkpoint();
            }

            @Override
            public void await(ListenableFuture<?> future, BlockedReason reason)
            {
                syncControl().await(future, reason);
            }

            @Override
            public void observe(ListenableFuture<?> future)
            {
                syncControl().observe(future);
            }

            @Override
            public UncheckedCloseable onReclaim(V2OperatorStats operator, SpillableOwner owner)
            {
                registeredOwner.set(owner);
                return () -> {};
            }
        };
    }

    @Test
    void testInMemoryBuilderNearBudgetSpillsBeforeFinishInsteadOfOom()
            throws Exception
    {
        // A resident table near a 3 MiB budget cannot build a ~1 MiB output page in place; finish() must spill it instead of OOMing.
        List<Type> inputTypes = ImmutableList.of(BIGINT, BIGINT, VARCHAR);
        List<Page> input = new ArrayList<>();
        String pad = "z".repeat(80);
        for (int b = 0; b < 24; b++) {
            PageBuilder pageBuilder = new PageBuilder(600, inputTypes);
            for (int r = 0; r < 600; r++) {
                long seq = (long) b * 600 + r;
                long group = (seq * 4099L) % 9_000;
                pageBuilder.declarePosition();
                // too far apart for a dense table, which could be replaced and so reserves more
                BIGINT.writeLong(pageBuilder.getBlockBuilder(0), group * 40_000);
                BIGINT.writeLong(pageBuilder.getBlockBuilder(1), (seq % 13) + 1);
                VARCHAR.writeString(pageBuilder.getBlockBuilder(2), "v_" + (group % 100) + "_" + pad);
            }
            input.add(pageBuilder.build());
        }

        List<Type> keyTypes = ImmutableList.of(BIGINT);
        List<AggregatorFactory> aggregators = ImmutableList.of(
                COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                SUM_BIGINT.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                MAX_VARCHAR.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()));
        List<Type> outputTypes = ImmutableList.of(BIGINT, BIGINT, BIGINT, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0), aggregators, input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("near_budget_finish_spill", DataSize.of(3, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0),
                SINGLE,
                aggregators,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        List<Page> actual = new ArrayList<>();
        try (Operator operator = factory.createOperator(context)) {
            for (Page page : input) {
                assertThat(operator.process(fromPage(page), _ -> {
                    throw new AssertionError("Unexpected output during SINGLE process");
                })).isTrue();
            }
            // No spill happened during process(): the resident table stayed in memory until finish().
            assertThat(listFiles(spillPath)).isEmpty();
            assertThat(spillSpace.getCurrentBytes()).isZero();
            operator.finish(batch -> {
                actual.add(TestingBatches.copy(batch));
                return true;
            });
        }
        finally {
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, actual).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());

        Map<String, Metric<?>> metrics = context.stats().toOperatorStats().getMetrics().getMetrics();
        assertThat(((LongCount) metrics.get("Spill runs written")).getTotal()).isGreaterThanOrEqualTo(1L);
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    @ParameterizedTest
    @CsvSource({"false", "true"})
    void testEarlyStopDuringSpilledFinalMergeCleansUpRunsAndMemory(boolean duringRecursion)
            throws Exception
    {
        List<Page> input;
        List<Type> keyTypes;
        List<Integer> keyChannels;
        List<AggregatorFactory> aggregators;
        if (!duringRecursion) {
            input = buildMultiBatchInput(20, 900, 12_000);
            keyTypes = ImmutableList.of(VARCHAR, BIGINT);
            keyChannels = ImmutableList.of(0, 1);
            aggregators = rawAggregators(SINGLE);
        }
        else {
            // Concentrate 4,500 keys in level-0 bucket 0 plus keys in bucket 1 so bucket 0 overflows
            // into level-1 child runs, then early-stop on the first emitted page while both parent
            // level-0 runs and level-1 child runs are still live on disk.
            List<Long> bucket0Keys = findBigintKeysMatchingTopBuckets(4_500, 0, -1);
            List<Long> otherKeys = findBigintKeysOutsideLevel0Bucket(500, 0);
            List<Type> inputTypes = ImmutableList.of(BIGINT, BIGINT, VARCHAR);
            String pad = "e".repeat(220);
            input = new ArrayList<>();
            for (int b = 0; b < 12; b++) {
                PageBuilder pageBuilder = new PageBuilder(650, inputTypes);
                for (int r = 0; r < 650; r++) {
                    long seq = (long) b * 650 + r;
                    long key = (r % 10 == 0)
                            ? otherKeys.get((int) (seq % otherKeys.size()))
                            : bucket0Keys.get((int) ((seq * 131L) % bucket0Keys.size()));
                    pageBuilder.declarePosition();
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(0), key);
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(1), (seq % 17) + 1);
                    VARCHAR.writeString(pageBuilder.getBlockBuilder(2), "v_" + (seq % 3001) + "_" + pad);
                }
                input.add(pageBuilder.build());
            }
            keyTypes = ImmutableList.of(BIGINT);
            keyChannels = ImmutableList.of(0);
            aggregators = ImmutableList.of(
                    COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                    SUM_BIGINT.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                    MAX_VARCHAR.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()));
        }

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage delegateStorage = createStorage(LZ4, false);
        AtomicInteger level0RunCount = new AtomicInteger();
        AtomicBoolean finishReadingStarted = new AtomicBoolean();
        SpillStorage storage = duringRecursion
                ? wrapSpillStorage(
                delegateStorage,
                _ -> {
                    if (!finishReadingStarted.get()) {
                        level0RunCount.incrementAndGet();
                    }
                },
                () -> finishReadingStarted.set(true))
                : delegateStorage;
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("early_stop_spill_" + duringRecursion, DataSize.of(4, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                keyChannels,
                SINGLE,
                aggregators,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        AtomicInteger emitted = new AtomicInteger();
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        try (Operator operator = factory.createOperator(context)) {
            for (Page page : input) {
                assertThat(operator.process(fromPage(page), _ -> {
                    throw new AssertionError("Unexpected output during SINGLE process");
                })).isTrue();
            }
            // Stop immediately after receiving the first merged output page (simulating LIMIT)
            operator.finish(_ -> {
                if (duringRecursion) {
                    try {
                        // Prove level-1 child runs are live on disk alongside parent level-0 runs at stop time.
                        assertThat(listFiles(spillPath)).hasSizeGreaterThan(level0RunCount.get());
                    }
                    catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                }
                emitted.incrementAndGet();
                return false;
            });
        }
        finally {
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }

        assertThat(emitted.get()).isEqualTo(1);
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    @Test
    void testInMemoryFastPathWritesNoDiskAndEmitsNoSpillMetrics()
            throws Exception
    {
        List<Page> input = buildMultiBatchInput(4, 200, 500);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), rawAggregators(SINGLE), input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, true);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("in_memory_fast_path", DataSize.of(64, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                SINGLE,
                rawAggregators(SINGLE),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        RunResult result = runOperator(task, factory, input);
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, result.pages()).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());
        assertThat(result.metrics()).doesNotContainKeys(
                "Spill count",
                "Spill runs written",
                "Spill merge passes",
                "Spill disk bytes written",
                "Spill disk bytes read");
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
    }

    @Test
    void testDynamicBudgetShrinkEvacuatesAndResumesOnDriver()
            throws Exception
    {
        List<Page> input = buildMultiBatchInput(20, 900, 12_000);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), rawAggregators(SINGLE), input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, true);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        MemoryPool pool = new MemoryPool(DataSize.of(256, MEGABYTE));
        QueryId queryId = new QueryId("dynamic_shrink_evac");
        QueryContext queryContext = new QueryContext(
                queryId,
                DataSize.of(64, MEGABYTE),
                pool,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(1, GIGABYTE),
                spillSpace,
                headroom);
        TaskStateMachine stateMachine = new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor());
        TaskContext task = queryContext.addV2TaskContext(
                stateMachine,
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                false,
                false,
                BudgetMode.SPILL_AT_BUDGET);
        DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElseThrow();

        CountDownLatch firstWaveEmitted = new CountDownLatch(1);
        SettableFuture<Void> resumeSource = SettableFuture.create();
        AtomicReference<BlockedReason> blockedReason = new AtomicReference<>();
        AtomicInteger secondWaveEmitted = new AtomicInteger();

        EndpointFactory<Source> gatedSource = source(context -> output -> {
            for (int i = 0; i < 8; i++) {
                if (!output.emit(Batch.stable(input.get(i)))) {
                    return;
                }
            }
            firstWaveEmitted.countDown();
            context.await(resumeSource, SOURCE);
            for (int i = 8; i < input.size(); i++) {
                secondWaveEmitted.incrementAndGet();
                if (!output.emit(Batch.stable(input.get(i)))) {
                    return;
                }
            }
        });

        OperatorFactory factory = hashAggregation(
                1,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                SINGLE,
                rawAggregators(SINGLE),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        List<Page> actual = new CopyOnWriteArrayList<>();
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("evac"), 0, slot -> {
                try (DriverScheduler control = new DriverScheduler(
                        driver,
                        slot,
                        reason -> {
                            blockedReason.set(reason);
                            return () -> blockedReason.compareAndSet(reason, null);
                        },
                        _ -> {})) {
                    Driver.run(driver, control, gatedSource, ImmutableList.of(factory), sink(2, _ -> TestingBatches.collectPages(actual)), Optional.empty(), () -> {});
                }
            });

            // First wave sits resident in memory under generous 64 MiB budget.
            assertThat(firstWaveEmitted.await(15, SECONDS)).isTrue();
            assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(SOURCE));
            assertThat(budget.usedBytes()).isPositive();
            assertThat(listFiles(spillPath)).isEmpty();

            // Shrink budget to 0 (evacuate): driver must wake from SOURCE, spill hash table, and drop to 0 bytes.
            budget.setBudget(0, ReclaimPriority.EVACUATION);
            assertEventually(() -> {
                assertThat(budget.usedBytes()).isZero();
                assertThat(listFiles(spillPath)).isNotEmpty();
                assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
            });

            // Resume source while budget is still 0: HashAggregationOperator parks on MEMORY at the first post-evacuation batch.
            resumeSource.set(null);
            assertEventually(() -> assertThat(blockedReason.get()).isEqualTo(MEMORY));
            assertThat(secondWaveEmitted.get()).isEqualTo(1);
            assertThat(budget.usedBytes()).isLessThan(DataSize.of(1, MEGABYTE).toBytes());

            // Grow budget back to tight 4 MiB and finish with multi-pass merge.
            budget.setBudget(DataSize.of(4, MEGABYTE).toBytes(), ReclaimPriority.ROUTINE);
            done.get(30, SECONDS);
        }

        assertThat(secondWaveEmitted.get()).isEqualTo(input.size() - 8);
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, actual).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());

        Map<String, Metric<?>> metrics = driver.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(((LongCount) metrics.get("Spill reclaims")).getTotal()).isGreaterThanOrEqualTo(1L);
        assertThat(((LongCount) metrics.get("Spill evacuations")).getTotal()).isGreaterThanOrEqualTo(1L);
        assertThat(((LongCount) metrics.get("Spill runs written")).getTotal()).isGreaterThanOrEqualTo(2L);
        assertThat(metrics).containsKey(MEMORY_BUDGET_WAIT_TIME_METRIC);
        assertThat(((DurationTiming) metrics.get(MEMORY_BUDGET_WAIT_TIME_METRIC)).getDuration().toNanos()).isPositive();

        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(pool.getReservedBytes()).isZero();
    }

    @Test
    void testFailAtBudgetModeNeverSpillsAndThrowsMemoryLimitExceeded()
            throws Exception
    {
        List<Page> input = buildMultiBatchInput(24, 900, 12_000);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        MemoryPool pool = new MemoryPool(DataSize.of(256, MEGABYTE));
        QueryId queryId = new QueryId("fail_at_budget_mode");
        QueryContext queryContext = new QueryContext(
                queryId,
                DataSize.of(2, MEGABYTE),
                pool,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(1, GIGABYTE),
                spillSpace,
                headroom);
        TaskStateMachine stateMachine = new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor());
        // Even with storage and headroom present, FAIL_AT_BUDGET must never spill or acquire headroom.
        TaskContext task = queryContext.addV2TaskContext(
                stateMachine,
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                false,
                false,
                BudgetMode.FAIL_AT_BUDGET);

        OperatorFactory factory = hashAggregation(
                1,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                SINGLE,
                rawAggregators(SINGLE),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        AtomicReference<DriverScheduler> controlRef = new AtomicReference<>();
        stateMachine.addStateChangeListener(state -> {
            if (state.isTerminatingOrDone()) {
                DriverScheduler control = controlRef.get();
                if (control != null) {
                    control.cancel();
                }
            }
        });

        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("fail"), 0, slot -> {
                try (DriverScheduler control = new DriverScheduler(driver, slot, _ -> () -> {}, _ -> {})) {
                    controlRef.set(control);
                    if (stateMachine.getState().isTerminatingOrDone()) {
                        control.cancel();
                    }
                    Driver.run(driver, control, values(input), ImmutableList.of(factory), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                }
            });

            assertThatThrownBy(() -> done.get(15, SECONDS))
                    .hasCauseInstanceOf(ExceededMemoryLimitException.class);
        }

        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(pool.getReservedBytes()).isZero();
        assertThat(stateMachine.getState()).isIn(TaskState.RUNNING, TaskState.FAILING);
    }

    @Test
    void testCancelDuringSpillWriteCleansUpTicketAndFiles()
            throws Exception
    {
        List<Page> input = buildMultiBatchInput(24, 900, 12_000);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);

        CountDownLatch ioStarted = new CountDownLatch(1);
        CountDownLatch releaseIo = new CountDownLatch(1);
        AtomicBoolean gatedOnce = new AtomicBoolean();
        ListeningExecutorService ioPool = listeningDecorator(newSingleThreadExecutor(daemonThreadsNamed("test-hashagg-spill-io-%s")));
        ListeningExecutorService gatedIo = new ForwardingListeningExecutorService()
        {
            @Override
            protected ListeningExecutorService delegate()
            {
                return ioPool;
            }

            @Override
            public <T> ListenableFuture<T> submit(Callable<T> task)
            {
                return super.submit(() -> {
                    if (gatedOnce.compareAndSet(false, true)) {
                        ioStarted.countDown();
                        releaseIo.await();
                    }
                    return task.call();
                });
            }

            @Override
            public ListenableFuture<?> submit(Runnable task)
            {
                return super.submit(() -> {
                    if (gatedOnce.compareAndSet(false, true)) {
                        ioStarted.countDown();
                        try {
                            releaseIo.await();
                        }
                        catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                    }
                    task.run();
                });
            }
        };

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = new LocalSpillStorage(gatedIo, TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, LZ4, true);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        MemoryPool pool = new MemoryPool(DataSize.of(256, MEGABYTE));
        QueryId queryId = new QueryId("cancel_during_spill");
        QueryContext queryContext = new QueryContext(
                queryId,
                DataSize.of(3, MEGABYTE),
                pool,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(1, GIGABYTE),
                spillSpace,
                headroom);
        TaskContext task = queryContext.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor()),
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                false,
                false,
                BudgetMode.SPILL_AT_BUDGET);

        OperatorFactory factory = hashAggregation(
                1,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                SINGLE,
                rawAggregators(SINGLE),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        AtomicReference<DriverScheduler> controlRef = new AtomicReference<>();
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("cancel"), 0, slot -> {
                try (DriverScheduler control = new DriverScheduler(driver, slot, _ -> () -> {}, _ -> {})) {
                    controlRef.set(control);
                    Driver.run(driver, control, values(input), ImmutableList.of(factory), sink(2, _ -> _ -> true), Optional.empty(), () -> {});
                }
            });

            // Wait until spill write I/O is actively in flight under a headroom ticket.
            assertThat(ioStarted.await(15, SECONDS)).isTrue();
            assertThat(headroom.availableBytes()).isLessThan(headroom.maxBytes());
            assertThat(listFiles(spillPath)).isNotEmpty();

            controlRef.get().cancel();
            releaseIo.countDown();

            assertThatThrownBy(() -> done.get(15, SECONDS))
                    .hasCauseInstanceOf(CancellationException.class);
        }
        finally {
            releaseIo.countDown();
            storage.destroy();
            ioPool.shutdownNow();
        }

        assertNoLeaks(spillSpace, headroom, pool);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testSpillFailureLeaksNothing(boolean failWrite)
            throws Exception
    {
        RuntimeException failure = new RuntimeException("spill I/O failed");
        // Local spill storage submits each write as a Runnable and each read as a Callable
        ListeningExecutorService failingIo = new ForwardingListeningExecutorService()
        {
            private final ListeningExecutorService delegate = newDirectExecutorService();

            @Override
            protected ListeningExecutorService delegate()
            {
                return delegate;
            }

            @Override
            public ListenableFuture<?> submit(Runnable write)
            {
                return failWrite ? immediateFailedFuture(failure) : super.submit(write);
            }

            @Override
            public <T> ListenableFuture<T> submit(Callable<T> read)
            {
                return failWrite ? super.submit(read) : immediateFailedFuture(failure);
            }
        };

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = new LocalSpillStorage(failingIo, TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, LZ4, true);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("spill_failure", DataSize.of(16, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(VARCHAR, BIGINT),
                ImmutableList.of(0, 1),
                SINGLE,
                rawAggregators(SINGLE),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);
        AtomicReference<SpillableOwner> owner = new AtomicReference<>();
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), capturingReclaimControl(owner));
        try (Operator operator = factory.createOperator(context)) {
            for (Page page : buildMultiBatchInput(2, 900, 1_800)) {
                assertThat(operator.process(fromPage(page), _ -> true)).isTrue();
                if (failWrite) {
                    assertThatThrownBy(() -> owner.get().reclaim(Long.MAX_VALUE)).isSameAs(failure);
                    break;
                }
                assertThat(owner.get().reclaim(Long.MAX_VALUE)).isPositive();
            }
            if (!failWrite) {
                assertThatThrownBy(() -> operator.finish(_ -> true)).isSameAs(failure);
            }
        }
        finally {
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    @Test
    void testMultipleFinalDriversFinishInMemoryNearBudget()
            throws Exception
    {
        // Three FINAL/SINGLE drivers in one 24 MiB query each hold ~3.8 MiB (~11.4 MiB total, leaving wide
        // headroom for concurrent projectedBatchBytes during input so no driver spills before finish()).
        // At finish(), each driver's in-memory drain needs ~5.8 MiB (table + 2 output pages), exceeding
        // the fair-share cap of 24 / (2 * 3) = 4 MiB, so every driver must spill at finish() even though
        // a bare tryReserve against the 24 MiB query budget would let all three drain in memory.
        int driverCount = 3;
        List<Type> inputTypes = ImmutableList.of(BIGINT, BIGINT, VARCHAR);
        List<Type> keyTypes = ImmutableList.of(BIGINT);
        List<AggregatorFactory> aggregators = ImmutableList.of(
                COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                SUM_BIGINT.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                MAX_VARCHAR.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()));
        List<Type> outputTypes = ImmutableList.of(BIGINT, BIGINT, BIGINT, VARCHAR);

        List<List<Page>> driverInputs = new ArrayList<>();
        List<Page> combinedInput = new ArrayList<>();
        String pad = "f".repeat(96);
        for (int d = 0; d < driverCount; d++) {
            List<Page> pages = new ArrayList<>();
            long baseKey = d * 100_000L;
            for (int b = 0; b < 25; b++) {
                PageBuilder pageBuilder = new PageBuilder(600, inputTypes);
                for (int r = 0; r < 600; r++) {
                    long seq = (long) b * 600 + r;
                    long group = baseKey + seq;
                    pageBuilder.declarePosition();
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(0), group);
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(1), (seq % 13) + 1);
                    VARCHAR.writeString(pageBuilder.getBlockBuilder(2), "v_" + (group % 100) + "_" + pad);
                }
                Page page = pageBuilder.build();
                pages.add(page);
                combinedInput.add(page);
            }
            driverInputs.add(pages);
        }
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0), aggregators, combinedInput);

        ConcurrentRunResult result = runConcurrentFinalDrivers(
                "multi_driver_near_budget_finish",
                DataSize.of(24, MEGABYTE),
                keyTypes,
                ImmutableList.of(0),
                aggregators,
                DataSize.of(1, MEGABYTE).toBytes(),
                driverInputs,
                spillSpace -> {
                    try {
                        // All three tables must stay resident in memory until finish() starts.
                        assertThat(listFiles(spillPath)).isEmpty();
                        assertThat(spillSpace.getCurrentBytes()).isZero();
                    }
                    catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, result.pages()).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());
        for (DriverContext driver : result.drivers()) {
            Metric<?> runsWritten = driver.getOperatorStats().get(1).getMetrics().getMetrics().get("Spill runs written");
            assertThat(runsWritten).isInstanceOf(LongCount.class);
            assertThat(((LongCount) runsWritten).getTotal()).isGreaterThanOrEqualTo(1L);
        }
    }

    @Test
    void testMultipleFinalDriversFinishSpilledMergeTogether()
            throws Exception
    {
        // Four FINAL/SINGLE drivers in one 20 MiB query each spill multiple runs,
        // then enter finish() together while downstream sinks retain 1.5 MiB per driver (6 MiB total).
        // Fair-share final-phase sizing (budget / (2 * D)) leaves half the budget free for downstream buffers.
        // Each driver's input alone outgrows the whole query budget, and all its groups appear before
        // its last batch, so even a driver that runs before its peers start spills during input and
        // spills the rest at finish.
        int driverCount = 4;
        DataSize budget = DataSize.of(20, MEGABYTE);
        long sinkChargePerDriverBytes = DataSize.of(1536, KILOBYTE).toBytes();
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);

        // Drivers share no keys, so the expected rows are the union of each driver's unspilled result.
        List<List<Page>> driverInputs = new ArrayList<>();
        List<Page> expected = new ArrayList<>();
        for (int d = 0; d < driverCount; d++) {
            List<Page> pages = buildMultiBatchInputWithPrefix("d" + d + "_", 64, 900, 56_000);
            driverInputs.add(pages);
            expected.addAll(runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), rawAggregators(SINGLE), pages));
        }

        ConcurrentRunResult alone = runConcurrentFinalDrivers(
                "multi_driver_spilled_merge_alone",
                DataSize.of(1, GIGABYTE),
                keyTypes,
                ImmutableList.of(0, 1),
                rawAggregators(SINGLE),
                sinkChargePerDriverBytes,
                ImmutableList.of(driverInputs.getFirst()),
                _ -> {});
        assertThat(alone.drivers().getFirst().getOperatorStats().get(1).getPeakUserMemoryReservation().toBytes()).isGreaterThan(budget.toBytes());

        ConcurrentRunResult result = runConcurrentFinalDrivers(
                "multi_driver_spilled_merge",
                budget,
                keyTypes,
                ImmutableList.of(0, 1),
                rawAggregators(SINGLE),
                sinkChargePerDriverBytes,
                driverInputs,
                _ -> {
                    try {
                        assertThat(listFiles(spillPath)).isNotEmpty();
                    }
                    catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                });

        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, result.pages()).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());
        for (DriverContext driver : result.drivers()) {
            Map<String, Metric<?>> metrics = driver.getOperatorStats().get(1).getMetrics().getMetrics();
            assertThat(((LongCount) metrics.get("Spill runs written")).getTotal()).isGreaterThanOrEqualTo(2L);
        }
    }

    private ConcurrentRunResult runConcurrentFinalDrivers(
            String queryIdName,
            DataSize budgetSize,
            List<Type> keyTypes,
            List<Integer> keyChannels,
            List<AggregatorFactory> aggregators,
            long sinkChargePerDriverBytes,
            List<List<Page>> driverInputs,
            Consumer<SpillSpaceTracker> beforeFinishCheck)
            throws Exception
    {
        int driverCount = driverInputs.size();
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        MemoryPool pool = new MemoryPool(DataSize.of(256, MEGABYTE));
        QueryId queryId = new QueryId(queryIdName);
        QueryContext queryContext = new QueryContext(
                queryId,
                budgetSize,
                pool,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(1, GIGABYTE),
                spillSpace,
                headroom);
        TaskContext task = queryContext.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor()),
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                false,
                false,
                BudgetMode.SPILL_AT_BUDGET);

        OperatorFactory factory = hashAggregation(
                1,
                PLAN_NODE_ID,
                keyTypes,
                keyChannels,
                SINGLE,
                aggregators,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        var pipeline = task.addPipelineContext(0, true, true, false);
        CountDownLatch allReadyToFinish = new CountDownLatch(driverCount);
        SettableFuture<Void> releaseFinish = SettableFuture.create();
        List<Page> actual = new CopyOnWriteArrayList<>();
        List<DriverContext> drivers = new ArrayList<>();
        List<ListenableFuture<Void>> futures = new ArrayList<>();

        try (FairScheduler scheduler = FairScheduler.newInstance(driverCount)) {
            for (int d = 0; d < driverCount; d++) {
                List<Page> pages = driverInputs.get(d);
                DriverContext driver = pipeline.addDriverContext();
                drivers.add(driver);
                EndpointFactory<Source> gated = source(context -> output -> {
                    for (Page page : pages) {
                        if (!output.emit(Batch.stable(page))) {
                            return;
                        }
                    }
                    allReadyToFinish.countDown();
                    context.await(releaseFinish, SOURCE);
                });
                futures.add(scheduler.submit(scheduler.createGroup("d" + d), 0, slot -> {
                    try (DriverScheduler control = new DriverScheduler(driver, slot, _ -> () -> {}, _ -> {})) {
                        Driver.run(driver, control, gated, ImmutableList.of(factory), chargingSink(actual, sinkChargePerDriverBytes), Optional.empty(), () -> {});
                    }
                }));
            }

            assertThat(allReadyToFinish.await(15, SECONDS)).isTrue();
            beforeFinishCheck.accept(spillSpace);
            releaseFinish.set(null);
            for (ListenableFuture<Void> future : futures) {
                future.get(30, SECONDS);
            }
        }

        assertNoLeaks(spillSpace, headroom, pool);
        return new ConcurrentRunResult(actual, drivers);
    }

    private static EndpointFactory<Sink> chargingSink(List<Page> actual, long maxRetainedBytes)
    {
        return sink(2, context -> {
            LocalMemoryContext sinkMemory = context.localMemoryContext();
            long[] retained = {0L};
            return new Sink()
            {
                @Override
                public boolean emit(Batch batch)
                {
                    Page page = TestingBatches.copy(batch);
                    actual.add(page);
                    long next = Math.min(maxRetainedBytes, retained[0] + page.getRetainedSizeInBytes());
                    retained[0] = next;
                    sinkMemory.setBytes(next);
                    context.waitForMemory();
                    return true;
                }

                @Override
                public void close()
                {
                    retained[0] = 0;
                    sinkMemory.setBytes(0);
                }
            };
        });
    }

    @Test
    void testReclaimDuringLazyLoad()
            throws Exception
    {
        // Loading a lazy column triggers a MEMORY wait while HashAggregationOperator holds a resident builder.
        // DriverScheduler must reclaim the builder at ROUTINE priority during input.blocks(), unblock the lazy load,
        // and HashAggregationOperator must recreate its builder and finish with exact parity.
        List<Page> input = buildMultiBatchInput(14, 700, 8_000);
        List<Type> keyTypes = ImmutableList.of(VARCHAR, BIGINT);
        List<Type> outputTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0, 1), rawAggregators(SINGLE), input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        MemoryPool pool = new MemoryPool(DataSize.of(256, MEGABYTE));
        QueryId queryId = new QueryId("reclaim_during_lazy_load");
        QueryContext queryContext = new QueryContext(
                queryId,
                DataSize.of(5, MEGABYTE),
                pool,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(1, GIGABYTE),
                spillSpace,
                headroom);
        TaskContext task = queryContext.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor()),
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                false,
                false,
                BudgetMode.SPILL_AT_BUDGET);

        AtomicBoolean lazyTriggered = new AtomicBoolean();
        EndpointFactory<Source> lazySource = source(context -> output -> {
            LocalMemoryContext sourceMemory = context.localMemoryContext();
            for (int i = 0; i < input.size(); i++) {
                Page page = input.get(i);
                if (i == 5) {
                    Batch lazyBatch = Batch.source(page.getPositionCount(), page.getChannelCount(), _ -> false, channel -> {
                        if (lazyTriggered.compareAndSet(false, true)) {
                            // Exceed the 5 MiB budget next to the resident hash table (~2.5 MiB) to force a ROUTINE reclaim.
                            sourceMemory.setBytes(DataSize.of(3, MEGABYTE).toBytes());
                            context.waitForMemory();
                        }
                        return page.getBlock(channel);
                    });
                    try {
                        if (!output.emit(lazyBatch)) {
                            return;
                        }
                    }
                    finally {
                        sourceMemory.setBytes(0);
                    }
                }
                else if (!output.emit(Batch.stable(page))) {
                    return;
                }
            }
        });

        OperatorFactory factory = hashAggregation(
                1,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0, 1),
                SINGLE,
                rawAggregators(SINGLE),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        List<Page> actual = new CopyOnWriteArrayList<>();
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            scheduler.submit(scheduler.createGroup("lazy"), 0, slot -> {
                try (DriverScheduler control = new DriverScheduler(driver, slot, _ -> () -> {}, _ -> {})) {
                    Driver.run(driver, control, lazySource, ImmutableList.of(factory), sink(2, _ -> TestingBatches.collectPages(actual)), Optional.empty(), () -> {});
                }
            }).get(30, SECONDS);
        }

        assertThat(lazyTriggered).isTrue();
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, actual).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());

        Map<String, Metric<?>> metrics = driver.getOperatorStats().get(1).getMetrics().getMetrics();
        assertThat(((LongCount) metrics.get("Spill reclaims")).getTotal()).isGreaterThanOrEqualTo(1L);
        assertThat(((LongCount) metrics.get("Spill evacuations")).getTotal()).isZero();
        assertNoLeaks(spillSpace, headroom, pool);
    }

    @Test
    void testPeerWaitsForFirstBatchOfNewTable()
            throws Exception
    {
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        DataSize limit = DataSize.of(32, MEGABYTE);
        TaskContext task = createV2Task("peer_waits_for_first_batch", limit, headroom, spillSpace);
        LocalMemoryContext peerMemory = task.aggregateUserMemoryContext().newLocalMemoryContext("peer");

        // Called once per batch, for its only row. The peer requests the whole query limit, which fits only once the table has spilled
        AtomicReference<ListenableFuture<Void>> peerRequest = new AtomicReference<>();
        BinaryFunctionInterface requestPeerMemory = (state, _) -> {
            peerRequest.set(peerMemory.setBytes(limit.toBytes()));
            assertThat(peerRequest.get()).isNotDone();
            return state;
        };
        BinaryFunctionInterface combine = (state, _) -> state;
        FunctionType reduceType = new FunctionType(ImmutableList.of(BIGINT, BIGINT), BIGINT);
        TestingAggregationFunction reduceAgg = FUNCTIONS.getAggregateFunction("reduce_agg", fromTypes(BIGINT, BIGINT, reduceType, reduceType));
        OperatorFactory factory = hashAggregation(
                1,
                PLAN_NODE_ID,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                SINGLE,
                ImmutableList.of(new AggregatorFactory(
                        reduceAgg.getFactory(),
                        SINGLE,
                        reduceAgg.getIntermediateType(),
                        reduceAgg.getFinalType(),
                        ImmutableList.of(0, 0),
                        OptionalInt.empty(),
                        true,
                        ImmutableList.of(() -> () -> requestPeerMemory, () -> () -> combine))),
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                createStorage(LZ4, false));

        // The second page starts a new table after the first one spilled
        EndpointFactory<Source> source = source(_ -> output -> {
            for (Block key : ImmutableList.of(createLongsBlock(1), createLongsBlock(2))) {
                assertThat(output.emit(Batch.stable(new Page(key)))).isTrue();
                assertThat(peerRequest.getAndSet(null)).succeedsWithin(Duration.ZERO);
                peerMemory.setBytes(0);
            }
        });
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(factory), sink(2, _ -> _ -> true), () -> {}).awaitSuccess();
        }
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    @ParameterizedTest
    @CsvSource({
            "SINGLE, false",
            "FINAL,  false",
            "SINGLE, true",
    })
    void testBucketedOracleSkewedAndMultiLevelRecursion(Step step, boolean varcharKey)
            throws Exception
    {
        // Deterministic oracle test combining:
        //  - 4,500 distinct keys (BIGINT or VARCHAR) sharing level-0 AND level-1 bucket 0 (forcing L=0 -> L=1 -> L=2 recursion),
        //  - a skewed hot key (~35% of all rows spread across every batch),
        //  - NULL (and 0L for BIGINT, which collides on BigintType.hash(0) and must stay distinct),
        //  - uniform keys spanning buckets 1..15 (exercising normal level-0 multi-bucket loading).
        // The VARCHAR row exercises FlatHash hash recomputation during recursive L -> L+1 spills.
        Type keyType = varcharKey ? VARCHAR : BIGINT;
        List<Long> collidingBigints = varcharKey ? ImmutableList.of() : findBigintKeysMatchingTopBuckets(4_500, 0, 0);
        List<Long> uniformBigints = varcharKey ? ImmutableList.of() : findBigintKeysOutsideLevel0Bucket(1_500, 0);
        List<String> collidingVarchars = varcharKey ? findVarcharKeysMatchingTopBuckets(4_500, 0, 0) : ImmutableList.of();
        List<String> uniformVarchars = varcharKey ? findVarcharKeysOutsideLevel0Bucket(1_500, 0) : ImmutableList.of();

        List<Type> inputTypes = ImmutableList.of(keyType, BIGINT, DOUBLE, VARCHAR);
        String pad = "r".repeat(220);
        List<Page> rawInput = new ArrayList<>();
        int batches = 16;
        int rowsPerBatch = 1_100;
        for (int b = 0; b < batches; b++) {
            PageBuilder pageBuilder = new PageBuilder(rowsPerBatch, inputTypes);
            for (int r = 0; r < rowsPerBatch; r++) {
                long seq = (long) b * rowsPerBatch + r;
                pageBuilder.declarePosition();
                int mod = r % 20;
                if (mod < 7) {
                    if (varcharKey) {
                        VARCHAR.writeString(pageBuilder.getBlockBuilder(0), collidingVarchars.getFirst());
                    }
                    else {
                        BIGINT.writeLong(pageBuilder.getBlockBuilder(0), collidingBigints.getFirst());
                    }
                }
                else if (mod == 7) {
                    pageBuilder.getBlockBuilder(0).appendNull();
                }
                else if (mod == 8 && !varcharKey) {
                    BIGINT.writeLong(pageBuilder.getBlockBuilder(0), 0L);
                }
                else if (mod < 17) {
                    if (varcharKey) {
                        VARCHAR.writeString(pageBuilder.getBlockBuilder(0), collidingVarchars.get((int) ((seq * 131L) % collidingVarchars.size())));
                    }
                    else {
                        BIGINT.writeLong(pageBuilder.getBlockBuilder(0), collidingBigints.get((int) ((seq * 131L) % collidingBigints.size())));
                    }
                }
                else {
                    if (varcharKey) {
                        VARCHAR.writeString(pageBuilder.getBlockBuilder(0), uniformVarchars.get((int) ((seq * 97L) % uniformVarchars.size())));
                    }
                    else {
                        BIGINT.writeLong(pageBuilder.getBlockBuilder(0), uniformBigints.get((int) ((seq * 97L) % uniformBigints.size())));
                    }
                }
                BIGINT.writeLong(pageBuilder.getBlockBuilder(1), (seq % 23) + 1);
                DOUBLE.writeDouble(pageBuilder.getBlockBuilder(2), (seq % 19) * 0.5);
                VARCHAR.writeString(pageBuilder.getBlockBuilder(3), "v_" + (seq % 4099) + "_" + pad);
            }
            rawInput.add(pageBuilder.build());
        }

        List<Type> keyTypes = ImmutableList.of(keyType);
        List<AggregatorFactory> singleAggs = ImmutableList.of(
                COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                SUM_BIGINT.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                AVG_DOUBLE.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()),
                MIN_VARCHAR.createAggregatorFactory(SINGLE, ImmutableList.of(3), OptionalInt.empty()),
                MAX_VARCHAR.createAggregatorFactory(SINGLE, ImmutableList.of(3), OptionalInt.empty()));
        List<Type> outputTypes = ImmutableList.of(keyType, BIGINT, BIGINT, DOUBLE, VARCHAR, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0), singleAggs, rawInput);

        List<Page> stepInput;
        List<AggregatorFactory> aggregators;
        if (step == SINGLE) {
            stepInput = rawInput;
            aggregators = singleAggs;
        }
        else {
            List<AggregatorFactory> partialAggs = ImmutableList.of(
                    COUNT.createAggregatorFactory(PARTIAL, ImmutableList.of(), OptionalInt.empty()),
                    SUM_BIGINT.createAggregatorFactory(PARTIAL, ImmutableList.of(1), OptionalInt.empty()),
                    AVG_DOUBLE.createAggregatorFactory(PARTIAL, ImmutableList.of(2), OptionalInt.empty()),
                    MIN_VARCHAR.createAggregatorFactory(PARTIAL, ImmutableList.of(3), OptionalInt.empty()),
                    MAX_VARCHAR.createAggregatorFactory(PARTIAL, ImmutableList.of(3), OptionalInt.empty()));
            stepInput = new ArrayList<>();
            for (int i = 0; i < rawInput.size(); i += 2) {
                stepInput.addAll(runUnspilled(PARTIAL, keyTypes, ImmutableList.of(0), partialAggs, rawInput.subList(i, Math.min(i + 2, rawInput.size()))));
            }
            aggregators = intermediateAggregators(FINAL, 1);
        }

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, true);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("oracle_skew_recurse_" + step + "_" + varcharKey, DataSize.of(4, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0),
                step,
                aggregators,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);

        RunResult result = runOperator(task, factory, stepInput);
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, result.pages()).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());

        Map<String, Metric<?>> metrics = result.metrics();
        assertThat(((LongCount) metrics.get("Spill merge passes")).getTotal()).isGreaterThanOrEqualTo(2L);
        assertThat(((TDigestHistogram) metrics.get("Spill max recursion depth")).getMax()).isGreaterThanOrEqualTo(2.0);
        assertThat(metrics).doesNotContainKey("Spill max merge fan-in");
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    @Test
    void testUnsplittableGroupWithinHardCap()
            throws Exception
    {
        // The single group's array_agg state (~3 MiB) exceeds finalShare (2 MiB across 4 drivers in 16 MiB)
        // but fits inside hardCap (16 MiB) -> must succeed and match exact elements.
        List<Page> singleGroupFitsHardCap = new ArrayList<>();
        for (int b = 0; b < 4; b++) {
            PageBuilder pageBuilder = new PageBuilder(260, ARRAY_AGG_INPUT_TYPES);
            for (int r = 0; r < 200; r++) {
                pageBuilder.declarePosition();
                BIGINT.writeLong(pageBuilder.getBlockBuilder(0), 42L);
                VARCHAR.writeString(pageBuilder.getBlockBuilder(1), "b" + b + "_r" + r + "_" + LARGE_VALUE);
            }
            for (int r = 0; r < 60; r++) {
                pageBuilder.declarePosition();
                BIGINT.writeLong(pageBuilder.getBlockBuilder(0), 1000L + r);
                VARCHAR.writeString(pageBuilder.getBlockBuilder(1), "small_" + b + "_" + r);
            }
            singleGroupFitsHardCap.add(pageBuilder.build());
        }
        Map<Long, List<String>> expectedElements = collectArrayAggElements(
                runUnspilled(SINGLE, ImmutableList.of(BIGINT), ImmutableList.of(0), ARRAY_AGG, singleGroupFitsHardCap));

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("unsplittable_fits_cap", DataSize.of(16, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                SINGLE,
                ARRAY_AGG,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);
        var pipeline = task.addPipelineContext(0, true, true, false);
        List<ExecutionContext> peerContexts = new ArrayList<>();
        List<Operator> peers = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ExecutionContext peerContext = executionContext(pipeline.addDriverContext(), 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
            peerContexts.add(peerContext);
            peers.add(factory.createOperator(peerContext));
        }
        AtomicReference<SpillableOwner> owner = new AtomicReference<>();
        DriverContext driver = pipeline.addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), capturingReclaimControl(owner));
        List<Page> actual = new ArrayList<>();
        try (Operator operator = factory.createOperator(context)) {
            for (Page page : singleGroupFitsHardCap) {
                assertThat(operator.process(fromPage(page), _ -> true)).isTrue();
                assertThat(owner.get().reclaim(Long.MAX_VALUE)).isPositive();
            }
            operator.finish(batch -> {
                actual.add(TestingBatches.copy(batch));
                return true;
            });
        }
        finally {
            for (Operator peer : peers) {
                peer.close();
            }
            for (ExecutionContext peerContext : peerContexts) {
                V2DriverHarness.closeLeaseAfterRelease(peerContext);
            }
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        assertThat(collectArrayAggElements(actual)).isEqualTo(expectedElements);
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    @Test
    void testUnsplittableGroupExceedsHardCap()
            throws Exception
    {
        // The single group's combined state across 3 runs (~4.3 MiB) exceeds hardCap (3 MiB),
        // so it must fail with ExceededMemoryLimitException without recursing, and leak nothing.
        List<Page> singleGroupExceedsCap = new ArrayList<>();
        for (int b = 0; b < 3; b++) {
            PageBuilder pageBuilder = new PageBuilder(350, ARRAY_AGG_INPUT_TYPES);
            for (int r = 0; r < 350; r++) {
                pageBuilder.declarePosition();
                BIGINT.writeLong(pageBuilder.getBlockBuilder(0), 42L);
                VARCHAR.writeString(pageBuilder.getBlockBuilder(1), "b" + b + "_r" + r + "_" + LARGE_VALUE);
            }
            singleGroupExceedsCap.add(pageBuilder.build());
        }
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("unsplittable_exceeds_cap", DataSize.of(3, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                SINGLE,
                ARRAY_AGG,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);
        AtomicReference<SpillableOwner> owner = new AtomicReference<>();
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), capturingReclaimControl(owner));
        try (Operator operator = factory.createOperator(context)) {
            for (Page page : singleGroupExceedsCap) {
                assertThat(operator.process(fromPage(page), _ -> true)).isTrue();
                assertThat(owner.get().reclaim(Long.MAX_VALUE)).isPositive();
            }
            assertThatThrownBy(() -> operator.finish(_ -> true))
                    .isInstanceOf(ExceededMemoryLimitException.class);
        }
        finally {
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        Map<String, Metric<?>> metrics = context.stats().toOperatorStats().getMetrics().getMetrics();
        assertThat(metrics).doesNotContainKeys("Spill merge passes", "Spill max recursion depth");
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    @Test
    void testLargeGroupSplitsFromBucketNeighbor()
            throws Exception
    {
        // K1 holds ~45 MiB over runs 1..10 (fits alone under 64 MiB hardCap)
        // and K2 holds ~16 MiB in run 11 in the same level-0 bucket (combined > 64 MiB hardCap).
        // With canRecurse true, a one-group builder holding K1 must spill to L+1 once it exceeds
        // shareLimit so K1 and K2 split into separate L+1 sub-buckets and both complete.
        long k1 = findBigintKeysMatchingTopBuckets(1, 0, 0).getFirst();
        long k2 = findBigintKeysMatchingTopBuckets(1, 0, 1).getFirst();
        List<Page> twoGroupsExceedTogether = new ArrayList<>();
        List<String> expectedK1 = new ArrayList<>(11_000);
        for (int b = 0; b < 10; b++) {
            PageBuilder pageBuilder = new PageBuilder(1_100, ARRAY_AGG_INPUT_TYPES);
            for (int r = 0; r < 1_100; r++) {
                String value = "k1_b" + b + "_r" + r + "_" + LARGE_VALUE;
                expectedK1.add(value);
                pageBuilder.declarePosition();
                BIGINT.writeLong(pageBuilder.getBlockBuilder(0), k1);
                VARCHAR.writeString(pageBuilder.getBlockBuilder(1), value);
            }
            twoGroupsExceedTogether.add(pageBuilder.build());
        }
        List<String> expectedK2 = new ArrayList<>(4_000);
        PageBuilder k2PageBuilder = new PageBuilder(4_000, ARRAY_AGG_INPUT_TYPES);
        for (int r = 0; r < 4_000; r++) {
            String value = "k2_r" + r + "_" + LARGE_VALUE;
            expectedK2.add(value);
            k2PageBuilder.declarePosition();
            BIGINT.writeLong(k2PageBuilder.getBlockBuilder(0), k2);
            VARCHAR.writeString(k2PageBuilder.getBlockBuilder(1), value);
        }
        twoGroupsExceedTogether.add(k2PageBuilder.build());
        expectedK1.sort(Comparator.naturalOrder());
        expectedK2.sort(Comparator.naturalOrder());

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("single_group_spills_before_second_group", DataSize.of(64, MEGABYTE), headroom, spillSpace);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                SINGLE,
                ARRAY_AGG,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                storage);
        AtomicReference<SpillableOwner> owner = new AtomicReference<>();
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), capturingReclaimControl(owner));
        List<Page> actual = new ArrayList<>();
        try (Operator operator = factory.createOperator(context)) {
            for (Page page : twoGroupsExceedTogether) {
                assertThat(operator.process(fromPage(page), _ -> true)).isTrue();
                assertThat(owner.get().reclaim(Long.MAX_VALUE)).isPositive();
            }
            operator.finish(batch -> {
                actual.add(TestingBatches.copy(batch));
                return true;
            });
        }
        finally {
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        Map<Long, List<String>> actualElements = collectArrayAggElements(actual);
        assertThat(actualElements.keySet()).containsExactlyInAnyOrder(k1, k2);
        assertThat(actualElements.get(k1)).isEqualTo(expectedK1);
        assertThat(actualElements.get(k2)).isEqualTo(expectedK2);
        Map<String, Metric<?>> metrics = context.stats().toOperatorStats().getMetrics().getMetrics();
        assertThat(((TDigestHistogram) metrics.get("Spill max recursion depth")).getMax()).isEqualTo(1.0);
        assertNoLeaks(spillSpace, headroom, task.getQueryContext().getMemoryPool());
    }

    @Test
    void testPauseDuringFinishBucketLoadRestartsCleanlyWithoutLeaks()
            throws Exception
    {
        // Trigger setBudget(0, EVACUATION) right after the first level-1 recursive child run seals while
        // level-0 bucket 0 is still loading its remaining parent runs. The restart must delete that partial
        // level-1 run, drop query memory to 0, park on MEMORY, then restart bucket 0 cleanly when budget grows.
        List<Long> bucket0Keys = findBigintKeysMatchingTopBuckets(4_500, 0, -1);
        List<Type> inputTypes = ImmutableList.of(BIGINT, BIGINT, VARCHAR);
        String pad = "p".repeat(220);
        List<Page> input = new ArrayList<>();
        for (int b = 0; b < 12; b++) {
            PageBuilder pageBuilder = new PageBuilder(600, inputTypes);
            for (int r = 0; r < 600; r++) {
                long seq = (long) b * 600 + r;
                long key = bucket0Keys.get((int) ((seq * 131L) % bucket0Keys.size()));
                pageBuilder.declarePosition();
                BIGINT.writeLong(pageBuilder.getBlockBuilder(0), key);
                BIGINT.writeLong(pageBuilder.getBlockBuilder(1), (seq % 17) + 1);
                VARCHAR.writeString(pageBuilder.getBlockBuilder(2), "v_" + (seq % 3001) + "_" + pad);
            }
            input.add(pageBuilder.build());
        }

        List<Type> keyTypes = ImmutableList.of(BIGINT);
        List<AggregatorFactory> aggregators = ImmutableList.of(
                COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                SUM_BIGINT.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                MAX_VARCHAR.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()));
        List<Type> outputTypes = ImmutableList.of(BIGINT, BIGINT, BIGINT, VARCHAR);
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0), aggregators, input);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage delegateStorage = createStorage(LZ4, true);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        MemoryPool pool = new MemoryPool(DataSize.of(256, MEGABYTE));
        QueryId queryId = new QueryId("pause_finish_restart");
        QueryContext queryContext = new QueryContext(
                queryId,
                DataSize.of(4, MEGABYTE),
                pool,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(1, GIGABYTE),
                spillSpace,
                headroom);
        TaskContext task = queryContext.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor()),
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                false,
                false,
                BudgetMode.SPILL_AT_BUDGET);
        DynamicQueryBudget budget = queryContext.getDynamicQueryBudget().orElseThrow();

        AtomicInteger level0RunCount = new AtomicInteger();
        AtomicBoolean finishReadingStarted = new AtomicBoolean();
        AtomicBoolean pausedOnce = new AtomicBoolean();
        CountDownLatch pauseTriggered = new CountDownLatch(1);
        AtomicReference<BlockedReason> blockedReason = new AtomicReference<>();

        SpillStorage gatedStorage = wrapSpillStorage(
                delegateStorage,
                _ -> {
                    if (!finishReadingStarted.get()) {
                        level0RunCount.incrementAndGet();
                    }
                    else if (pausedOnce.compareAndSet(false, true)) {
                        budget.setBudget(0, ReclaimPriority.EVACUATION);
                        pauseTriggered.countDown();
                    }
                },
                () -> finishReadingStarted.set(true));

        OperatorFactory factory = hashAggregation(
                1,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0),
                SINGLE,
                aggregators,
                100,
                DataSize.of(16, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                gatedStorage);

        List<Page> actual = new CopyOnWriteArrayList<>();
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        try (FairScheduler scheduler = FairScheduler.newInstance(1)) {
            ListenableFuture<Void> done = scheduler.submit(scheduler.createGroup("pause_finish"), 0, slot -> {
                try (DriverScheduler control = new DriverScheduler(
                        driver,
                        slot,
                        reason -> {
                            blockedReason.set(reason);
                            return () -> blockedReason.compareAndSet(reason, null);
                        },
                        _ -> {})) {
                    Driver.run(driver, control, values(input), ImmutableList.of(factory), sink(2, _ -> TestingBatches.collectPages(actual)), Optional.empty(), () -> {});
                }
            });

            assertThat(pauseTriggered.await(15, SECONDS)).isTrue();
            // Partial level-1 run must be deleted (leaving only parent level-0 runs), query memory 0, parked on MEMORY.
            assertEventually(() -> {
                assertThat(blockedReason.get()).isEqualTo(MEMORY);
                assertThat(budget.usedBytes()).isZero();
                assertThat(listFiles(spillPath)).hasSize(level0RunCount.get());
                assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
            });

            // Resume budget and finish cleanly.
            budget.setBudget(DataSize.of(4, MEGABYTE).toBytes(), ReclaimPriority.ROUTINE);
            done.get(30, SECONDS);
        }

        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, actual).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());
        assertNoLeaks(spillSpace, headroom, pool);
    }

    private static List<Long> findBigintKeysMatchingTopBuckets(int count, int level0Bucket, int level1Bucket)
    {
        List<Long> keys = new ArrayList<>(count);
        for (long k = 1; keys.size() < count; k++) {
            long rawHash = BigintType.hash(k);
            if (HashAggregationOperator.bucketForHash(rawHash, 0) != level0Bucket) {
                continue;
            }
            if (level1Bucket >= 0 && HashAggregationOperator.bucketForHash(rawHash, 1) != level1Bucket) {
                continue;
            }
            keys.add(k);
        }
        return keys;
    }

    private static List<Long> findBigintKeysOutsideLevel0Bucket(int count, int excludedBucket)
    {
        List<Long> keys = new ArrayList<>(count);
        for (long k = 1; keys.size() < count; k++) {
            if (HashAggregationOperator.bucketForHash(BigintType.hash(k), 0) != excludedBucket) {
                keys.add(k);
            }
        }
        return keys;
    }

    private static List<String> findVarcharKeysMatchingTopBuckets(int count, int level0Bucket, int level1Bucket)
    {
        List<String> keys = new ArrayList<>(count);
        for (long k = 1; keys.size() < count; k++) {
            String candidate = "vk_" + k;
            long rawHash = XxHash64.hash(Slices.utf8Slice(candidate));
            if (HashAggregationOperator.bucketForHash(rawHash, 0) != level0Bucket) {
                continue;
            }
            if (level1Bucket >= 0 && HashAggregationOperator.bucketForHash(rawHash, 1) != level1Bucket) {
                continue;
            }
            keys.add(candidate);
        }
        return keys;
    }

    private static List<String> findVarcharKeysOutsideLevel0Bucket(int count, int excludedBucket)
    {
        List<String> keys = new ArrayList<>(count);
        for (long k = 1; keys.size() < count; k++) {
            String candidate = "vk_" + k;
            if (HashAggregationOperator.bucketForHash(XxHash64.hash(Slices.utf8Slice(candidate)), 0) != excludedBucket) {
                keys.add(candidate);
            }
        }
        return keys;
    }

    private static Map<Long, List<String>> collectArrayAggElements(List<Page> pages)
    {
        Map<Long, List<String>> result = new HashMap<>();
        for (var row : toMaterializedResult(ImmutableList.of(BIGINT, VARCHAR_ARRAY_TYPE), pages).getMaterializedRows()) {
            Long key = (Long) row.getField(0);
            @SuppressWarnings("unchecked")
            List<String> elements = new ArrayList<>((List<String>) row.getField(1));
            elements.sort(Comparator.naturalOrder());
            assertThat(result.put(key, elements)).isNull();
        }
        return result;
    }

    private static SpillStorage wrapSpillStorage(SpillStorage delegate, Consumer<SpillRunHandle> onSeal, Runnable onOpenRange)
    {
        return new SpillStorage()
        {
            @Override
            public long serdeBufferBytes(long pageBytes)
            {
                return delegate.serdeBufferBytes(pageBytes);
            }

            @Override
            public SpillRunWriter createRun(List<Type> types, long bufferBytes, ExecutionContext context)
            {
                SpillRunWriter writer = delegate.createRun(types, bufferBytes, context);
                return new SpillRunWriter()
                {
                    @Override
                    public void append(Page page)
                    {
                        writer.append(page);
                    }

                    @Override
                    public long writtenDiskBytes()
                    {
                        return writer.writtenDiskBytes();
                    }

                    @Override
                    public SpillRunHandle seal()
                    {
                        SpillRunHandle handle = writer.seal();
                        onSeal.accept(handle);
                        return handle;
                    }

                    @Override
                    public void close()
                    {
                        writer.close();
                    }
                };
            }

            @Override
            public SpillRunReader openRun(SpillRunHandle handle, List<Type> types, long bufferBytes, ExecutionContext context)
            {
                return delegate.openRun(handle, types, bufferBytes, context);
            }

            @Override
            public SpillRunReader openRunRange(SpillRunHandle handle, List<Type> types, long offset, long length, long bufferBytes, ExecutionContext context)
            {
                onOpenRange.run();
                return delegate.openRunRange(handle, types, offset, length, bufferBytes, context);
            }

            @Override
            public void deleteRun(SpillRunHandle handle)
            {
                delegate.deleteRun(handle);
            }

            @Override
            public void deleteTaskRuns(TaskId taskId)
            {
                delegate.deleteTaskRuns(taskId);
            }
        };
    }

    private void assertNoLeaks(SpillSpaceTracker spillSpace, MaintenanceHeadroom headroom, MemoryPool pool)
            throws Exception
    {
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertThat(headroom.availableBytes()).isEqualTo(headroom.maxBytes());
        assertThat(pool.getReservedBytes()).isZero();
    }

    private LocalSpillStorage createStorage(CompressionCodec codec, boolean encryption)
    {
        return new LocalSpillStorage(newDirectExecutorService(), TESTING_BLOCK_ENCODING_SERDE, new SpillerStats(), ImmutableList.of(spillPath), 1.0, codec, encryption);
    }

    private TaskContext createV2Task(String queryIdName, DataSize budgetSize, MaintenanceHeadroom headroom, SpillSpaceTracker spillSpace)
    {
        return createV2Task(queryIdName, budgetSize, headroom, spillSpace, BudgetMode.SPILL_AT_BUDGET);
    }

    private TaskContext createV2Task(String queryIdName, DataSize budgetSize, MaintenanceHeadroom headroom, SpillSpaceTracker spillSpace, BudgetMode budgetMode)
    {
        QueryId queryId = new QueryId(queryIdName.toLowerCase(Locale.ROOT));
        MemoryPool pool = new MemoryPool(DataSize.of(256, MEGABYTE));
        QueryContext queryContext = new QueryContext(
                queryId,
                budgetSize,
                pool,
                new TestingGcMonitor(),
                directExecutor(),
                DriverYieldScanner.NOOP,
                executor,
                DataSize.of(1, GIGABYTE),
                spillSpace,
                headroom);
        return queryContext.addV2TaskContext(
                new TaskStateMachine(new TaskId(new StageId(queryId, 0), 0, 0), directExecutor()),
                ImmutableMap.of(),
                TEST_SESSION,
                () -> {},
                false,
                false,
                budgetMode);
    }

    private List<Page> runUnspilled(
            Step step,
            List<Type> keyTypes,
            List<Integer> keyChannels,
            List<AggregatorFactory> aggregators,
            List<Page> input)
    {
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        TaskContext task = createV2Task("unspilled_" + step + "_" + System.nanoTime(), DataSize.of(128, MEGABYTE), MaintenanceHeadroom.NONE, spillSpace, BudgetMode.FAIL_AT_BUDGET);
        OperatorFactory factory = hashAggregation(
                0,
                PLAN_NODE_ID,
                keyTypes,
                keyChannels,
                step,
                aggregators,
                100,
                DataSize.of(64, MEGABYTE),
                HASH_STRATEGY_COMPILER);
        return runOperator(task, factory, input).pages();
    }

    private List<Page> runPartialBatches(List<Type> keyTypes, List<Page> rawInput)
    {
        // Run PARTIAL per 2 input pages so FINAL receives multiple intermediate pages for the same groups.
        List<Page> intermediate = new ArrayList<>();
        for (int i = 0; i < rawInput.size(); i += 2) {
            List<Page> slice = rawInput.subList(i, Math.min(i + 2, rawInput.size()));
            intermediate.addAll(runUnspilled(PARTIAL, keyTypes, ImmutableList.of(0, 1), rawAggregators(PARTIAL), slice));
        }
        return intermediate;
    }

    private static RunResult runOperator(TaskContext task, OperatorFactory factory, List<Page> input)
    {
        List<Page> pages = new ArrayList<>();
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        try (Operator operator = factory.createOperator(context)) {
            for (Page page : input) {
                assertThat(operator.process(fromPage(page), batch -> TestingBatches.withAcquired(batch, acquired -> {
                    pages.add(TestingBatches.copy(acquired));
                    return true;
                }))).isTrue();
            }
            operator.finish(batch -> TestingBatches.withAcquired(batch, acquired -> {
                pages.add(TestingBatches.copy(acquired));
                return true;
            }));
        }
        finally {
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        return new RunResult(pages, context.stats().toOperatorStats().getMetrics().getMetrics());
    }

    private static List<AggregatorFactory> rawAggregators(Step step)
    {
        return ImmutableList.of(
                COUNT.createAggregatorFactory(step, ImmutableList.of(), OptionalInt.empty()),
                SUM_BIGINT.createAggregatorFactory(step, ImmutableList.of(2), OptionalInt.empty()),
                AVG_DOUBLE.createAggregatorFactory(step, ImmutableList.of(3), OptionalInt.empty()),
                MIN_VARCHAR.createAggregatorFactory(step, ImmutableList.of(4), OptionalInt.empty()),
                MAX_VARCHAR.createAggregatorFactory(step, ImmutableList.of(4), OptionalInt.empty()));
    }

    private static List<AggregatorFactory> intermediateAggregators(Step step, int startChannel)
    {
        return ImmutableList.of(
                COUNT.createAggregatorFactory(step, ImmutableList.of(startChannel), OptionalInt.empty()),
                SUM_BIGINT.createAggregatorFactory(step, ImmutableList.of(startChannel + 1), OptionalInt.empty()),
                AVG_DOUBLE.createAggregatorFactory(step, ImmutableList.of(startChannel + 2), OptionalInt.empty()),
                MIN_VARCHAR.createAggregatorFactory(step, ImmutableList.of(startChannel + 3), OptionalInt.empty()),
                MAX_VARCHAR.createAggregatorFactory(step, ImmutableList.of(startChannel + 4), OptionalInt.empty()));
    }

    private static List<Page> buildMultiBatchInput(int batches, int rowsPerBatch, int distinctGroups)
    {
        return buildMultiBatchInputWithPrefix("", batches, rowsPerBatch, distinctGroups);
    }

    private static List<Page> buildMultiBatchInputWithPrefix(String keyPrefix, int batches, int rowsPerBatch, int distinctGroups)
    {
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT, BIGINT, DOUBLE, VARCHAR);
        List<Page> pages = new ArrayList<>(batches);
        String payloadPad = "p".repeat(64);
        for (int b = 0; b < batches; b++) {
            PageBuilder builder = new PageBuilder(rowsPerBatch, types);
            for (int r = 0; r < rowsPerBatch; r++) {
                long seq = (long) b * rowsPerBatch + r;
                long group = (seq * 7919L) % distinctGroups;
                builder.declarePosition();
                if (group == 0 && (keyPrefix.isEmpty() || keyPrefix.equals("d0_"))) {
                    builder.getBlockBuilder(0).appendNull();
                    builder.getBlockBuilder(1).appendNull();
                }
                else if (group == 1) {
                    VARCHAR.writeString(builder.getBlockBuilder(0), keyPrefix + "key_with_null_bigint_" + payloadPad);
                    builder.getBlockBuilder(1).appendNull();
                }
                else {
                    VARCHAR.writeString(builder.getBlockBuilder(0), keyPrefix + "key_" + group + "_" + payloadPad);
                    BIGINT.writeLong(builder.getBlockBuilder(1), group);
                }
                BIGINT.writeLong(builder.getBlockBuilder(2), (seq % 100) + 1);
                DOUBLE.writeDouble(builder.getBlockBuilder(3), (seq % 50) * 1.5);
                VARCHAR.writeString(builder.getBlockBuilder(4), "val_" + ((b * 31 + r) % 97) + "_" + payloadPad);
            }
            pages.add(builder.build());
        }
        return pages;
    }

    private static List<Page> buildMapAndRowKeyInput(int batches, int rowsPerBatch, int distinctGroups)
    {
        List<Type> types = ImmutableList.of(MAP_TYPE, ROW_TYPE, BIGINT);
        List<Page> pages = new ArrayList<>(batches);
        String pad = "m".repeat(96);
        for (int b = 0; b < batches; b++) {
            PageBuilder builder = new PageBuilder(rowsPerBatch, types);
            MapBlockBuilder mapBuilder = (MapBlockBuilder) builder.getBlockBuilder(0);
            RowBlockBuilder rowBuilder = (RowBlockBuilder) builder.getBlockBuilder(1);
            for (int r = 0; r < rowsPerBatch; r++) {
                long seq = (long) b * rowsPerBatch + r;
                long group = (seq * 4099L) % distinctGroups;
                builder.declarePosition();
                if (group == 0) {
                    mapBuilder.appendNull();
                    rowBuilder.appendNull();
                }
                else {
                    // Alternate map entry order across batches to verify SQL map equality across spilled runs
                    boolean reverseOrder = (b & 1) == 1;
                    mapBuilder.buildEntry((keyBuilder, valueBuilder) -> {
                        if (reverseOrder) {
                            VARCHAR.writeString(keyBuilder, "b_" + group + "_" + pad);
                            BIGINT.writeLong(valueBuilder, group * 2);
                            VARCHAR.writeString(keyBuilder, "a_" + group + "_" + pad);
                            BIGINT.writeLong(valueBuilder, group);
                        }
                        else {
                            VARCHAR.writeString(keyBuilder, "a_" + group + "_" + pad);
                            BIGINT.writeLong(valueBuilder, group);
                            VARCHAR.writeString(keyBuilder, "b_" + group + "_" + pad);
                            BIGINT.writeLong(valueBuilder, group * 2);
                        }
                    });
                    rowBuilder.buildEntry(fields -> {
                        BIGINT.writeLong(fields.get(0), group);
                        VARCHAR.writeString(fields.get(1), "row_" + group + "_" + pad);
                    });
                }
                BIGINT.writeLong(builder.getBlockBuilder(2), (seq % 17) + 1);
            }
            pages.add(builder.build());
        }
        return pages;
    }

    @Test
    void testGeneralDecomposableAggregatorSpillsAndDetachesBorrowedInput()
            throws Exception
    {
        var arrayAgg = FUNCTIONS.getAggregateFunction("array_agg", fromTypes(VARCHAR));
        List<Type> keyTypes = ImmutableList.of(BIGINT);
        List<Type> outputTypes = ImmutableList.of(BIGINT, new ArrayType(VARCHAR));
        List<AggregatorFactory> factories = ImmutableList.of(arrayAgg.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()));

        int batches = 16;
        int rowsPerBatch = 128;
        int distinctGroups = 256;
        List<Page> stableCopy = new ArrayList<>(batches);
        String pad = "v".repeat(120);
        for (int b = 0; b < batches; b++) {
            PageBuilder pb = new PageBuilder(rowsPerBatch, ImmutableList.of(BIGINT, VARCHAR));
            for (int r = 0; r < rowsPerBatch; r++) {
                long seq = (long) b * rowsPerBatch + r;
                pb.declarePosition();
                BIGINT.writeLong(pb.getBlockBuilder(0), seq % distinctGroups);
                VARCHAR.writeString(pb.getBlockBuilder(1), "b%02d_r%03d_%s".formatted(b, r, pad));
            }
            stableCopy.add(pb.build());
        }
        List<Page> expected = runUnspilled(SINGLE, keyTypes, ImmutableList.of(0), factories, stableCopy);

        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("general_array_agg_spill", DataSize.of(320, KILOBYTE), headroom, spillSpace);
        OperatorFactory factory = HashAggregationOperator.createOperatorFactory(
                0,
                PLAN_NODE_ID,
                keyTypes,
                ImmutableList.of(0),
                ImmutableSet.of(),
                OptionalInt.empty(),
                SINGLE,
                factories,
                16,
                DataSize.of(64, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                FUSED_AGGREGATION_COMPILER,
                storage,
                Optional.empty(),
                true);

        List<Page> actual = new ArrayList<>();
        Map<String, Metric<?>> metrics;
        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        long[] mutableKeys = new long[rowsPerBatch];
        int valueWidth = 9 + pad.length();
        byte[] mutableBytes = new byte[rowsPerBatch * valueWidth];
        Slice mutableSlice = Slices.wrappedBuffer(mutableBytes);
        int[] offsets = new int[rowsPerBatch + 1];
        for (int r = 0; r <= rowsPerBatch; r++) {
            offsets[r] = r * valueWidth;
        }
        try (Operator operator = factory.createOperator(context)) {
            for (int b = 0; b < batches; b++) {
                for (int r = 0; r < rowsPerBatch; r++) {
                    long seq = (long) b * rowsPerBatch + r;
                    mutableKeys[r] = seq % distinctGroups;
                    byte[] encoded = "b%02d_r%03d_%s".formatted(b, r, pad).getBytes(UTF_8);
                    System.arraycopy(encoded, 0, mutableBytes, r * valueWidth, valueWidth);
                }
                Batch borrowed = Batch.source(rowsPerBatch, 2, _ -> false, channel -> switch (channel) {
                    case 0 -> new LongArrayBlock(rowsPerBatch, Optional.empty(), mutableKeys);
                    case 1 -> new VariableWidthBlock(rowsPerBatch, mutableSlice, offsets, Optional.empty());
                    default -> throw new AssertionError();
                });
                assertThat(operator.process(borrowed, batch -> {
                    actual.add(TestingBatches.copy(batch));
                    return true;
                })).isTrue();
                // Overwrite borrowed buffers immediately after process() returns
                Arrays.fill(mutableKeys, -1L);
                Arrays.fill(mutableBytes, (byte) 'Z');
            }
            operator.finish(batch -> {
                actual.add(TestingBatches.copy(batch));
                return true;
            });
        }
        finally {
            metrics = context.stats().toOperatorStats().getMetrics().getMetrics();
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        assertThat(((LongCount) metrics.get("Spill runs written")).getTotal()).isGreaterThan(0);
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
        assertEqualsIgnoreOrder(
                toMaterializedResult(outputTypes, actual).getMaterializedRows(),
                toMaterializedResult(outputTypes, expected).getMaterializedRows());
    }

    @Test
    void testGeneralNonSpillableAggregatorFailsAtHardCap()
            throws Exception
    {
        var arrayAgg = FUNCTIONS.getAggregateFunction("array_agg", fromTypes(VARCHAR));
        AggregatorFactory nonSpillable = new AggregatorFactory(
                arrayAgg.getDistinctFactory(),
                SINGLE,
                arrayAgg.getIntermediateType(),
                arrayAgg.getFinalType(),
                ImmutableList.of(1),
                OptionalInt.empty(),
                false,
                ImmutableList.of());

        List<Page> input = buildMultiBatchInput(12, 256, 2_000).stream()
                .map(page -> new Page(page.getBlock(1), page.getBlock(0)))
                .toList();
        SpillSpaceTracker spillSpace = new SpillSpaceTracker(DataSize.of(1, GIGABYTE));
        LocalSpillStorage storage = createStorage(LZ4, false);
        MaintenanceHeadroom headroom = new MaintenanceHeadroom(DataSize.of(16, MEGABYTE).toBytes());
        TaskContext task = createV2Task("general_non_spillable_cap", DataSize.of(256, KILOBYTE), headroom, spillSpace);
        OperatorFactory factory = HashAggregationOperator.createOperatorFactory(
                0,
                PLAN_NODE_ID,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableSet.of(),
                OptionalInt.empty(),
                SINGLE,
                ImmutableList.of(nonSpillable),
                16,
                DataSize.of(64, MEGABYTE),
                HASH_STRATEGY_COMPILER,
                FUSED_AGGREGATION_COMPILER,
                storage,
                Optional.empty(),
                true);

        DriverContext driver = task.addPipelineContext(0, true, true, false).addDriverContext();
        ExecutionContext context = executionContext(driver, 0, PLAN_NODE_ID, HashAggregationOperator.class.getSimpleName(), syncControl());
        try {
            assertThatThrownBy(() -> {
                try (Operator operator = factory.createOperator(context)) {
                    for (Page page : input) {
                        operator.process(fromPage(page), _ -> true);
                    }
                    operator.finish(_ -> true);
                }
            }).isInstanceOf(ExceededMemoryLimitException.class);
        }
        finally {
            Map<String, Metric<?>> metrics = context.stats().toOperatorStats().getMetrics().getMetrics();
            assertThat(metrics).doesNotContainKey("Spill runs written");
            assertThat(driver.getMemoryUsage()).isZero();
            V2DriverHarness.closeLeaseAfterRelease(context);
        }
        assertThat(listFiles(spillPath)).isEmpty();
        assertThat(spillSpace.getCurrentBytes()).isZero();
    }

    private record PartialFlushRun(List<Integer> flushBatches, int peerReleasedAfterBatch, int postReleaseStartBatch) {}

    private record ConcurrentRunResult(List<Page> pages, List<DriverContext> drivers) {}

    private record RunResult(List<Page> pages, Map<String, Metric<?>> metrics) {}
}
