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
package io.trino.operator.join;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.airlift.units.Duration;
import io.trino.ExceededMemoryLimitException;
import io.trino.RowPagesBuilder;
import io.trino.connector.CatalogServiceProvider;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.execution.TaskStateMachine;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.Driver;
import io.trino.operator.DriverContext;
import io.trino.operator.IncrementalLoadFactorHashArraySizeSupplier;
import io.trino.operator.JoinOperatorType;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.Operator;
import io.trino.operator.OperatorContext;
import io.trino.operator.OperatorFactory;
import io.trino.operator.PagesIndex;
import io.trino.operator.TaskContext;
import io.trino.operator.ValuesOperator.ValuesOperatorFactory;
import io.trino.operator.index.PageBuffer;
import io.trino.operator.index.PageBufferOperator.PageBufferOperatorFactory;
import io.trino.operator.join.JoinTestUtils.BuildSideSetup;
import io.trino.operator.join.JoinTestUtils.DummySpillerFactory;
import io.trino.operator.join.JoinTestUtils.TestInternalJoinFilterFunction;
import io.trino.operator.join.spilling.HashBuilderOperator;
import io.trino.operator.join.spilling.PartitionedConsumption;
import io.trino.operator.join.spilling.PartitionedLookupSourceFactory;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Page;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.GenericPartitioningSpillerFactory;
import io.trino.spiller.PartitioningSpillerFactory;
import io.trino.spiller.SingleStreamSpillerFactory;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingTaskContext;
import it.unimi.dsi.fastutil.longs.LongArrayList;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.Execution;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SequencePageBuilder.createSequencePage;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.memory.context.CoarseGrainLocalMemoryContext.DEFAULT_GRANULARITY;
import static io.trino.operator.HashArraySizeSupplier.defaultHashArraySizeSupplier;
import static io.trino.operator.InterpretedHashGenerator.createChannelsHashGenerator;
import static io.trino.operator.JoinOperatorType.fullOuterJoin;
import static io.trino.operator.JoinOperatorType.innerJoin;
import static io.trino.operator.JoinOperatorType.lookupOuterJoin;
import static io.trino.operator.JoinOperatorType.probeOuterJoin;
import static io.trino.operator.OperatorAssertion.assertOperatorEquals;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorFactories.spillingJoin;
import static io.trino.operator.SpillMetrics.SPILL_COUNT_METRIC_NAME;
import static io.trino.operator.join.BuildDriverWakeUp.assertBuildDriverFinishesWhenProbeFinishes;
import static io.trino.operator.join.JoinTestUtils.buildLookupSource;
import static io.trino.operator.join.JoinTestUtils.innerJoinOperatorFactory;
import static io.trino.operator.join.JoinTestUtils.instantiateBuildDrivers;
import static io.trino.operator.join.JoinTestUtils.runDriverInThread;
import static io.trino.operator.join.JoinTestUtils.setupBuildSide;
import static io.trino.spi.StandardErrorCode.GENERIC_INTERNAL_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.util.Arrays.asList;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestHashJoinOperator
{
    private static final int PARTITION_COUNT = 4;
    private static final SingleStreamSpillerFactory SINGLE_STREAM_SPILLER_FACTORY = new DummySpillerFactory();
    private static final PartitioningSpillerFactory PARTITIONING_SPILLER_FACTORY = new GenericPartitioningSpillerFactory(SINGLE_STREAM_SPILLER_FACTORY);
    private static final long SMALL_MEMORY_POOL_BYTES = DataSize.of(1, DataSize.Unit.MEGABYTE).toBytes();

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed("test-executor-%s"));
    private final ExecutorService notificationExecutor = newCachedThreadPool(daemonThreadsNamed("test-notification-executor-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(new TypeOperators());
    private final PartitionFunctionProvider partitionFunctionProvider = new PartitionFunctionProvider(
            HASH_COMPILER,
            CatalogServiceProvider.fail());

    @AfterAll
    public void tearDown()
            throws InterruptedException
    {
        executor.shutdown();
        try {
            assertThat(executor.awaitTermination(10, SECONDS))
                    .describedAs("Build drivers did not finish within 10 seconds; check for an unclosed probe operator factory")
                    .isTrue();
        }
        finally {
            executor.shutdownNow();
            notificationExecutor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }
    }

    @Test
    public void testInnerJoin()
    {
        testInnerJoin(true, false);
        testInnerJoin(false, false);
        testInnerJoin(true, true);
        testInnerJoin(false, true);
    }

    @Test
    public void testHashTableSizeLimit()
    {
        assertTrinoExceptionThrownBy(() -> JoinHashSupplier.getEstimatedRetainedSizeInBytes(
                1_000_000_001,
                new LongArrayList(),
                ImmutableList.of(),
                0,
                OptionalInt.empty(),
                OptionalInt.empty(),
                new IncrementalLoadFactorHashArraySizeSupplier(1)))
                .hasErrorCode(GENERIC_INTERNAL_ERROR)
                .hasMessage("Failed to determine hash table size: Too large (1000000001 expected elements with load factor 0.75)")
                .hasCauseInstanceOf(IllegalArgumentException.class);
    }

    private void testInnerJoin(boolean parallelBuild, boolean carryHashes)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT))
                .addSequencePage(10, 20, 30, 40);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY, carryHashes);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT));
        List<Page> probeInput = probePages
                .addSequencePage(1000, 0, 1000, 2000)
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), PARTITIONING_SPILLER_FACTORY, false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePages.getTypes(), buildPages.getTypes()))
                .row("20", 1020L, 2020L, "20", 30L, 40L)
                .row("21", 1021L, 2021L, "21", 31L, 41L)
                .row("22", 1022L, 2022L, "22", 32L, 42L)
                .row("23", 1023L, 2023L, "23", 33L, 43L)
                .row("24", 1024L, 2024L, "24", 34L, 44L)
                .row("25", 1025L, 2025L, "25", 35L, 45L)
                .row("26", 1026L, 2026L, "26", 36L, 46L)
                .row("27", 1027L, 2027L, "27", 37L, 47L)
                .row("28", 1028L, 2028L, "28", 38L, 48L)
                .row("29", 1029L, 2029L, "29", 39L, 49L)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testInnerJoinWithRunLengthEncodedProbe()
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR))
                .addSequencePage(10, 20)
                .addSequencePage(10, 21);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, false, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR));
        List<Page> probeInput = ImmutableList.of(
                new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("20"), 2)),
                new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("-1"), 2)),
                new Page(RunLengthEncodedBlock.create(VARCHAR, Slices.utf8Slice("21"), 2)));
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), PARTITIONING_SPILLER_FACTORY, false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePages.getTypes(), buildPages.getTypes()))
                .row("20", "20")
                .row("20", "20")
                .row("21", "21")
                .row("21", "21")
                .row("21", "21")
                .row("21", "21")
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testYield()
            throws Exception
    {
        // create a filter function that yields for every probe match
        // verify we will yield #match times totally

        TaskContext taskContext = createTaskContext();
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();

        // force a yield for every match
        AtomicInteger filterFunctionCalls = new AtomicInteger();
        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, _, _) -> {
                    filterFunctionCalls.incrementAndGet();
                    driverContext.getYieldSignal().forceYieldForTesting();
                    return true;
                });

        // build with 40 entries
        int entries = 40;
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT))
                .addSequencePage(entries, 42);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, true, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe matching the above 40 entries
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(BIGINT));
        Page probeInput = probePages.addSequencePage(100, 0).buildPage();
        OperatorFactory joinOperatorFactory = spillingJoin(
                innerJoin(false, false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactory,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                OptionalInt.of(1),
                PARTITIONING_SPILLER_FACTORY,
                HASH_COMPILER);

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);
        try (Operator operator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(probeInput);
            operator.finish();

            // we will yield 40 times due to filterFunction
            for (int i = 0; i < entries; i++) {
                filterFunctionCalls.set(0);
                assertThat(operator.getOutput()).isNull();
                assertThat(filterFunctionCalls.get())
                        .describedAs("Expected join to stop processing (yield) after calling filter function once")
                        .isEqualTo(1);
                driverContext.getYieldSignal().resetYieldForTesting();
            }
            // expect output page to be produced within few calls to getOutput(), e.g. to facilitate spill
            Page output = null;
            for (int i = 0; output == null && i < 5; i++) {
                output = operator.getOutput();
            }
            assertThat(output).isNotNull();

            // make sure we have all 4 entries
            assertThat(output.getPositionCount()).isEqualTo(entries);
        }
    }

    private enum WhenSpill
    {
        DURING_BUILD, AFTER_BUILD, DURING_USAGE, NEVER
    }

    @Test
    public void testInnerJoinWithSpill()
            throws Exception
    {
        // spill all
        innerJoinWithSpill(nCopies(PARTITION_COUNT, WhenSpill.NEVER), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY);
        innerJoinWithSpill(nCopies(PARTITION_COUNT, WhenSpill.DURING_BUILD), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY);
        innerJoinWithSpill(nCopies(PARTITION_COUNT, WhenSpill.AFTER_BUILD), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY);
        innerJoinWithSpill(nCopies(PARTITION_COUNT, WhenSpill.DURING_USAGE), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY);

        // spill one
        innerJoinWithSpill(concat(List.of(WhenSpill.DURING_BUILD), nCopies(PARTITION_COUNT - 1, WhenSpill.NEVER)), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY);
        innerJoinWithSpill(concat(List.of(WhenSpill.AFTER_BUILD), nCopies(PARTITION_COUNT - 1, WhenSpill.NEVER)), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY);
        innerJoinWithSpill(concat(List.of(WhenSpill.DURING_USAGE), nCopies(PARTITION_COUNT - 1, WhenSpill.NEVER)), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY);

        innerJoinWithSpill(concat(asList(WhenSpill.DURING_BUILD, WhenSpill.AFTER_BUILD), nCopies(PARTITION_COUNT - 2, WhenSpill.NEVER)), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY);
        innerJoinWithSpill(concat(asList(WhenSpill.DURING_BUILD, WhenSpill.DURING_USAGE), nCopies(PARTITION_COUNT - 2, WhenSpill.NEVER)), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY);

        // a build carrying the hashes the local exchange computed drops them when it spills, and hashes again on unspill
        innerJoinWithSpill(nCopies(PARTITION_COUNT, WhenSpill.DURING_BUILD), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY, true);
        innerJoinWithSpill(nCopies(PARTITION_COUNT, WhenSpill.AFTER_BUILD), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY, true);
        innerJoinWithSpill(concat(List.of(WhenSpill.DURING_BUILD), nCopies(PARTITION_COUNT - 1, WhenSpill.NEVER)), SINGLE_STREAM_SPILLER_FACTORY, PARTITIONING_SPILLER_FACTORY, true);
    }

    @Test
    public void testInnerJoinWithFailingSpill()
    {
        // spill all
        testInnerJoinWithFailingSpill(nCopies(PARTITION_COUNT, WhenSpill.DURING_USAGE));
        testInnerJoinWithFailingSpill(nCopies(PARTITION_COUNT, WhenSpill.DURING_BUILD));
        testInnerJoinWithFailingSpill(nCopies(PARTITION_COUNT, WhenSpill.AFTER_BUILD));

        // spill one
        testInnerJoinWithFailingSpill(concat(List.of(WhenSpill.DURING_USAGE), nCopies(PARTITION_COUNT - 1, WhenSpill.NEVER)));
        testInnerJoinWithFailingSpill(concat(List.of(WhenSpill.DURING_BUILD), nCopies(PARTITION_COUNT - 1, WhenSpill.NEVER)));
        testInnerJoinWithFailingSpill(concat(List.of(WhenSpill.AFTER_BUILD), nCopies(PARTITION_COUNT - 1, WhenSpill.NEVER)));

        testInnerJoinWithFailingSpill(concat(asList(WhenSpill.DURING_BUILD, WhenSpill.AFTER_BUILD), nCopies(PARTITION_COUNT - 2, WhenSpill.NEVER)));
        testInnerJoinWithFailingSpill(concat(asList(WhenSpill.DURING_BUILD, WhenSpill.DURING_USAGE), nCopies(PARTITION_COUNT - 2, WhenSpill.NEVER)));
    }

    private void testInnerJoinWithFailingSpill(List<WhenSpill> whenSpill)
    {
        assertThatThrownBy(() -> innerJoinWithSpill(
                whenSpill,
                new DummySpillerFactory().failSpill(),
                new GenericPartitioningSpillerFactory(new DummySpillerFactory())))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Spill failed");

        assertThatThrownBy(() -> innerJoinWithSpill(
                whenSpill,
                new DummySpillerFactory(),
                new GenericPartitioningSpillerFactory(new DummySpillerFactory().failSpill())))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Spill failed");

        assertThatThrownBy(() -> innerJoinWithSpill(
                whenSpill,
                new DummySpillerFactory().failUnspill(),
                new GenericPartitioningSpillerFactory(new DummySpillerFactory())))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Unspill failed");

        assertThatThrownBy(() -> innerJoinWithSpill(
                whenSpill,
                new DummySpillerFactory(),
                new GenericPartitioningSpillerFactory(new DummySpillerFactory().failUnspill())))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Unspill failed");
    }

    private void innerJoinWithSpill(List<WhenSpill> whenSpill, SingleStreamSpillerFactory buildSpillerFactory, PartitioningSpillerFactory joinSpillerFactory)
            throws Exception
    {
        innerJoinWithSpill(whenSpill, buildSpillerFactory, joinSpillerFactory, false);
    }

    private void innerJoinWithSpill(List<WhenSpill> whenSpill, SingleStreamSpillerFactory buildSpillerFactory, PartitioningSpillerFactory joinSpillerFactory, boolean carryHashes)
            throws Exception
    {
        TaskStateMachine taskStateMachine = new TaskStateMachine(new TaskId(new StageId("query", 0), 0, 0), notificationExecutor);
        TaskContext taskContext = TestingTaskContext.createTaskContext(notificationExecutor, scheduledExecutor, TEST_SESSION, taskStateMachine);

        DriverContext joinDriverContext = taskContext.addPipelineContext(2, true, true, false).addDriverContext();

        // force a yield for every match in LookupJoinOperator, set called to true after first
        AtomicBoolean called = new AtomicBoolean(false);
        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, _, _) -> {
                    called.set(true);
                    joinDriverContext.getYieldSignal().forceYieldForTesting();
                    return true;
                });

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .addSequencePage(4, 20, 200)
                .addSequencePage(4, 20, 200)
                .addSequencePage(4, 30, 300)
                .addSequencePage(4, 40, 400);

        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, true, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), true, buildSpillerFactory, carryHashes);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .row("20", 123_000L)
                .row("20", 123_000L)
                .pageBreak()
                .addSequencePage(20, 0, 123_000)
                .addSequencePage(10, 30, 123_000);
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactoryManager, probePages, Ints.asList(0), joinSpillerFactory);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        List<Driver> buildDrivers = buildSideSetup.getBuildDrivers();
        int buildOperatorCount = buildDrivers.size();
        checkState(buildOperatorCount == whenSpill.size());
        LookupSourceFactory lookupSourceFactory = lookupSourceFactoryManager.getJoinBridge();

        try (Operator joinOperator = joinOperatorFactory.createOperator(joinDriverContext)) {
            // build lookup source
            ListenableFuture<LookupSourceProvider> lookupSourceProvider = lookupSourceFactory.createLookupSourceProvider();
            List<Boolean> revoked = new ArrayList<>(nCopies(buildOperatorCount, false));
            while (!lookupSourceProvider.isDone()) {
                for (int i = 0; i < buildOperatorCount; i++) {
                    checkErrors(taskStateMachine);
                    buildDrivers.get(i).processForNumberOfIterations(1);
                    HashBuilderOperator buildOperator = buildSideSetup.getBuildOperators().get(i);
                    if (whenSpill.get(i) == WhenSpill.DURING_BUILD && buildOperator.getOperatorContext().getReservedRevocableBytes() > 0) {
                        checkState(!lookupSourceProvider.isDone(), "Too late, LookupSource already done");
                        revokeMemory(buildOperator);
                        revoked.set(i, true);
                    }
                }
            }
            getFutureValue(lookupSourceProvider).close();
            assertThat(revoked)
                    .describedAs("Some operators not spilled before LookupSource built")
                    .isEqualTo(whenSpill.stream().map(WhenSpill.DURING_BUILD::equals).collect(toImmutableList()));

            for (int i = 0; i < buildOperatorCount; i++) {
                if (whenSpill.get(i) == WhenSpill.AFTER_BUILD) {
                    revokeMemory(buildSideSetup.getBuildOperators().get(i));
                }
            }

            for (Driver buildDriver : buildDrivers) {
                runDriverInThread(executor, buildDriver);
            }

            ValuesOperatorFactory valuesOperatorFactory = new ValuesOperatorFactory(17, new PlanNodeId("values"), probePages.build());

            PageBuffer pageBuffer = new PageBuffer(10);
            PageBufferOperatorFactory pageBufferOperatorFactory = new PageBufferOperatorFactory(18, new PlanNodeId("pageBuffer"), pageBuffer, "PageBuffer");

            Driver joinDriver = Driver.createDriver(
                    joinDriverContext,
                    valuesOperatorFactory.createOperator(joinDriverContext),
                    joinOperator,
                    pageBufferOperatorFactory.createOperator(joinDriverContext));
            while (!called.get()) { // process first row of first page of LookupJoinOperator
                processRow(joinDriver, taskStateMachine);
            }

            for (int i = 0; i < buildOperatorCount; i++) {
                if (whenSpill.get(i) == WhenSpill.DURING_USAGE) {
                    triggerMemoryRevokingAndWait(buildSideSetup.getBuildOperators().get(i), taskStateMachine);
                }
            }

            // process remaining LookupJoinOperator pages
            while (!joinDriver.isFinished()) {
                checkErrors(taskStateMachine);
                processRow(joinDriver, taskStateMachine);
            }
            checkErrors(taskStateMachine);

            List<Page> actualPages = getPages(pageBuffer);

            MaterializedResult expected = MaterializedResult.resultBuilder(concat(probePages.getTypes(), buildPages.getTypes()))
                    .row("20", 123_000L, "20", 200L)
                    .row("20", 123_000L, "20", 200L)
                    .row("20", 123_000L, "20", 200L)
                    .row("20", 123_000L, "20", 200L)
                    .row("30", 123_000L, "30", 300L)
                    .row("31", 123_001L, "31", 301L)
                    .row("32", 123_002L, "32", 302L)
                    .row("33", 123_003L, "33", 303L)
                    .build();

            assertEqualsIgnoreOrder(toMaterializedResult(concat(probePages.getTypes(), buildPages.getTypes()), actualPages).getMaterializedRows(), expected.getMaterializedRows());

            Metrics probeMetrics = joinOperator.getOperatorContext()
                    .getOperatorStats()
                    .getMetrics();

            // The lookup-join (probe side) keeps its own SpillMetrics.
            if (!whenSpill.stream().allMatch(when -> when == WhenSpill.NEVER)) {
                TDigestHistogram probeSpillCount = (TDigestHistogram) probeMetrics.getMetrics().get("Probe: " + SPILL_COUNT_METRIC_NAME);
                assertThat(probeSpillCount.getDigest().getMax()).isNotNegative();
            }
        }
        finally {
            joinOperatorFactory.noMoreOperators();
        }
    }

    private static void processRow(Driver joinDriver, TaskStateMachine taskStateMachine)
    {
        joinDriver.process(new Duration(1, NANOSECONDS), 1);
        checkErrors(taskStateMachine);
    }

    private static void checkErrors(TaskStateMachine taskStateMachine)
    {
        if (taskStateMachine.getFailureCauses().size() > 0) {
            Throwable exception = requireNonNull(taskStateMachine.getFailureCauses().peek());
            throw new RuntimeException(exception.getMessage(), exception);
        }
    }

    private static void revokeMemory(HashBuilderOperator operator)
    {
        getFutureValue(operator.startMemoryRevoke());
        operator.finishMemoryRevoke();
        checkState(operator.getState() == HashBuilderOperator.State.SPILLING_INPUT || operator.getState() == HashBuilderOperator.State.INPUT_SPILLED);
    }

    private static void triggerMemoryRevokingAndWait(HashBuilderOperator operator, TaskStateMachine taskStateMachine)
            throws Exception
    {
        // When there is background thread running Driver, we must delegate memory revoking to that thread
        operator.getOperatorContext().requestMemoryRevoking();
        while (operator.getOperatorContext().isMemoryRevokingRequested()) {
            checkErrors(taskStateMachine);
            Thread.sleep(10);
        }
        checkErrors(taskStateMachine);
        checkState(operator.getState() == HashBuilderOperator.State.SPILLING_INPUT || operator.getState() == HashBuilderOperator.State.INPUT_SPILLED);
    }

    private static List<Page> getPages(PageBuffer pageBuffer)
    {
        List<Page> result = new ArrayList<>();

        Page page = pageBuffer.poll();
        while (page != null) {
            result.add(page);
            page = pageBuffer.poll();
        }
        return result;
    }

    @Test
    @Timeout(30)
    public void testBuildGracefulSpill()
            throws Exception
    {
        TaskStateMachine taskStateMachine = new TaskStateMachine(new TaskId(new StageId("query", 0), 0, 0), notificationExecutor);
        TaskContext taskContext = TestingTaskContext.createTaskContext(notificationExecutor, scheduledExecutor, TEST_SESSION, taskStateMachine);

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT))
                .addSequencePage(4, 20, 200);

        DummySpillerFactory buildSpillerFactory = new DummySpillerFactory();

        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, true, taskContext, buildPages, Ints.asList(0), Optional.empty(), true, buildSpillerFactory);
        instantiateBuildDrivers(buildSideSetup, taskContext);

        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();
        PartitionedLookupSourceFactory lookupSourceFactory = lookupSourceFactoryManager.getJoinBridge();

        // finish probe before any build partition is spilled
        lookupSourceFactory.finishProbeOperator(OptionalInt.of(1));

        // spill build partition after probe is finished
        HashBuilderOperator hashBuilderOperator = buildSideSetup.getBuildOperators().getFirst(); // any
        hashBuilderOperator.startMemoryRevoke().get();
        hashBuilderOperator.finishMemoryRevoke();
        hashBuilderOperator.finish();

        // hash builder operator should not deadlock waiting for spilled lookup source to be disposed
        hashBuilderOperator.isBlocked().get();

        lookupSourceFactory.destroy();
        assertThat(hashBuilderOperator.isFinished()).isTrue();

        // Take the latest metrics the HashBuilderOperator reported
        Metrics metrics = hashBuilderOperator.getOperatorContext().getOperatorStats().getMetrics();

        TDigestHistogram spillCount = (TDigestHistogram) metrics.getMetrics().get("Index: " + SPILL_COUNT_METRIC_NAME);

        // The test triggers exactly one graceful spill
        assertThat(spillCount.getDigest().getMax())
                .describedAs("exact number of spills recorded")
                .isEqualTo(1);
    }

    @Test
    public void testInnerJoinWithNullProbe()
    {
        testInnerJoinWithNullProbe(true);
        testInnerJoinWithNullProbe(false);
    }

    private void testInnerJoinWithNullProbe(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a")
                .row("b")
                .row("c");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row((String) null)
                .row((String) null)
                .row("a")
                .row("b")
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), PARTITIONING_SPILLER_FACTORY);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildPages.getTypes()))
                .row("a", "a")
                .row("a", "a")
                .row("b", "b")
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testInnerJoinWithOutputSingleMatch()
    {
        testInnerJoinWithOutputSingleMatch(true);
        testInnerJoinWithOutputSingleMatch(false);
    }

    private void testInnerJoinWithOutputSingleMatch(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();
        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a")
                .row("a")
                .row("b");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row("c")
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), PARTITIONING_SPILLER_FACTORY, true);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", "a")
                .row("b", "b")
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testInnerJoinWithNullBuild()
    {
        testInnerJoinWithNullBuild(true);
        testInnerJoinWithNullBuild(false);
    }

    private void testInnerJoinWithNullBuild(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a")
                .row((String) null)
                .row((String) null)
                .row("a")
                .row("b");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row("c")
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), PARTITIONING_SPILLER_FACTORY, false);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", "a")
                .row("a", "a")
                .row("b", "b")
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testInnerJoinWithNullOnBothSides()
    {
        testInnerJoinWithNullOnBothSides(true);
        testInnerJoinWithNullOnBothSides(false);
    }

    private void testInnerJoinWithNullOnBothSides(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a")
                .row((String) null)
                .row((String) null)
                .row("a")
                .row("b");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row((String) null)
                .row("c")
                .build();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactory, probePages, Ints.asList(0), PARTITIONING_SPILLER_FACTORY);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", "a")
                .row("a", "a")
                .row("b", "b")
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testProbeOuterJoin()
    {
        testProbeOuterJoin(true);
        testProbeOuterJoin(false);
    }

    private void testProbeOuterJoin(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT))
                .addSequencePage(10, 20, 30, 40);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .addSequencePage(15, 20, 1020, 2020)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("20", 1020L, 2020L, "20", 30L, 40L)
                .row("21", 1021L, 2021L, "21", 31L, 41L)
                .row("22", 1022L, 2022L, "22", 32L, 42L)
                .row("23", 1023L, 2023L, "23", 33L, 43L)
                .row("24", 1024L, 2024L, "24", 34L, 44L)
                .row("25", 1025L, 2025L, "25", 35L, 45L)
                .row("26", 1026L, 2026L, "26", 36L, 46L)
                .row("27", 1027L, 2027L, "27", 37L, 47L)
                .row("28", 1028L, 2028L, "28", 38L, 48L)
                .row("29", 1029L, 2029L, "29", 39L, 49L)
                .row("30", 1030L, 2030L, null, null, null)
                .row("31", 1031L, 2031L, null, null, null)
                .row("32", 1032L, 2032L, null, null, null)
                .row("33", 1033L, 2033L, null, null, null)
                .row("34", 1034L, 2034L, null, null, null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testProbeOuterJoinWithFilterFunction()
    {
        testProbeOuterJoinWithFilterFunction(true);
        testProbeOuterJoinWithFilterFunction(false);
    }

    private void testProbeOuterJoinWithFilterFunction(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, rightPosition, rightPage) -> BIGINT.getLong(rightPage.getBlock(1), rightPosition) >= 1025);

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT))
                .addSequencePage(10, 20, 30, 40);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR, BIGINT, BIGINT);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .addSequencePage(15, 20, 1020, 2020)
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("20", 1020L, 2020L, null, null, null)
                .row("21", 1021L, 2021L, null, null, null)
                .row("22", 1022L, 2022L, null, null, null)
                .row("23", 1023L, 2023L, null, null, null)
                .row("24", 1024L, 2024L, null, null, null)
                .row("25", 1025L, 2025L, "25", 35L, 45L)
                .row("26", 1026L, 2026L, "26", 36L, 46L)
                .row("27", 1027L, 2027L, "27", 37L, 47L)
                .row("28", 1028L, 2028L, "28", 38L, 48L)
                .row("29", 1029L, 2029L, "29", 39L, 49L)
                .row("30", 1030L, 2030L, null, null, null)
                .row("31", 1031L, 2031L, null, null, null)
                .row("32", 1032L, 2032L, null, null, null)
                .row("33", 1033L, 2033L, null, null, null)
                .row("34", 1034L, 2034L, null, null, null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testOuterJoinWithNullProbe()
    {
        testOuterJoinWithNullProbe(true);
        testOuterJoinWithNullProbe(false);
    }

    private void testOuterJoinWithNullProbe(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a")
                .row("b")
                .row("c");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row((String) null)
                .row((String) null)
                .row("a")
                .row("b")
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", "a")
                .row(null, null)
                .row(null, null)
                .row("a", "a")
                .row("b", "b")
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testOuterJoinWithNullProbeAndFilterFunction()
    {
        testOuterJoinWithNullProbeAndFilterFunction(true);
        testOuterJoinWithNullProbeAndFilterFunction(false);
    }

    private void testOuterJoinWithNullProbeAndFilterFunction(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, rightPosition, rightPage) -> VARCHAR.getSlice(rightPage.getBlock(0), rightPosition).toStringAscii().equals("a"));

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a")
                .row("b")
                .row("c");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row((String) null)
                .row((String) null)
                .row("a")
                .row("b")
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", "a")
                .row(null, null)
                .row(null, null)
                .row("a", "a")
                .row("b", null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testOuterJoinWithNullBuild()
    {
        testOuterJoinWithNullBuild(true);
        testOuterJoinWithNullBuild(false);
    }

    private void testOuterJoinWithNullBuild(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR))
                .row("a")
                .row((String) null)
                .row((String) null)
                .row("a")
                .row("b");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row("c")
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", "a")
                .row("a", "a")
                .row("b", "b")
                .row("c", null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testOuterJoinWithNullBuildAndFilterFunction()
    {
        testOuterJoinWithNullBuildAndFilterFunction(true);
        testOuterJoinWithNullBuildAndFilterFunction(false);
    }

    private void testOuterJoinWithNullBuildAndFilterFunction(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, rightPosition, rightPage) ->
                        ImmutableSet.of("a", "c").contains(VARCHAR.getSlice(rightPage.getBlock(0), rightPosition).toStringAscii()));

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR))
                .row("a")
                .row((String) null)
                .row((String) null)
                .row("a")
                .row("b");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row("c")
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", "a")
                .row("a", "a")
                .row("b", null)
                .row("c", null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testOuterJoinWithNullOnBothSides()
    {
        testOuterJoinWithNullOnBothSides(true);
        testOuterJoinWithNullOnBothSides(false);
    }

    private void testOuterJoinWithNullOnBothSides(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR))
                .row("a")
                .row((String) null)
                .row((String) null)
                .row("a")
                .row("b");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row((String) null)
                .row("c")
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildPages.getTypes()))
                .row("a", "a")
                .row("a", "a")
                .row("b", "b")
                .row(null, null)
                .row("c", null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testOuterJoinWithNullOnBothSidesAndFilterFunction()
    {
        testOuterJoinWithNullOnBothSidesAndFilterFunction(true);
        testOuterJoinWithNullOnBothSidesAndFilterFunction(false);
    }

    private void testOuterJoinWithNullOnBothSidesAndFilterFunction(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        InternalJoinFilterFunction filterFunction = new TestInternalJoinFilterFunction(
                (_, _, rightPosition, rightPage) ->
                        ImmutableSet.of("a", "c").contains(VARCHAR.getSlice(rightPage.getBlock(0), rightPosition).toStringAscii()));

        // build factory
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR))
                .row("a")
                .row((String) null)
                .row((String) null)
                .row("a")
                .row("b");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.of(filterFunction), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactory = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row((String) null)
                .row("c")
                .build();
        OperatorFactory joinOperatorFactory = probeOuterJoinOperatorFactory(lookupSourceFactory, probePages);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildPages.getTypes()))
                .row("a", "a")
                .row("a", "a")
                .row("b", null)
                .row(null, null)
                .row("c", null)
                .build();

        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testMemoryLimit()
    {
        testMemoryLimit(true);
        testMemoryLimit(false);
    }

    private void testMemoryLimit(boolean parallelBuild)
    {
        TaskContext taskContext = TestingTaskContext.createTaskContext(notificationExecutor, scheduledExecutor, TEST_SESSION, DataSize.ofBytes(100));

        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(VARCHAR, BIGINT, BIGINT))
                .addSequencePage(10, 20, 30, 40);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        innerJoinOperatorFactory(buildSideSetup.getLookupSourceFactoryManager(), buildPages, Ints.asList(0), PARTITIONING_SPILLER_FACTORY, false);
        instantiateBuildDrivers(buildSideSetup, taskContext);

        assertThatThrownBy(() -> buildLookupSource(executor, buildSideSetup))
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageMatching("Query exceeded per-node memory limit of.*");
    }

    @Test
    public void testHashBuilderFinishInputWaitsForMemory()
    {
        testHashBuilderFinishInputWaitsForMemory(true);
        testHashBuilderFinishInputWaitsForMemory(false);
    }

    private void testHashBuilderFinishInputWaitsForMemory(boolean spillEnabled)
    {
        DriverTestContext contexts = createDriverTestContext();
        OperatorContext operatorContext = contexts.operatorContext;
        OperatorContext anotherOperatorContext = contexts.anotherOperatorContext;
        ImmutableList<Type> types = ImmutableList.of(BIGINT, BIGINT);
        PartitionedLookupSourceFactory lookupSourceFactory = new PartitionedLookupSourceFactory(
                types,
                ImmutableList.of(BIGINT),
                ImmutableList.of(BIGINT),
                1,
                false,
                HASH_COMPILER);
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
                spillEnabled,
                SINGLE_STREAM_SPILLER_FACTORY,
                defaultHashArraySizeSupplier(),
                1)) {
            // add enough pages to require memory reservation when finish() is called
            for (int i = 0; i < 100; i++) {
                operator.addInput(createSequencePage(types, 1));
            }

            // occupy the whole memory pool with another operator so finish() has to wait
            anotherOperatorContext.localUserMemoryContext().setBytes(SMALL_MEMORY_POOL_BYTES);
            operator.finish();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.CONSUMING_INPUT);
            assertThat(operator.isFinished()).isFalse();
            if (spillEnabled) {
                assertThat(operatorContext.isWaitingForRevocableMemory()).isNotDone();
            }
            else {
                assertThat(operatorContext.isWaitingForMemory()).isNotDone();
            }

            // still not enough memory to create lookup source
            operator.finish();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.CONSUMING_INPUT);
            assertThat(operator.isFinished()).isFalse();
            if (spillEnabled) {
                assertThat(operatorContext.isWaitingForRevocableMemory()).isNotDone();
            }
            else {
                assertThat(operatorContext.isWaitingForMemory()).isNotDone();
            }

            // free memory and let finish() proceed
            anotherOperatorContext.localUserMemoryContext().setBytes(0);
            operator.finish();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.LOOKUP_SOURCE_BUILT);
            assertThat(operator.isFinished()).isFalse();
            if (spillEnabled) {
                assertThat(operatorContext.isWaitingForRevocableMemory()).isDone();
            }
            else {
                assertThat(operatorContext.isWaitingForMemory()).isDone();
            }
        }
        finally {
            operatorContext.destroy();
        }
    }

    @Test
    public void testHashBuilderUnspillWaitsForMemory()
            throws Exception
    {
        DriverTestContext contexts = createDriverTestContext();
        OperatorContext operatorContext = contexts.operatorContext;
        OperatorContext anotherOperatorContext = contexts.anotherOperatorContext;
        ImmutableList<Type> types = ImmutableList.of(BIGINT);
        PartitionedLookupSourceFactory lookupSourceFactory = new PartitionedLookupSourceFactory(
                types,
                types,
                ImmutableList.of(BIGINT),
                2,
                false,
                HASH_COMPILER);

        try (HashBuilderOperator operator = new HashBuilderOperator(
                operatorContext,
                lookupSourceFactory,
                0,
                ImmutableList.of(0),
                ImmutableList.of(0),
                OptionalInt.empty(),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                10_000,
                new PagesIndex.TestingFactory(false),
                true,
                SINGLE_STREAM_SPILLER_FACTORY,
                defaultHashArraySizeSupplier(),
                1)) {
            for (int i = 0; i < 100; i++) {
                operator.addInput(createSequencePage(types, 1));
            }

            // spill the index
            revokeMemory(operator);
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.SPILLING_INPUT);
            operator.finish();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.INPUT_SPILLED);

            // request partition to trigger unspilling
            PartitionedConsumption<Supplier<LookupSource>> consumption = lookupSourceFactory.finishProbeOperator(OptionalInt.of(1)).get();
            PartitionedConsumption.Partition<Supplier<LookupSource>> partition = consumption.beginConsumption().next();
            ListenableFuture<Supplier<LookupSource>> lookupSourceFuture = partition.load();
            operator.finish();
            assertThat(operatorContext.isWaitingForMemory()).isDone();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.INPUT_UNSPILLING);

            // block memory so unspilling cannot reserve memory
            anotherOperatorContext.localUserMemoryContext().setBytes(SMALL_MEMORY_POOL_BYTES);
            operator.finish();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.INPUT_UNSPILLING);
            assertThat(operatorContext.isWaitingForMemory()).isNotDone();
            assertThat(lookupSourceFuture).isNotDone();

            // release memory and continue
            anotherOperatorContext.localUserMemoryContext().setBytes(0);
            operator.finish();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.INPUT_UNSPILLED_AND_BUILT);

            assertThat(lookupSourceFuture).isDone();
            assertThat(operatorContext.isWaitingForMemory()).isDone();

            try (LookupSource lookupSource = lookupSourceFuture.get().get()) {
                assertThat(lookupSource.getJoinPositionCount()).isEqualTo(100);
            }
        }
        finally {
            operatorContext.destroy();
        }
    }

    @Test
    public void testMemoryRevokeCompactionUpdatesRevocableMemory()
    {
        DriverTestContext contexts = createDriverTestContext();
        OperatorContext operatorContext = contexts.operatorContext;
        ImmutableList<Type> types = ImmutableList.of(VARCHAR);
        PartitionedLookupSourceFactory lookupSourceFactory = new PartitionedLookupSourceFactory(
                types,
                types,
                ImmutableList.of(VARCHAR),
                2,
                false,
                HASH_COMPILER);

        try (HashBuilderOperator operator = new HashBuilderOperator(
                operatorContext,
                lookupSourceFactory,
                0,
                ImmutableList.of(0),
                ImmutableList.of(0),
                OptionalInt.empty(),
                Optional.empty(),
                OptionalInt.empty(),
                ImmutableList.of(),
                10_000,
                new PagesIndex.TestingFactory(false),
                true,
                SINGLE_STREAM_SPILLER_FACTORY,
                defaultHashArraySizeSupplier(),
                DEFAULT_GRANULARITY)) {
            // add page to build index
            operator.addInput(new Page(new VariableWidthBlock(1, Slices.allocate(100000), new int[] {0, 1}, Optional.empty())));

            LocalMemoryContext revocableMemoryContext = operatorContext.localRevocableMemoryContext();
            long beforeBytes = revocableMemoryContext.getBytes();

            // trigger memory revocation which performs compaction
            getFutureValue(operator.startMemoryRevoke());
            operator.finishMemoryRevoke();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.CONSUMING_INPUT);

            long afterBytes = revocableMemoryContext.getBytes();
            assertThat(afterBytes).isLessThan(beforeBytes);

            // subsequent revocation should revoke all memory
            getFutureValue(operator.startMemoryRevoke());
            operator.finishMemoryRevoke();
            assertThat(revocableMemoryContext.getBytes()).isEqualTo(0);
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.SPILLING_INPUT);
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
        // the carried hashes are revocable with the index, and released once the lookup source is built
        assertThat(carried.indexBytes()).isGreaterThan(recomputed.indexBytes());
        assertThat(carried.lookupSourceBytes()).isEqualTo(recomputed.lookupSourceBytes());
    }

    /**
     * Builds a lookup source from an empty page and pages the index compacts on revoke, checks
     * that the lookup source finds every build row, and returns the memory held before and after
     * the build.
     */
    private BuildMemory buildCompactedIndex(boolean carryHashes)
    {
        DriverTestContext contexts = createDriverTestContext();
        OperatorContext operatorContext = contexts.operatorContext;
        ImmutableList<Type> types = ImmutableList.of(VARCHAR);
        PartitionedLookupSourceFactory lookupSourceFactory = new PartitionedLookupSourceFactory(types, types, types, 1, false, HASH_COMPILER);
        Slice oversizedSlice = Slices.allocate(100000);
        oversizedSlice.setByte(0, 'x');
        List<Page> pages = ImmutableList.of(
                new Page(new VariableWidthBlock(1, oversizedSlice, new int[] {0, 1}, Optional.empty())),
                new Page(createStringsBlock()),
                new Page(createStringsBlock("a", "b")));
        if (carryHashes) {
            pages = pages.stream()
                    .map(TestHashJoinOperator::withCarriedHashes)
                    .collect(toImmutableList());
        }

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
                true,
                SINGLE_STREAM_SPILLER_FACTORY,
                defaultHashArraySizeSupplier(),
                1)) {
            operator.addInput(pages.get(0));
            operator.addInput(pages.get(1));
            // a revoke compacts the index instead of spilling it
            getFutureValue(operator.startMemoryRevoke());
            operator.finishMemoryRevoke();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.CONSUMING_INPUT);
            operator.addInput(pages.get(2));
            long indexBytes = operatorContext.localRevocableMemoryContext().getBytes();
            assertThat(indexBytes).isLessThan(oversizedSlice.length());

            operator.finish();
            assertThat(operator.getState()).isEqualTo(HashBuilderOperator.State.LOOKUP_SOURCE_BUILT);
            Page probe = new Page(createStringsBlock("x", "a", "b", "c"));
            try (LookupSourceProvider lookupSourceProvider = getFutureValue(lookupSourceFactory.createLookupSourceProvider())) {
                lookupSourceProvider.withLease(lease -> {
                    LookupSource lookupSource = lease.getLookupSource();
                    assertThat(lookupSource.getJoinPosition(0, probe, probe)).isNotNegative();
                    assertThat(lookupSource.getJoinPosition(1, probe, probe)).isNotNegative();
                    assertThat(lookupSource.getJoinPosition(2, probe, probe)).isNotNegative();
                    assertThat(lookupSource.getJoinPosition(3, probe, probe)).isNegative();
                    return null;
                });
            }
            return new BuildMemory(indexBytes, operatorContext.localRevocableMemoryContext().getBytes());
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
        createChannelsHashGenerator(ImmutableList.of(VARCHAR), new int[] {0}, HASH_COMPILER).hash(page, 0, page.getPositionCount(), hashes);
        return page.appendColumn(new LongArrayBlock(hashes.length, Optional.empty(), hashes));
    }

    @Test
    public void testInnerJoinWithEmptyLookupSource()
            throws Exception
    {
        testInnerJoinWithEmptyLookupSource(true);
        testInnerJoinWithEmptyLookupSource(false);
    }

    private void testInnerJoinWithEmptyLookupSource(boolean parallelBuild)
            throws Exception
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        OperatorFactory joinOperatorFactory = spillingJoin(
                innerJoin(false, false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                OptionalInt.of(1),
                PARTITIONING_SPILLER_FACTORY,
                HASH_COMPILER);

        // drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);
        try (Operator operator = joinOperatorFactory.createOperator(taskContext.addPipelineContext(0, true, true, false).addDriverContext())) {
            joinOperatorFactory.noMoreOperators();
            operator.addInput(probePages.row("test").buildPage());
            Page outputPage = operator.getOutput();
            assertThat(outputPage).isNull();
        }
    }

    @Test
    public void testLookupOuterJoinWithEmptyLookupSource()
            throws Exception
    {
        testLookupOuterJoinWithEmptyLookupSource(true);
        testLookupOuterJoinWithEmptyLookupSource(false);
    }

    private void testLookupOuterJoinWithEmptyLookupSource(boolean parallelBuild)
            throws Exception
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        OperatorFactory joinOperatorFactory = spillingJoin(
                lookupOuterJoin(false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                OptionalInt.of(1),
                PARTITIONING_SPILLER_FACTORY,
                HASH_COMPILER);

        // drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);
        try (Operator operator = joinOperatorFactory.createOperator(taskContext.addPipelineContext(0, true, true, false).addDriverContext())) {
            joinOperatorFactory.noMoreOperators();
            operator.addInput(probePages.row("test").buildPage());
            Page outputPage = operator.getOutput();
            assertThat(outputPage).isNull();
        }
    }

    @Test
    public void testProbeOuterJoinWithEmptyLookupSource()
    {
        testProbeOuterJoinWithEmptyLookupSource(true);
        testProbeOuterJoinWithEmptyLookupSource(false);
    }

    private void testProbeOuterJoinWithEmptyLookupSource(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row((String) null)
                .row("c")
                .build();
        OperatorFactory joinOperatorFactory = spillingJoin(
                probeOuterJoin(false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                OptionalInt.of(1),
                PARTITIONING_SPILLER_FACTORY,
                HASH_COMPILER);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", null)
                .row("b", null)
                .row(null, null)
                .row("c", null)
                .build();
        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testFullOuterJoinWithEmptyLookupSource()
    {
        testFullOuterJoinWithEmptyLookupSource(true);
        testFullOuterJoinWithEmptyLookupSource(false);
    }

    private void testFullOuterJoinWithEmptyLookupSource(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages
                .row("a")
                .row("b")
                .row((String) null)
                .row("c")
                .build();
        OperatorFactory joinOperatorFactory = spillingJoin(
                fullOuterJoin(),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                OptionalInt.of(1),
                PARTITIONING_SPILLER_FACTORY,
                HASH_COMPILER);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes))
                .row("a", null)
                .row("b", null)
                .row(null, null)
                .row("c", null)
                .build();
        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe()
    {
        testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe(true);
        testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe(false);
    }

    private void testInnerJoinWithNonEmptyLookupSourceAndEmptyProbe(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes)
                .row("a")
                .row("b")
                .row((String) null)
                .row("c");
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        List<Page> probeInput = probePages.build();
        OperatorFactory joinOperatorFactory = spillingJoin(
                innerJoin(false, false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                OptionalInt.of(1),
                PARTITIONING_SPILLER_FACTORY,
                HASH_COMPILER);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);

        // expected
        MaterializedResult expected = MaterializedResult.resultBuilder(concat(probeTypes, buildTypes)).build();
        assertOperatorEquals(joinOperatorFactory, taskContext.addPipelineContext(0, true, true, false).addDriverContext(), probeInput, expected);
    }

    @Test
    public void testInnerJoinWithBlockingLookupSourceAndEmptyProbe()
            throws Exception
    {
        testInnerJoinWithBlockingLookupSourceAndEmptyProbe(true);
        testInnerJoinWithBlockingLookupSourceAndEmptyProbe(false);
    }

    private void testInnerJoinWithBlockingLookupSourceAndEmptyProbe(boolean parallelBuild)
            throws Exception
    {
        // join that waits for build side to be collected
        TaskContext taskContext = createTaskContext();
        OperatorFactory joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, true);
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isFalse();
            joinOperator.finish();
            assertThat(joinOperator.getOutput()).isNull();
            assertThat(joinOperator.getOutput()).isNull();
            assertThat(joinOperator.isBlocked().isDone()).isTrue();
            assertThat(joinOperator.isFinished()).isTrue();
        }

        // join that waits for build side to be collected, without short-circuit
        taskContext = createTaskContext();
        joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, true, false);
        driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isFalse();
            joinOperator.finish();
            assertThat(joinOperator.getOutput()).isNull();
            assertThat(joinOperator.isBlocked().isDone()).isFalse();
            assertThat(joinOperator.isFinished()).isFalse();
        }

        // join that doesn't wait for build side to be collected
        taskContext = createTaskContext();
        joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, false);
        driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isTrue();
            joinOperator.finish();
            assertThat(joinOperator.getOutput()).isNull();

            // lookup join operator will yield once before finishing
            assertThat(joinOperator.getOutput()).isNull();
            assertThat(joinOperator.isBlocked().isDone()).isTrue();
            assertThat(joinOperator.isFinished()).isTrue();
        }
    }

    @Test
    public void testInnerJoinWithBlockingLookupSource()
            throws Exception
    {
        testInnerJoinWithBlockingLookupSource(true);
        testInnerJoinWithBlockingLookupSource(false);
    }

    private void testInnerJoinWithBlockingLookupSource(boolean parallelBuild)
            throws Exception
    {
        RowPagesBuilder probePages = rowPagesBuilder(ImmutableList.of(VARCHAR));
        Page probePage = probePages.addSequencePage(1, 0).buildPage();

        // join that waits for build side to be collected
        TaskContext taskContext = createTaskContext();
        OperatorFactory joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, true);
        DriverContext driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isFalse();
            assertThat(joinOperator.getOutput()).isNull();

            // lookup join operator got blocked waiting for build side
            assertThat(joinOperator.isBlocked().isDone()).isFalse();
            assertThat(joinOperator.isFinished()).isFalse();
        }

        // join that doesn't wait for build side to be collected
        taskContext = createTaskContext();
        joinOperatorFactory = createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, false);
        driverContext = taskContext.addPipelineContext(0, true, true, false).addDriverContext();
        try (Operator joinOperator = joinOperatorFactory.createOperator(driverContext)) {
            joinOperatorFactory.noMoreOperators();
            assertThat(joinOperator.needsInput()).isTrue();
            assertThat(joinOperator.getOutput()).isNull();

            // join needs input page
            assertThat(joinOperator.isBlocked().isDone()).isTrue();
            assertThat(joinOperator.isFinished()).isFalse();
            joinOperator.addInput(probePage);
            assertThat(joinOperator.getOutput()).isNull();

            // lookup join operator got blocked waiting for build side
            assertThat(joinOperator.isBlocked().isDone()).isFalse();
            assertThat(joinOperator.isFinished()).isFalse();
        }
    }

    @Test
    public void testEmptyBuildFinishesProbe()
            throws Exception
    {
        for (boolean parallelBuild : ImmutableList.of(false, true)) {
            assertEmptyBuildFinishesProbe(parallelBuild, innerJoin(false, false), true, true);
            assertEmptyBuildFinishesProbe(parallelBuild, JoinOperatorType.lookupOuterJoin(false), true, true);
            assertEmptyBuildFinishesProbe(parallelBuild, JoinOperatorType.probeOuterJoin(false), true, false);
            assertEmptyBuildFinishesProbe(parallelBuild, JoinOperatorType.fullOuterJoin(), true, false);
            assertEmptyBuildFinishesProbe(parallelBuild, innerJoin(false, false), false, false);
        }
    }

    private void assertEmptyBuildFinishesProbe(boolean parallelBuild, JoinOperatorType joinType, boolean finishOnEmptyBuild, boolean expectFinished)
            throws Exception
    {
        TaskContext taskContext = createTaskContext();

        List<Type> types = ImmutableList.of(BIGINT);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, rowPagesBuilder(types), Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();
        OperatorFactory joinOperatorFactory = spillingJoin(joinType, finishOnEmptyBuild, 0, new PlanNodeId("test"), lookupSourceFactoryManager, types, Ints.asList(0), Optional.empty(), OptionalInt.of(1), PARTITIONING_SPILLER_FACTORY, HASH_COMPILER);

        instantiateBuildDrivers(buildSideSetup, taskContext);
        buildLookupSource(executor, buildSideSetup);
        try (Operator operator = joinOperatorFactory.createOperator(taskContext.addPipelineContext(0, true, true, false).addDriverContext())) {
            joinOperatorFactory.noMoreOperators();
            for (int i = 0; i < 3 && !operator.isFinished(); i++) {
                assertThat(operator.getOutput()).isNull();
            }
            assertThat(operator.isFinished()).isEqualTo(expectFinished);
            assertThat(operator.needsInput()).isEqualTo(!expectFinished);
        }
    }

    @Test
    public void testBuildFinishesWhenProbeFinishes()
    {
        testBuildFinishesWhenProbeFinishes(false);
        testBuildFinishesWhenProbeFinishes(true);
    }

    private void testBuildFinishesWhenProbeFinishes(boolean parallelBuild)
    {
        TaskContext taskContext = createTaskContext();

        List<Type> types = ImmutableList.of(BIGINT);
        RowPagesBuilder buildPages = rowPagesBuilder(types)
                .addSequencePage(10, 20);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(lookupSourceFactoryManager, buildPages, Ints.asList(0), PARTITIONING_SPILLER_FACTORY, false);
        instantiateBuildDrivers(buildSideSetup, taskContext);

        // the probe side finishes without creating any operator
        joinOperatorFactory.noMoreOperators();

        assertThat(lookupSourceFactoryManager.getJoinBridge().isDestroyed().isDone()).isTrue();
        for (Driver buildDriver : buildSideSetup.getBuildDrivers()) {
            buildDriver.processForNumberOfIterations(1);
            assertThat(buildDriver.isFinished()).isTrue();
        }
    }

    @Test
    public void testBuildDriverFinishesWhenWokenUpByProbeFinishing()
            throws Exception
    {
        TaskContext taskContext = createTaskContext();
        RowPagesBuilder buildPages = rowPagesBuilder(ImmutableList.of(BIGINT))
                .addSequencePage(10, 20);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, false, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        OperatorFactory joinOperatorFactory = innerJoinOperatorFactory(buildSideSetup.getLookupSourceFactoryManager(), buildPages, Ints.asList(0), PARTITIONING_SPILLER_FACTORY, false);
        DriverContext buildDriverContext = taskContext.addPipelineContext(1, true, true, false).addDriverContext();
        HashBuilderOperator buildOperator = buildSideSetup.getBuildOperatorFactory().createOperator(buildDriverContext);

        assertBuildDriverFinishesWhenProbeFinishes(buildDriverContext, buildOperator, joinOperatorFactory::noMoreOperators);
    }

    private OperatorFactory createJoinOperatorFactoryWithBlockingLookupSource(TaskContext taskContext, boolean parallelBuild, boolean waitForBuild)
    {
        return createJoinOperatorFactoryWithBlockingLookupSource(taskContext, parallelBuild, waitForBuild, true);
    }

    private OperatorFactory createJoinOperatorFactoryWithBlockingLookupSource(TaskContext taskContext, boolean parallelBuild, boolean waitForBuild, boolean shortCircuit)
    {
        // build factory
        List<Type> buildTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder buildPages = rowPagesBuilder(buildTypes);
        BuildSideSetup buildSideSetup = setupBuildSide(partitionFunctionProvider, parallelBuild, taskContext, buildPages, Ints.asList(0), Optional.empty(), false, SINGLE_STREAM_SPILLER_FACTORY);
        JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager = buildSideSetup.getLookupSourceFactoryManager();

        // probe factory
        List<Type> probeTypes = ImmutableList.of(VARCHAR);
        RowPagesBuilder probePages = rowPagesBuilder(probeTypes);
        OperatorFactory joinOperatorFactory = spillingJoin(
                innerJoin(false, waitForBuild),
                shortCircuit,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                OptionalInt.of(1),
                PARTITIONING_SPILLER_FACTORY,
                HASH_COMPILER);

        // build drivers and operators
        instantiateBuildDrivers(buildSideSetup, taskContext);

        return joinOperatorFactory;
    }

    private TaskContext createTaskContext()
    {
        return TestingTaskContext.createTaskContext(notificationExecutor, scheduledExecutor, TEST_SESSION);
    }

    private OperatorFactory probeOuterJoinOperatorFactory(
            JoinBridgeManager<PartitionedLookupSourceFactory> lookupSourceFactoryManager,
            RowPagesBuilder probePages)
    {
        return spillingJoin(
                probeOuterJoin(false),
                true,
                0,
                new PlanNodeId("test"),
                lookupSourceFactoryManager,
                probePages.getTypes(),
                Ints.asList(0),
                Optional.empty(),
                OptionalInt.of(1),
                PARTITIONING_SPILLER_FACTORY,
                HASH_COMPILER);
    }

    private DriverTestContext createDriverTestContext()
    {
        TaskContext taskContext = TestingTaskContext.builder(notificationExecutor, scheduledExecutor, TEST_SESSION)
                .setMemoryPoolSize(DataSize.ofBytes(SMALL_MEMORY_POOL_BYTES))
                .build();
        DriverContext driverContext = taskContext
                .addPipelineContext(0, false, false, false)
                .addDriverContext();
        OperatorContext operatorContext = driverContext
                .addOperatorContext(0, new PlanNodeId("0"), HashBuilderOperator.class.getName());
        OperatorContext anotherOperatorContext = driverContext
                .addOperatorContext(1, new PlanNodeId("1"), "another operator");
        return new DriverTestContext(taskContext, driverContext, operatorContext, anotherOperatorContext);
    }

    private record DriverTestContext(TaskContext taskContext, DriverContext driverContext, OperatorContext operatorContext, OperatorContext anotherOperatorContext) {}

    private static <T> List<T> concat(List<T> initialElements, List<T> moreElements)
    {
        return ImmutableList.copyOf(Iterables.concat(initialElements, moreElements));
    }
}
