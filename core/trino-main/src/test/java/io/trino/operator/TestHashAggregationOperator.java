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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.airlift.units.DataSize.Unit;
import io.trino.ExceededMemoryLimitException;
import io.trino.RowPagesBuilder;
import io.trino.Session;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.memory.MemoryPool;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.GroupByHashYieldAssertion.GroupByHashYieldResult;
import io.trino.operator.HashAggregationOperator.HashAggregationOperatorFactory;
import io.trino.operator.aggregation.AccumulatorFactory;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.GroupedAggregator;
import io.trino.operator.aggregation.OrderedAccumulatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.operator.aggregation.builder.HashAggregationBuilder;
import io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder;
import io.trino.operator.aggregation.partial.PartialAggregationController;
import io.trino.operator.aggregation.state.FlatStateRows;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.plugin.base.metrics.TDigestHistogram;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.metrics.Metric;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spiller.Spiller;
import io.trino.spiller.SpillerFactory;
import io.trino.sql.gen.lambda.BinaryFunctionInterface;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedResult;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.Futures.immediateFailedFuture;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.SizeOf.SIZE_OF_DOUBLE;
import static io.airlift.slice.SizeOf.SIZE_OF_LONG;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.FLAT_AGGREGATION_STATE_ENABLED;
import static io.trino.SystemSessionProperties.FUSED_AGGREGATION_UPDATE_ENABLED;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.memory.context.CoarseGrainLocalMemoryContext.DEFAULT_GRANULARITY;
import static io.trino.operator.AggregationMetrics.INPUT_ROWS_WITH_PARTIAL_AGGREGATION_DISABLED_METRIC_NAME;
import static io.trino.operator.GroupByHashYieldAssertion.createPages;
import static io.trino.operator.GroupByHashYieldAssertion.finishOperatorWithYieldingGroupByHash;
import static io.trino.operator.OperatorAssertion.assertOperatorEqualsIgnoreOrder;
import static io.trino.operator.OperatorAssertion.assertPagesEqualIgnoreOrder;
import static io.trino.operator.OperatorAssertion.finishOperator;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.OperatorAssertion.toPagesPartial;
import static io.trino.operator.SpillMetrics.SPILL_COUNT_METRIC_NAME;
import static io.trino.operator.SpillMetrics.SPILL_DATA_SIZE;
import static io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder.MAX_CACHED_STATE_ROWS_BYTES;
import static io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder.toTypes;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.connector.SortOrder.DESC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.testing.MaterializedResult.resultBuilder;
import static io.trino.testing.TestingTaskContext.createTaskContext;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.util.StructuralTestUtil.mapType;
import static java.lang.String.format;
import static java.util.Collections.emptyIterator;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestHashAggregationOperator
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    private static final Type LONG_DECIMAL = createDecimalType(38, 2);
    private static final TestingAggregationFunction LONG_AVERAGE = FUNCTION_RESOLUTION.getAggregateFunction("avg", fromTypes(BIGINT));
    private static final TestingAggregationFunction LONG_SUM = FUNCTION_RESOLUTION.getAggregateFunction("sum", fromTypes(BIGINT));
    private static final TestingAggregationFunction COUNT = FUNCTION_RESOLUTION.getAggregateFunction("count", ImmutableList.of());
    private static final TestingAggregationFunction LONG_MIN = FUNCTION_RESOLUTION.getAggregateFunction("min", fromTypes(BIGINT));

    private static final int MAX_BLOCK_SIZE_IN_BYTES = 64 * 1024;

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    private final NullSafeHashCompiler hashCompiler = new NullSafeHashCompiler(new TypeOperators());
    private final FlatHashStrategyCompiler hashStrategyCompiler = new FlatHashStrategyCompiler(new TypeOperators(), hashCompiler);
    private final FusedAggregationCompiler fusedAggregationCompiler = new FusedAggregationCompiler();

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    @Test
    public void testHashAggregation()
    {
        for (boolean flatAggregationState : new boolean[] {false, true}) {
            testHashAggregation(flatAggregationState, true, true, 8, Integer.MAX_VALUE);
            testHashAggregation(flatAggregationState, true, false, 8, Integer.MAX_VALUE);
            testHashAggregation(flatAggregationState, false, false, 0, 0);
            testHashAggregation(flatAggregationState, true, true, 0, 0);
            testHashAggregation(flatAggregationState, true, false, 0, 0);
            testHashAggregation(flatAggregationState, true, true, 8, 0);
            testHashAggregation(flatAggregationState, true, false, 8, 0);
        }
    }

    private void testHashAggregation(boolean flatAggregationState, boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimitForMerge, long memoryLimitForMergeWithMemory)
    {
        DummySpillerFactory spillerFactory = new DummySpillerFactory();

        // make operator produce multiple pages during finish phase
        int numberOfRows = 40_000;
        TestingAggregationFunction countVarcharColumn = FUNCTION_RESOLUTION.getAggregateFunction("count", fromTypes(VARCHAR));
        TestingAggregationFunction countBooleanColumn = FUNCTION_RESOLUTION.getAggregateFunction("count", fromTypes(BOOLEAN));
        TestingAggregationFunction maxVarcharColumn = FUNCTION_RESOLUTION.getAggregateFunction("max", fromTypes(VARCHAR));
        List<Integer> hashChannels = Ints.asList(1);
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(VARCHAR, VARCHAR, VARCHAR, BIGINT, BOOLEAN);
        List<Page> input = rowPagesBuilder
                .addSequencePage(numberOfRows, 100, 0, 100_000, 0, 500)
                .addSequencePage(numberOfRows, 100, 0, 200_000, 0, 500)
                .addSequencePage(numberOfRows, 100, 0, 300_000, 0, 500)
                .build();

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(VARCHAR),
                hashChannels,
                ImmutableList.of(),
                SINGLE,
                false,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()),
                        LONG_SUM.createAggregatorFactory(SINGLE, ImmutableList.of(3), OptionalInt.empty()),
                        LONG_AVERAGE.createAggregatorFactory(SINGLE, ImmutableList.of(3), OptionalInt.empty()),
                        maxVarcharColumn.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()),
                        countVarcharColumn.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()),
                        countBooleanColumn.createAggregatorFactory(SINGLE, ImmutableList.of(4), OptionalInt.empty())),
                OptionalInt.empty(),
                100_000,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                spillEnabled,
                succinctBytes(memoryLimitForMerge),
                succinctBytes(memoryLimitForMergeWithMemory),
                spillerFactory,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        DriverContext driverContext = createDriverContext(memoryLimitForMerge, flatAggregationState);

        MaterializedResult.Builder expectedBuilder = resultBuilder(VARCHAR, BIGINT, BIGINT, DOUBLE, VARCHAR, BIGINT, BIGINT);
        for (int i = 0; i < numberOfRows; ++i) {
            expectedBuilder.row(Integer.toString(i), 3L, 3L * i, (double) i, Integer.toString(300_000 + i), 3L, 3L);
        }
        MaterializedResult expected = expectedBuilder.build();

        List<Page> pages = toPages(operatorFactory, driverContext, input, revokeMemoryWhenAddingPages);
        assertThat(pages).as("Expected more than one output page").hasSizeGreaterThan(1);
        assertPagesEqualIgnoreOrder(driverContext, pages, expected);

        assertThat(spillEnabled == (spillerFactory.getSpillsCount() > 0))
                .describedAs(format("Spill state mismatch. Expected spill: %s, spill count: %s", spillEnabled, spillerFactory.getSpillsCount()))
                .isTrue();
    }

    @Test
    public void testHashAggregationWithGlobals()
    {
        testHashAggregationWithGlobals(true, true, 8, Integer.MAX_VALUE);
        testHashAggregationWithGlobals(true, false, 8, Integer.MAX_VALUE);
        testHashAggregationWithGlobals(false, false, 0, 0);
        testHashAggregationWithGlobals(true, true, 0, 0);
        testHashAggregationWithGlobals(true, false, 0, 0);
        testHashAggregationWithGlobals(true, true, 8, 0);
        testHashAggregationWithGlobals(true, false, 8, 0);
    }

    private void testHashAggregationWithGlobals(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimitForMerge, long memoryLimitForMergeWithMemory)
    {
        DummySpillerFactory spillerFactory = new DummySpillerFactory();

        TestingAggregationFunction countVarcharColumn = FUNCTION_RESOLUTION.getAggregateFunction("count", fromTypes(VARCHAR));
        TestingAggregationFunction countBooleanColumn = FUNCTION_RESOLUTION.getAggregateFunction("count", fromTypes(BOOLEAN));
        TestingAggregationFunction maxVarcharColumn = FUNCTION_RESOLUTION.getAggregateFunction("max", fromTypes(VARCHAR));

        OptionalInt groupIdChannel = OptionalInt.of(1);
        List<Integer> groupByChannels = Ints.asList(1, 2);
        List<Integer> globalAggregationGroupIds = Ints.asList(42, 49);
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(VARCHAR, VARCHAR, VARCHAR, BIGINT, BIGINT, BOOLEAN);
        List<Page> input = rowPagesBuilder.build();

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(VARCHAR, BIGINT),
                groupByChannels,
                globalAggregationGroupIds,
                SINGLE,
                true,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()),
                        LONG_MIN.createAggregatorFactory(SINGLE, ImmutableList.of(4), OptionalInt.empty()),
                        LONG_AVERAGE.createAggregatorFactory(SINGLE, ImmutableList.of(4), OptionalInt.empty()),
                        maxVarcharColumn.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty()),
                        countVarcharColumn.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()),
                        countBooleanColumn.createAggregatorFactory(SINGLE, ImmutableList.of(5), OptionalInt.empty())),
                groupIdChannel,
                100_000,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                spillEnabled,
                succinctBytes(memoryLimitForMerge),
                succinctBytes(memoryLimitForMergeWithMemory),
                spillerFactory,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        DriverContext driverContext = createDriverContext(memoryLimitForMerge);
        MaterializedResult expected = resultBuilder(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE, VARCHAR, BIGINT, BIGINT)
                .row(null, 42L, 0L, null, null, null, 0L, 0L)
                .row(null, 49L, 0L, null, null, null, 0L, 0L)
                .build();

        assertOperatorEqualsIgnoreOrder(operatorFactory, driverContext, input, expected, revokeMemoryWhenAddingPages);
    }

    @Test
    public void testHashAggregationMemoryReservation()
            throws Exception
    {
        testHashAggregationMemoryReservation(true, true, 8, Integer.MAX_VALUE);
        testHashAggregationMemoryReservation(true, false, 8, Integer.MAX_VALUE);
        testHashAggregationMemoryReservation(false, false, 0, 0);
        testHashAggregationMemoryReservation(true, true, 0, 0);
        testHashAggregationMemoryReservation(true, false, 0, 0);
        testHashAggregationMemoryReservation(true, true, 8, 0);
        testHashAggregationMemoryReservation(true, false, 8, 0);
    }

    private void testHashAggregationMemoryReservation(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimitForMerge, long memoryLimitForMergeWithMemory)
            throws Exception
    {
        DummySpillerFactory spillerFactory = new DummySpillerFactory();

        TestingAggregationFunction arrayAggColumn = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));

        List<Integer> hashChannels = Ints.asList(1);
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(BIGINT, BIGINT);
        List<Page> input = rowPagesBuilder
                .addSequencePage(10, 100, 0)
                .addSequencePage(10, 200, 0)
                .addSequencePage(10, 300, 0)
                .build();

        DriverContext driverContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.of(11, Unit.MEGABYTE))
                .addPipelineContext(0, true, true, false)
                .addDriverContext();

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                hashChannels,
                ImmutableList.of(),
                SINGLE,
                true,
                ImmutableList.of(arrayAggColumn.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.empty(),
                100_000,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                spillEnabled,
                succinctBytes(memoryLimitForMerge),
                succinctBytes(memoryLimitForMergeWithMemory),
                spillerFactory,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            toPages(operator, input.iterator(), revokeMemoryWhenAddingPages);
            assertThat(operator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes()).isEqualTo(0);
            assertThat(operator.getOperatorContext().getOperatorStats().getRevocableMemoryReservation().toBytes()).isEqualTo(0);
        }
    }

    @Test
    public void testDistinctOrderedAggregationMemoryReservation()
            throws Exception
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        AccumulatorFactory distinctOrderedFactory = new OrderedAccumulatorFactory(
                arrayAgg.getDistinctFactory(),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(0),
                ImmutableList.of(ASC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                true,
                new FlatSortCodecCompiler(new TypeOperators()),
                DataSize.ofBytes(1)); // report memory after every sorted page
        AggregatorFactory aggregatorFactory = new AggregatorFactory(
                distinctOrderedFactory,
                SINGLE,
                arrayAgg.getIntermediateType(),
                arrayAgg.getFinalType(),
                ImmutableList.of(0),
                OptionalInt.empty(),
                false, // spillable
                ImmutableList.of());

        // a single group with all values distinct
        int positionsPerPage = 100_000;
        int pageCount = 4;
        List<Page> input = new ArrayList<>();
        for (int page = 0; page < pageCount; page++) {
            long[] values = new long[positionsPerPage];
            for (int i = 0; i < positionsPerPage; i++) {
                values[i] = ((long) page * positionsPerPage) + i;
            }
            input.add(new Page(
                    new LongArrayBlock(positionsPerPage, Optional.empty(), values),
                    RunLengthEncodedBlock.create(BIGINT, 0L, positionsPerPage)));
        }

        DriverContext driverContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.of(64, Unit.MEGABYTE))
                .addPipelineContext(0, true, true, false)
                .addDriverContext();

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                Ints.asList(1),
                ImmutableList.of(),
                SINGLE,
                true,
                ImmutableList.of(aggregatorFactory),
                OptionalInt.empty(),
                1,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                false,
                succinctBytes(0),
                succinctBytes(0),
                new DummySpillerFactory(),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        // while the buffered rows are replayed into the distinct hash, the buffered values,
        // the sort entries and the hash entries must all be reserved at the same time
        long rows = (long) pageCount * positionsPerPage;
        long expectedPeak = rows * Long.BYTES + rows * 2 * Long.BYTES + rows * 2 * Long.BYTES;
        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            toPages(operator, input.iterator());
            assertThat(operator.getOperatorContext().getOperatorStats().getPeakUserMemoryReservation().toBytes())
                    .isGreaterThan(expectedPeak);
        }
    }

    // grouped ordered aggregation evaluates every group across several batches and output pages without spilling
    @Test
    public void testOrderedAggregationEvaluatesInBatches()
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        AccumulatorFactory orderedFactory = new OrderedAccumulatorFactory(
                arrayAgg.getDistinctFactory(),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(0),
                ImmutableList.of(DESC_NULLS_LAST),
                new PagesIndex.TestingFactory(false),
                true,
                new FlatSortCodecCompiler(new TypeOperators()),
                DataSize.ofBytes(1));
        AggregatorFactory aggregatorFactory = new AggregatorFactory(
                orderedFactory,
                SINGLE,
                arrayAgg.getIntermediateType(),
                arrayAgg.getFinalType(),
                ImmutableList.of(0),
                OptionalInt.empty(),
                false, // spillable
                ImmutableList.of());

        int groupCount = 40_000;
        int valuesPerGroup = 5;
        List<Page> input = new ArrayList<>();
        for (int round = 0; round < valuesPerGroup; round++) {
            input.add(new Page(
                    createLongSequenceBlock(round * groupCount, (round + 1) * groupCount),
                    createLongSequenceBlock(0, groupCount)));
        }

        MaterializedResult.Builder expectedBuilder = resultBuilder(BIGINT, new ArrayType(BIGINT));
        for (long group = 0; group < groupCount; group++) {
            List<Long> values = new ArrayList<>();
            for (long round = valuesPerGroup - 1; round >= 0; round--) {
                values.add(round * groupCount + group);
            }
            expectedBuilder.row(group, values);
        }

        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                Ints.asList(1),
                ImmutableList.of(),
                SINGLE,
                false,
                ImmutableList.of(aggregatorFactory),
                OptionalInt.empty(),
                100_000,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                true,
                succinctBytes(0),
                succinctBytes(0),
                spillerFactory,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        DriverContext driverContext = createDriverContext();
        List<Page> pages = toPages(operatorFactory, driverContext, input, true);
        assertThat(pages).hasSizeGreaterThan(1);
        assertPagesEqualIgnoreOrder(driverContext, pages, expectedBuilder.build());
        assertThat(spillerFactory.getSpillsCount()).isZero();
    }

    @Test
    public void testOperatorsDoNotShareLambdaProviders()
    {
        FunctionType sumType = new FunctionType(ImmutableList.of(BIGINT, BIGINT), BIGINT);
        TestingAggregationFunction reduceAgg = FUNCTION_RESOLUTION.getAggregateFunction("reduce_agg", fromTypes(BIGINT, BIGINT, sumType, sumType));
        BinaryFunctionInterface sum = (left, right) -> (long) left + (long) right;
        List<Supplier<Object>> usedProviders = new ArrayList<>();
        Supplier<Supplier<Object>> providerFactory = () -> new Supplier<>()
        {
            @Override
            public Object get()
            {
                usedProviders.add(this);
                return sum;
            }
        };
        AggregatorFactory aggregatorFactory = new AggregatorFactory(
                reduceAgg.getFactory(),
                SINGLE,
                reduceAgg.getIntermediateType(),
                reduceAgg.getFinalType(),
                ImmutableList.of(1, 2),
                OptionalInt.empty(),
                true,
                ImmutableList.of(providerFactory, providerFactory));
        HashAggregationOperatorFactory operatorFactory = aggregationOperatorFactory(SINGLE, ImmutableList.of(aggregatorFactory), 10);
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT, BIGINT).addSequencePage(10, 0, 0, 0).build();

        toPages(operatorFactory, createDriverContext(), input, false, false);
        List<Supplier<Object>> firstOperatorProviders = ImmutableList.copyOf(usedProviders);
        assertThat(firstOperatorProviders).isNotEmpty();
        usedProviders.clear();
        toPages(operatorFactory, createDriverContext(), input, false, false);

        assertThat(usedProviders)
                .isNotEmpty()
                .doesNotContainAnyElementsOf(firstOperatorProviders);
    }

    @Test
    public void testMemoryLimit()
    {
        assertThatThrownBy(() -> {
            TestingAggregationFunction maxVarcharColumn = FUNCTION_RESOLUTION.getAggregateFunction("max", fromTypes(VARCHAR));

            List<Integer> hashChannels = Ints.asList(1);
            RowPagesBuilder rowPagesBuilder = rowPagesBuilder(VARCHAR, BIGINT, VARCHAR, BIGINT);
            List<Page> input = rowPagesBuilder
                    .addSequencePage(10, 100, 0, 100, 0)
                    .addSequencePage(10, 100, 0, 200, 0)
                    .addSequencePage(10, 100, 0, 300, 0)
                    .build();

            DriverContext driverContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.ofBytes(10))
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext();

            HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                    0,
                    new PlanNodeId("test"),
                    ImmutableList.of(BIGINT),
                    hashChannels,
                    ImmutableList.of(),
                    SINGLE,
                    ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()),
                            LONG_MIN.createAggregatorFactory(SINGLE, ImmutableList.of(3), OptionalInt.empty()),
                            LONG_AVERAGE.createAggregatorFactory(SINGLE, ImmutableList.of(3), OptionalInt.empty()),
                            maxVarcharColumn.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty())),
                    OptionalInt.empty(),
                    100_000,
                    Optional.of(DataSize.of(16, MEGABYTE)),
                    hashStrategyCompiler,
                    fusedAggregationCompiler,
                    Optional.empty());

            toPages(operatorFactory, driverContext, input);
        })
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageMatching("Query exceeded per-node memory limit of 10B.*");
    }

    @Test
    public void testHashBuilderResize()
    {
        testHashBuilderResize(true, true, 8, Integer.MAX_VALUE);
        testHashBuilderResize(true, false, 8, Integer.MAX_VALUE);
        testHashBuilderResize(false, false, 0, 0);
        testHashBuilderResize(true, true, 0, 0);
        testHashBuilderResize(true, false, 0, 0);
        testHashBuilderResize(true, true, 8, 0);
        testHashBuilderResize(true, false, 8, 0);
    }

    private void testHashBuilderResize(boolean spillEnabled, boolean revokeMemoryWhenAddingPages, long memoryLimitForMerge, long memoryLimitForMergeWithMemory)
    {
        DummySpillerFactory spillerFactory = new DummySpillerFactory();

        BlockBuilder builder = VARCHAR.createBlockBuilder(null, 1, MAX_BLOCK_SIZE_IN_BYTES);
        VARCHAR.writeSlice(builder, Slices.allocate(200_000)); // this must be larger than MAX_BLOCK_SIZE_IN_BYTES, 64K
        builder.build();

        List<Integer> hashChannels = Ints.asList(0);
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(VARCHAR);
        List<Page> input = rowPagesBuilder
                .addSequencePage(10, 100)
                .addBlocksPage(builder.build())
                .addSequencePage(10, 100)
                .build();

        DriverContext driverContext = createDriverContext(memoryLimitForMerge);

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(VARCHAR),
                hashChannels,
                ImmutableList.of(),
                SINGLE,
                false,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.empty(),
                100_000,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                spillEnabled,
                succinctBytes(memoryLimitForMerge),
                succinctBytes(memoryLimitForMergeWithMemory),
                spillerFactory,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        toPages(operatorFactory, driverContext, input, revokeMemoryWhenAddingPages);
    }

    @Test
    public void testMemoryReservationYield()
            throws Exception
    {
        testMemoryReservationYield(VARCHAR);
        testMemoryReservationYield(BIGINT);
        testMemoryReservationYield(DATE);
    }

    private void testMemoryReservationYield(Type type)
            throws Exception
    {
        List<Page> input = createPages(type, 6_000, 600);
        OperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(type),
                ImmutableList.of(0),
                ImmutableList.of(),
                SINGLE,
                false,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.of(1),
                1,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                false,
                DataSize.of(0, MEGABYTE),
                DataSize.of(0, MEGABYTE),
                (_, _, _) -> {
                    throw new UnsupportedOperationException();
                },
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                1);

        // get result with yield; pick a relatively small buffer for aggregator's memory usage
        GroupByHashYieldResult result;
        result = finishOperatorWithYieldingGroupByHash(input, type, operatorFactory, this::getHashCapacity, 450_000);
        assertThat(result.yieldCount()).isGreaterThanOrEqualTo(5);
        assertThat(result.maxReservedBytes()).isGreaterThanOrEqualTo(20L << 20);

        int count = 0;
        for (Page page : result.output()) {
            // value + aggregation result
            assertThat(page.getChannelCount()).isEqualTo(2);
            for (int i = 0; i < page.getPositionCount(); i++) {
                assertThat(BIGINT.getLong(page.getBlock(1), i)).isEqualTo(1);
                count++;
            }
        }
        assertThat(count).isEqualTo(6_000 * 600);
    }

    @Test
    public void testNeedsInputResumesYieldedWork()
            throws Exception
    {
        OperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(),
                SINGLE,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.of(1),
                1,
                Optional.of(DataSize.of(16, MEGABYTE)),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty());
        DriverContext driverContext = createDriverContext(DataSize.of(1, GIGABYTE).toBytes());
        MemoryPool memoryPool = driverContext.getPipelineContext().getTaskContext().getQueryContext().getMemoryPool();
        TaskId otherTaskId = new TaskId(new StageId("other_query", 0), 0, 0);

        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            assertThat(operator.needsInput()).isTrue();

            // another task holds the memory that the hash table growth needs
            memoryPool.reserve(otherTaskId, "test", memoryPool.getFreeBytes());
            operator.addInput(getOnlyElement(createPages(BIGINT, 1, 6_000)));
            assertThat(operator.getOperatorContext().isWaitingForMemory().isDone()).isFalse();
            assertThat(operator.needsInput()).isFalse();

            memoryPool.free(otherTaskId, "test", memoryPool.getTaskMemoryReservations().get(otherTaskId));
            assertThat(operator.needsInput()).isTrue();

            long groupCount = finishOperator(operator).stream()
                    .mapToLong(Page::getPositionCount)
                    .sum();
            assertThat(groupCount).isEqualTo(6_000);
        }
    }

    @Test
    public void testNeedsInputWaitsForMemoryOfResumedWork()
            throws Exception
    {
        OperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(VARCHAR),
                ImmutableList.of(0),
                ImmutableList.of(),
                SINGLE,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.of(1),
                1,
                Optional.of(DataSize.of(16, MEGABYTE)),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty());
        DriverContext driverContext = createDriverContext(DataSize.of(1, GIGABYTE).toBytes());
        MemoryPool memoryPool = driverContext.getPipelineContext().getTaskContext().getQueryContext().getMemoryPool();
        TaskId otherTaskId = new TaskId(new StageId("other_query", 0), 0, 0);

        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            // another task holds the memory that the hash table growth needs
            memoryPool.reserve(otherTaskId, "test", memoryPool.getFreeBytes());
            operator.addInput(getOnlyElement(createPages(VARCHAR, 1, 6_000)));

            // each round frees only the memory that the operator already waits for
            while (!operator.needsInput()) {
                assertThat(operator.getOperatorContext().isWaitingForMemory().isDone()).isFalse();
                memoryPool.free(otherTaskId, "test", 1 - memoryPool.getFreeBytes());
            }
            assertThat(operator.getOperatorContext().isWaitingForMemory().isDone()).isTrue();
        }
    }

    @Test
    public void testHashBuilderResizeLimit()
    {
        assertThatThrownBy(() -> {
            BlockBuilder builder = VARCHAR.createBlockBuilder(null, 1, MAX_BLOCK_SIZE_IN_BYTES);
            VARCHAR.writeSlice(builder, Slices.allocate(5_000_000)); // this must be larger than MAX_BLOCK_SIZE_IN_BYTES, 64K
            builder.build();

            List<Integer> hashChannels = Ints.asList(0);
            RowPagesBuilder rowPagesBuilder = rowPagesBuilder(VARCHAR);
            List<Page> input = rowPagesBuilder
                    .addSequencePage(10, 100)
                    .addBlocksPage(builder.build())
                    .addSequencePage(10, 100)
                    .build();

            DriverContext driverContext = createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.of(3, MEGABYTE))
                    .addPipelineContext(0, true, true, false)
                    .addDriverContext();

            HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                    0,
                    new PlanNodeId("test"),
                    ImmutableList.of(VARCHAR),
                    hashChannels,
                    ImmutableList.of(),
                    SINGLE,
                    ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                    OptionalInt.empty(),
                    100_000,
                    Optional.of(DataSize.of(16, MEGABYTE)),
                    hashStrategyCompiler,
                    fusedAggregationCompiler,
                    Optional.empty());

            toPages(operatorFactory, driverContext, input);
        })
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasMessageMatching("Query exceeded per-node memory limit of 3MB.*");
    }

    @Test
    public void testMultiSliceAggregationOutput()
    {
        // estimate the number of entries required to create 1.5 pages of results
        // See InMemoryHashAggregationBuilder.buildTypes()
        int fixedWidthSize = SIZE_OF_LONG +     // Used by LongGroupByHash
                SIZE_OF_LONG + SIZE_OF_DOUBLE;  // Used by COUNT and LONG_AVERAGE aggregators
        int multiSlicePositionCount = (int) (1.5 * DEFAULT_MAX_PAGE_SIZE_IN_BYTES / fixedWidthSize);

        List<Integer> hashChannels = Ints.asList(1);
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(BIGINT, BIGINT);
        List<Page> input = rowPagesBuilder
                .addSequencePage(multiSlicePositionCount, 0, 0)
                .build();

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                hashChannels,
                ImmutableList.of(),
                SINGLE,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()),
                        LONG_AVERAGE.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty())),
                OptionalInt.empty(),
                100_000,
                Optional.of(DataSize.of(16, MEGABYTE)),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty());

        assertThat(toPages(operatorFactory, createDriverContext(), input)).hasSize(2);
    }

    @Test
    public void testOutputPageSizeWithLargeResults()
    {
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        // many groups of one value, then groups whose arrays are thousands of times larger
        int smallGroupCount = 1_000;
        int largeGroupCount = 100;
        int largeGroupValues = 10_000;
        List<Page> input = new ArrayList<>();
        input.add(new Page(createLongSequenceBlock(0, smallGroupCount), createLongSequenceBlock(0, smallGroupCount)));
        MaterializedResult.Builder expected = resultBuilder(BIGINT, BIGINT, new ArrayType(BIGINT), BIGINT);
        for (long group = 0; group < smallGroupCount; group++) {
            expected.row(group, 1L, ImmutableList.of(group), group);
        }
        List<Long> largeValues = LongStream.range(0, largeGroupValues).boxed().toList();
        for (long group = smallGroupCount; group < smallGroupCount + largeGroupCount; group++) {
            input.add(new Page(createRepeatedValuesBlock(group, largeGroupValues), createLongSequenceBlock(0, largeGroupValues)));
            expected.row(group, (long) largeGroupValues, largeValues, largeGroupValues * (largeGroupValues - 1L) / 2);
        }

        OperatorFactory operatorFactory = aggregationOperatorFactory(
                SINGLE,
                ImmutableList.of(
                        COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                        arrayAgg.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                        LONG_SUM.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty())),
                1_000);
        DriverContext driverContext = createDriverContext();
        List<Page> pages = toPages(operatorFactory, driverContext, input);

        // each page but the last ends at the group that fills it
        long largeGroupBytes = largeGroupValues * (SIZE_OF_LONG + 2L);
        for (Page page : pages.subList(0, pages.size() - 1)) {
            assertThat(page.getSizeInBytes()).isBetween((long) DEFAULT_MAX_PAGE_SIZE_IN_BYTES, DEFAULT_MAX_PAGE_SIZE_IN_BYTES + largeGroupBytes);
        }
        assertThat(pages.getLast().getSizeInBytes()).isLessThan(DEFAULT_MAX_PAGE_SIZE_IN_BYTES + largeGroupBytes);
        assertPagesEqualIgnoreOrder(driverContext, pages, expected.build());
    }

    @Test
    public void testOutputPageSizeWithLargeKeys()
    {
        int largeKeyBytes = 300_000;
        // a small key, then keys that are thousands of times larger
        List<String> keys = new ArrayList<>();
        keys.add("");
        IntStream.range(0, 50).mapToObj(key -> ("%0" + largeKeyBytes + "d").formatted(key)).forEach(keys::add);
        MaterializedResult.Builder expected = resultBuilder(VARCHAR, BIGINT);
        keys.forEach(key -> expected.row(key, 1L));

        OperatorFactory operatorFactory = aggregationOperatorFactory(
                SINGLE,
                VARCHAR,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty())),
                1_000,
                fusedAggregationCompiler);
        DriverContext driverContext = createDriverContext();
        List<Page> pages = toPages(operatorFactory, driverContext, ImmutableList.of(new Page(createStringsBlock(keys))));

        // each page but the last ends at the key that fills it
        for (Page page : pages.subList(0, pages.size() - 1)) {
            assertThat(page.getSizeInBytes()).isBetween((long) DEFAULT_MAX_PAGE_SIZE_IN_BYTES, (long) DEFAULT_MAX_PAGE_SIZE_IN_BYTES + largeKeyBytes);
        }
        assertThat(pages.getLast().getSizeInBytes()).isLessThan(DEFAULT_MAX_PAGE_SIZE_IN_BYTES + largeKeyBytes);
        assertPagesEqualIgnoreOrder(driverContext, pages, expected.build());
    }

    @Test
    public void testGroupLimit()
    {
        // one key column uses the long hash, two use the flat hash
        testGroupLimit(ImmutableList.of(BIGINT));
        testGroupLimit(ImmutableList.of(BIGINT, BIGINT));
    }

    private void testGroupLimit(List<Type> groupByTypes)
    {
        List<Type> inputTypes = ImmutableList.<Type>builder().addAll(groupByTypes).add(BIGINT).build();
        List<Integer> groupByChannels = IntStream.range(0, groupByTypes.size()).boxed().collect(toImmutableList());
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(inputTypes);
        // the first page creates 5 groups, including the NULL group
        rowPagesBuilder.row(groupLimitRow(groupByTypes.size(), null, 1L));
        for (long key = 0; key < 4; key++) {
            rowPagesBuilder.row(groupLimitRow(groupByTypes.size(), key, 10 * (key + 1)));
        }
        rowPagesBuilder.pageBreak();
        // later pages only add to those groups
        for (long key = 0; key < 100; key++) {
            rowPagesBuilder.row(groupLimitRow(groupByTypes.size(), key, key));
        }
        rowPagesBuilder.row(groupLimitRow(groupByTypes.size(), null, 5L));
        rowPagesBuilder.pageBreak();
        for (long key = 50; key < 100; key++) {
            rowPagesBuilder.row(groupLimitRow(groupByTypes.size(), key, key));
        }
        List<Page> input = ImmutableList.<Page>builder()
                .addAll(rowPagesBuilder.build())
                // run length encoded keys of an existing group and of a new group
                .add(groupLimitRunLengthEncodedPage(groupByTypes.size(), 2L))
                .add(groupLimitRunLengthEncodedPage(groupByTypes.size(), 7L))
                .build();

        MaterializedResult.Builder expected = resultBuilder(ImmutableList.<Type>builder().addAll(groupByTypes).add(BIGINT, BIGINT).build());
        expected.row(groupLimitRow(groupByTypes.size(), null, 2L, 6L));
        expected.row(groupLimitRow(groupByTypes.size(), 0L, 2L, 10L));
        expected.row(groupLimitRow(groupByTypes.size(), 1L, 2L, 21L));
        expected.row(groupLimitRow(groupByTypes.size(), 2L, 5L, 35L));
        expected.row(groupLimitRow(groupByTypes.size(), 3L, 2L, 43L));
        assertOperatorEqualsIgnoreOrder(groupLimitOperatorFactory(groupByTypes, groupByChannels, 5), createDriverContext(), input, expected.build());

        // the page that reaches the limit adds all of its groups, and later pages add none
        int[] secondPageStart = new int[inputTypes.size()];
        Arrays.fill(secondPageStart, 5_000);
        List<Page> manyGroups = rowPagesBuilder(inputTypes)
                .addSequencePage(5_000, new int[inputTypes.size()])
                .addSequencePage(5_000, secondPageStart)
                .build();
        MaterializedResult.Builder expectedFirstPage = resultBuilder(ImmutableList.<Type>builder().addAll(groupByTypes).add(BIGINT, BIGINT).build());
        for (long key = 0; key < 5_000; key++) {
            expectedFirstPage.row(groupLimitRow(groupByTypes.size(), key, 1L, key));
        }
        assertOperatorEqualsIgnoreOrder(groupLimitOperatorFactory(groupByTypes, groupByChannels, 5), createDriverContext(), manyGroups, expectedFirstPage.build());

        // fewer groups than the limit
        assertThat(toPages(groupLimitOperatorFactory(groupByTypes, groupByChannels, 1_000), createDriverContext(), input).stream()
                .mapToInt(Page::getPositionCount)
                .sum())
                .isEqualTo(101);
    }

    private static Page groupLimitRunLengthEncodedPage(int keyCount, long key)
    {
        Block[] blocks = new Block[keyCount + 1];
        Arrays.fill(blocks, 0, keyCount, RunLengthEncodedBlock.create(BIGINT, key, 3));
        blocks[keyCount] = createLongSequenceBlock(0, 3);
        return new Page(blocks);
    }

    private static Object[] groupLimitRow(int keyCount, Long key, Object... values)
    {
        Object[] row = new Object[keyCount + values.length];
        Arrays.fill(row, 0, keyCount, key);
        System.arraycopy(values, 0, row, keyCount, values.length);
        return row;
    }

    private HashAggregationOperatorFactory groupLimitOperatorFactory(List<Type> groupByTypes, List<Integer> groupByChannels, int groupLimit)
    {
        int valueChannel = groupByTypes.size();
        return groupLimitOperatorFactory(
                groupByTypes,
                groupByChannels,
                SINGLE,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                        LONG_SUM.createAggregatorFactory(SINGLE, ImmutableList.of(valueChannel), OptionalInt.empty())),
                groupLimit,
                Optional.empty());
    }

    private HashAggregationOperatorFactory groupLimitOperatorFactory(
            List<Type> groupByTypes,
            List<Integer> groupByChannels,
            Step step,
            List<AggregatorFactory> aggregatorFactories,
            int groupLimit,
            Optional<SpillerFactory> spillerFactory)
    {
        return new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                groupByTypes,
                groupByChannels,
                ImmutableList.of(),
                step,
                false,
                aggregatorFactories,
                OptionalInt.empty(),
                100_000,
                Optional.empty(),
                OptionalInt.of(groupLimit),
                spillerFactory.isPresent(),
                DataSize.ofBytes(0),
                spillerFactory.orElse((_, _, _) -> {
                    throw new UnsupportedOperationException();
                }),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty());
    }

    @Test
    public void testGroupLimitWithMixedState()
    {
        // array_agg keeps per-field state, while count and sum keep flat state
        TestingAggregationFunction arrayAgg = FUNCTION_RESOLUTION.getAggregateFunction("array_agg", fromTypes(BIGINT));
        HashAggregationOperatorFactory operatorFactory = groupLimitOperatorFactory(
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                SINGLE,
                ImmutableList.of(
                        COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                        LONG_SUM.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                        arrayAgg.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty())),
                1,
                Optional.empty());
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 1L)
                .pageBreak()
                .row(9L, 99L)
                .row(1L, 5L)
                .build();
        MaterializedResult expected = resultBuilder(BIGINT, BIGINT, BIGINT, new ArrayType(BIGINT))
                .row(1L, 2L, 6L, ImmutableList.of(1L, 5L))
                .build();
        assertOperatorEqualsIgnoreOrder(operatorFactory, createDriverContext(Integer.MAX_VALUE, true), input, expected);
    }

    @Test
    public void testGroupLimitWithFinalCounts()
    {
        HashAggregationOperatorFactory operatorFactory = groupLimitOperatorFactory(
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                FINAL,
                ImmutableList.of(COUNT.createAggregatorFactory(FINAL, ImmutableList.of(1), OptionalInt.empty())),
                2,
                Optional.empty());
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT)
                .row(1L, 2L)
                .row(2L, 3L)
                .pageBreak()
                .row(9L, 99L)
                .row(2L, 5L)
                .row(8L, 88L)
                .row(1L, 7L)
                .build();
        MaterializedResult expected = resultBuilder(BIGINT, BIGINT)
                .row(1L, 9L)
                .row(2L, 8L)
                .build();
        assertOperatorEqualsIgnoreOrder(operatorFactory, createDriverContext(), input, expected);
    }

    @Test
    public void testGroupLimitAfterSpill()
            throws Exception
    {
        // a spilling aggregation ignores the limit, since a group spilled before it is reached may have more rows
        DummySpillerFactory spillerFactory = new DummySpillerFactory();
        HashAggregationOperatorFactory operatorFactory = groupLimitOperatorFactory(
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                SINGLE,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty())),
                1,
                Optional.of(spillerFactory));
        DriverContext driverContext = createDriverContext();
        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            operator.addInput(new Page(createLongsBlock(1L)));
            operator.startMemoryRevoke().get();
            operator.finishMemoryRevoke();
            assertThat(spillerFactory.getSpillsCount()).isEqualTo(1);

            List<Page> output = toPages(operator, ImmutableList.of(new Page(createLongsBlock(2L)), new Page(createLongsBlock(1L))).iterator(), false);
            MaterializedResult expected = resultBuilder(BIGINT, BIGINT)
                    .row(1L, 2L)
                    .row(2L, 1L)
                    .build();
            assertPagesEqualIgnoreOrder(driverContext, output, expected);
        }
    }

    @Test
    public void testMultiplePartialFlushes()
            throws Exception
    {
        List<Integer> hashChannels = Ints.asList(0);
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(BIGINT);
        List<Page> input = rowPagesBuilder
                .addSequencePage(500, 0)
                .addSequencePage(500, 500)
                .addSequencePage(500, 1000)
                .addSequencePage(500, 1500)
                .build();

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                hashChannels,
                ImmutableList.of(),
                PARTIAL,
                ImmutableList.of(LONG_MIN.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.empty(),
                100_000,
                Optional.of(DataSize.of(1, KILOBYTE)),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty());

        DriverContext driverContext = createDriverContext(1024);

        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            List<Page> expectedPages = rowPagesBuilder(BIGINT, BIGINT)
                    .addSequencePage(2000, 0, 0)
                    .build();
            MaterializedResult expected = resultBuilder(BIGINT, BIGINT)
                    .pages(expectedPages)
                    .build();

            Iterator<Page> inputIterator = input.iterator();

            // Fill up the aggregation
            while (operator.needsInput() && inputIterator.hasNext()) {
                operator.addInput(inputIterator.next());
            }

            assertThat(driverContext.getMemoryUsage()).isGreaterThan(0);

            // Drain the output (partial flush)
            List<Page> outputPages = new ArrayList<>();
            while (true) {
                Page output = operator.getOutput();
                if (output == null) {
                    break;
                }
                outputPages.add(output);
            }

            // There should be some pages that were drained
            assertThat(outputPages).isNotEmpty();

            // The operator need input again since this was a partial flush
            assertThat(operator.needsInput()).isTrue();

            // Now, drive the operator to completion
            outputPages.addAll(toPages(operator, inputIterator));

            MaterializedResult actual = toMaterializedResult(expected.getTypes(), outputPages);

            assertThat(actual.getTypes()).isEqualTo(expected.getTypes());
            assertEqualsIgnoreOrder(actual.getMaterializedRows(), expected.getMaterializedRows());
        }

        assertThat(driverContext.getMemoryUsage()).isEqualTo(0);
        assertThat(driverContext.getRevocableMemoryUsage()).isEqualTo(0);
    }

    @Test
    public void testPartialAggregationNotFullFromDictionaryLookBack()
            throws Exception
    {
        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                Ints.asList(0),
                ImmutableList.of(),
                PARTIAL,
                ImmutableList.of(LONG_MIN.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.empty(),
                100,
                Optional.of(DataSize.of(1, MEGABYTE)),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty());

        // the look-back over this dictionary exceeds the partial limit, but would soon be rebuilt after a flush
        Block dictionary = createLongSequenceBlock(0, 200_000);
        // the second page has enough rows to start the look-back
        int[] ids = IntStream.range(0, 25_000).map(position -> position % 3).toArray();
        try (Operator operator = operatorFactory.createOperator(createDriverContext())) {
            for (int page = 0; page < 3; page++) {
                assertThat(operator.needsInput()).isTrue();
                operator.addInput(new Page(DictionaryBlock.create(ids.length, dictionary, ids)));
                assertThat(operator.getOutput()).isNull();
            }
            // the look-back is still reserved
            assertThat(operator.getOperatorContext().getOperatorStats().getUserMemoryReservation().toBytes())
                    .isGreaterThan(dictionary.getRetainedSizeInBytes() + sizeOfIntArray(dictionary.getPositionCount()));
        }
    }

    @Test
    public void testMergeWithMemorySpill()
    {
        DummySpillerFactory spillerFactory = new DummySpillerFactory();

        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(BIGINT);

        int smallPagesSpillThresholdSize = 150000;

        List<Page> input = rowPagesBuilder
                .addSequencePage(smallPagesSpillThresholdSize, 0)
                .addSequencePage(10, smallPagesSpillThresholdSize)
                .build();

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(),
                SINGLE,
                false,
                ImmutableList.of(LONG_MIN.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.empty(),
                1,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                true,
                DataSize.ofBytes(smallPagesSpillThresholdSize),
                succinctBytes(Integer.MAX_VALUE),
                spillerFactory,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        DriverContext driverContext = createDriverContext(smallPagesSpillThresholdSize);

        MaterializedResult.Builder resultBuilder = resultBuilder(BIGINT, BIGINT);
        for (int i = 0; i < smallPagesSpillThresholdSize + 10; ++i) {
            resultBuilder.row((long) i, (long) i);
        }

        assertOperatorEqualsIgnoreOrder(operatorFactory, driverContext, input, resultBuilder.build());
    }

    @Test
    public void testSpillMetricsRecorded()
    {
        /*
         * Force the operator to spill by setting ridiculous per-operator memory
         * limits (8 bytes) and feeding it more rows than can possibly stay in
         * memory.  After the run we assert that the driver-level metric map
         * contains the histogram entries produced by SpillMetrics – and that
         * their counts/values are strictly positive.
         */

        DummySpillerFactory spillerFactory = new DummySpillerFactory();

        RowPagesBuilder pages = rowPagesBuilder(BIGINT)
                // ~0.8 MB of data – comfortably larger than the 8 B quota
                .addSequencePage(50_000, 0);

        HashAggregationOperatorFactory factory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("spill-metrics"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                ImmutableList.of(),
                SINGLE,
                false,
                ImmutableList.of(LONG_MIN.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.empty(),
                10,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                /* spill enabled */ true,
                /* memoryLimitForMerge */ DataSize.ofBytes(8),
                /* memoryLimitForMergeWithMemory */ succinctBytes(Integer.MAX_VALUE),
                spillerFactory,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        DriverContext context = createDriverContext(8);

        // run the operator; we don’t care about the output pages here
        toPages(factory, context, pages.build());

        Metrics metrics = getOnlyElement(context.getDriverStats().getOperatorStats()).getMetrics();
        Metric<?> spillCountMetric = metrics.getMetrics().get(SPILL_COUNT_METRIC_NAME);
        Metric<?> spillSizeMetric = metrics.getMetrics().get(SPILL_DATA_SIZE);

        assertThat(spillCountMetric).describedAs("metric present").isNotNull();
        assertThat(spillSizeMetric).describedAs("metric present").isNotNull();

        TDigestHistogram spillCountHistogram = (TDigestHistogram) spillCountMetric;
        TDigestHistogram spillSizeHist = (TDigestHistogram) spillSizeMetric;

        assertThat(spillCountHistogram.getDigest().getCount())
                .describedAs("exact number of spills recorded")
                .isEqualTo(spillerFactory.getSpillsCount());

        assertThat(spillSizeHist.getDigest().getCount())
                .describedAs("histogram contains at least one entry")
                .isGreaterThan(0);
    }

    @Test
    public void testSpillerFailure()
    {
        TestingAggregationFunction maxVarcharColumn = FUNCTION_RESOLUTION.getAggregateFunction("max", fromTypes(VARCHAR));

        List<Integer> hashChannels = Ints.asList(1);
        List<Type> types = ImmutableList.of(VARCHAR, BIGINT, VARCHAR, BIGINT);
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(types);
        List<Page> input = rowPagesBuilder
                .addSequencePage(10, 100, 0, 100, 0)
                // current accumulator allows 1024 values without using revocable memory, so add enough values to cause revocable memory usage
                .addSequencePage(2_000, 100, 0, 200, 0)
                .addSequencePage(10, 100, 0, 300, 0)
                .build();

        DriverContext driverContext = TestingTaskContext.builder(executor, scheduledExecutor, TEST_SESSION)
                .setQueryMaxMemory(DataSize.valueOf("7MB"))
                .setMemoryPoolSize(DataSize.valueOf("1GB"))
                .build()
                .addPipelineContext(0, true, true, false)
                .addDriverContext();

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                hashChannels,
                ImmutableList.of(),
                SINGLE,
                false,
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()),
                        LONG_MIN.createAggregatorFactory(SINGLE, ImmutableList.of(3), OptionalInt.empty()),
                        LONG_AVERAGE.createAggregatorFactory(SINGLE, ImmutableList.of(3), OptionalInt.empty()),
                        maxVarcharColumn.createAggregatorFactory(SINGLE, ImmutableList.of(2), OptionalInt.empty())),
                OptionalInt.empty(),
                100_000,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                true,
                succinctBytes(8),
                succinctBytes(Integer.MAX_VALUE),
                new FailingSpillerFactory(),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        assertThatThrownBy(() -> toPages(operatorFactory, driverContext, input))
                .isInstanceOf(RuntimeException.class)
                .hasCauseInstanceOf(IOException.class)
                .hasMessageEndingWith("Failed to spill");
    }

    @Test
    public void testVarcharStateReleasesInputPages()
            throws Exception
    {
        assertStateReleasesInputPages(VARCHAR);
    }

    @Test
    public void testArrayStateReleasesInputPages()
            throws Exception
    {
        assertStateReleasesInputPages(new ArrayType(VARCHAR));
    }

    @Test
    public void testRowStateReleasesInputPages()
            throws Exception
    {
        assertStateReleasesInputPages(RowType.anonymousRow(VARCHAR, BIGINT));
    }

    @Test
    public void testMapStateReleasesInputPages()
            throws Exception
    {
        assertStateReleasesInputPages(mapType(BIGINT, VARCHAR));
    }

    private void assertStateReleasesInputPages(Type valueType)
            throws Exception
    {
        // Every page has a value of about 500 bytes for each of 1,024 groups with a random ordering key.
        // Once the maximums settle, a page holds a few winners, which must not keep the rest of it alive.
        TestingAggregationFunction maxBy = FUNCTION_RESOLUTION.getAggregateFunction("max_by", fromTypes(valueType, BIGINT));
        int groups = 1024;
        Random random = new Random(42);
        String[] maxValues = new String[groups];
        long[] maxKeys = new long[groups];
        Arrays.fill(maxKeys, Long.MIN_VALUE);
        List<Page> input = new ArrayList<>();
        for (int page = 0; page < 64; page++) {
            BlockBuilder groupBuilder = BIGINT.createBlockBuilder(null, groups);
            BlockBuilder valueBuilder = VARCHAR.createBlockBuilder(null, groups, 512);
            BlockBuilder keyBuilder = BIGINT.createBlockBuilder(null, groups);
            for (int group = 0; group < groups; group++) {
                String value = "%s:%s:%s".formatted(page, group, "x".repeat(500));
                long key = random.nextLong();
                BIGINT.writeLong(groupBuilder, group);
                VARCHAR.writeSlice(valueBuilder, Slices.utf8Slice(value));
                BIGINT.writeLong(keyBuilder, key);
                if (key > maxKeys[group]) {
                    maxKeys[group] = key;
                    maxValues[group] = value;
                }
            }
            Block groupBlock = groupBuilder.build();
            Block values = valueBuilder.build();
            Block keyBlock = keyBuilder.build();
            int[] offsets = new int[groups + 1];
            Arrays.setAll(offsets, index -> index);
            values = switch (valueType) {
                case ArrayType _ -> ArrayBlock.fromElementBlock(groups, Optional.empty(), offsets, values);
                case RowType _ -> RowBlock.fromFieldBlocks(groups, new Block[] {values, keyBlock});
                case MapType mapType -> MapBlock.fromKeyValueBlock(Optional.empty(), offsets, groupBlock, values, mapType);
                default -> values;
            };
            input.add(new Page(groupBlock, values, keyBlock));
        }
        MaterializedResult.Builder expectedBuilder = resultBuilder(BIGINT, valueType);
        for (int group = 0; group < groups; group++) {
            Object expectedValue = switch (valueType) {
                case ArrayType _ -> ImmutableList.of(maxValues[group]);
                case RowType _ -> ImmutableList.of(maxValues[group], maxKeys[group]);
                case MapType _ -> ImmutableMap.of((long) group, maxValues[group]);
                default -> maxValues[group];
            };
            expectedBuilder.row((long) group, expectedValue);
        }
        MaterializedResult expected = expectedBuilder.build();

        // values replace each other in the state of a single step
        HashAggregationOperatorFactory singleFactory = maxByOperatorFactory(maxBy, SINGLE, ImmutableList.of(1, 2), groups);
        assertPagesEqualIgnoreOrder(createDriverContext(), aggregateAndAssertInputReleased(singleFactory, input), expected);

        // states from partial aggregations are combined in the final step
        List<Page> intermediate = new ArrayList<>();
        HashAggregationOperatorFactory partialFactory = maxByOperatorFactory(maxBy, PARTIAL, ImmutableList.of(1, 2), groups);
        for (Page page : input) {
            intermediate.addAll(toPages(partialFactory, createDriverContext(), ImmutableList.of(page), false, false));
        }
        HashAggregationOperatorFactory finalFactory = maxByOperatorFactory(maxBy, FINAL, ImmutableList.of(1), groups);
        assertPagesEqualIgnoreOrder(createDriverContext(), aggregateAndAssertInputReleased(finalFactory, intermediate), expected);
    }

    @Test
    public void testVarcharCompactionRequiresMemory()
            throws Exception
    {
        TestingAggregationFunction maxBy = FUNCTION_RESOLUTION.getAggregateFunction("max_by", fromTypes(VARCHAR, BIGINT));
        OperatorFactory factory = maxByOperatorFactory(maxBy, SINGLE, ImmutableList.of(1, 2), 2);
        DriverContext driver = createDriverContext();
        MemoryPool pool = driver.getPipelineContext().getTaskContext().getQueryContext().getMemoryPool();
        TaskId other = new TaskId(new StageId("other_query", 0), 0, 0);
        try (Operator operator = factory.createOperator(driver)) {
            for (long group = 0; group < 2; group++) {
                operator.addInput(new Page(
                        createLongsBlock(group),
                        varcharWithLargeBacking("winner"),
                        createLongsBlock(1L)));
            }
            long before = driver.getMemoryUsage();
            assertThat(before).isGreaterThanOrEqualTo(6L << 20);

            // Neither input changes the winners. The first compaction must defer.
            Page losingRow = new Page(createLongsBlock(0L), createStringsBlock("unused"), createLongsBlock(0L));
            long reserved = pool.getFreeBytes() - 1;
            pool.reserve(other, "test", reserved);
            try {
                operator.addInput(losingRow);
                assertThat(driver.getMemoryUsage()).isEqualTo(before);
                assertThat(operator.getOperatorContext().isWaitingForMemory().isDone()).isTrue();
            }
            finally {
                pool.free(other, "test", reserved);
            }

            operator.addInput(losingRow);
            assertThat(operator.getOperatorContext().getOperatorStats().getPeakUserMemoryReservation().toBytes()).isGreaterThan(before);
            assertThat(driver.getMemoryUsage()).isLessThan(before - (2L << 20));
        }
        assertThat(driver.getMemoryUsage()).isZero();
    }

    @Test
    public void testVarcharCompactionAcrossAggregations()
            throws Exception
    {
        TestingAggregationFunction maxBy = FUNCTION_RESOLUTION.getAggregateFunction("max_by", fromTypes(VARCHAR, VARCHAR));
        OperatorFactory factory = aggregationOperatorFactory(
                SINGLE,
                ImmutableList.of(
                        maxBy.createAggregatorFactory(SINGLE, ImmutableList.of(1, 2), OptionalInt.empty()),
                        maxBy.createAggregatorFactory(SINGLE, ImmutableList.of(3, 4), OptionalInt.empty())),
                2);

        DriverContext driver = createDriverContext();
        MemoryPool pool = driver.getPipelineContext().getTaskContext().getQueryContext().getMemoryPool();
        TaskId other = new TaskId(new StageId("other_query", 0), 0, 0);
        try (Operator operator = factory.createOperator(driver)) {
            for (long group = 0; group < 2; group++) {
                operator.addInput(new Page(
                        createLongsBlock(group),
                        varcharWithLargeBacking("left" + group),
                        varcharWithLargeBacking("z".repeat(16 * 1024)),
                        varcharWithLargeBacking("right" + group),
                        varcharWithLargeBacking("z")));
            }
            long before = driver.getMemoryUsage();
            assertThat(before).isGreaterThanOrEqualTo(24L << 20);

            // Each of the four states pins two 3 MiB inputs. Leave room for one small
            // compaction at a time, but too little for the first aggregation's large keys.
            Page losingRow = new Page(
                    createLongsBlock(0L),
                    createStringsBlock("unused"),
                    createStringsBlock("a"),
                    createStringsBlock("unused"),
                    createStringsBlock("a"));
            long headroom = 12 * 1024;
            long reserved = pool.getFreeBytes() - headroom;
            pool.reserve(other, "test", reserved);
            try {
                operator.addInput(losingRow);
                // Both values and the second key should release their older input on this page.
                assertThat(before - driver.getMemoryUsage()).isCloseTo(9L << 20, within(DEFAULT_GRANULARITY));
                assertThat(operator.getOperatorContext().getOperatorStats().getPeakUserMemoryReservation().toBytes() - before)
                        .isPositive()
                        .isLessThanOrEqualTo(headroom);
            }
            finally {
                pool.free(other, "test", reserved);
            }

            operator.addInput(losingRow);
            assertThat(before - driver.getMemoryUsage()).isCloseTo(12L << 20, within(DEFAULT_GRANULARITY));
            assertPagesEqualIgnoreOrder(driver, toPages(operator, emptyIterator()), resultBuilder(BIGINT, VARCHAR, VARCHAR)
                    .row(0L, "left0", "right0")
                    .row(1L, "left1", "right1")
                    .build());
        }
        assertThat(driver.getMemoryUsage()).isZero();
    }

    @Test
    public void testMemoryTracking()
            throws Exception
    {
        List<Integer> hashChannels = Ints.asList(0);
        RowPagesBuilder rowPagesBuilder = rowPagesBuilder(BIGINT);
        Page input = rowPagesBuilder.addSequencePage(500, 0).buildPage();

        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                hashChannels,
                ImmutableList.of(),
                SINGLE,
                ImmutableList.of(LONG_MIN.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.empty(),
                100_000,
                Optional.of(DataSize.of(16, MEGABYTE)),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty());

        DriverContext driverContext = createDriverContext(DataSize.of(1, MEGABYTE).toBytes());

        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(input);

            assertThat(driverContext.getMemoryUsage()).isGreaterThan(0);

            toPages(operator, emptyIterator());
        }

        assertThat(driverContext.getMemoryUsage()).isEqualTo(0);
        assertThat(driverContext.getRevocableMemoryUsage()).isEqualTo(0);
    }

    @Test
    public void testFlatAggregationState()
            throws Exception
    {
        TestingAggregationFunction maxVarcharColumn = FUNCTION_RESOLUTION.getAggregateFunction("max", fromTypes(VARCHAR));
        AggregatorFactory longMin = LONG_MIN.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty());
        AggregatorFactory longSum = LONG_SUM.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty());
        AggregatorFactory varcharMax = maxVarcharColumn.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty());

        // two fixed-width aggregations share flat rows, the varchar one keeps its own state
        assertStateRows(ImmutableList.of(longMin, varcharMax, longSum), true, ImmutableSet.of(0, 2));
        assertStateRows(ImmutableList.of(longMin, varcharMax, longSum), false, ImmutableSet.of());
        // a single one uses flat rows only if the generated loops update several fields of its state
        assertStateRows(ImmutableList.of(longSum, varcharMax), true, ImmutableSet.of(0));
        // no generated loops, by the session property or because the input is intermediate
        assertStateRows(SINGLE, ImmutableList.of(longSum), true, false, ImmutableSet.of());
        assertStateRows(FINAL, ImmutableList.of(LONG_SUM.createAggregatorFactory(FINAL, ImmutableList.of(0), OptionalInt.empty())), true, true, ImmutableSet.of());
        // one field
        assertStateRows(ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()), varcharMax), true, ImmutableSet.of());
        // InOut states, which the generated loops do not update
        assertStateRows(ImmutableList.of(singleAggregation("max", BIGINT, 0)), true, ImmutableSet.of());
        assertStateRows(ImmutableList.of(singleAggregation("max", LONG_DECIMAL, 2)), true, ImmutableSet.of());
    }

    private void assertStateRows(List<AggregatorFactory> aggregatorFactories, boolean flatAggregationState, Set<Integer> flatAggregations)
            throws Exception
    {
        assertStateRows(SINGLE, aggregatorFactories, flatAggregationState, true, flatAggregations);
    }

    private void assertStateRows(Step step, List<AggregatorFactory> aggregatorFactories, boolean flatAggregationState, boolean fusedAggregationUpdate, Set<Integer> flatAggregations)
            throws Exception
    {
        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                Ints.asList(0),
                ImmutableList.of(),
                step,
                aggregatorFactories,
                OptionalInt.empty(),
                100_000,
                Optional.of(DataSize.of(16, MEGABYTE)),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty());

        DriverContext driverContext = createDriverContext(Integer.MAX_VALUE, flatAggregationState, fusedAggregationUpdate);
        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            addSequencePages(operator, 0, 500);
            // keys so far from the others that LongGroupByHash replaces its dense table with a hash table
            addSequencePages(operator, 1_000_000, 1_000_500);
            InMemoryHashAggregationBuilder aggregationBuilder = (InMemoryHashAggregationBuilder) ((HashAggregationOperator) operator).getAggregationBuilder();
            Optional<FlatStateRows> stateRows = aggregationBuilder.getStateRows();
            assertThat(stateRows.isPresent()).as("state rows").isEqualTo(!flatAggregations.isEmpty());
            long[] initialAggregatorSizes = aggregationBuilder.getGroupedAggregators().stream()
                    .mapToLong(GroupedAggregator::getEstimatedSize)
                    .toArray();
            long initialRowsSize = stateRows.map(FlatStateRows::retainedSizeInBytes).orElse(0L);
            // the hash is sized for the expected groups up front, so the builder's memory beyond
            // its aggregators and the rows stay the same while groups are added
            long otherSize = aggregationBuilder.getSizeInMemory() - LongStream.of(initialAggregatorSizes).sum() - initialRowsSize;

            addSequencePages(operator, 500, 50_000);
            for (int i = 0; i < aggregatorFactories.size(); i++) {
                long aggregatorSize = aggregationBuilder.getGroupedAggregators().get(i).getEstimatedSize();
                if (flatAggregations.contains(i)) {
                    // a flat state lives in the rows, which the builder counts once
                    assertThat(aggregatorSize).isEqualTo(initialAggregatorSizes[i]);
                }
                else {
                    assertThat(aggregatorSize).isGreaterThan(initialAggregatorSizes[i]);
                }
            }
            if (stateRows.isPresent()) {
                assertThat(stateRows.get().rowCount()).isGreaterThanOrEqualTo(50_000);
                assertThat(stateRows.get().retainedSizeInBytes()).isGreaterThan(initialRowsSize);
            }
            // the builder counts each aggregator and the rows exactly once
            long finalAggregatorsSize = aggregationBuilder.getGroupedAggregators().stream()
                    .mapToLong(GroupedAggregator::getEstimatedSize)
                    .sum();
            long finalRowsSize = stateRows.map(FlatStateRows::retainedSizeInBytes).orElse(0L);
            assertThat(aggregationBuilder.getSizeInMemory() - finalAggregatorsSize - finalRowsSize).isEqualTo(otherSize);
            toPages(operator, emptyIterator());
        }
        assertThat(driverContext.getMemoryUsage()).isEqualTo(0);
    }

    private static void addSequencePages(Operator operator, int fromGroup, int toGroup)
    {
        for (int group = fromGroup; group < toGroup; group += 500) {
            assertThat(operator.needsInput()).isTrue();
            operator.addInput(rowPagesBuilder(BIGINT, VARCHAR, LONG_DECIMAL).addSequencePage(500, group, group + 100, group).buildPage());
        }
    }

    @Test
    public void testFusedAggregationUpdate()
            throws Exception
    {
        List<AggregatorFactory> aggregatorFactories = ImmutableList.of(
                COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.of(7)),
                fusedAggregation("count", BIGINT, 1),
                fusedAggregation("count", DOUBLE, 2),
                // count_if and bool_or call a state accessor only for some values, so they are not fused
                fusedAggregation("count_if", BOOLEAN, 3),
                fusedAggregation("bool_or", BOOLEAN, 3),
                // its filter skips positions, so it always adds its own input, while the members of its batch that select every position are fused
                LONG_SUM.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.of(5)),
                fusedAggregation("sum", DOUBLE, 2),
                fusedAggregation("bitwise_and_agg", BIGINT, 1),
                fusedAggregation("count", BOOLEAN, 3),
                fusedAggregation("bitwise_or_agg", BIGINT, 1),
                // checksum takes nulls, so on the first page it is the only member of its batch that selects every position, and the whole batch adds its own inputs
                fusedAggregation("checksum", BIGINT, 1),
                // avg keeps a count and a sum and follows a one-state member, so its second state's owner sits past its member index
                fusedAggregation("avg", REAL, 6),
                // each avg costs the parse nodes of two states, so after checksum four fill the node budget, and a fifth starts a batch
                fusedAggregation("avg", REAL, 6),
                fusedAggregation("avg", REAL, 6),
                fusedAggregation("avg", REAL, 6),
                fusedAggregation("avg", REAL, 6),
                LONG_MIN.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty()),
                fusedAggregation("max", DOUBLE, 2),
                // a varchar state is not flat, so it is updated on its own
                fusedAggregation("max", VARCHAR, 4));
        HashAggregationOperatorFactory operatorFactory = aggregationOperatorFactory(SINGLE, aggregatorFactories, 100);

        // pages over groups whose rows fit in cache, one on which every fused aggregation is masked out, then
        // pages after the rows outgrow it; on pages with nulls, every seventh bigint and real value is null, and
        // the members that skip the nulls add their own inputs; on the page without nulls, every member but the
        // filtered sum selects every position, so the batches without it run their loops over every position
        int cachedGroupCount = 1_000;
        int groupCount = 40_000;
        List<Page> input = ImmutableList.of(
                fusedAggregationPage(cachedGroupCount, cachedGroupCount, 0, true, true),
                fusedAggregationPage(700, cachedGroupCount, 1, false, true),
                fusedAggregationPage(2_000, cachedGroupCount, 2, true, false),
                // in the first batch, only the members that skip the nulls read the bigint channel, and they add their own inputs,
                // but the loop takes every member's arguments, so the batch runs its loop for encoded pages; the loop for value
                // blocks would fail its cast
                withDictionaryBigints(fusedAggregationPage(cachedGroupCount, cachedGroupCount, 5, true, true)),
                fusedAggregationPage(groupCount, groupCount, 3, true, true),
                fusedAggregationPage(1_000, groupCount, 4, true, true));
        List<Type> outputTypes = ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, BOOLEAN, BIGINT, DOUBLE, BIGINT, BIGINT, BIGINT, VARBINARY, REAL, REAL, REAL, REAL, REAL, BIGINT, DOUBLE, VARCHAR);
        MaterializedResult expected = toMaterializedResult(outputTypes, toPages(operatorFactory, createDriverContext(Integer.MAX_VALUE, false), input, true, false));

        DriverContext driverContext = createDriverContext(Integer.MAX_VALUE, true, true);
        ImmutableList.Builder<Page> output = ImmutableList.builder();
        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            operator.addInput(input.getFirst());
            InMemoryHashAggregationBuilder aggregationBuilder = (InMemoryHashAggregationBuilder) ((HashAggregationOperator) operator).getAggregationBuilder();
            // eight members fill a batch, the node budget ends the next, and count_if and bool_or, which are conditionally
            // updated, and min and max, whose states are InOut, are not fused
            assertThat(aggregationBuilder.getFusedBatches()).isEqualTo(ImmutableList.of(
                    ImmutableList.of(0, 1, 2, 5, 6, 7, 8, 9),
                    ImmutableList.of(10, 11, 12, 13, 14),
                    ImmutableList.of(15)));
            output.addAll(toPagesPartial(operator, input.subList(1, input.size()).iterator()));
            // only the pages added while the rows fit in cache are fused, and of those not the masked-out
            // one, on which no member selects every position, so no batch runs a loop; the three fused
            // pages include the dictionary-encoded one
            assertThat(aggregationBuilder.getStateRows().orElseThrow().retainedSizeInBytes()).isGreaterThan(MAX_CACHED_STATE_ROWS_BYTES);
            assertThat(aggregationBuilder.getFusedPageCount()).isEqualTo(3);
            output.addAll(finishOperator(operator));
        }
        assertPagesEqualIgnoreOrder(driverContext, output.build(), expected);

        // the session property turns fusing off
        try (Operator operator = operatorFactory.createOperator(createDriverContext(Integer.MAX_VALUE, true, false))) {
            operator.addInput(input.getFirst());
            assertThat(((InMemoryHashAggregationBuilder) ((HashAggregationOperator) operator).getAggregationBuilder()).getFusedBatches()).isEmpty();
        }
    }

    @Test
    public void testFusedAggregationUpdateReuse()
            throws Exception
    {
        FusedAggregationCompiler compiler = new FusedAggregationCompiler();
        HashAggregationOperatorFactory operatorFactory = aggregationOperatorFactory(
                SINGLE,
                BIGINT,
                ImmutableList.of(fusedAggregation("count", BIGINT, 1), fusedAggregation("sum", DOUBLE, 2)),
                100,
                compiler);

        // an operator whose pages never fuse compiles nothing: on this page the count skips the nulls, which
        // leaves the sum as the only member of the batch that selects every position
        List<Page> unfusedInput = ImmutableList.of(fusedAggregationPage(100, 100, 0, true, true));
        toPages(operatorFactory, createDriverContext(Integer.MAX_VALUE, true, true), unfusedInput, true, false);
        assertThat(compiler.getFusedUpdatesStats().getRequestCount()).isEqualTo(0);

        List<Page> input = ImmutableList.of(fusedAggregationPage(100, 100, 0, true, false));
        toPages(operatorFactory, createDriverContext(Integer.MAX_VALUE, true, true), input, true, false);
        toPages(operatorFactory, createDriverContext(Integer.MAX_VALUE, true, true), input, true, false);

        // the last operator reuses the update compiled for the one before
        assertThat(compiler.getFusedUpdatesStats().getRequestCount()).isEqualTo(2);
        assertThat(compiler.getFusedUpdatesStats().getLoadCount()).isEqualTo(1);
    }

    @Test
    public void testFusedUpdateOfOneAggregation()
            throws Exception
    {
        TestingAggregationFunction decimalSum = FUNCTION_RESOLUTION.getAggregateFunction("sum", fromTypes(LONG_DECIMAL));
        AggregatorFactory sum = decimalSum.createAggregatorFactory(SINGLE, ImmutableList.of(8), OptionalInt.empty());
        AggregatorFactory filteredSum = decimalSum.createAggregatorFactory(SINGLE, ImmutableList.of(8), OptionalInt.of(5));

        List<Page> input = ImmutableList.of(fusedAggregationPage(1_000, 100, 0, true, true), fusedAggregationPage(2_000, 1_000, 1, true, true));
        // the decimal channel has no nulls, so sum adds every position, and both pages are fused
        assertFusedUpdate(ImmutableList.of(sum), input, ImmutableList.of(0), 2);
        // min does not fuse, so the nulls of its bigint channel do not matter
        assertFusedUpdate(ImmutableList.of(singleAggregation("min", BIGINT, 1), sum), input, ImmutableList.of(1), 2);
        // the only aggregation that could be fused is not if it has a filter, or if it keeps a single field, as a count does
        assertFusedUpdate(ImmutableList.of(filteredSum), input, ImmutableList.of(), 0);
        assertFusedUpdate(ImmutableList.of(singleAggregation("min", BIGINT, 1), filteredSum), input, ImmutableList.of(), 0);
        assertFusedUpdate(
                ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()), singleAggregation("min", BIGINT, 1), singleAggregation("max", DOUBLE, 2)),
                input,
                ImmutableList.of(),
                0);
        // the only member adds its input itself if it skips positions, here for the nulls of the bigint channel, so no page is fused
        AggregatorFactory bigintSum = singleAggregation("sum", BIGINT, 1);
        assertFusedUpdate(ImmutableList.of(bigintSum), input, ImmutableList.of(0), 0);
        // fused pages and pages that the aggregation adds itself take turns
        List<Page> inputWithSomeNulls = IntStream.range(0, 6)
                .mapToObj(i -> fusedAggregationPage(1_000, 500 * (i + 1), i, true, i % 2 != 0))
                .collect(toImmutableList());
        assertFusedUpdate(ImmutableList.of(bigintSum), inputWithSomeNulls, ImmutableList.of(0), 3);
        // avg of real values keeps two fields, but in two states of one field each
        assertFusedUpdate(ImmutableList.of(singleAggregation("avg", REAL, 6)), inputWithSomeNulls, ImmutableList.of(0), 3);
        // The rows of this many groups do not fit in cache. A single aggregation still fuses its pages, unless it skips
        // positions, and two aggregations add them in strips.
        List<Page> largeInput = ImmutableList.of(fusedAggregationPage(100_000, 100_000, 0, true, true), fusedAggregationPage(1_000, 100_000, 1, true, true));
        assertThat(assertFusedUpdate(ImmutableList.of(sum), largeInput, ImmutableList.of(0), 2)).isGreaterThan(MAX_CACHED_STATE_ROWS_BYTES);
        assertThat(assertFusedUpdate(ImmutableList.of(bigintSum), largeInput, ImmutableList.of(0), 0)).isGreaterThan(MAX_CACHED_STATE_ROWS_BYTES);
        assertThat(assertFusedUpdate(ImmutableList.of(singleAggregation("min", BIGINT, 1), sum), largeInput, ImmutableList.of(1), 0)).isGreaterThan(MAX_CACHED_STATE_ROWS_BYTES);
    }

    /**
     * Returns the retained size of the flat rows.
     */
    private long assertFusedUpdate(List<AggregatorFactory> aggregatorFactories, List<Page> input, List<Integer> fusedBatch, int fusedPageCount)
            throws Exception
    {
        HashAggregationOperatorFactory operatorFactory = aggregationOperatorFactory(SINGLE, aggregatorFactories, 100);
        List<Type> outputTypes = toTypes(ImmutableList.of(BIGINT), aggregatorFactories);
        MaterializedResult expected = toMaterializedResult(outputTypes, toPages(operatorFactory, createDriverContext(Integer.MAX_VALUE, false), input, true, false));

        DriverContext driverContext = createDriverContext(Integer.MAX_VALUE, true, true);
        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            input.forEach(operator::addInput);
            InMemoryHashAggregationBuilder aggregationBuilder = (InMemoryHashAggregationBuilder) ((HashAggregationOperator) operator).getAggregationBuilder();
            assertThat(aggregationBuilder.getFusedBatches()).isEqualTo(fusedBatch.isEmpty() ? ImmutableList.of() : ImmutableList.of(fusedBatch));
            // several aggregations always share flat rows here, and a single one has them only for the fused update
            assertThat(aggregationBuilder.getStateRows().isPresent()).isEqualTo(aggregatorFactories.size() > 1 || !fusedBatch.isEmpty());
            assertThat(aggregationBuilder.getFusedPageCount()).isEqualTo(fusedPageCount);
            long stateRowsSize = aggregationBuilder.getStateRows().map(FlatStateRows::retainedSizeInBytes).orElse(0L);
            assertPagesEqualIgnoreOrder(driverContext, finishOperator(operator), expected);
            return stateRowsSize;
        }
    }

    private static AggregatorFactory singleAggregation(String name, Type argumentType, int channel)
    {
        return FUNCTION_RESOLUTION.getAggregateFunction(name, fromTypes(argumentType))
                .createAggregatorFactory(SINGLE, ImmutableList.of(channel), OptionalInt.empty());
    }

    // masked by the page mask column
    private static AggregatorFactory fusedAggregation(String name, Type argumentType, int channel)
    {
        return FUNCTION_RESOLUTION.getAggregateFunction(name, fromTypes(argumentType))
                .createAggregatorFactory(SINGLE, ImmutableList.of(channel), OptionalInt.of(7));
    }

    // key, bigint, double, boolean, varchar, filter, real, page mask, and decimal columns; without filter, neither mask column selects a position,
    // and with nulls, every seventh bigint and real value is null
    private static Page fusedAggregationPage(int positionCount, int groupCount, int seed, boolean filter, boolean nulls)
    {
        PageBuilder pageBuilder = new PageBuilder(ImmutableList.of(BIGINT, BIGINT, DOUBLE, BOOLEAN, VARCHAR, BOOLEAN, REAL, BOOLEAN, LONG_DECIMAL));
        for (int position = 0; position < positionCount; position++) {
            int row = position * 7_919 + seed;
            boolean isNull = nulls && row % 7 == 0;
            pageBuilder.declarePosition();
            BIGINT.writeLong(pageBuilder.getBlockBuilder(0), (position + seed * 997L) % groupCount);
            if (isNull) {
                pageBuilder.getBlockBuilder(1).appendNull();
            }
            else {
                BIGINT.writeLong(pageBuilder.getBlockBuilder(1), row % 1_000 - 500);
            }
            DOUBLE.writeDouble(pageBuilder.getBlockBuilder(2), (row % 997) * 0.5);
            BOOLEAN.writeBoolean(pageBuilder.getBlockBuilder(3), row % 3 == 0);
            VARCHAR.writeSlice(pageBuilder.getBlockBuilder(4), utf8Slice("value-" + row % 100));
            BOOLEAN.writeBoolean(pageBuilder.getBlockBuilder(5), filter && row % 2 == 0);
            if (isNull) {
                pageBuilder.getBlockBuilder(6).appendNull();
            }
            else {
                REAL.writeFloat(pageBuilder.getBlockBuilder(6), (row % 991) * 0.25f);
            }
            BOOLEAN.writeBoolean(pageBuilder.getBlockBuilder(7), filter);
            LONG_DECIMAL.writeObject(pageBuilder.getBlockBuilder(8), Int128.valueOf(row % 983 - 491));
        }
        return pageBuilder.build();
    }

    // a page of fusedAggregationPage with its bigint column dictionary encoded
    private static Page withDictionaryBigints(Page page)
    {
        Block[] blocks = new Block[page.getChannelCount()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = page.getBlock(channel);
        }
        blocks[1] = DictionaryBlock.create(page.getPositionCount(), page.getBlock(1), IntStream.range(0, page.getPositionCount()).toArray());
        return new Page(page.getPositionCount(), blocks);
    }

    @Test
    public void testAdaptivePartialAggregation()
    {
        List<Integer> hashChannels = Ints.asList(0);

        DataSize maxPartialMemory = DataSize.ofBytes(1);
        PartialAggregationController partialAggregationController = new PartialAggregationController(maxPartialMemory, 0.8);
        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                hashChannels,
                ImmutableList.of(),
                PARTIAL,
                ImmutableList.of(LONG_MIN.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.empty(),
                100,
                Optional.of(maxPartialMemory), // this setting makes operator to flush after each page
                hashStrategyCompiler,
                fusedAggregationCompiler,
                // 1 byte maxPartialMemory causes adaptive partial aggregation to be triggered after each page flush
                Optional.of(partialAggregationController));

        // at the start partial aggregation is enabled
        assertThat(partialAggregationController.isPartialAggregationDisabled()).isFalse();
        // First operator will trigger adaptive partial aggregation after the first page
        List<Page> operator1Input = rowPagesBuilder(BIGINT)
                .addBlocksPage(createLongsBlock(0, 1, 2, 3, 4, 5, 6, 7, 8, 8)) // first page will be hashed but the values are almost unique, so it will trigger adaptation
                .addBlocksPage(createRepeatedValuesBlock(1, 10)) // second page would be hashed to existing value 1. but if adaptive PA kicks in, the raw values will be passed on
                .build();
        List<Page> operator1Expected = rowPagesBuilder(BIGINT, BIGINT)
                .addBlocksPage(createLongsBlock(0, 1, 2, 3, 4, 5, 6, 7, 8), createLongsBlock(0, 1, 2, 3, 4, 5, 6, 7, 8)) // the last position was aggregated
                .addBlocksPage(createRepeatedValuesBlock(1, 10), createRepeatedValuesBlock(1, 10)) // we are expecting second page with raw values
                .build();
        assertOperatorEquals(operatorFactory, operator1Input, operator1Expected);

        // the first operator flush disables partial aggregation
        assertThat(partialAggregationController.isPartialAggregationDisabled()).isTrue();
        // second operator using the same factory, reuses PartialAggregationControl, so it will only produce raw pages (partial aggregation is disabled at this point)
        List<Page> operator2Input = rowPagesBuilder(BIGINT)
                .addBlocksPage(createRepeatedValuesBlock(1, 10))
                .addBlocksPage(createRepeatedValuesBlock(2, 10))
                .build();
        List<Page> operator2Expected = rowPagesBuilder(BIGINT, BIGINT)
                .addBlocksPage(createRepeatedValuesBlock(1, 10), createRepeatedValuesBlock(1, 10))
                .addBlocksPage(createRepeatedValuesBlock(2, 10), createRepeatedValuesBlock(2, 10))
                .build();
        assertOperatorEquals(operatorFactory, operator2Input, operator2Expected);

        // partial aggregation should be enabled again after enough data is processed
        for (int i = 1; i <= 4; ++i) {
            List<Page> operatorInput = rowPagesBuilder(BIGINT)
                    .addBlocksPage(createLongsBlock(0, 1, 2, 3, 4, 5, 6, 7, 8))
                    .build();
            List<Page> operatorExpected = rowPagesBuilder(BIGINT, BIGINT)
                    .addBlocksPage(createLongsBlock(0, 1, 2, 3, 4, 5, 6, 7, 8), createLongsBlock(0, 1, 2, 3, 4, 5, 6, 7, 8))
                    .build();
            assertOperatorEquals(operatorFactory, operatorInput, operatorExpected);
            if (i <= 3) {
                assertThat(partialAggregationController.isPartialAggregationDisabled()).isTrue();
            }
            else {
                assertThat(partialAggregationController.isPartialAggregationDisabled()).isFalse();
            }
        }

        // partial aggregation should still be enabled even after some late flush comes from disabled PA
        partialAggregationController.onFlush(1_000_000, 1_000_000, OptionalLong.empty());

        // partial aggregation should keep being enabled after good reduction has been observed
        List<Page> operator3Input = rowPagesBuilder(BIGINT)
                .addBlocksPage(createRepeatedValuesBlock(1, 100))
                .addBlocksPage(createRepeatedValuesBlock(2, 100))
                .build();
        List<Page> operator3Expected = rowPagesBuilder(BIGINT, BIGINT)
                .addBlocksPage(createRepeatedValuesBlock(1, 1), createRepeatedValuesBlock(1, 1))
                .addBlocksPage(createRepeatedValuesBlock(2, 1), createRepeatedValuesBlock(2, 1))
                .build();
        assertOperatorEquals(operatorFactory, operator3Input, operator3Expected);
        assertThat(partialAggregationController.isPartialAggregationDisabled()).isFalse();
    }

    @Test
    public void testAdaptivePartialAggregationTriggeredOnlyOnFlush()
    {
        PartialAggregationController partialAggregationController = new PartialAggregationController(DataSize.ofBytes(1), 0.8);
        HashAggregationOperatorFactory operatorFactory = adaptivePartialAggregationOperatorFactory(partialAggregationController);

        DriverContext driverContext = createDriverContext(1024);
        List<Page> operator1Input = rowPagesBuilder(BIGINT)
                .addSequencePage(10, 0) // first page are unique values, so it would trigger adaptation, but it won't because flush is not called
                .addBlocksPage(createRepeatedValuesBlock(1, 2)) // second page will be hashed to existing value 1
                .build();
        // the total unique ows ratio for the first operator will be 10/12 so > 0.8 (adaptive partial aggregation uniqueRowsRatioThreshold)
        List<Page> operator1Expected = rowPagesBuilder(BIGINT, BIGINT)
                .addSequencePage(10, 0, 0) // we are expecting second page to be squashed with the first
                .build();
        assertOperatorEquals(driverContext, operatorFactory, operator1Input, operator1Expected);

        // the first operator flush disables partial aggregation
        assertThat(partialAggregationController.isPartialAggregationDisabled()).isTrue();
        assertInputRowsWithPartialAggregationDisabled(driverContext, 0);

        // second operator using the same factory, reuses PartialAggregationControl, so it will only produce raw pages (partial aggregation is disabled at this point)
        List<Page> operator2Input = rowPagesBuilder(BIGINT)
                .addBlocksPage(createRepeatedValuesBlock(1, 10))
                .addBlocksPage(createRepeatedValuesBlock(2, 10))
                .build();
        List<Page> operator2Expected = rowPagesBuilder(BIGINT, BIGINT)
                .addBlocksPage(createRepeatedValuesBlock(1, 10), createRepeatedValuesBlock(1, 10))
                .addBlocksPage(createRepeatedValuesBlock(2, 10), createRepeatedValuesBlock(2, 10))
                .build();

        driverContext = createDriverContext(1024);
        assertOperatorEquals(driverContext, operatorFactory, operator2Input, operator2Expected);
        assertInputRowsWithPartialAggregationDisabled(driverContext, 20);
    }

    @Test
    public void testAdaptivePartialAggregationTriggeredOnFlushStart()
            throws Exception
    {
        // the 900 kB flush is enough to disable partial aggregation, and far short of the 30 MB that re-enables it
        PartialAggregationController partialAggregationController = new PartialAggregationController(DataSize.of(100, KILOBYTE), 0.8);
        HashAggregationOperatorFactory operatorFactory = adaptivePartialAggregationOperatorFactory(partialAggregationController);

        try (Operator operator = operatorFactory.createOperator(createDriverContext())) {
            // unique values, enough for a flush of several pages
            operator.addInput(getOnlyElement(rowPagesBuilder(BIGINT).addSequencePage(100_000, 0).build()));
            operator.finish();
            assertThat(partialAggregationController.isPartialAggregationDisabled()).isFalse();

            // the next operator takes the first page of the flush, and then blocks
            assertThat(operator.getOutput().getPositionCount()).isBetween(1, 99_999);

            // the started flush disables partial aggregation
            assertThat(partialAggregationController.isPartialAggregationDisabled()).isTrue();
        }
    }

    @Test
    public void testAdaptivePartialAggregationIgnoresInputNotFlushed()
            throws Exception
    {
        PartialAggregationController partialAggregationController = new PartialAggregationController(DataSize.ofBytes(1), 0.8);
        HashAggregationOperatorFactory operatorFactory = adaptivePartialAggregationOperatorFactory(partialAggregationController);

        // an operator that closes before it flushes, such as when a limit is reached, reports nothing
        try (Operator operator = operatorFactory.createOperator(createDriverContext())) {
            operator.addInput(getOnlyElement(rowPagesBuilder(BIGINT).addSequencePage(10, 0).build()));
        }
        assertThat(partialAggregationController.isPartialAggregationDisabled()).isFalse();

        // so the unique values of the next operator alone disable partial aggregation
        assertOperatorEquals(
                operatorFactory,
                rowPagesBuilder(BIGINT).addSequencePage(10, 0).build(),
                rowPagesBuilder(BIGINT, BIGINT).addSequencePage(10, 0, 0).build());
        assertThat(partialAggregationController.isPartialAggregationDisabled()).isTrue();
    }

    @Test
    public void testAsyncSpillBlocksAndUnblocksDriver()
            throws Exception
    {
        /*
         *  – force:  revocable bytes   > 0
         *            spiller.present  == true
         *            shouldMergeWithMemory(size) == false
         *
         *  so buildResult() will hit `blocked(spillToDisk())`
         */
        SlowSpiller spiller = new SlowSpiller();
        SlowSpillerFactory spillerFactory = new SlowSpillerFactory(spiller);

        //  tiny memory limits → convert-to-user will fail
        long memoryLimitForMerge = 8;
        long memoryLimitForMergeWithMemory = 0;

        // plenty of rows → revocable mem >
        RowPagesBuilder pages = rowPagesBuilder(BIGINT)
                .addSequencePage(5_000, 0);

        HashAggregationOperatorFactory factory =
                new HashAggregationOperatorFactory(
                        0,
                        new PlanNodeId("async"),
                        ImmutableList.of(BIGINT),
                        Ints.asList(0),
                        ImmutableList.of(),
                        SINGLE,
                        false,
                        ImmutableList.of(COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty())),
                        OptionalInt.empty(),
                        /* expectedGroups */ 1,
                        Optional.of(DataSize.of(16, MEGABYTE)),
                        OptionalInt.empty(),
                        /* spill enabled */  true,
                        succinctBytes(memoryLimitForMerge),
                        succinctBytes(memoryLimitForMergeWithMemory),
                        spillerFactory,
                        hashStrategyCompiler,
                        fusedAggregationCompiler,
                        Optional.empty(),
                        DEFAULT_GRANULARITY);

        DriverContext context = createDriverContext(memoryLimitForMerge);

        try (Operator operator = factory.createOperator(context)) {
            // feed all input
            for (Page page : pages.build()) {
                assertThat(operator.needsInput()).isTrue();
                operator.addInput(page);
            }
            operator.finish();

            // first call returns null, operator is now blocked
            assertThat(operator.getOutput()).isNull();
            ListenableFuture<Void> blocked = operator.isBlocked();
            assertThat(blocked.isDone()).isFalse();

            // unblock the spiller
            spiller.complete();

            // driver sees the unblock
            blocked.get();
            // drive operator to completion
            toPages(operator, emptyIterator());
            assertThat(operator.isFinished())
                    .as("operator must finish after async spill")
                    .isTrue();
        }
    }

    @Test
    public void testRevocableMemoryConvertedAfterAsyncSpill()
            throws Exception
    {
        long memoryLimitForMerge = DataSize.of(64, KILOBYTE).toBytes();   // force spill early
        long memoryLimitForMergeWithMemory = 0;                                     // make shouldMergeWithMemory() return false

        // plenty of rows to allocate >64 kB in the hash builder
        RowPagesBuilder pagesBuilder = rowPagesBuilder(BIGINT)
                .addSequencePage(50_000, 0);

        SlowSpiller slowSpiller = new SlowSpiller();
        SlowSpillerFactory slowSpillerFactory = new SlowSpillerFactory(slowSpiller);

        HashAggregationOperatorFactory factory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("async-spill"),
                ImmutableList.of(BIGINT),
                Ints.asList(0),
                ImmutableList.of(),
                SINGLE,
                false,
                ImmutableList.of(
                        COUNT.createAggregatorFactory(
                                SINGLE,
                                ImmutableList.of(0),
                                OptionalInt.empty())),
                OptionalInt.empty(),
                10,
                Optional.of(DataSize.of(16, MEGABYTE)),
                OptionalInt.empty(),
                /* spill enabled */ true,
                DataSize.ofBytes(memoryLimitForMerge),
                DataSize.ofBytes(memoryLimitForMergeWithMemory),
                slowSpillerFactory,
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty(),
                DEFAULT_GRANULARITY);

        DriverContext context = createDriverContext(memoryLimitForMerge);

        try (Operator operator = factory.createOperator(context)) {
            for (Page page : pagesBuilder.build()) {
                operator.addInput(page);
            }
            operator.finish();

            // first call returns null, operator is now blocked
            assertThat(operator.getOutput()).isNull();
            ListenableFuture<Void> blocked = operator.isBlocked();
            assertThat(blocked.isDone()).isFalse();

            assertThat(context.getRevocableMemoryUsage())
                    .as("revocable bytes should be > 0 while spill is running")
                    .isGreaterThan(0L);

            // complete the spill asynchronously
            slowSpiller.complete();        // finish spill
            blocked.get();                 // wait until operator is unblocked

            // advance state
            operator.getOutput();
            // revocable memory must have been cleared by updateMemory()
            long revocableAfterSpill = context.getRevocableMemoryUsage();
            assertThat(revocableAfterSpill)
                    .as("revocable bytes must be 0 right after spill completion")
                    .isZero();

            // drive operator to completion
            toPages(operator, emptyIterator());

            assertThat(operator.isFinished()).isTrue();

            // all reservations are released at the very end
            assertThat(context.getRevocableMemoryUsage()).isZero();
            assertThat(context.getMemoryUsage()).isZero();
        }
    }

    private static class SlowSpillerFactory
            implements SpillerFactory
    {
        private final SlowSpiller spiller;

        SlowSpillerFactory(SlowSpiller spiller)
        {
            this.spiller = spiller;
        }

        @Override
        public Spiller create(List<Type> t, SpillContext sc, AggregatedMemoryContext mc)
        {
            return spiller;
        }
    }

    private static class SlowSpiller
            implements Spiller
    {
        private final SettableFuture<DataSize> future = SettableFuture.create();

        @Override
        public ListenableFuture<DataSize> spill(Iterator<Page> i)
        {
            return future;
        }

        @Override
        public List<Iterator<Page>> getSpills()
        {
            return ImmutableList.of();
        }

        @Override
        public void close() {}

        void complete()
        {
            future.set(DataSize.ofBytes(0));
        }
    }

    private void assertInputRowsWithPartialAggregationDisabled(DriverContext context, long expectedRowCount)
    {
        LongCount metric = ((LongCount) getOnlyElement(context.getDriverStats().getOperatorStats()).getMetrics().getMetrics().get(INPUT_ROWS_WITH_PARTIAL_AGGREGATION_DISABLED_METRIC_NAME));
        if (metric == null) {
            assertThat(0).isEqualTo(expectedRowCount);
        }
        else {
            assertThat(metric.getTotal()).isEqualTo(expectedRowCount);
        }
    }

    private void assertOperatorEquals(OperatorFactory operatorFactory, List<Page> input, List<Page> expectedPages)
    {
        assertOperatorEquals(createDriverContext(1024), operatorFactory, input, expectedPages);
    }

    private void assertOperatorEquals(DriverContext driverContext, OperatorFactory operatorFactory, List<Page> input, List<Page> expectedPages)
    {
        MaterializedResult expected = resultBuilder(BIGINT, BIGINT)
                .pages(expectedPages)
                .build();
        OperatorAssertion.assertOperatorEquals(operatorFactory, driverContext, input, expected, false, false);
    }

    private DriverContext createDriverContext()
    {
        return createDriverContext(Integer.MAX_VALUE);
    }

    private DriverContext createDriverContext(long memoryLimit)
    {
        return createDriverContext(memoryLimit, TEST_SESSION);
    }

    private DriverContext createDriverContext(long memoryLimit, boolean flatAggregationState)
    {
        return createDriverContext(memoryLimit, flatAggregationState, true);
    }

    private DriverContext createDriverContext(long memoryLimit, boolean flatAggregationState, boolean fusedAggregationUpdate)
    {
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(FLAT_AGGREGATION_STATE_ENABLED, Boolean.toString(flatAggregationState))
                .setSystemProperty(FUSED_AGGREGATION_UPDATE_ENABLED, Boolean.toString(fusedAggregationUpdate))
                .build();
        return createDriverContext(memoryLimit, session);
    }

    private DriverContext createDriverContext(long memoryLimit, Session session)
    {
        return TestingTaskContext.builder(executor, scheduledExecutor, session)
                .setMemoryPoolSize(succinctBytes(memoryLimit))
                .build()
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    private HashAggregationOperatorFactory adaptivePartialAggregationOperatorFactory(PartialAggregationController partialAggregationController)
    {
        return new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                Ints.asList(0),
                ImmutableList.of(),
                PARTIAL,
                ImmutableList.of(LONG_MIN.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty())),
                OptionalInt.empty(),
                10,
                // the buffer never fills, so the operator flushes only when it finishes
                Optional.of(DataSize.of(16, MEGABYTE)),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.of(partialAggregationController));
    }

    private HashAggregationOperatorFactory maxByOperatorFactory(TestingAggregationFunction maxBy, Step step, List<Integer> inputChannels, int expectedGroups)
    {
        return aggregationOperatorFactory(
                step,
                ImmutableList.of(maxBy.createAggregatorFactory(step, inputChannels, OptionalInt.empty())),
                expectedGroups);
    }

    private HashAggregationOperatorFactory aggregationOperatorFactory(Step step, List<AggregatorFactory> aggregatorFactories, int expectedGroups)
    {
        return aggregationOperatorFactory(step, BIGINT, aggregatorFactories, expectedGroups, fusedAggregationCompiler);
    }

    private HashAggregationOperatorFactory aggregationOperatorFactory(Step step, Type groupByType, List<AggregatorFactory> aggregatorFactories, int expectedGroups, FusedAggregationCompiler compiler)
    {
        return new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(groupByType),
                ImmutableList.of(0),
                ImmutableList.of(),
                step,
                aggregatorFactories,
                OptionalInt.empty(),
                expectedGroups,
                Optional.empty(),
                hashStrategyCompiler,
                compiler,
                Optional.empty());
    }

    private static VariableWidthBlock varcharWithLargeBacking(String value)
    {
        Slice text = Slices.utf8Slice(value);
        Slice backing = Slices.allocate(3 * 1024 * 1024);
        backing.setBytes(0, text);
        return new VariableWidthBlock(1, backing, new int[] {0, text.length()}, Optional.empty());
    }

    private List<Page> aggregateAndAssertInputReleased(OperatorFactory operatorFactory, List<Page> input)
            throws Exception
    {
        long inputSize = input.stream()
                .mapToLong(Page::getRetainedSizeInBytes)
                .sum();
        DriverContext driverContext = createDriverContext();
        List<Page> output;
        try (Operator operator = operatorFactory.createOperator(driverContext)) {
            for (Page page : input) {
                operator.addInput(page);
            }
            assertThat(driverContext.getMemoryUsage()).isLessThan(inputSize / 4);
            output = toPages(operator, emptyIterator());
        }
        assertThat(driverContext.getMemoryUsage()).isEqualTo(0);
        return output;
    }

    private int getHashCapacity(Operator operator)
    {
        assertThat(operator instanceof HashAggregationOperator).isTrue();
        HashAggregationBuilder aggregationBuilder = ((HashAggregationOperator) operator).getAggregationBuilder();
        if (aggregationBuilder == null) {
            return 0;
        }
        assertThat(aggregationBuilder).isInstanceOf(InMemoryHashAggregationBuilder.class);
        return ((InMemoryHashAggregationBuilder) aggregationBuilder).getCapacity();
    }

    private static class FailingSpillerFactory
            implements SpillerFactory
    {
        @Override
        public Spiller create(List<Type> types, SpillContext spillContext, AggregatedMemoryContext memoryContext)
        {
            return new Spiller()
            {
                @Override
                public ListenableFuture<DataSize> spill(Iterator<Page> pageIterator)
                {
                    return immediateFailedFuture(new IOException("Failed to spill"));
                }

                @Override
                public List<Iterator<Page>> getSpills()
                {
                    return ImmutableList.of();
                }

                @Override
                public void close() {}
            };
        }
    }
}
