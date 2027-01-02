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
import com.google.common.primitives.Ints;
import io.airlift.units.DataSize;
import io.trino.jmh.Benchmarks;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.window.AggregationWindowFunctionSupplier;
import io.trino.operator.window.FrameInfo;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.SortOrder;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.PlannerContext;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.FrameExclusion;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.TestingTaskContext;
import io.trino.type.BlockTypeOperators;
import io.trino.type.IntervalDayTimeType;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkState;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.operator.BenchmarkWindowOperator.Context.ROWS_PER_PAGE;
import static io.trino.operator.BenchmarkWindowOperator.Context.TOTAL_PAGES;
import static io.trino.operator.TestWindowOperator.ROW_NUMBER;
import static io.trino.operator.TestWindowOperator.createFactoryUnbounded;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.LocalExecutionPlanner.createWindowFunctionDefinition;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.FrameExclusion.TIES;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;
import static java.lang.Math.max;
import static java.util.Collections.shuffle;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.openjdk.jmh.annotations.Mode.AverageTime;
import static org.openjdk.jmh.annotations.Scope.Thread;

/**
 * By default, compares input that is already sorted by how much of its order the operator knows. To compare the sorts of
 * input in an unknown order, with partitions of up to all the rows, run it with:
 * <pre>
 * -p numberOfPreGroupedColumns=0 -p partitionsPerGroup=10 -p rowsPerPartition=10,100,10000,1400000
 * -p shuffledInput=true,false -p function=ROW_NUMBER,RUNNING_SUM
 * </pre>
 */
@State(Thread)
@OutputTimeUnit(MILLISECONDS)
@BenchmarkMode(AverageTime)
@Fork(3)
@Warmup(iterations = 5)
@Measurement(iterations = 10, time = 2, timeUnit = SECONDS)
public class BenchmarkWindowOperator
{
    public enum Function
    {
        ROW_NUMBER,
        // sum over the default frame
        RUNNING_SUM,
        // shrinking frame ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING, exercising frame-start sliding
        SLIDING_SUM,
        SLIDING_AVG,
        SLIDING_COUNT,
        SLIDING_ANY_VALUE,
        SLIDING_DECIMAL_SUM,
        SLIDING_DECIMAL_AVG,
        SLIDING_INTERVAL_SUM,
        SLIDING_INTERVAL_AVG,
        // small 11-row frame ROWS BETWEEN 5 PRECEDING AND 5 FOLLOWING EXCLUDE CURRENT ROW
        EXCLUDE_CURRENT_ROW_SUM,
        // full partition frame RANGE BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING EXCLUDE TIES over 2 peer groups
        EXCLUDE_TIES_AVG,
    }

    @State(Thread)
    public static class Context
    {
        public static final int NUMBER_OF_GROUP_COLUMNS = 2;
        public static final int TOTAL_PAGES = 140;
        public static final int ROWS_PER_PAGE = 10000;
        private static final List<Integer> PARTITION_CHANNELS = Ints.asList(0, 1);
        private static final DecimalType LONG_DECIMAL_TYPE = createDecimalType(38, 2);
        private static final IntervalDayTimeType SHORT_INTERVAL_TYPE = createIntervalDayTimeType(DAY, SECOND, 9, 6);

        @Param({"10", "20", "100"})
        public int rowsPerPartition;

        @Param({"0", "1", "2", "3"})
        public int numberOfPreGroupedColumns;

        @Param({"10", "50", "100"})
        public int partitionsPerGroup;

        // applies only without pre-grouped columns
        @Param({"true", "false"})
        public boolean flatSortBufferEnabled = true;

        // possible only without pre-grouped columns
        @Param("false")
        public boolean shuffledInput;

        @Param("false")
        public boolean nullable;

        private int pageCount = TOTAL_PAGES;

        @Param("ROW_NUMBER")
        public Function function = Function.ROW_NUMBER;

        private ExecutorService executor;
        private ScheduledExecutorService scheduledExecutor;
        private OperatorFactory operatorFactory;

        private List<Page> pages;

        @Setup
        public void setup()
        {
            executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
            scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));

            createOperatorFactoryAndGenerateTestData(numberOfPreGroupedColumns);
        }

        @TearDown
        public void cleanup()
        {
            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }

        private void createOperatorFactoryAndGenerateTestData(int numberOfPreGroupedColumns)
        {
            checkState(!shuffledInput || numberOfPreGroupedColumns == 0, "Shuffled input cannot be pre-grouped");
            List<Type> sourceTypes = sourceTypes();
            pages = generateTestData(sourceTypes);
            List<WindowFunctionDefinition> windowFunctions = createWindowFunctions(sourceTypes);

            List<Integer> preGroupedChannels;
            int preSortedChannelPrefix;
            if (numberOfPreGroupedColumns == 0) {
                // Ungrouped
                preGroupedChannels = Ints.asList();
                preSortedChannelPrefix = 0;
            }
            else if (numberOfPreGroupedColumns < NUMBER_OF_GROUP_COLUMNS) {
                // Partially grouped
                preGroupedChannels = Ints.asList(1);
                preSortedChannelPrefix = 0;
            }
            else {
                // Fully grouped and (potentially) sorted
                preGroupedChannels = PARTITION_CHANNELS;
                preSortedChannelPrefix = numberOfPreGroupedColumns - NUMBER_OF_GROUP_COLUMNS;
            }

            operatorFactory = createFactoryUnbounded(
                    sourceTypes,
                    Ints.asList(0, 1, 2, 3),
                    windowFunctions,
                    PARTITION_CHANNELS,
                    preGroupedChannels,
                    Ints.asList(3),
                    ImmutableList.of(SortOrder.ASC_NULLS_LAST),
                    preSortedChannelPrefix,
                    new DummySpillerFactory(),
                    false,
                    flatSortBufferEnabled);
        }

        private Type valueType()
        {
            return switch (function) {
                case SLIDING_DECIMAL_SUM, SLIDING_DECIMAL_AVG -> LONG_DECIMAL_TYPE;
                case SLIDING_INTERVAL_SUM, SLIDING_INTERVAL_AVG -> SHORT_INTERVAL_TYPE;
                case ROW_NUMBER, RUNNING_SUM, SLIDING_SUM, SLIDING_AVG, SLIDING_COUNT, SLIDING_ANY_VALUE, EXCLUDE_CURRENT_ROW_SUM, EXCLUDE_TIES_AVG -> BIGINT;
            };
        }

        private List<Type> sourceTypes()
        {
            Type valueType = valueType();
            if (function == Function.EXCLUDE_CURRENT_ROW_SUM) {
                return ImmutableList.of(BIGINT, BIGINT, valueType, BIGINT, BIGINT);
            }
            return ImmutableList.of(BIGINT, BIGINT, valueType, BIGINT);
        }

        private List<WindowFunctionDefinition> createWindowFunctions(List<Type> sourceTypes)
        {
            WindowNode.Frame shrinkingPlanFrame = new WindowNode.Frame(
                    ROWS,
                    CURRENT_ROW,
                    Optional.empty(),
                    Optional.empty(),
                    UNBOUNDED_FOLLOWING,
                    Optional.empty(),
                    Optional.empty(),
                    NO_OTHERS);
            FrameInfo shrinkingRowsFrame = new FrameInfo(
                    ROWS,
                    CURRENT_ROW,
                    Optional.empty(),
                    Optional.empty(),
                    UNBOUNDED_FOLLOWING,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    NO_OTHERS);
            return switch (function) {
                case ROW_NUMBER -> ROW_NUMBER;
                case RUNNING_SUM -> createAggregationWindowFunction(
                        "sum",
                        sourceTypes,
                        new WindowNode.Frame(
                                RANGE,
                                UNBOUNDED_PRECEDING,
                                Optional.empty(),
                                Optional.empty(),
                                CURRENT_ROW,
                                Optional.empty(),
                                Optional.empty(),
                                NO_OTHERS),
                        new FrameInfo(
                                RANGE,
                                UNBOUNDED_PRECEDING,
                                Optional.empty(),
                                Optional.empty(),
                                CURRENT_ROW,
                                Optional.empty(),
                                Optional.empty(),
                                Optional.of(3),
                                Optional.of(SortOrder.ASC_NULLS_LAST),
                                NO_OTHERS));
                case SLIDING_SUM, SLIDING_DECIMAL_SUM, SLIDING_INTERVAL_SUM -> createAggregationWindowFunction("sum", sourceTypes, shrinkingPlanFrame, shrinkingRowsFrame);
                case SLIDING_AVG, SLIDING_DECIMAL_AVG, SLIDING_INTERVAL_AVG -> createAggregationWindowFunction("avg", sourceTypes, shrinkingPlanFrame, shrinkingRowsFrame);
                case SLIDING_COUNT -> createAggregationWindowFunction("count", sourceTypes, shrinkingPlanFrame, shrinkingRowsFrame);
                case SLIDING_ANY_VALUE -> createAggregationWindowFunction("any_value", sourceTypes, shrinkingPlanFrame, shrinkingRowsFrame);
                case EXCLUDE_CURRENT_ROW_SUM -> createAggregationWindowFunction(
                        "sum",
                        sourceTypes,
                        new WindowNode.Frame(
                                ROWS,
                                PRECEDING,
                                Optional.empty(),
                                Optional.empty(),
                                FOLLOWING,
                                Optional.empty(),
                                Optional.empty(),
                                FrameExclusion.CURRENT_ROW),
                        new FrameInfo(
                                ROWS,
                                PRECEDING,
                                Optional.of(4),
                                Optional.empty(),
                                FOLLOWING,
                                Optional.of(4),
                                Optional.empty(),
                                Optional.empty(),
                                Optional.empty(),
                                FrameExclusion.CURRENT_ROW));
                case EXCLUDE_TIES_AVG -> createAggregationWindowFunction(
                        "avg",
                        sourceTypes,
                        new WindowNode.Frame(
                                RANGE,
                                UNBOUNDED_PRECEDING,
                                Optional.empty(),
                                Optional.empty(),
                                UNBOUNDED_FOLLOWING,
                                Optional.empty(),
                                Optional.empty(),
                                TIES),
                        new FrameInfo(
                                RANGE,
                                UNBOUNDED_PRECEDING,
                                Optional.empty(),
                                Optional.empty(),
                                UNBOUNDED_FOLLOWING,
                                Optional.empty(),
                                Optional.empty(),
                                Optional.of(3),
                                Optional.of(SortOrder.ASC_NULLS_LAST),
                                TIES));
            };
        }

        private static List<WindowFunctionDefinition> createAggregationWindowFunction(String name, List<Type> sourceTypes, WindowNode.Frame planFrame, FrameInfo frame)
        {
            Type valueType = sourceTypes.get(2);
            TestingFunctionResolution functionResolution = new TestingFunctionResolution();
            ResolvedFunction resolved = functionResolution.resolveFunction(name, fromTypes(valueType));
            PlannerContext plannerContext = functionResolution.getPlannerContext();
            Symbol valueSymbol = new Symbol(valueType, "value");
            WindowNode.Function windowFunction = new WindowNode.Function(
                    resolved,
                    ImmutableList.of(valueSymbol.toSymbolReference()),
                    Optional.empty(),
                    planFrame,
                    false,
                    false);
            TypeOperators typeOperators = new TypeOperators();
            return ImmutableList.of(createWindowFunctionDefinition(
                    windowFunction,
                    Optional.of(frame),
                    ImmutableMap.of(valueSymbol, 2),
                    sourceTypes,
                    plannerContext,
                    TEST_SESSION,
                    new BlockTypeOperators(typeOperators),
                    new FlatHashStrategyCompiler(typeOperators, new NullSafeHashCompiler(typeOperators)),
                    new PagesIndex.TestingFactory(false),
                    resolvedFunction -> new AggregationWindowFunctionSupplier(
                            resolvedFunction.signature(),
                            plannerContext.getFunctionManager().getAggregationImplementation(resolvedFunction),
                            resolvedFunction.functionNullability())));
        }

        private List<Page> generateTestData(List<Type> sourceTypes)
        {
            // the numbers of the rows in sorted order
            int[] rows = IntStream.range(0, pageCount * ROWS_PER_PAGE).toArray();
            if (shuffledInput) {
                shuffle(Ints.asList(rows), new Random(42));
            }

            Type valueType = sourceTypes.get(2);
            boolean twoPeerGroupsPerPartition = (function == Function.EXCLUDE_TIES_AVG);
            Block frameOffsetBlock = (sourceTypes.size() == 5) ? RunLengthEncodedBlock.create(BIGINT, 5L, ROWS_PER_PAGE) : null;

            ImmutableList.Builder<Page> pages = ImmutableList.builder();
            for (int page = 0; page < pageCount; page++) {
                BlockBuilder groupBlockBuilder = BIGINT.createFixedSizeBlockBuilder(ROWS_PER_PAGE);
                BlockBuilder partitionBlockBuilder = BIGINT.createFixedSizeBlockBuilder(ROWS_PER_PAGE);
                BlockBuilder valueBlockBuilder = valueType.createBlockBuilder(null, ROWS_PER_PAGE);
                BlockBuilder sortBlockBuilder = BIGINT.createFixedSizeBlockBuilder(ROWS_PER_PAGE);
                for (int position = 0; position < ROWS_PER_PAGE; position++) {
                    int row = rows[page * ROWS_PER_PAGE + position];
                    int partition = row / rowsPerPartition;
                    long rawValue = (row % ROWS_PER_PAGE) + 1L;
                    BIGINT.writeLong(groupBlockBuilder, partition / partitionsPerGroup);
                    BIGINT.writeLong(partitionBlockBuilder, partition);
                    if (nullable && row % 4 == 0) {
                        valueBlockBuilder.appendNull();
                    }
                    else if (valueType.equals(LONG_DECIMAL_TYPE)) {
                        writeNativeValue(LONG_DECIMAL_TYPE, valueBlockBuilder, Int128.valueOf(rawValue * 100L));
                    }
                    else {
                        valueType.writeLong(valueBlockBuilder, rawValue);
                    }
                    long sortKey = twoPeerGroupsPerPartition ? (row % rowsPerPartition) / max(1, rowsPerPartition / 2) : row;
                    BIGINT.writeLong(sortBlockBuilder, sortKey);
                }
                if (frameOffsetBlock != null) {
                    pages.add(new Page(
                            groupBlockBuilder.build(),
                            partitionBlockBuilder.build(),
                            valueBlockBuilder.build(),
                            sortBlockBuilder.build(),
                            frameOffsetBlock));
                }
                else {
                    pages.add(new Page(
                            groupBlockBuilder.build(),
                            partitionBlockBuilder.build(),
                            valueBlockBuilder.build(),
                            sortBlockBuilder.build()));
                }
            }
            return pages.build();
        }

        public TaskContext createTaskContext()
        {
            return TestingTaskContext.createTaskContext(executor, scheduledExecutor, TEST_SESSION, DataSize.of(2, GIGABYTE));
        }

        public OperatorFactory getOperatorFactory()
        {
            return operatorFactory;
        }

        public List<Page> getPages()
        {
            return pages;
        }
    }

    @Benchmark
    public List<Page> benchmark(BenchmarkWindowOperator.Context context)
    {
        DriverContext driverContext = context.createTaskContext().addPipelineContext(0, true, true, false).addDriverContext();
        Operator operator = context.getOperatorFactory().createOperator(driverContext);

        Iterator<Page> input = context.getPages().iterator();
        ImmutableList.Builder<Page> outputPages = ImmutableList.builder();

        boolean finishing = false;
        for (int loops = 0; !operator.isFinished() && loops < 1_000_000; loops++) {
            if (operator.needsInput()) {
                if (input.hasNext()) {
                    Page inputPage = input.next();
                    operator.addInput(inputPage);
                }
                else if (!finishing) {
                    operator.finish();
                    finishing = true;
                }
            }

            Page outputPage = operator.getOutput();
            if (outputPage != null) {
                outputPages.add(outputPage);
            }
        }

        return outputPages.build();
    }

    @Test
    public void verifyUnGroupedWithMultiplePartitions()
    {
        verify(10, 0, false);
    }

    @Test
    public void verifyUnGroupedWithSinglePartition()
    {
        verify(10, 0, true);
    }

    @Test
    public void verifyPartiallyGroupedWithMultiplePartitions()
    {
        verify(10, 1, false);
    }

    @Test
    public void verifyPartiallyGroupedWithSinglePartition()
    {
        verify(10, 1, true);
    }

    @Test
    public void verifyFullyGroupedWithMultiplePartitions()
    {
        verify(10, 2, false);
    }

    @Test
    public void verifyFullyGroupedWithSinglePartition()
    {
        verify(10, 2, true);
    }

    @Test
    public void verifyFullyGroupedAndFullySortedWithMultiplePartitions()
    {
        verify(10, 3, false);
    }

    @Test
    public void verifyFullyGroupedAndFullySortedWithSinglePartition()
    {
        verify(10, 3, true);
    }

    @Test
    public void verifyAllFunctions()
    {
        for (Function benchmarkFunction : Function.values()) {
            Context context = new Context();
            context.function = benchmarkFunction;
            context.pageCount = 1;
            context.nullable = true;
            context.rowsPerPartition = 100;
            context.numberOfPreGroupedColumns = 3;
            context.partitionsPerGroup = 10;
            context.setup();
            try {
                assertThat(benchmark(context).stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(ROWS_PER_PAGE);
            }
            finally {
                context.cleanup();
            }
        }
    }

    private void verify(
            int numberOfRowsPerPartition,
            int numberOfPreGroupedColumns,
            boolean useSinglePartition)
    {
        Context context = new Context();

        context.rowsPerPartition = numberOfRowsPerPartition;
        context.numberOfPreGroupedColumns = numberOfPreGroupedColumns;
        context.partitionsPerGroup = 10;

        if (useSinglePartition) {
            context.partitionsPerGroup = 1;
            context.rowsPerPartition = ROWS_PER_PAGE;
        }

        context.setup();

        assertThat(TOTAL_PAGES).isEqualTo(context.getPages().size());
        for (int i = 0; i < TOTAL_PAGES; i++) {
            assertThat(ROWS_PER_PAGE).isEqualTo(context.getPages().get(i).getPositionCount());
        }

        benchmark(context);

        context.cleanup();
    }

    static void main()
            throws RunnerException
    {
        Benchmarks.benchmark(BenchmarkWindowOperator.class).run();
    }
}
