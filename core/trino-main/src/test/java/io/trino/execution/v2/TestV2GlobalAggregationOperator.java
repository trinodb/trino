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
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.execution.executor.scheduler.FairScheduler;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.AggregationOperator.AggregationOperatorFactory;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.TaskContext;
import io.trino.operator.aggregation.Aggregator;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.exchange.LocalExchange;
import io.trino.plugin.base.metrics.DurationTiming;
import io.trino.spi.Page;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getFutureValue;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.SplitRunner.BlockedReason.SOURCE;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingBatches.copy;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.TestingHashAggregation.hashAggregation;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.StandardErrorCode.EXCEEDED_LOCAL_MEMORY_LIMIT;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SqlDecimal.decimal;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.SystemPartitioningHandle.SINGLE_DISTRIBUTION;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2GlobalAggregationOperator
{
    private static final PlanNodeId ID = new PlanNodeId("aggregate");
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(TYPE_OPERATORS);
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, HASH_COMPILER);
    private static final DecimalType PRICE = createDecimalType(18, 2);
    private static final DecimalType TOTAL = createDecimalType(38, 2);
    // The decimal-mapped TPC-H Q06 multiplies two DECIMAL(12,2) columns.
    private static final DecimalType PRODUCT = createDecimalType(24, 4);
    private static final DecimalType REVENUE = createDecimalType(38, 4);
    private static final List<Type> INPUT = ImmutableList.of(VARCHAR, DOUBLE, PRICE, BIGINT, PRODUCT);
    private static final RowType AVERAGE_STATE = RowType.anonymous(ImmutableList.of(DOUBLE, BIGINT));
    private static final List<Type> STATES = ImmutableList.of(BIGINT, DOUBLE, VARBINARY, AVERAGE_STATE, AVERAGE_STATE, BIGINT, VARBINARY);
    private static final List<Type> OUTPUT_TYPES = ImmutableList.of(BIGINT, DOUBLE, TOTAL, DOUBLE, DOUBLE, BIGINT, REVENUE);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final TestingAggregationFunction COUNT = FUNCTIONS.getAggregateFunction("count", ImmutableList.of());
    private static final TestingAggregationFunction COUNT_VARCHAR = FUNCTIONS.getAggregateFunction("count", fromTypes(VARCHAR));
    private static final TestingAggregationFunction BIGINT_SUM = FUNCTIONS.getAggregateFunction("sum", fromTypes(BIGINT));
    private static final TestingAggregationFunction DOUBLE_SUM = FUNCTIONS.getAggregateFunction("sum", fromTypes(DOUBLE));
    private static final TestingAggregationFunction DECIMAL_SUM = FUNCTIONS.getAggregateFunction("sum", fromTypes(PRICE));
    private static final TestingAggregationFunction PRODUCT_SUM = FUNCTIONS.getAggregateFunction("sum", fromTypes(PRODUCT));
    private static final TestingAggregationFunction BIGINT_AVERAGE = FUNCTIONS.getAggregateFunction("avg", fromTypes(BIGINT));
    private static final TestingAggregationFunction DOUBLE_AVERAGE = FUNCTIONS.getAggregateFunction("avg", fromTypes(DOUBLE));
    private static final TestingAggregationFunction COUNT_COLUMN = FUNCTIONS.getAggregateFunction("count", fromTypes(DOUBLE));
    private static final TestingAggregationFunction DATE_MIN = FUNCTIONS.getAggregateFunction("min", fromTypes(DATE));
    private static final TestingAggregationFunction DATE_MAX = FUNCTIONS.getAggregateFunction("max", fromTypes(DATE));

    private final ScheduledExecutorService executor = newSingleThreadScheduledExecutor(daemonThreadsNamed("test-v2-global-aggregation-%s"));
    private final TaskContext task = V2DriverHarness.v2TaskContext(directExecutor(), executor, TEST_SESSION, DataSize.of(32, MEGABYTE));
    private int nextPipeline;

    @AfterEach
    void tearDown()
    {
        executor.shutdownNow();
        assertThat(task.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    void testTwoPartialsAndGatheredFinal()
            throws Exception
    {
        try (var scheduler = FairScheduler.newInstance(2)) {
            LocalExchange exchange = gather();
            var first = LocalExchangeEndpoints.sink(2, ID, exchange, TestV2GlobalAggregationOperator::roundTrip);
            var second = LocalExchangeEndpoints.sink(2, ID, exchange, TestV2GlobalAggregationOperator::roundTrip);
            List<Page> results = new ArrayList<>();
            var reader = submit(scheduler, LocalExchangeEndpoints.source(0, ID, exchange), factory(FINAL), collect(results));
            reader.assertBlocked(SOURCE);

            // The sum needs more precision than either input. The partials
            // also have different counts, so their averages cannot be averaged.
            var left = rowPagesBuilder(INPUT)
                    .row("A", 0.5, decimal("9000000000000000.25", PRICE), 3L, decimal("90000000000000000000.0123", PRODUCT))
                    .pageBreak()
                    .row("A", 0.75, null, 7L, null)
                    .row("A", null, null, null, null)
                    .build();
            var right = rowPagesBuilder(INPUT)
                    .row(null, null, null, null, null)
                    .row("A", 2.5, decimal("9000000000000000.25", PRICE), 26L, decimal("90000000000000000000.0002", PRODUCT))
                    .build();
            OperatorFactory partial = factory(PARTIAL);
            var writer1 = submit(scheduler, ValuesSource.createOperatorFactory(0, ID, left), partial, first);
            var writer2 = submit(scheduler, ValuesSource.createOperatorFactory(0, ID, right), partial, second);
            writer1.awaitSuccess();
            writer2.awaitSuccess();
            reader.awaitSuccess();

            assertThat(writer1.driver().getOperatorStats().get(1).getOutputPositions()).isOne();
            assertThat(writer2.driver().getOperatorStats().get(1).getOutputPositions()).isOne();
            assertThat(reader.driver().getOperatorStats().get(1).getInputPositions()).isEqualTo(2);
            var total = decimal("18000000000000000.50", TOTAL);
            var revenue = decimal("180000000000000000000.0125", REVENUE);
            assertThat(results).singleElement().satisfies(page -> assertPageEquals(OUTPUT_TYPES, page, rowPagesBuilder(OUTPUT_TYPES)
                    .row(5L, 3.75, total, 12.0, 1.25, 3L, revenue)
                    .buildPage()));
        }
    }

    private static Page roundTrip(Page page)
    {
        var serde = createTestingPagesSerdeFactory();
        Page states = serde.createDeserializer(Optional.empty()).deserialize(serde.createSerializer(Optional.empty()).serialize(page));
        assertThat(states.getChannelCount()).isEqualTo(STATES.size());
        assertThat(states.getBlock(2).getUnderlyingValueBlock()).isInstanceOf(VariableWidthBlock.class);
        assertThat(states.getBlock(3).getUnderlyingValueBlock()).isInstanceOf(RowBlock.class);
        assertThat(states.getBlock(4).getUnderlyingValueBlock()).isInstanceOf(RowBlock.class);
        Block revenue = states.getBlock(6);
        assertThat(revenue.getUnderlyingValueBlock()).isInstanceOf(VariableWidthBlock.class);
        for (int position = 0; position < states.getPositionCount(); position++) {
            if (!revenue.isNull(position)) {
                assertThat(VARBINARY.getSlice(revenue, position).length()).isEqualTo(2 * Long.BYTES);
            }
            long count = BIGINT.getLong(states.getBlock(5), position);
            double sum = count == 0 ? 0.0 : DOUBLE.getDouble(states.getBlock(1), position);
            assertThat(AVERAGE_STATE.getObjectValue(states.getBlock(4), position)).isEqualTo(ImmutableList.of(sum, count));
        }
        return states;
    }

    @Test
    void testLongDecimalOverflow()
            throws Exception
    {
        try (var scheduler = FairScheduler.newInstance(1)) {
            Page input = rowPagesBuilder(INPUT).row("A", null, null, null, decimal("50000000000000000000.0000", PRODUCT)).buildPage();
            assertThat(input.getBlock(4).getUnderlyingValueBlock()).isInstanceOf(Int128ArrayBlock.class);
            List<Page> partials = new ArrayList<>();
            submit(scheduler, ValuesSource.createOperatorFactory(0, ID, ImmutableList.of(input)), factory(PARTIAL), collect(partials)).awaitSuccess();
            Page partial = getOnlyElement(partials);
            int channel = partial.getChannelCount() - 1;
            Block state = partial.getBlock(channel);

            // Combine 100^7 copies of a real partial without materializing the
            // input rows. Each sum still fits. Two such sums reach 10^38 unscaled.
            var accumulators = PRODUCT_SUM.getFactory();
            for (int level = 0; level < 7; level++) {
                var combine = accumulators.createIntermediateAccumulator(ImmutableList.of());
                combine.addIntermediate(RunLengthEncodedBlock.create(state, 100));
                var builder = VARBINARY.createBlockBuilder(null, 1);
                combine.evaluateIntermediate(builder);
                state = builder.build();
            }
            var reference = accumulators.createIntermediateAccumulator(ImmutableList.of());
            reference.addIntermediate(state);
            reference.addIntermediate(state);
            assertTrinoExceptionThrownBy(() -> reference.evaluateFinal(REVENUE.createBlockBuilder(null, 1)))
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessage("Decimal overflow");

            Page amplified = roundTrip(partial.getColumns(IntStream.range(0, channel).toArray()).appendColumn(state));
            List<Page> results = new ArrayList<>();
            submit(scheduler, ValuesSource.createOperatorFactory(0, ID, ImmutableList.of(amplified)), factory(FINAL), collect(results)).awaitSuccess();
            var half = decimal("5000000000000000000000000000000000.0000", REVENUE);
            assertThat(REVENUE.getObjectValue(getOnlyElement(results).getBlock(channel), 0)).isEqualTo(half);

            results.clear();
            var source = ValuesSource.createOperatorFactory(0, ID, ImmutableList.of(amplified, amplified));
            var reader = submit(scheduler, source, factory(FINAL), collect(results));
            assertTrinoExceptionThrownBy(() -> getFutureValue(reader.done()))
                    .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                    .hasMessage("Decimal overflow");
            assertThat(results).isEmpty();
            assertThat(reader.driver().getMemoryUsage()).isZero();
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testDateExtrema(boolean grouped, boolean cancel)
            throws Exception
    {
        // The minimum and maximum come from different partials, in opposite
        // orders for the two groups. Neither comes from the last partial.
        List<Page> inputs = rowPagesBuilder(VARCHAR, DATE)
                .row("A", -101).row("B", 80).row("A", 4).row("B", 8).row(null, null)
                .pageBreak()
                .row("B", -70).row("A", 95).row("B", 3).row("A", -10)
                .pageBreak()
                .row("A", null).row("B", null).row(null, null)
                .pageBreak()
                .row("A", 1).row("B", -2)
                .build();
        List<Type> types = grouped ? ImmutableList.of(VARCHAR, DATE, DATE) : ImmutableList.of(DATE, DATE);
        List<Page> states = new ArrayList<>();
        try (var scheduler = FairScheduler.newInstance(1)) {
            var serde = createTestingPagesSerdeFactory();
            var serializer = serde.createSerializer(Optional.empty());
            var deserializer = serde.createDeserializer(Optional.empty());
            var partial = factory(PARTIAL, grouped, dateExtrema(PARTIAL, grouped));
            for (Page input : inputs) {
                List<Page> output = new ArrayList<>();
                var source = ValuesSource.createOperatorFactory(0, ID, ImmutableList.of(grouped ? input : input.getColumns(1)));
                submit(scheduler, source, partial, collect(output)).awaitSuccess();
                Page page = getOnlyElement(output);
                Page state = deserializer.deserialize(serializer.serialize(page));
                assertPageEquals(types, state, page);
                for (int channel = grouped ? 1 : 0; channel < state.getChannelCount(); channel++) {
                    assertThat(state.getBlock(channel).getUnderlyingValueBlock()).isInstanceOf(IntArrayBlock.class);
                }
                states.add(state);
            }
            // A partial with no non-null dates contributes nothing to either extreme.
            Page allNull = states.get(2);
            for (int channel = grouped ? 1 : 0; channel < allNull.getChannelCount(); channel++) {
                for (int position = 0; position < allNull.getPositionCount(); position++) {
                    assertThat(allNull.getBlock(channel).isNull(position)).isTrue();
                }
            }
        }

        List<Page> results = runWithBlockedOutput(FINAL, grouped, dateExtrema(FINAL, grouped), states, cancel);
        if (!cancel) {
            var expected = rowPagesBuilder(types);
            if (grouped) {
                expected.row("A", -101, 95).row("B", -70, 80).row(null, null, null);
            }
            else {
                expected.row(-101, 95);
            }
            assertEqualsIgnoreOrder(
                    toMaterializedResult(types, results).getMaterializedRows(),
                    toMaterializedResult(types, expected.build()).getMaterializedRows());
        }
    }

    @Test
    void testEmptyDateExtrema()
            throws Exception
    {
        try (var scheduler = FairScheduler.newInstance(1)) {
            for (Step step : ImmutableList.of(PARTIAL, FINAL)) {
                List<Page> results = new ArrayList<>();
                var global = factory(step, false, dateExtrema(step, false));
                submit(scheduler, ValuesSource.createOperatorFactory(0, ID, ImmutableList.of()), global, collect(results)).awaitSuccess();
                var expected = rowPagesBuilder(DATE, DATE).row(null, null);
                assertPageEquals(expected.getTypes(), getOnlyElement(results), expected.buildPage());
            }
        }
    }

    private static List<AggregatorFactory> dateExtrema(Step step, boolean grouped)
    {
        int offset = grouped ? 1 : 0;
        return ImmutableList.of(
                DATE_MIN.createAggregatorFactory(step, ImmutableList.of(offset), OptionalInt.empty()),
                DATE_MAX.createAggregatorFactory(step, ImmutableList.of(step == PARTIAL ? offset : offset + 1), OptionalInt.empty()));
    }

    @Test
    void testEmptyInput()
            throws Exception
    {
        try (var scheduler = FairScheduler.newInstance(1)) {
            for (Step step : ImmutableList.of(PARTIAL, FINAL)) {
                List<Page> results = new ArrayList<>();
                submit(scheduler, ValuesSource.createOperatorFactory(0, ID, ImmutableList.of()), factory(step), collect(results)).awaitSuccess();
                assertThat(results).singleElement().satisfies(page -> {
                    if (step == PARTIAL) {
                        var emptyAverage = ImmutableList.of(0.0, 0L);
                        assertPageEquals(STATES, page, rowPagesBuilder(STATES).row(0L, null, null, emptyAverage, emptyAverage, 0L, null).buildPage());
                    }
                    else {
                        assertPageEquals(OUTPUT_TYPES, page, rowPagesBuilder(OUTPUT_TYPES).row(0L, null, null, null, null, 0L, null).buildPage());
                    }
                });
            }
        }
    }

    @Test
    void testAllNullGlobalInput()
            throws Exception
    {
        try (var scheduler = FairScheduler.newInstance(1)) {
            List<Page> input = rowPagesBuilder(INPUT).row(null, null, null, null, null).build();
            List<Page> partials = new ArrayList<>();
            submit(scheduler, ValuesSource.createOperatorFactory(0, ID, input), factory(PARTIAL), collect(partials)).awaitSuccess();
            List<Page> results = new ArrayList<>();
            var source = ValuesSource.createOperatorFactory(0, ID, ImmutableList.of(roundTrip(partials.getFirst())));
            submit(scheduler, source, factory(FINAL), collect(results)).awaitSuccess();
            assertThat(results).singleElement().satisfies(page -> assertPageEquals(OUTPUT_TYPES, page, rowPagesBuilder(OUTPUT_TYPES)
                    .row(1L, null, null, null, null, 0L, null)
                    .buildPage()));
        }
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testBlockedPartialOutput(boolean grouped, boolean cancel)
            throws Exception
    {
        List<Page> input = rowPagesBuilder(INPUT).row("A", 1.0, decimal("3.14", PRICE), 11L, decimal("12345678901234567890.0001", PRODUCT)).build();
        runWithBlockedOutput(PARTIAL, grouped, aggregations(PARTIAL, grouped), input, cancel);
    }

    private List<Page> runWithBlockedOutput(Step step, boolean grouped, List<AggregatorFactory> functions, List<Page> input, boolean cancel)
            throws Exception
    {
        try (var scheduler = FairScheduler.newInstance(1)) {
            var credit = SettableFuture.<Void>create();
            var retained = new AtomicLong();
            List<Page> published = new ArrayList<>();
            var sink = new EndpointFactory<Sink>(2, ID, "blocked", context -> batch -> {
                Page page = requireNonNull(batch.stablePage());
                retained.set(page.getRetainedSizeInBytes());
                context.await(credit, OUTPUT);
                return published.add(page);
            });
            var writer = submit(scheduler, ValuesSource.createOperatorFactory(0, ID, input), factory(step, grouped, functions), sink);
            writer.assertBlocked(OUTPUT);
            scheduler.submit(scheduler.createGroup("peer"), 0, _ -> {
                assertThat(credit.isDone()).isFalse();
                assertThat(retained.get()).isPositive();
                assertThat(writer.driver().getV2Accounting().operators().getFirst().operatorMemory().usedBytesOpaque()).isZero();
                // The result replaces the state, so only the result waits for credit.
                // Grouped HashAggregationOperator charges in 64 KiB coarse steps.
                long expectedBytes = grouped ? roundUp64KiB(retained.get()) : retained.get();
                assertThat(writer.driver().getMemoryUsage()).isEqualTo(expectedBytes);
                assertThat(writer.driver().getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque()).isEqualTo(expectedBytes);
            }).get(10, SECONDS);
            if (cancel) {
                writer.owner().get(10, SECONDS).cancel();
                assertThatThrownBy(() -> writer.done().get(10, SECONDS)).hasCauseInstanceOf(CancellationException.class);
                assertThat(writer.driver().getMemoryUsage()).isZero();
                assertThat(credit.set(null)).isTrue();
                assertThat(published).isEmpty();
            }
            else {
                assertThat(credit.set(null)).isTrue();
                writer.awaitSuccess();
                assertThat(published).hasSize(1);
            }
            return published;
        }
    }

    private static long roundUp64KiB(long bytes)
    {
        return bytes == 0 ? 0 : ((bytes + 65_535L) & ~65_535L);
    }

    @Test
    void testGlobalResultWaitsForMemory()
            throws Exception
    {
        try (var scheduler = FairScheduler.newInstance(1)) {
            long stateBytes = stateBytes(aggregations(FINAL, false));
            var pressure = task.aggregateUserMemoryContext().newLocalMemoryContext("pressure");
            try {
                // Leave room for the accumulators, then block on the single output row.
                pressure.setBytes(task.getQueryContext().getMemoryPool().getFreeBytes() - stateBytes - 1);
                List<Page> results = new ArrayList<>();
                var reader = submit(scheduler, ValuesSource.createOperatorFactory(0, ID, ImmutableList.of()), factory(FINAL), collect(results));
                reader.assertBlocked(MEMORY);
                long waiting = reader.driver().getMemoryUsage();
                assertThat(waiting).isGreaterThan(stateBytes);
                assertThat(results).isEmpty();

                pressure.setBytes(0);
                reader.awaitSuccess();
                assertThat(results).singleElement().satisfies(page -> assertThat(waiting).isEqualTo(page.getRetainedSizeInBytes()));
            }
            finally {
                pressure.close();
            }
        }
    }

    @Test
    void testDeniedGlobalResultReservation()
    {
        task.getQueryContext().initializeMemoryLimits(false, stateBytes(aggregations(FINAL, false)));
        try (var scheduler = FairScheduler.newInstance(1)) {
            List<Page> results = new ArrayList<>();
            var reader = submit(scheduler, ValuesSource.createOperatorFactory(0, ID, ImmutableList.of()), factory(FINAL), collect(results));
            assertThatThrownBy(() -> reader.done().get(10, SECONDS)).hasCauseInstanceOf(ExceededMemoryLimitException.class);
            assertThat(results).isEmpty();
            assertThat(reader.driver().getMemoryUsage()).isZero();
        }
    }

    @Test
    void testSelectedBatchWithReusedMutableBuffersAndMasks()
    {
        // Two masked aggregates share the BIGINT value column, and MIN/MAX share
        // the DATE column. Each referenced channel must be loaded once per batch,
        // unused columns must never load, and mutating reused backing arrays after
        // emitFinal must not affect the accumulated state.
        Page template = rowPagesBuilder(BOOLEAN, BIGINT, BOOLEAN, DATE, VARCHAR)
                .row(true, 999L, true, 9999, "excluded_0")
                .row(true, 6L, true, 100, "a")
                .row(false, 12L, true, 50, null)
                .row(null, 90L, null, 200, "b")
                .row(true, 999L, true, -9999, "excluded_4")
                .row(false, 20L, true, null, "c")
                .row(true, null, true, 75, "d")
                .buildPage();
        var selected = positionsList(new int[] {0, 1, 2, 3, 5, 6}, 1, 5);
        var sumMask = ((BitArrayBlock) template.getBlock(0)).getRawValues();
        var values = ((LongArrayBlock) template.getBlock(1)).getRawValues();
        var avgMask = ((BitArrayBlock) template.getBlock(2)).getRawValues();
        var dates = ((IntArrayBlock) template.getBlock(3)).getRawValues();
        var text = ((VariableWidthBlock) template.getBlock(4)).getRawSlice();
        // Null mask at position 3 must exclude row 3 even if its value bit is set.
        Bitmap.set(sumMask, 0, 3);
        Bitmap.set(avgMask, 0, 3);

        Batch.Column unused = _ -> {
            throw new AssertionError("Loaded unused column");
        };
        AtomicInteger valueLoads = new AtomicInteger();
        AtomicInteger dateLoads = new AtomicInteger();

        // Channel layout in batch: 0=unused, 1=sumMask, 2=values, 3=unused, 4=avgMask, 5=dates, 6=text
        List<AggregatorFactory> partialFactories = ImmutableList.of(
                COUNT.createAggregatorFactory(PARTIAL, ImmutableList.of(), OptionalInt.empty()),
                BIGINT_SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(2), OptionalInt.of(1)),
                BIGINT_AVERAGE.createAggregatorFactory(PARTIAL, ImmutableList.of(2), OptionalInt.of(4)),
                DATE_MIN.createAggregatorFactory(PARTIAL, ImmutableList.of(5), OptionalInt.empty()),
                DATE_MAX.createAggregatorFactory(PARTIAL, ImmutableList.of(5), OptionalInt.empty()),
                COUNT_VARCHAR.createAggregatorFactory(PARTIAL, ImmutableList.of(6), OptionalInt.empty()));
        OperatorFactory partial = GlobalAggregationOperator.createOperatorFactory(1, ID, partialFactories, false);

        List<Page> partials = new ArrayList<>();
        DriverContext driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        // Place a LimitOperator(1) downstream to confirm inputDemand returns Long.MAX_VALUE.
        var source = new EndpointFactory<Source>(0, new PlanNodeId("scan"), "scan", _ -> output -> {
            assertThat(output.demand()).isEqualTo(Long.MAX_VALUE);
            assertThat(output.emit(batchOf(7, unused, unused, unused, unused, unused, unused, unused).select(positionsRange(0, 0)))).isTrue();
            for (int batch = 0; batch < 2; batch++) {
                if (batch == 1) {
                    values[1] = 18;
                    values[2] = 24;
                    dates[1] = 250;
                    dates[2] = 10;
                    Bitmap.clear(sumMask, 0, 1);
                    Bitmap.set(sumMask, 0, 2);
                    Bitmap.clear(avgMask, 0, 2);
                    Bitmap.clear(avgMask, 0, 5);
                }
                Batch input = batchOf(7,
                        unused,
                        positions -> positions.select(template.getBlock(0)),
                        positions -> {
                            valueLoads.incrementAndGet();
                            return positions.select(template.getBlock(1));
                        },
                        unused,
                        positions -> positions.select(template.getBlock(2)),
                        positions -> {
                            dateLoads.incrementAndGet();
                            return positions.select(template.getBlock(3));
                        },
                        positions -> positions.select(template.getBlock(4)));
                assertThat(output.emitFinal(input.select(selected))).isTrue();
            }
            // Corrupt all reused buffers after emitting to confirm no retained references.
            values[1] = 777;
            values[2] = 888;
            dates[1] = -5000;
            dates[2] = 5000;
            sumMask[0] = 0;
            avgMask[0] = 0;
            text.fill((byte) 'Z');
        });
        var limit = new OperatorFactory(2, new PlanNodeId("limit"), LimitOperator.class.getSimpleName(), _ -> new LimitOperator(1));
        var sink = new EndpointFactory<Sink>(3, new PlanNodeId("sink"), "sink", _ -> batch -> partials.add(copy(batch)));
        try (source; sink) {
            Driver.run(driver, new DirectControl(), source, ImmutableList.of(partial, limit), sink, Optional.empty(), () -> {});
        }
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(valueLoads).hasValue(2);
        assertThat(dateLoads).hasValue(2);

        List<Type> stateTypes = ImmutableList.of(BIGINT, BIGINT, AVERAGE_STATE, DATE, DATE, BIGINT);
        var serde = createTestingPagesSerdeFactory();
        Page state = serde.createDeserializer(Optional.empty()).deserialize(serde.createSerializer(Optional.empty()).serialize(getOnlyElement(partials)));
        assertPageEquals(stateTypes, state, getOnlyElement(partials));

        List<AggregatorFactory> finalFactories = ImmutableList.of(
                COUNT.createAggregatorFactory(FINAL, ImmutableList.of(0), OptionalInt.empty()),
                BIGINT_SUM.createAggregatorFactory(FINAL, ImmutableList.of(1), OptionalInt.empty()),
                BIGINT_AVERAGE.createAggregatorFactory(FINAL, ImmutableList.of(2), OptionalInt.empty()),
                DATE_MIN.createAggregatorFactory(FINAL, ImmutableList.of(3), OptionalInt.empty()),
                DATE_MAX.createAggregatorFactory(FINAL, ImmutableList.of(4), OptionalInt.empty()),
                COUNT_VARCHAR.createAggregatorFactory(FINAL, ImmutableList.of(5), OptionalInt.empty()));
        List<Page> results = runBatch(GlobalAggregationOperator.createOperatorFactory(1, ID, finalFactories, false), ImmutableList.of(state));

        List<Type> outputTypes = ImmutableList.of(BIGINT, BIGINT, DOUBLE, DATE, DATE, BIGINT);
        Page expected = rowPagesBuilder(outputTypes).row(10L, 30L, 14.0, 10, 250, 8L).buildPage();
        assertPageEquals(outputTypes, getOnlyElement(results), expected);
    }

    @Test
    void testCountStarLoadsZeroColumns()
    {
        Batch.Column unused = _ -> {
            throw new AssertionError("COUNT(*) must not load any input column");
        };
        OperatorFactory partial = GlobalAggregationOperator.createOperatorFactory(
                1,
                ID,
                ImmutableList.of(COUNT.createAggregatorFactory(PARTIAL, ImmutableList.of(), OptionalInt.empty())),
                false);
        List<Page> results = new ArrayList<>();
        DriverContext driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        var source = new EndpointFactory<Source>(0, new PlanNodeId("scan"), "scan", _ -> output -> {
            assertThat(output.emit(batchOf(10, unused, unused).select(positionsRange(0, 0)))).isTrue();
            assertThat(output.emitFinal(batchOf(10, unused, unused).select(positionsList(new int[] {1, 4, 8}, 0, 3)))).isTrue();
            assertThat(output.emitFinal(batchOf(5, unused, unused))).isTrue();
        });
        var sink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", _ -> batch -> results.add(copy(batch)));
        try (source; sink) {
            Driver.run(driver, new DirectControl(), source, ImmutableList.of(partial), sink, Optional.empty(), () -> {});
        }
        assertThat(driver.getMemoryUsage()).isZero();
        assertPageEquals(ImmutableList.of(BIGINT), getOnlyElement(results), rowPagesBuilder(BIGINT).row(8L).buildPage());
    }

    @Test
    void testBigintSumOverflowRaisesStockErrorCode()
    {
        List<Page> bigintInput = rowPagesBuilder(BIGINT).row(Long.MAX_VALUE).pageBreak().row(1L).build();
        List<AggregatorFactory> bigintSum = ImmutableList.of(BIGINT_SUM.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()));
        assertTrinoExceptionThrownBy(() -> runStock(bigintSum, bigintInput))
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("bigint addition overflow: 9223372036854775807 + 1");
        assertTrinoExceptionThrownBy(() -> runBatch(GlobalAggregationOperator.createOperatorFactory(1, ID, bigintSum, false), bigintInput))
                .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE)
                .hasMessage("bigint addition overflow: 9223372036854775807 + 1");
    }

    @Test
    void testManyDecimalSumsChargedPerBatchAndExceedMemoryLimit()
    {
        int columns = 64;
        List<AggregatorFactory> factories = IntStream.range(0, columns)
                .mapToObj(channel -> PRODUCT_SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(channel), OptionalInt.empty()))
                .collect(toImmutableList());
        Page smallBatch = nullableDecimalPage(columns, 128);
        Page largeBatch = nullableDecimalPage(columns, 2048);

        List<Aggregator> reference = factories.stream().map(AggregatorFactory::createAggregator).collect(toImmutableList());
        long initialState = reference.stream().mapToLong(Aggregator::getEstimatedSize).sum();
        reference.forEach(aggregator -> aggregator.processPage(smallBatch));
        long afterSmall = reference.stream().mapToLong(Aggregator::getEstimatedSize).sum();
        reference.forEach(aggregator -> aggregator.processPage(largeBatch));
        long afterLarge = reference.stream().mapToLong(Aggregator::getEstimatedSize).sum();
        assertThat(afterLarge).isGreaterThan(afterSmall).isGreaterThan(initialState);

        DriverContext driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        List<Long> observedCharges = new ArrayList<>();
        List<Page> results = new ArrayList<>();
        var source = new EndpointFactory<Source>(0, new PlanNodeId("scan"), "scan", _ -> output -> {
            assertThat(output.emitFinal(fromPage(smallBatch))).isTrue();
            observedCharges.add(driver.getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
            assertThat(output.emitFinal(fromPage(largeBatch))).isTrue();
            observedCharges.add(driver.getV2Accounting().operators().get(1).operatorMemory().usedBytesOpaque());
        });
        var sink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", _ -> batch -> results.add(copy(batch)));
        try (source; sink) {
            Driver.run(driver, new DirectControl(), source, ImmutableList.of(GlobalAggregationOperator.createOperatorFactory(1, ID, factories, false)), sink, Optional.empty(), () -> {});
        }
        assertThat(observedCharges).containsExactly(afterSmall, afterLarge);
        assertThat(((DurationTiming) driver.getOperatorStats().get(1).getMetrics().getMetrics().get("Accumulator update CPU time")).getDuration()).isPositive();
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(results).hasSize(1);

        long tightLimit = afterSmall + (afterLarge - afterSmall) / 2;
        TaskContext stockTask = TestingTaskContext.builder(directExecutor(), executor, TEST_SESSION)
                .setQueryMaxMemory(DataSize.ofBytes(tightLimit))
                .setMemoryPoolSize(DataSize.ofBytes(tightLimit))
                .build();
        DriverContext stockDriver = stockTask.addPipelineContext(0, true, true, false).addDriverContext();
        assertTrinoExceptionThrownBy(() -> toPages(new AggregationOperatorFactory(1, ID, factories), stockDriver, ImmutableList.of(smallBatch, largeBatch)))
                .isInstanceOf(ExceededMemoryLimitException.class)
                .hasErrorCode(EXCEEDED_LOCAL_MEMORY_LIMIT);
        assertThat(stockTask.getMemoryReservation().toBytes()).isZero();

        TaskContext batchTask = V2DriverHarness.v2TaskContext(
                directExecutor(),
                executor,
                TEST_SESSION,
                DataSize.ofBytes(tightLimit),
                DataSize.ofBytes(tightLimit));
        DriverContext batchDriver = batchTask.addPipelineContext(0, true, true, false).addDriverContext();
        var tightSource = new EndpointFactory<Source>(0, new PlanNodeId("scan"), "scan", _ -> output -> {
            assertThat(output.emitFinal(fromPage(smallBatch))).isTrue();
            output.emitFinal(fromPage(largeBatch));
        });
        var tightSink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", _ -> _ -> true);
        try (tightSource; tightSink) {
            assertTrinoExceptionThrownBy(() -> Driver.run(
                    batchDriver,
                    new DirectControl(),
                    tightSource,
                    ImmutableList.of(GlobalAggregationOperator.createOperatorFactory(1, ID, factories, false)),
                    tightSink,
                    Optional.empty(),
                    () -> {}))
                    .isInstanceOf(ExceededMemoryLimitException.class)
                    .hasErrorCode(EXCEEDED_LOCAL_MEMORY_LIMIT);
        }
        assertThat(batchDriver.getMemoryUsage()).isZero();
        assertThat(batchTask.getMemoryReservation().toBytes()).isZero();
    }

    @Test
    void testFixedWidthExtremaDoesNotRetainBorrowedBuffers()
    {
        DecimalType shortDecimal = createDecimalType(12, 2);
        DecimalType longDecimal = createDecimalType(38, 4);
        var minInt = FUNCTIONS.getAggregateFunction("min", fromTypes(INTEGER));
        var maxShortDecimal = FUNCTIONS.getAggregateFunction("max", fromTypes(shortDecimal));
        var maxLongDecimal = FUNCTIONS.getAggregateFunction("max", fromTypes(longDecimal));
        List<Type> outputTypes = ImmutableList.of(INTEGER, shortDecimal, longDecimal);

        for (Step step : ImmutableList.of(PARTIAL, FINAL)) {
            int[] ints = {40, -7, 15};
            long[] shorts = {100L, 950L, 250L};
            long[] longs = {0L, 50000L, 0L, 999900L, 0L, 123400L};
            var intBlock = new IntArrayBlock(3, Optional.empty(), ints);
            var shortBlock = new LongArrayBlock(3, Optional.empty(), shorts);
            var longBlock = new Int128ArrayBlock(3, Optional.empty(), longs);

            var factories = ImmutableList.of(
                    minInt.createAggregatorFactory(step, ImmutableList.of(0), OptionalInt.empty()),
                    maxShortDecimal.createAggregatorFactory(step, ImmutableList.of(1), OptionalInt.empty()),
                    maxLongDecimal.createAggregatorFactory(step, ImmutableList.of(2), OptionalInt.empty()));
            var operator = GlobalAggregationOperator.createOperatorFactory(1, ID, factories, false);
            List<Page> results = new ArrayList<>();
            DriverContext driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
            var source = new EndpointFactory<Source>(0, new PlanNodeId("scan"), "scan", _ -> output -> {
                if (!output.emitFinal(batchOf(3, _ -> intBlock, _ -> shortBlock, _ -> longBlock))) {
                    return;
                }
                ints[0] = 100;
                ints[1] = 200;
                ints[2] = 300;
                shorts[0] = 1L;
                shorts[1] = 2L;
                shorts[2] = 3L;
                longs[1] = 10L;
                longs[3] = 20L;
                longs[5] = 30L;
                output.emitFinal(batchOf(3, _ -> intBlock, _ -> shortBlock, _ -> longBlock));
            });
            var sink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", _ -> batch -> results.add(copy(batch)));
            try (source; sink) {
                Driver.run(driver, new DirectControl(), source, ImmutableList.of(operator), sink, Optional.empty(), () -> {});
            }
            assertThat(driver.getMemoryUsage()).isZero();
            Page expected = rowPagesBuilder(outputTypes)
                    .row(-7, decimal("9.50", shortDecimal), decimal("99.9900", longDecimal))
                    .buildPage();
            assertPageEquals(outputTypes, getOnlyElement(results), expected);
        }
    }

    @Test
    void testGlobalMixedDistinctDoesNotRetainBorrowedBuffers()
    {
        DecimalType longDecimal = createDecimalType(38, 2);
        var countInt = FUNCTIONS.getAggregateFunction("count", fromTypes(INTEGER));
        var anyLongDecimal = FUNCTIONS.getAggregateFunction("any_value", fromTypes(longDecimal));
        var anyBigint = FUNCTIONS.getAggregateFunction("any_value", fromTypes(BIGINT));
        List<Type> outputTypes = ImmutableList.of(BIGINT, longDecimal, BIGINT);

        int[] keys = {10, 20, 30, 40};
        long[] keyValid = {0b0000_1101L};
        long[] decimals = {0L, 12345L, 0L, 67890L, 0L, 11111L, 0L, 22222L};
        long[] counts = {42L, 99L, 7L, 13L};
        long[] countMaskBits = {0b0000_0111L};
        long[] valueMaskBits = {0b0000_1000L};
        var keyBlock = new IntArrayBlock(4, Optional.of(keyValid), keys);
        var decimalBlock = new Int128ArrayBlock(4, Optional.empty(), decimals);
        var countBlock = new LongArrayBlock(4, Optional.empty(), counts);
        var countMaskBlock = new BitArrayBlock(4, Optional.empty(), countMaskBits);
        var valueMaskBlock = new BitArrayBlock(4, Optional.empty(), valueMaskBits);

        var factories = ImmutableList.of(
                countInt.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.of(3)),
                anyLongDecimal.createAggregatorFactory(PARTIAL, ImmutableList.of(1), OptionalInt.of(4)),
                anyBigint.createAggregatorFactory(PARTIAL, ImmutableList.of(2), OptionalInt.of(4)));
        var operator = GlobalAggregationOperator.createOperatorFactory(1, ID, factories, false);
        List<Page> results = new ArrayList<>();
        DriverContext driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        var source = new EndpointFactory<Source>(0, new PlanNodeId("scan"), "scan", _ -> output -> {
            if (!output.emitFinal(batchOf(4, _ -> keyBlock, _ -> decimalBlock, _ -> countBlock, _ -> countMaskBlock, _ -> valueMaskBlock))) {
                return;
            }
            keys[0] = -1;
            keyValid[0] = 0L;
            decimals[7] = 99999L;
            counts[3] = -999L;
            countMaskBits[0] = 0L;
            valueMaskBits[0] = 0L;
        });
        var sink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", _ -> batch -> results.add(copy(batch)));
        try (source; sink) {
            Driver.run(driver, new DirectControl(), source, ImmutableList.of(operator), sink, Optional.empty(), () -> {});
        }
        assertThat(driver.getMemoryUsage()).isZero();
        Page expected = rowPagesBuilder(outputTypes)
                .row(2L, decimal("222.22", longDecimal), 13L)
                .buildPage();
        assertPageEquals(outputTypes, getOnlyElement(results), expected);
    }

    private static Page nullableDecimalPage(int columns, int rows)
    {
        var value = decimal("1.2500", PRODUCT);
        var pageBuilder = rowPagesBuilder(nCopies(columns, PRODUCT));
        Object[] nonNullRow = nCopies(columns, value).toArray();
        Object[] nullRow = new Object[columns];
        for (int row = 0; row < rows; row++) {
            pageBuilder.row(row % 2 == 0 ? nonNullRow : nullRow);
        }
        return pageBuilder.buildPage();
    }

    private static final class DirectControl
            implements DriverControl
    {
        @Override
        public void checkpoint() {}

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            assertThat(future.isDone()).as("unexpected wait for %s", reason).isTrue();
            getFutureValue(future);
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            assertThat(future.isDone()).isTrue();
            getFutureValue(future);
        }
    }

    private List<Page> runBatch(OperatorFactory operator, List<Page> pages)
    {
        List<Page> results = new ArrayList<>();
        DriverContext driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        var source = new EndpointFactory<Source>(0, new PlanNodeId("scan"), "scan", _ -> output -> {
            for (Page page : pages) {
                if (!output.emitFinal(fromPage(page))) {
                    return;
                }
            }
        });
        var sink = new EndpointFactory<Sink>(2, new PlanNodeId("sink"), "sink", _ -> batch -> results.add(copy(batch)));
        try (source; sink) {
            Driver.run(driver, new DirectControl(), source, ImmutableList.of(operator), sink, Optional.empty(), () -> {});
        }
        assertThat(driver.getMemoryUsage()).isZero();
        return results;
    }

    private List<Page> runStock(List<AggregatorFactory> factories, List<Page> pages)
    {
        DriverContext driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        return toPages(new AggregationOperatorFactory(1, ID, factories), driver, pages);
    }

    private static long stateBytes(List<AggregatorFactory> functions)
    {
        return functions.stream()
                .mapToLong(factory -> factory.createAggregator().getEstimatedSize())
                .sum();
    }

    private static List<AggregatorFactory> aggregations(Step step, boolean grouped)
    {
        int offset = grouped ? 1 : 0;
        return ImmutableList.of(
                COUNT.createAggregatorFactory(step, step.isInputRaw() ? ImmutableList.of() : ImmutableList.of(offset), OptionalInt.empty()),
                DOUBLE_SUM.createAggregatorFactory(step, ImmutableList.of(step.isInputRaw() ? 1 : offset + 1), OptionalInt.empty()),
                DECIMAL_SUM.createAggregatorFactory(step, ImmutableList.of(step.isInputRaw() ? 2 : offset + 2), OptionalInt.empty()),
                BIGINT_AVERAGE.createAggregatorFactory(step, ImmutableList.of(step.isInputRaw() ? 3 : offset + 3), OptionalInt.empty()),
                DOUBLE_AVERAGE.createAggregatorFactory(step, ImmutableList.of(step.isInputRaw() ? 1 : offset + 4), OptionalInt.empty()),
                COUNT_COLUMN.createAggregatorFactory(step, ImmutableList.of(step.isInputRaw() ? 1 : offset + 5), OptionalInt.empty()),
                PRODUCT_SUM.createAggregatorFactory(step, ImmutableList.of(step.isInputRaw() ? 4 : offset + 6), OptionalInt.empty()));
    }

    private static OperatorFactory factory(Step step)
    {
        List<AggregatorFactory> aggregations = aggregations(step, false);
        assertThat(aggregations.stream().map(AggregatorFactory::getOutputType).collect(toImmutableList()))
                .isEqualTo(step == PARTIAL ? STATES : OUTPUT_TYPES);
        return factory(step, false, aggregations);
    }

    private static OperatorFactory factory(Step step, boolean grouped, List<AggregatorFactory> aggregations)
    {
        if (grouped) {
            return hashAggregation(1, ID, ImmutableList.of(VARCHAR), ImmutableList.of(0), step, aggregations, 1, DataSize.of(1, MEGABYTE), HASH_STRATEGY_COMPILER);
        }
        return GlobalAggregationOperator.createOperatorFactory(1, ID, aggregations, false);
    }

    @Test
    void testDetachBorrowedInputPreservesValues()
    {
        var arrayAgg = FUNCTIONS.getAggregateFunction("array_agg", fromTypes(VARCHAR));
        var minVarchar = FUNCTIONS.getAggregateFunction("min", fromTypes(VARCHAR));
        List<AggregatorFactory> factories = ImmutableList.of(
                arrayAgg.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()),
                minVarchar.createAggregatorFactory(SINGLE, ImmutableList.of(0), OptionalInt.empty()));
        OperatorFactory factory = GlobalAggregationOperator.createOperatorFactory(1, ID, factories, true);

        byte[] backing = new byte[10];
        Slice slice = Slices.wrappedBuffer(backing);
        int[] offsets = new int[] {0, 5, 10};
        List<Page> results = new ArrayList<>();
        DriverContext driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        ExecutionContext context = V2DriverHarness.executionContext(driver, 1, ID, GlobalAggregationOperator.class.getSimpleName(), new DirectControl());
        try (GlobalAggregationOperator operator = (GlobalAggregationOperator) factory.createOperator(context)) {
            for (String[] pair : new String[][] {{"delta", "alpha"}, {"gamma", "beta!"}}) {
                System.arraycopy(pair[0].getBytes(UTF_8), 0, backing, 0, 5);
                System.arraycopy(pair[1].getBytes(UTF_8), 0, backing, 5, 5);
                Batch borrowed = Batch.source(2, 1, _ -> false, _ -> new VariableWidthBlock(2, slice, offsets, Optional.empty()));
                assertThat(operator.process(borrowed, batch -> results.add(copy(batch)))).isTrue();
                Arrays.fill(backing, (byte) 'X');
            }
            assertThat(results).isEmpty();
            operator.finish(batch -> results.add(copy(batch)));
            operator.verifyReleased();
        }
        V2DriverHarness.closeLeaseAfterRelease(context);
        assertThat(driver.getMemoryUsage()).isZero();
        List<Type> types = ImmutableList.of(new ArrayType(VARCHAR), VARCHAR);
        assertThat(toMaterializedResult(types, results).getMaterializedRows())
                .singleElement()
                .satisfies(row -> assertThat(row.getFields()).containsExactly(
                        ImmutableList.of("delta", "alpha", "gamma", "beta!"),
                        "alpha"));
    }

    private LocalExchange gather()
    {
        return new LocalExchange(
                new PartitionFunctionProvider(HASH_COMPILER, _ -> {
                    throw new AssertionError("Unexpected connector partitioning");
                }),
                TEST_SESSION,
                2,
                SINGLE_DISTRIBUTION,
                OptionalInt.empty(),
                ImmutableList.of(),
                ImmutableList.of(),
                DataSize.of(1, MEGABYTE),
                task.aggregateUserMemoryContext(),
                HASH_COMPILER,
                DataSize.of(32, MEGABYTE),
                () -> task.getMemoryReservation().toBytes());
    }

    private static EndpointFactory<Sink> collect(List<Page> results)
    {
        return new EndpointFactory<>(2, ID, "collect", _ -> collectPages(results));
    }

    private TestingExchangeDriver submit(FairScheduler scheduler, EndpointFactory<Source> source, OperatorFactory operator, EndpointFactory<Sink> sink)
    {
        var driver = task.addPipelineContext(nextPipeline++, true, true, false).addDriverContext();
        return TestingExchangeDriver.submit(scheduler, driver, source, ImmutableList.of(operator), sink, () -> {
            source.close();
            sink.close();
        });
    }
}
