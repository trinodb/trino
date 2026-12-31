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
import io.airlift.units.DataSize;
import io.trino.connector.TestingColumnHandle;
import io.trino.execution.v2.LifetimeScenario.Outcome;
import io.trino.metadata.Split;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.HashAggregationOperator.HashAggregationOperatorFactory;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.OperatorContext;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.operator.exchange.LocalExchange;
import io.trino.spi.Page;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.split.EmptySplit;
import io.trino.sql.planner.PartitionFunctionProvider;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.execution.SplitRunner.BlockedReason.OUTPUT;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.LifetimeScenario.Outcome.FINISH;
import static io.trino.execution.v2.TestingBatches.collectPages;
import static io.trino.execution.v2.TestingHashAggregation.hashAggregation;
import static io.trino.execution.v2.V2DriverHarness.sink;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.SqlDecimal.decimal;
import static io.trino.spi.type.VarbinaryType.VARBINARY;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.testing.TestingHandles.TEST_CATALOG_HANDLE;
import static io.trino.testing.TestingHandles.TEST_TABLE_HANDLE;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Timeout(30)
final class TestV2GroupingSets
{
    private static final PlanNodeId ID = new PlanNodeId("groups");
    private static final TypeOperators TYPES = new TypeOperators();
    private static final NullSafeHashCompiler HASH = new NullSafeHashCompiler(TYPES);
    private static final FlatHashStrategyCompiler FLAT = new FlatHashStrategyCompiler(TYPES, HASH);
    private static final FusedAggregationCompiler FUSED = new FusedAggregationCompiler();
    private static final DecimalType AMOUNT = createDecimalType(38, 2);
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final TestingAggregationFunction COUNT = FUNCTIONS.getAggregateFunction("count", ImmutableList.of());
    private static final TestingAggregationFunction SUM = FUNCTIONS.getAggregateFunction("sum", fromTypes(BIGINT));
    private static final TestingAggregationFunction AVERAGE = FUNCTIONS.getAggregateFunction("avg", fromTypes(BIGINT));
    private static final TestingAggregationFunction TOTAL = FUNCTIONS.getAggregateFunction("sum", fromTypes(AMOUNT));
    private static final RowType AVERAGE_STATE = RowType.anonymous(ImmutableList.of(DOUBLE, BIGINT));
    private static final List<Type> KEYS = ImmutableList.of(BIGINT, BIGINT, BIGINT);
    private static final List<Type> STATES = ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, AVERAGE_STATE, VARBINARY);
    private static final List<Type> RESULTS = ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT, BIGINT, DOUBLE, AMOUNT);
    private static final DataSize LIMIT = DataSize.of(16, MEGABYTE);

    // GROUPING SETS ((a), (), (b), ()). The group ID moves from input 4 to output 2.
    private static final Set<Integer> GLOBAL_IDS = ImmutableSet.of(1, 3);
    private static final OperatorFactory EXPAND = GroupIdOperator.createOperatorFactory(
            1,
            ID,
            ImmutableList.of(BIGINT, BIGINT, BIGINT, AMOUNT, BIGINT),
            ImmutableList.of(
                    ImmutableMap.of(0, 0, 2, 2, 3, 3),
                    ImmutableMap.of(2, 2, 3, 3),
                    ImmutableMap.of(1, 1, 2, 2, 3, 3),
                    ImmutableMap.of(2, 2, 3, 3)));

    private final V2DriverHarness harness = V2DriverHarness.create();

    @AfterEach
    void tearDown()
    {
        harness.close();
    }

    @ParameterizedTest
    @EnumSource(value = Step.class, names = {"PARTIAL", "INTERMEDIATE", "SINGLE"})
    void testEmptyStates(Step step)
            throws Exception
    {
        List<Page> expected = stock(step, ImmutableList.of());
        Page page = getOnlyElement(expected);
        assertThat(page.getPositionCount()).isEqualTo(2);
        for (int position = 0; position < 2; position++) {
            assertThat(page.getBlock(0).isNull(position)).isTrue();
            assertThat(page.getBlock(1).isNull(position)).isTrue();
            assertThat(BIGINT.getLong(page.getBlock(2), position)).isEqualTo(position == 0 ? 1L : 3L);
            assertThat(BIGINT.getObjectValue(page.getBlock(3), position)).isEqualTo(0L);
            assertThat(page.getBlock(4).isNull(position)).isTrue();
            if (step.isOutputPartial()) {
                assertThat(AVERAGE_STATE.getObjectValue(page.getBlock(5), position)).isEqualTo(ImmutableList.of(0.0, 0L));
            }
            else {
                assertThat(page.getBlock(5).isNull(position)).isTrue();
            }
            assertThat(page.getBlock(6).isNull(position)).isTrue();
        }

        OperatorFactory factory = withDefaults(step, LIMIT);
        List<Page> first = run(ImmutableList.of(), factory);
        List<Page> second = run(ImmutableList.of(new Page(0)), factory);
        List<Type> outputTypes = step.isOutputPartial() ? STATES : RESULTS;
        assertPagesEqual(outputTypes, first, expected);
        assertPagesEqual(outputTypes, second, expected);
        if (step.isOutputPartial()) {
            // One empty state per driver and set, one final result per set.
            assertRows(finalResults(ImmutableList.of(first, second)), stock(SINGLE, ImmutableList.of()));
        }

        var noGlobals = hashAggregation(2, ID, KEYS, keys(step), step, calls(step), 1, LIMIT, FLAT);
        assertThat(run(ImmutableList.of(), noGlobals)).isEmpty();
    }

    @Test
    void testFlushAndMixedPartials()
            throws Exception
    {
        var input = rowPagesBuilder(BIGINT, BIGINT, BIGINT, AMOUNT)
                .row(null, 5L, 7L, decimal("1.50", AMOUNT))
                .row(2L, null, null, null)
                .pageBreak()
                .row(null, 5L, -1L, decimal("2.00", AMOUNT))
                .build();
        var total = decimal("3.50", AMOUNT);
        // Real nulls from sets 0 and 2 have the same two null keys as both grand totals.
        var expected = rowPagesBuilder(RESULTS)
                .row(null, null, 0L, 2L, 6L, 3.0, total)
                .row(2L, null, 0L, 1L, null, null, null)
                .row(null, null, 1L, 3L, 6L, 3.0, total)
                .row(null, 5L, 2L, 2L, 6L, 3.0, total)
                .row(null, null, 2L, 1L, null, null, null)
                .row(null, null, 3L, 3L, 6L, 3.0, total)
                .build();
        assertRows(stock(SINGLE, run(input, EXPAND)), expected);

        var flush = withDefaults(PARTIAL, DataSize.ofBytes(1));
        List<Page> first = run(ImmutableList.of(input.getFirst()), EXPAND, flush);
        // The last expanded page filled and released the builder before finish.
        // A trailing default page would be invisible after FINAL combines the rows.
        assertThat(first).hasSize(4);
        assertThat(first.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(6);
        List<Page> second = run(ImmutableList.of(input.getLast()), EXPAND, withDefaults(PARTIAL, LIMIT));
        List<Page> empty = run(ImmutableList.of(), EXPAND, flush);
        assertRows(finalResults(ImmutableList.of(empty, first, second)), expected);
    }

    private List<Page> finalResults(List<List<Page>> partials)
            throws Exception
    {
        var exchange = new LocalExchange(
                new PartitionFunctionProvider(HASH, _ -> {
                    throw new AssertionError("Unexpected connector partitioning");
                }),
                TEST_SESSION,
                8,
                FIXED_HASH_DISTRIBUTION,
                OptionalInt.empty(),
                keys(FINAL),
                KEYS,
                LIMIT,
                harness.task().aggregateUserMemoryContext(),
                HASH,
                LIMIT,
                harness.task().getQueryContext()::getUserMemoryReservation);
        var serde = createTestingPagesSerdeFactory();
        var serializer = serde.createSerializer(Optional.empty());
        var deserializer = serde.createDeserializer(Optional.empty());
        try (var sinks = exchange.createSinkFactory()) {
            sinks.noMoreSinkFactories();
            for (List<Page> partial : partials) {
                var sink = sinks.createSink();
                for (Page page : partial) {
                    Page copy = deserializer.deserialize(serializer.serialize(page));
                    assertPageEquals(STATES, copy, page);
                    sink.addPage(copy);
                }
                sink.finish();
            }
        }

        assertThat(stock(FINAL, ImmutableList.of())).isEmpty();
        var aggregation = hashAggregation(2, ID, KEYS, keys(FINAL), FINAL, calls(FINAL), 1, LIMIT, FLAT);
        List<Page> results = new ArrayList<>();
        int idle = 0;
        try (var source = LocalExchangeEndpoints.source(0, ID, exchange)) {
            for (int partition = 0; partition < exchange.getBufferCount(); partition++) {
                List<Page> output = new ArrayList<>();
                try (var sink = sink(3, _ -> collectPages(output))) {
                    var reader = TestingExchangeDriver.submit(harness.scheduler(), harness.newDriver(), source, ImmutableList.of(aggregation), sink, () -> {});
                    reader.awaitSuccess();
                    if (reader.driver().getOperatorStats().get(1).getInputPositions() == 0) {
                        assertThat(output).isEmpty();
                        idle++;
                    }
                }
                results.addAll(output);
            }
        }
        assertThat(idle).isPositive();
        return results;
    }

    @Test
    void testInvalidDefaultOutput()
    {
        assertThatThrownBy(() -> withDefaults(FINAL, LIMIT))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Default groups require partial or single output");
        assertThatThrownBy(() -> HashAggregationOperator.createOperatorFactory(
                2, ID, KEYS, keys(PARTIAL), GLOBAL_IDS, OptionalInt.of(4), PARTIAL, calls(PARTIAL), 1, LIMIT, FLAT, FUSED, null, Optional.empty(), false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Group ID must be a BIGINT grouping key");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testEmptySplitAndNoDriver(boolean scheduleSplit)
            throws Exception
    {
        var source = TableScanBatchSource.createOperatorFactory(
                0,
                ID,
                (_, _) -> (_, _, _, _, _, _, _) -> {
                    throw new AssertionError("Opened connector for empty split");
                },
                TEST_TABLE_HANDLE,
                Optional.empty(),
                ImmutableList.of(new TestingColumnHandle("a"), new TestingColumnHandle("b"), new TestingColumnHandle("value"), new TestingColumnHandle("amount")),
                ImmutableList.of(BIGINT, BIGINT, BIGINT, AMOUNT),
                DynamicFilter.EMPTY,
                newSimpleAggregatedMemoryContext());
        List<Page> results = new ArrayList<>();
        var builder = new PipelinePlan.Builder();
        builder.add(EXPAND);
        builder.add(withDefaults(PARTIAL, LIMIT));
        var pipeline = builder.build(0, true, true, Optional.of(ID), source, sink(3, _ -> collectPages(results)), OptionalInt.empty());
        if (scheduleSplit) {
            var driver = harness.task().addPipelineContext(0, true, true, true).addDriverContext(1);
            var split = new Split(TEST_CATALOG_HANDLE, new EmptySplit(TEST_CATALOG_HANDLE));
            TestingExchangeDriver.submit(harness.scheduler(), driver, source, pipeline.operators(), pipeline.sink(), Optional.of(split), pipeline::noMoreDrivers).awaitSuccess();
            assertPagesEqual(STATES, results, stock(PARTIAL, ImmutableList.of()));
        }
        else {
            pipeline.noMoreDrivers();
            assertThat(results).isEmpty();
        }
        assertThat(pipeline.isNoMoreDrivers()).isTrue();
    }

    @ParameterizedTest
    @EnumSource(value = Outcome.class, names = {"FINISH", "STOP", "FAIL", "CANCEL_OUTPUT"})
    void testBlockedDefaultOutput(Outcome outcome)
            throws Exception
    {
        LifetimeScenario.of(harness, withDefaults(PARTIAL, LIMIT))
                .at(OUTPUT, blocked -> assertThat(blocked.driver().driver().getMemoryUsage())
                        .isEqualTo(getOnlyElement(blocked.sink().delivered()).getRetainedSizeInBytes()))
                .afterDone(blocked -> {
                    assertThat(blocked.sink().delivered()).hasSize(1);
                    assertThat(blocked.sink().finished()).isEqualTo(outcome == FINISH);
                    assertThat(blocked.sink().bytesAtClose()).isZero();
                })
                .run(outcome);
    }

    private static OperatorFactory withDefaults(Step step, DataSize limit)
    {
        return HashAggregationOperator.createOperatorFactory(2, ID, KEYS, keys(step), GLOBAL_IDS, OptionalInt.of(2), step, calls(step), 1, limit, FLAT, FUSED, null, Optional.empty(), false);
    }

    private static List<Integer> keys(Step step)
    {
        return step.isInputRaw() ? ImmutableList.of(0, 1, 4) : ImmutableList.of(0, 1, 2);
    }

    private static List<AggregatorFactory> calls(Step step)
    {
        boolean raw = step.isInputRaw();
        return ImmutableList.of(
                COUNT.createAggregatorFactory(step, raw ? ImmutableList.of() : ImmutableList.of(3), OptionalInt.empty()),
                SUM.createAggregatorFactory(step, ImmutableList.of(raw ? 2 : 4), OptionalInt.empty()),
                AVERAGE.createAggregatorFactory(step, ImmutableList.of(raw ? 2 : 5), OptionalInt.empty()),
                TOTAL.createAggregatorFactory(step, ImmutableList.of(raw ? 3 : 6), OptionalInt.empty()));
    }

    private List<Page> stock(Step step, List<Page> input)
    {
        var factory = new HashAggregationOperatorFactory(
                2,
                ID,
                KEYS,
                keys(step),
                ImmutableList.copyOf(GLOBAL_IDS),
                step,
                step.isOutputPartial() || step == SINGLE,
                calls(step),
                OptionalInt.of(2),
                1,
                Optional.of(LIMIT),
                OptionalInt.empty(),
                false,
                LIMIT,
                (_, _, _) -> {
                    throw new AssertionError("Unexpected spill");
                },
                FLAT,
                new FusedAggregationCompiler(),
                Optional.empty());
        DriverContext driver = harness.newDriver();
        List<Page> result = toPages(factory, driver, input, false);
        driver.getOperatorContexts().forEach(OperatorContext::destroy);
        return result;
    }

    private List<Page> run(List<Page> input, OperatorFactory... operators)
            throws Exception
    {
        List<Page> output = new ArrayList<>();
        harness.submit(input, ImmutableList.copyOf(operators), _ -> collectPages(output)).awaitSuccess();
        return output;
    }

    private static void assertRows(List<Page> actual, List<Page> expected)
    {
        assertEqualsIgnoreOrder(
                toMaterializedResult(RESULTS, actual).getMaterializedRows(),
                toMaterializedResult(RESULTS, expected).getMaterializedRows());
    }
}
