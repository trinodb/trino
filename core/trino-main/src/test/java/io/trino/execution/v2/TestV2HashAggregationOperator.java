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
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.ListenableFuture;
import io.airlift.units.DataSize;
import io.trino.ExceededMemoryLimitException;
import io.trino.Session;
import io.trino.execution.SplitRunner.BlockedReason;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.AggregationMetrics;
import io.trino.operator.DriverContext;
import io.trino.operator.FlatHashStrategyCompiler;
import io.trino.operator.HashAggregationOperator.HashAggregationOperatorFactory;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.UpdateMemory;
import io.trino.operator.Work;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder;
import io.trino.operator.aggregation.partial.PartialAggregationController;
import io.trino.operator.aggregation.state.FlatStateRows;
import io.trino.plugin.base.metrics.LongCount;
import io.trino.spi.Page;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.FunctionType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.sql.gen.lambda.BinaryFunctionInterface;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.type.BlockTypeOperators;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Predicate;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.util.concurrent.MoreExecutors.directExecutor;
import static io.airlift.concurrent.MoreFutures.getDone;
import static io.airlift.slice.SizeOf.sizeOfByteArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.airlift.units.DataSize.Unit.KILOBYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.RowPagesBuilder.rowPagesBuilder;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.FLAT_AGGREGATION_STATE_ENABLED;
import static io.trino.SystemSessionProperties.FUSED_AGGREGATION_UPDATE_ENABLED;
import static io.trino.block.BlockAssertions.createBooleansBlock;
import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createRepeatedValuesBlock;
import static io.trino.block.BlockAssertions.createStringSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.execution.SplitRunner.BlockedReason.MEMORY;
import static io.trino.execution.buffer.TestingPagesSerdes.createTestingPagesSerdeFactory;
import static io.trino.execution.v2.TestingBatches.batchOf;
import static io.trino.execution.v2.TestingBatches.fromPage;
import static io.trino.execution.v2.TestingHashAggregation.hashAggregation;
import static io.trino.execution.v2.V2DriverHarness.collect;
import static io.trino.execution.v2.V2DriverHarness.source;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.PageAssertions.assertPagesEqual;
import static io.trino.operator.PageAssertions.assertSameDataInOrder;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.operator.project.SelectedPositions.positionsRange;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static java.lang.Math.toIntExact;
import static java.util.Collections.nCopies;
import static java.util.Objects.requireNonNull;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestV2HashAggregationOperator
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final NullSafeHashCompiler HASH_COMPILER = new NullSafeHashCompiler(TYPE_OPERATORS);
    private static final FlatHashStrategyCompiler HASH_STRATEGY_COMPILER = new FlatHashStrategyCompiler(TYPE_OPERATORS, HASH_COMPILER);
    private static final FusedAggregationCompiler FUSED_AGGREGATION_COMPILER = new FusedAggregationCompiler();
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final TestingAggregationFunction COUNT = FUNCTIONS.getAggregateFunction("count", ImmutableList.of());
    private static final TestingAggregationFunction AVERAGE = FUNCTIONS.getAggregateFunction("avg", fromTypes(DOUBLE));
    private static final TestingAggregationFunction SUM = FUNCTIONS.getAggregateFunction("sum", fromTypes(BIGINT));
    private static final List<Type> OUTPUT_TYPES = ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT);
    private static final int SUM_COLUMNS = 65;
    private static final int MASK_POSITIONS = 16_384;
    private static final DataSize LIMIT = DataSize.of(16, MEGABYTE);
    private static final long DISTANT_KEY_STEP = 40_000;
    // the flat row of count and sum over bigint: the count's long, then the sum's long and its null flag
    private static final int COUNT_AND_SUM_ROW_BYTES = 17;
    // a fused update allocates buffers of its own on the first page it fuses, which the reports of the rows do not include
    private static final Session UNFUSED_SESSION = testSessionBuilder()
            .setSystemProperty(FUSED_AGGREGATION_UPDATE_ENABLED, "false")
            .build();
    private static final Session FLAT_STATE_OFF_SESSION = testSessionBuilder()
            .setSystemProperty(FLAT_AGGREGATION_STATE_ENABLED, "false")
            .build();
    private static final Predicate<Page> NO_OUTPUT = _ -> {
        throw new AssertionError("Unexpected output");
    };
    private static final Batch.Column UNUSED = _ -> {
        throw new AssertionError("Loaded unused payload");
    };

    private final V2DriverHarness harness = V2DriverHarness.create();
    private final List<DriverContext> drivers = new ArrayList<>();

    @AfterEach
    void tearDown()
    {
        for (DriverContext driver : drivers) {
            assertThat(driver.getMemoryUsage()).isZero();
            if (driver.getV2Accounting() != null) {
                V2DriverHarness.closeLeaseAfterRelease(driver.getV2Accounting().memoryLease());
            }
        }
        harness.close();
    }

    @Test
    void testSelectedSumWithReusedDictionary()
    {
        // The reader reuses the same dictionary object and positions for different keys.
        // A cross-page dictionary lookup would assign the second batch to the old groups.
        long[] keys = new long[150_000];
        var dictionary = new LongArrayBlock(10, Optional.empty(), keys);
        long[] values = new long[10];
        var amounts = new LongArrayBlock(10, Optional.empty(), values);
        var selected = positionsList(new int[] {0, 1, 6, 9, 7}, 1, 3);
        DriverContext driver = newDriver();
        Source reader = output -> {
            assertThat(output.emit(batchOf(10, UNUSED, UNUSED, UNUSED).select(positionsRange(0, 0)))).isTrue();
            for (int batch = 0; batch < 2; batch++) {
                keys[1] = batch == 0 ? 11 : 22;
                keys[6] = batch == 0 ? 11 : 33;
                keys[9] = 22;
                values[1] = batch == 0 ? 7 : 17;
                values[6] = batch == 0 ? 3 : 13;
                values[9] = batch == 0 ? 5 : 2;
                Batch input = batchOf(10,
                        positions -> {
                            assertThat(positions.size()).isEqualTo(3);
                            return positions.select(amounts);
                        },
                        UNUSED,
                        positions -> {
                            assertThat(positions.size()).isEqualTo(3);
                            return positions.select(dictionary);
                        });
                assertThat(output.emitFinal(input.select(selected))).isTrue();
            }
        };

        List<Page> results = new ArrayList<>();
        var sum = SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty());
        var aggregation = hashAggregation(
                1,
                new PlanNodeId("aggregate"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(2),
                PARTIAL,
                ImmutableList.of(sum),
                1,
                LIMIT,
                HASH_STRATEGY_COMPILER);
        var input = source(context -> output -> {
            try (var memory = OperatorMemory.create(context);
                    var _ = memory.charge(dictionary.getRetainedSizeInBytes() + amounts.getRetainedSizeInBytes())) {
                reader.produce(output);
            }
            assertThat(driver.getMemoryUsage()).isPositive().isLessThan(dictionary.getRetainedSizeInBytes());
        });
        try (input;
                var sink = collect(2, results)) {
            Driver.run(driver, new TestingControl(), input, ImmutableList.of(aggregation), sink, Optional.empty(), () -> {});
        }
        assertThat(driver.getMemoryUsage()).isZero();

        var expected = rowPagesBuilder(BIGINT, BIGINT).row(11L, 10L).row(22L, 24L).row(33L, 13L);
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(expected.getTypes(), page, expected.buildPage()));
        List<Page> stable = rowPagesBuilder(BIGINT, BIGINT)
                .row(11L, 7L).row(11L, 3L).row(22L, 5L)
                .pageBreak()
                .row(22L, 17L).row(33L, 13L).row(22L, 2L)
                .build();
        var single = SUM.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty());
        assertSameDataInOrder(expected.getTypes(), results, stockSingle(ImmutableList.of(BIGINT), ImmutableList.of(0), single, stable));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSelectedOrdersWithReusedMasks(boolean flush)
    {
        // Two masks share an argument. COUNT sees even the rows whose masks
        // or argument are null. The two X rows must never reach any aggregate.
        Page input = rowPagesBuilder(BOOLEAN, BIGINT, BIGINT, BOOLEAN, VARCHAR)
                .row(true, 999L, null, true, "X")
                .row(true, 6L, null, true, "O")
                .row(false, 12L, null, true, "O")
                .row(null, 90L, null, null, "O")
                .row(true, 999L, null, true, "X")
                .row(false, 20L, null, true, "P")
                .row(true, null, 8L, true, "O")
                .buildPage();
        var selected = positionsList(new int[] {0, 1, 2, 3, 5, 6}, 1, 5);
        var sumMask = ((BitArrayBlock) input.getBlock(0)).getRawValues();
        var values = ((LongArrayBlock) input.getBlock(1)).getRawValues();
        var averageMask = ((BitArrayBlock) input.getBlock(3)).getRawValues();
        var status = ((VariableWidthBlock) input.getBlock(4)).getRawSlice();
        // Null masks must exclude row 3 even if their value bit is set.
        Bitmap.set(sumMask, 0, 3);
        Bitmap.set(averageMask, 0, 3);

        var average = FUNCTIONS.getAggregateFunction("avg", fromTypes(BIGINT));
        List<Type> keys = ImmutableList.of(VARCHAR, BIGINT);
        var partial = hashAggregation(
                1,
                new PlanNodeId("orders"),
                keys,
                ImmutableList.of(4, 2),
                PARTIAL,
                ImmutableList.of(
                        COUNT.createAggregatorFactory(PARTIAL, ImmutableList.of(), OptionalInt.empty()),
                        SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(1), OptionalInt.of(0)),
                        average.createAggregatorFactory(PARTIAL, ImmutableList.of(1), OptionalInt.of(3))),
                1,
                flush ? DataSize.ofBytes(1) : LIMIT,
                HASH_STRATEGY_COMPILER);

        DriverContext driver = newDriver();
        List<Page> pages = new ArrayList<>();
        var scan = source(context -> output -> {
            try (var memory = OperatorMemory.create(context);
                    var _ = memory.charge(input.getRetainedSizeInBytes())) {
                assertThat(output.emitFinal(fromPage(input).append(UNUSED).select(selected))).isTrue();
                context.checkpoint();
                status.setByte(2, 'F');
                values[1] = 18;
                values[2] = 24;
                Bitmap.clear(sumMask, 0, 1);
                Bitmap.set(sumMask, 0, 2);
                Bitmap.clear(averageMask, 0, 2);
                Bitmap.clear(averageMask, 0, 5);
                assertThat(output.emitFinal(fromPage(input).append(UNUSED).select(selected))).isTrue();
                status.fill((byte) 'X');
                values[1] = 999;
                sumMask[0] = 0;
                averageMask[0] = 0;
            }
            assertThat(pages).hasSize(flush ? 2 : 0);
        });
        try (scan;
                var sink = collect(2, pages)) {
            Driver.run(driver, new TestingControl(), scan, ImmutableList.of(partial), sink, Optional.empty(), () -> {});
        }
        assertThat(driver.getMemoryUsage()).isZero();
        assertThat(pages).hasSize(flush ? 2 : 1);

        var state = RowType.anonymousRow(DOUBLE, BIGINT);
        assertThat(average.getIntermediateType()).isEqualTo(state);
        List<Page> states = roundTrip(ImmutableList.of(VARCHAR, BIGINT, BIGINT, BIGINT, state), pages);
        var combine = ImmutableList.of(
                COUNT.createAggregatorFactory(FINAL, ImmutableList.of(2), OptionalInt.empty()),
                SUM.createAggregatorFactory(FINAL, ImmutableList.of(3), OptionalInt.empty()),
                average.createAggregatorFactory(FINAL, ImmutableList.of(4), OptionalInt.empty()));
        // O averages [6, 12] and [18] by row. Averaging the two means gives 13.5.
        var expected = rowPagesBuilder(VARCHAR, BIGINT, BIGINT, BIGINT, DOUBLE)
                .row("O", null, 5L, 6L, 12.0)
                .row("P", null, 2L, null, 20.0)
                .row("O", 8L, 2L, null, null)
                .row("F", null, 1L, 24L, null);
        List<Page> result = aggregate(FINAL, keys, ImmutableList.of(0, 1), combine, states);
        assertThat(result).singleElement().satisfies(page -> assertPageEquals(expected.getTypes(), page, expected.buildPage()));
    }

    @Test
    void testAggregationOperatorsDoNotShareLambdaProviders()
    {
        FunctionType sumType = new FunctionType(ImmutableList.of(BIGINT, BIGINT), BIGINT);
        TestingAggregationFunction reduceAgg = FUNCTIONS.getAggregateFunction("reduce_agg", fromTypes(BIGINT, BIGINT, sumType, sumType));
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
        List<AggregatorFactory> aggregators = ImmutableList.of(new AggregatorFactory(
                reduceAgg.getFactory(),
                PARTIAL,
                reduceAgg.getIntermediateType(),
                reduceAgg.getFinalType(),
                ImmutableList.of(1, 2),
                OptionalInt.empty(),
                true,
                ImmutableList.of(providerFactory, providerFactory)));
        PlanNodeId id = new PlanNodeId("aggregate");
        List<Type> keyTypes = ImmutableList.of(BIGINT);
        List<Integer> keyChannels = ImmutableList.of(0);
        List<OperatorFactory> operators = ImmutableList.of(
                GlobalAggregationOperator.createOperatorFactory(1, id, aggregators, false),
                StreamingAggregationOperator.createOperatorFactory(1, id, keyTypes, keyChannels, aggregators, new BlockTypeOperators(TYPE_OPERATORS), false),
                hashAggregation(1, id, keyTypes, keyChannels, PARTIAL, aggregators, 1, LIMIT, HASH_STRATEGY_COMPILER));
        List<Page> input = rowPagesBuilder(BIGINT, BIGINT, BIGINT).addSequencePage(10, 0, 0, 0).build();
        assertThat(operators).allSatisfy(operator -> {
            usedProviders.clear();
            harness.run(input, operator);
            List<Supplier<Object>> firstOperatorProviders = ImmutableList.copyOf(usedProviders);
            assertThat(firstOperatorProviders).isNotEmpty();
            usedProviders.clear();
            harness.run(input, operator);

            assertThat(usedProviders)
                    .describedAs(operator.name())
                    .isNotEmpty()
                    .doesNotContainAnyElementsOf(firstOperatorProviders);
        });
    }

    private List<Page> stockSingle(List<Type> keyTypes, List<Integer> keys, AggregatorFactory sum, List<Page> input)
    {
        var factory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("stock"),
                keyTypes,
                keys,
                ImmutableList.of(),
                SINGLE,
                ImmutableList.of(sum),
                OptionalInt.empty(),
                1,
                Optional.of(DataSize.ofBytes(1)),
                HASH_STRATEGY_COMPILER,
                new FusedAggregationCompiler(),
                Optional.empty());
        return toPages(factory, newDriver(), input);
    }

    private List<Page> aggregate(Step step, List<Type> keyTypes, List<Integer> keys, List<AggregatorFactory> functions, List<Page> input)
    {
        OperatorFactory factory = hashAggregation(
                0,
                new PlanNodeId("aggregate"),
                keyTypes,
                keys,
                step,
                functions,
                1,
                DataSize.ofBytes(1),
                HASH_STRATEGY_COMPILER);
        List<Page> result = new ArrayList<>();
        try (PageOperator operator = bind(factory)) {
            DriverContext driver = drivers.getLast();
            Predicate<Page> output = page -> {
                // These small inputs each produce a single result page, which replaces the state.
                assertThat(driver.getMemoryUsage()).isEqualTo(roundUp64KiB(page.getRetainedSizeInBytes()));
                return result.add(page);
            };
            for (Page page : input) {
                assertThat(operator.process(page, step.isOutputPartial() ? output : NO_OUTPUT)).isTrue();
                if (step == PARTIAL) {
                    // The tiny limit forces a flush on every page.
                    assertThat(driver.getMemoryUsage()).isZero();
                }
            }
            operator.finish(output);
            assertThat(driver.getMemoryUsage()).isZero();
        }
        return result;
    }

    private static List<Page> roundTrip(List<Type> types, List<Page> pages)
    {
        var serde = createTestingPagesSerdeFactory();
        var serializer = serde.createSerializer(Optional.empty());
        var deserializer = serde.createDeserializer(Optional.empty());
        List<Page> copies = pages.stream()
                .map(serializer::serialize)
                .map(deserializer::deserialize)
                .collect(toImmutableList());
        assertPagesEqual(types, copies, pages);
        return copies;
    }

    @Test
    void testPartialFlushResetsGroups()
    {
        Page input = rowPagesBuilder(BIGINT, VARCHAR, BIGINT)
                .row(1L, "O", 11L)
                .row(3L, "O", 23L)
                .buildPage();
        List<Page> results = new ArrayList<>();
        try (PageOperator operator = bind(factory(PARTIAL, DataSize.ofBytes(1)))) {
            assertThat(operator.process(input, results::add)).isTrue();
            assertThat(results).hasSize(1);
            assertThat(drivers.getFirst().getMemoryUsage()).isZero();
            assertThat(operator.process(input, results::add)).isTrue();
            assertThat(results).hasSize(2);
            operator.finish(NO_OUTPUT);
        }
        for (Page result : results) {
            assertPageEquals(OUTPUT_TYPES, result, rowPagesBuilder(OUTPUT_TYPES).row("O", 2L, 34L, 4L).buildPage());
        }
        try (PageOperator operator = bind(factory(FINAL, LIMIT))) {
            results.forEach(page -> assertThat(operator.process(page, NO_OUTPUT)).isTrue());
            List<Page> output = new ArrayList<>();
            operator.finish(output::add);
            assertThat(output).singleElement().satisfies(page -> assertPageEquals(OUTPUT_TYPES, page, rowPagesBuilder(OUTPUT_TYPES).row("O", 4L, 68L, 8L).buildPage()));
        }
    }

    @Test
    void testPartialFlushDependsOnRetainedKeys()
    {
        DataSize limit = DataSize.of(1, MEGABYTE);
        var values = createRepeatedValuesBlock(1L, 4);

        // The region pins a large backing array, but the hash copies only the four keys.
        var region = createStringsBlock("A", "B", "C", "D", "x".repeat(toIntExact(limit.toBytes()))).getRegion(0, 4);
        assertThat(region.getRetainedSizeInBytes()).isGreaterThan(limit.toBytes());
        Page input = new Page(values, region, values);
        List<Page> results = new ArrayList<>();
        try (PageOperator operator = bind(factory(PARTIAL, limit))) {
            for (int i = 0; i < 16; i++) {
                assertThat(operator.process(input, results::add)).isTrue();
            }
            assertThat(results).isEmpty();
            operator.finish(results::add);
        }
        var counts = createRepeatedValuesBlock(16L, 4);
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(OUTPUT_TYPES, page, new Page(region, counts, counts, counts)));

        // A borrowed dictionary is not a cross-page cache. Its backing alone
        // must not force a partial flush.
        var dictionary = createLongSequenceBlock(0, 150_000);
        assertThat(dictionary.getRetainedSizeInBytes()).isGreaterThan(limit.toBytes());
        Page encoded = new Page(values, DictionaryBlock.create(4, dictionary, new int[] {0, 1, 2, 3}), values);
        List<Page> partials = new ArrayList<>();
        try (PageOperator operator = bind(factory(PARTIAL, limit, BIGINT))) {
            for (int i = 0; i < 16; i++) {
                assertThat(operator.process(encoded, partials::add)).isTrue();
            }
            assertThat(partials).isEmpty();
            operator.finish(partials::add);
        }
        assertThat(partials).singleElement().satisfies(page -> assertPageEquals(
                ImmutableList.of(BIGINT, BIGINT, BIGINT, BIGINT),
                page,
                new Page(createLongSequenceBlock(0, 4), counts, counts, counts)));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testIntermediateAggregation(boolean flush)
    {
        List<Page> inputs = rowPagesBuilder(VARCHAR, DOUBLE)
                .row("O", 0.5)
                .row("O", 0.75)
                .row(null, null)
                .pageBreak()
                .row("O", 2.5)
                .row(null, null)
                .row(null, null)
                .row(null, null)
                .build();
        List<Page> partials = new ArrayList<>();
        for (Page input : inputs) {
            try (PageOperator partial = bind(countAndAverage(PARTIAL, LIMIT))) {
                assertThat(partial.process(input, NO_OUTPUT)).isTrue();
                partial.finish(partials::add);
            }
        }
        assertThat(partials).hasSize(2);

        List<Type> intermediateTypes = ImmutableList.of(VARCHAR, BIGINT, AVERAGE.getIntermediateType());
        List<Page> states = new ArrayList<>();
        try (PageOperator intermediate = bind(countAndAverage(INTERMEDIATE, flush ? DataSize.ofBytes(1) : LIMIT))) {
            for (Page input : roundTrip(intermediateTypes, partials)) {
                assertThat(intermediate.process(input.getColumns(1, 0, 2), states::add)).isTrue();
                if (flush) {
                    assertThat(drivers.getLast().getMemoryUsage()).isZero();
                }
            }
            assertThat(states).hasSize(flush ? 2 : 0);
            intermediate.finish(states::add);
            assertThat(drivers.getLast().getMemoryUsage()).isZero();
        }
        assertThat(states).hasSize(flush ? 2 : 1)
                .allSatisfy(state -> assertThat(state.getPositionCount()).isEqualTo(2));

        List<Page> results = new ArrayList<>();
        try (PageOperator finalAggregation = bind(countAndAverage(FINAL, DataSize.ofBytes(1)))) {
            for (Page input : roundTrip(intermediateTypes, states)) {
                assertThat(input.getBlock(2).getUnderlyingValueBlock()).isInstanceOf(RowBlock.class);
                assertThat(finalAggregation.process(input, NO_OUTPUT)).isTrue();
            }
            finalAggregation.finish(results::add);
            assertThat(drivers.getLast().getMemoryUsage()).isZero();
        }

        // Each group has two input states. Counting states would return two for
        // both groups and averaging the partial averages would yield 1.5625.
        var expected = rowPagesBuilder(VARCHAR, BIGINT, DOUBLE)
                .row("O", 3L, 1.25)
                .row(null, 4L, null);
        assertThat(results).singleElement().satisfies(page -> assertPageEquals(expected.getTypes(), page, expected.buildPage()));
    }

    private static OperatorFactory countAndAverage(Step step, DataSize maxPartialMemory)
    {
        // A join can return the serialized count before the grouping key.
        int key = step == INTERMEDIATE ? 1 : 0;
        int count = step == INTERMEDIATE ? 0 : 1;
        return hashAggregation(
                0,
                new PlanNodeId("aggregate"),
                ImmutableList.of(VARCHAR),
                ImmutableList.of(key),
                step,
                ImmutableList.of(
                        COUNT.createAggregatorFactory(step, step.isInputRaw() ? ImmutableList.of() : ImmutableList.of(count), OptionalInt.empty()),
                        AVERAGE.createAggregatorFactory(step, ImmutableList.of(step.isInputRaw() ? 1 : 2), OptionalInt.empty())),
                1,
                maxPartialMemory,
                HASH_STRATEGY_COMPILER);
    }

    @ParameterizedTest
    @EnumSource(value = Step.class, names = {"PARTIAL", "INTERMEDIATE"})
    void testPartialRehashReleasesItsOwnReservation(Step step)
    {
        // Flat state rows leave the builder of 3,500 groups close enough below its 64 KiB step that both indexes of the
        // rehash cross it, while the larger index alone fits.
        int positions = 3_500;
        Page page = new Page(createRepeatedValuesBlock(7L, positions), createStringSequenceBlock(1000, 1000 + positions), createLongSequenceBlock(0, positions));
        if (step == INTERMEDIATE) {
            page = page.getColumns(1, 0, 2, 0);
        }
        try (PageOperator operator = bind(factory(step, LIMIT))) {
            assertThat(operator.process(page, NO_OUTPUT)).isTrue();

            // There is room for the larger index, but not both indexes.
            // Only finishing the rehash can unblock the reservation.
            var exhausted = new AtomicBoolean();
            try (var pressure = MemoryPressureFixture.on(harness.task())) {
                pressure.onReserve(memoryPool -> {
                    if (memoryPool.getFreeBytes() <= 0) {
                        exhausted.set(true);
                    }
                });
                pressure.leave(16 * 1024);
                assertThat(operator.process(page, NO_OUTPUT)).isTrue();
                assertThat(exhausted).isTrue();
                assertThat(harness.memoryPool().getFreeBytes()).isPositive();
            }
            List<Page> result = new ArrayList<>();
            operator.finish(result::add);
            assertThat(result).singleElement().satisfies(output -> assertThat(output.getPositionCount()).isEqualTo(positions));
        }
    }

    @ParameterizedTest
    @CsvSource({"FINAL, false", "FINAL, true", "SINGLE, false", "SINGLE, true"})
    void testBlockedRehash(Step step, boolean bigint)
    {
        // Fill 512 keys below the 65,536-slot rehash boundary (LongGroupByHash uses
        // 3/4 load factor = 49,152; FlatGroupByHash uses 7/8 = 57,344) so a 511-row
        // batch fits while both fullPage and shortPage trigger the same rehash, their
        // group-id work arrays differ by exactly one 64 KiB step, and both exceed the
        // 64 KiB held-scratch cap so the excess releases by the end of the page.
        int positions = bigint ? 48_640 : 56_832;
        Type keyType = bigint ? BIGINT : VARCHAR;
        Page states = new Page(
                bigint ? createDistantLongs(1000, 1000 + positions) : createStringSequenceBlock(1000, 1000 + positions),
                createRepeatedValuesBlock(1L, positions),
                createLongSequenceBlock(0, positions),
                createRepeatedValuesBlock(7L, positions));

        // Both regions retain the same backing storage and trigger the same
        // rehash. Only the number of ids in the work array differs.
        int shorter = positions - 16_384;
        RehashMemory fullPage = rehash(step, keyType, states, positions, false);
        RehashMemory shortPage = rehash(step, keyType, states, shorter, false);
        long difference = sizeOfIntArray(positions) - sizeOfIntArray(shorter);
        assertThat(difference).isEqualTo(65_536);
        assertThat(fullPage.waiting() - shortPage.waiting()).isEqualTo(difference);
        // Excess group-id scratch above the 64 KiB cap is released by the end of the page.
        assertThat(fullPage.afterPage()).isEqualTo(shortPage.afterPage());

        // Even while suspended, the hash must not bill the reader's backing again.
        Block large = bigint ? createDistantLongs(1000, 151_000) : createStringSequenceBlock(1000, 151_000);
        Page region = new Page(large.getRegion(0, positions), states.getBlock(1), states.getBlock(2), states.getBlock(3));
        assertThat(region.getRetainedSizeInBytes()).isGreaterThan(DataSize.of(1, MEGABYTE).toBytes());
        assertThat(rehash(step, keyType, region, positions, false)).isEqualTo(fullPage);

        assertThatThrownBy(() -> rehash(step, keyType, states, positions, true)).isInstanceOf(CancellationException.class);
        assertThat(drivers.getLast().getMemoryUsage()).isZero();
    }

    // Too far apart for a dense table
    private static Block createDistantLongs(int start, int end)
    {
        return new LongArrayBlock(end - start, Optional.empty(), range(start, end).mapToLong(i -> i * DISTANT_KEY_STEP).toArray());
    }

    private record RehashMemory(long waiting, long afterPage) {}

    private RehashMemory rehash(Step step, Type keyType, Page states, int positions, boolean cancel)
    {
        TestingControl control = new TestingControl();
        Page input = step.isInputRaw() ? states.getColumns(3, 0, 2) : states;
        try (PageOperator operator = bind(factory(step, LIMIT, keyType), control)) {
            // Seed the table in small batches so the held group-id high-water mark
            // stays below both shortPage and fullPage.
            for (int offset = 0; offset < input.getPositionCount(); offset += 512) {
                assertThat(operator.process(input.getRegion(offset, Math.min(512, input.getPositionCount() - offset)), NO_OUTPUT)).isTrue();
            }
            DriverContext driver = drivers.getLast();
            long before = driver.getMemoryUsage();
            assertThat(before).isPositive();

            // Leave room for the ids but not for the next table. A 511-row batch
            // fits without rehashing. Both larger batches need a larger table
            // even when every key already exists.
            int noRehashPositions = 511;
            try (var pressure = MemoryPressureFixture.leaving(harness.task(), roundUp64KiB(sizeOfIntArray(positions)) + 65_536)) {
                assertThat(operator.process(input.getRegion(0, noRehashPositions), NO_OUTPUT)).isTrue();
                control.onBlock = () -> {
                    control.blockedBytes = driver.getMemoryUsage();
                    assertThat(control.blockedBytes).isGreaterThan(before);
                    if (cancel) {
                        throw new CancellationException();
                    }
                    pressure.relieve();
                };
                assertThat(operator.process(input.getRegion(0, positions), NO_OUTPUT)).isTrue();
                assertThat(driver.getMemoryUsage()).isGreaterThan(before).isLessThan(control.blockedBytes);
            }

            RehashMemory memory = new RehashMemory(control.blockedBytes, driver.getMemoryUsage());
            List<Page> result = new ArrayList<>();
            operator.finish(result::add);
            assertThat(driver.getMemoryUsage()).isZero();
            int totalRows = result.stream().mapToInt(Page::getPositionCount).sum();
            assertThat(totalRows).isEqualTo(states.getPositionCount());
            int row = 0;
            for (Page output : result) {
                for (int i = 0; i < output.getPositionCount(); i++, row++) {
                    long count = 1;
                    if (row < noRehashPositions) {
                        count++;
                    }
                    if (row < positions) {
                        count++;
                    }
                    assertThat(keyType.getObjectValue(output.getBlock(0), i)).isEqualTo(keyType.getObjectValue(states.getBlock(0), row));
                    assertThat(BIGINT.getLong(output.getBlock(1), i)).isEqualTo(count);
                    assertThat(BIGINT.getLong(output.getBlock(2), i)).isEqualTo((long) row * count);
                    assertThat(BIGINT.getLong(output.getBlock(3), i)).isEqualTo(7 * count);
                }
            }
            return memory;
        }
    }

    @Test
    void testStateRowsGrowthIsReportedBeforeAllocation()
    {
        RecordingMemory memory = new RecordingMemory();
        try (InMemoryHashAggregationBuilder builder = countAndSum(UNFUSED_SESSION, 64, memory)) {
            FlatStateRows rows = builder.getStateRows().orElseThrow();
            assertThat(rows.rowSize()).isEqualTo(COUNT_AND_SUM_ROW_BYTES);

            // The keys do not fit in a dense table, so the hash replaces its empty one with a table sized for the page:
            // 1,024 groups over a fill ratio of 3/4, rounded up to a power of two.
            assertThat(builder.processPage(countAndSumPage(0, 1_024)).process()).isTrue();
            assertThat(builder.getCapacity()).isEqualTo(2_048);
            List<Long> sizes = memory.takeSizes();
            // The hash reserves its table and replaces the dense table. Then the rows report a slab array for one slab and
            // slab 0 with room for exactly the 1,024 rows before they allocate them, with the group ids of the page alive.
            assertThat(sizes).hasSize(3);
            assertThat(sizes.get(2)).isEqualTo(sizes.get(1) + sizeOfObjectArray(1) + sizeOfByteArray(1_024 * COUNT_AND_SUM_ROW_BYTES));
            assertThat(builder.getSizeInMemory()).isEqualTo(sizes.get(2) - sizeOfIntArray(1_024));

            // 1,024 new groups do not fit in the 1,536 groups the table holds, and need slab 0 to grow from 1,024 rows to 2,048.
            assertThat(builder.processPage(countAndSumPage(1_024, 2_048)).process()).isTrue();
            assertThat(builder.getCapacity()).isEqualTo(4_096);
            sizes = memory.takeSizes();
            // The hash reserves the larger table and releases the smaller one once it rehashed. Then the rows report the
            // larger slab 0 before they allocate it, while the smaller one is still alive.
            assertThat(sizes).hasSize(3);
            assertThat(sizes.get(2)).isEqualTo(sizes.get(1) + sizeOfByteArray(2_048 * COUNT_AND_SUM_ROW_BYTES));
            long afterSecond = builder.getSizeInMemory();
            assertThat(afterSecond).isEqualTo(sizes.get(2) - sizeOfIntArray(1_024) - sizeOfByteArray(1_024 * COUNT_AND_SUM_ROW_BYTES));

            // a page of existing groups reports nothing
            assertThat(builder.processPage(countAndSumPage(0, 2_048)).process()).isTrue();
            assertThat(memory.takeSizes()).isEmpty();
            assertThat(builder.getSizeInMemory()).isEqualTo(afterSecond);
            assertThat(rows.rowCount()).isEqualTo(2_048);
        }
    }

    @Test
    void testRefusedStateRowsGrowth()
    {
        RecordingMemory memory = new RecordingMemory();
        try (InMemoryHashAggregationBuilder builder = countAndSum(TEST_SESSION, 20_000, memory)) {
            FlatStateRows rows = builder.getStateRows().orElseThrow();
            assertThat(builder.processPage(countAndSumPage(0, 1_000)).process()).isTrue();
            memory.takeSizes();
            long before = builder.getSizeInMemory();
            long rowsBefore = rows.retainedSizeInBytes();

            // Half of the keys are new. The hash adds their groups, and the rows wait for slab 0 to grow by half, to 1,500 rows.
            memory.refuseNext();
            Work<?> work = builder.processPage(countAndSumPage(500, 1_500));
            assertThat(work.process()).isFalse();
            // the whole larger slab 0 of 1,500 rows, and the group ids of the page, which are alive until it is added
            long pending = before + sizeOfByteArray(1_500 * COUNT_AND_SUM_ROW_BYTES) + sizeOfIntArray(1_000);
            assertThat(memory.takeSizes()).containsExactly(pending);
            assertThat(builder.getGroupCount()).isEqualTo(1_500);
            assertThat(rows.rowCount()).isEqualTo(1_000);
            assertThat(rows.retainedSizeInBytes()).isEqualTo(rowsBefore);
            assertThat(builder.getSizeInMemory()).isEqualTo(pending);

            assertThat(work.process()).isTrue();
            assertThat(memory.takeSizes()).containsExactly(pending);
            assertThat(builder.getGroupCount()).isEqualTo(1_500);
            assertThat(rows.rowCount()).isEqualTo(1_500);

            // every row is counted and summed once
            int group = 0;
            for (Page output : ImmutableList.copyOf(builder.buildResult().iterator())) {
                for (int position = 0; position < output.getPositionCount(); position++, group++) {
                    long count = group >= 500 && group < 1_000 ? 2 : 1;
                    assertThat(BIGINT.getLong(output.getBlock(0), position)).isEqualTo(group * DISTANT_KEY_STEP);
                    assertThat(BIGINT.getLong(output.getBlock(1), position)).isEqualTo(count);
                    assertThat(BIGINT.getLong(output.getBlock(2), position)).isEqualTo(count * group);
                }
            }
            assertThat(group).isEqualTo(1_500);
        }
    }

    @Test
    void testFlatStateOffKeepsPerFieldState()
    {
        try (InMemoryHashAggregationBuilder builder = countAndSum(FLAT_STATE_OFF_SESSION, 64, new RecordingMemory())) {
            assertThat(builder.getStateRows()).isEmpty();
        }
    }

    private static InMemoryHashAggregationBuilder countAndSum(Session session, int expectedGroups, RecordingMemory memory)
    {
        InMemoryHashAggregationBuilder builder = new InMemoryHashAggregationBuilder(
                ImmutableList.of(
                        COUNT.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()),
                        SUM.createAggregatorFactory(SINGLE, ImmutableList.of(1), OptionalInt.empty())),
                SINGLE,
                expectedGroups,
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                false,
                session,
                Optional.empty(),
                Optional.empty(),
                HASH_STRATEGY_COMPILER,
                FUSED_AGGREGATION_COMPILER,
                memory,
                new AggregationMetrics());
        memory.builder = builder;
        return builder;
    }

    // the groups from start to end: distant keys, and the group's number as the value
    private static Page countAndSumPage(int start, int end)
    {
        return new Page(createDistantLongs(start, end), createLongSequenceBlock(start, end));
    }

    // records the size of the builder at each report, and grants it unless told to refuse the next one
    private static final class RecordingMemory
            implements UpdateMemory
    {
        private final List<Long> sizes = new ArrayList<>();
        private InMemoryHashAggregationBuilder builder;
        private boolean refuseNext;

        // as the V2 operator does, so the hash charges the group ids but not the page
        @Override
        public boolean isInputBorrowed()
        {
            return true;
        }

        @Override
        public boolean update()
        {
            sizes.add(builder.getSizeInMemory());
            boolean granted = !refuseNext;
            refuseNext = false;
            return granted;
        }

        void refuseNext()
        {
            refuseNext = true;
        }

        List<Long> takeSizes()
        {
            List<Long> taken = ImmutableList.copyOf(sizes);
            sizes.clear();
            return taken;
        }
    }

    @Test
    void testMaskPositionsMemory()
    {
        // Both masks select every row. The bit mask lists the rows for each
        // call, while the run-length mask leaves the position arrays empty.
        // 16,384 rows make the two position arrays differ by 128 KiB (two 64 KiB steps).
        int positions = 16_384;
        Block keys = createRepeatedValuesBlock(7L, positions);
        Block values = createLongSequenceBlock(0, positions);
        long listed = maskedReservation(new Page(keys, createBooleansBlock(true, positions), values));
        long unlisted = maskedReservation(new Page(keys, RunLengthEncodedBlock.create(BOOLEAN, true, positions), values));
        assertThat(listed - unlisted).isEqualTo(2 * (sizeOfIntArray(positions) - sizeOfIntArray(0)));
    }

    private long maskedReservation(Page page)
    {
        OperatorFactory factory = hashAggregation(
                0,
                new PlanNodeId("aggregate"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                PARTIAL,
                ImmutableList.of(
                        COUNT.createAggregatorFactory(PARTIAL, ImmutableList.of(), OptionalInt.of(1)),
                        SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(2), OptionalInt.of(1))),
                1,
                LIMIT,
                HASH_STRATEGY_COMPILER);
        try (PageOperator operator = bind(factory)) {
            assertThat(operator.process(page, NO_OUTPUT)).isTrue();
            long reserved = drivers.getLast().getMemoryUsage();
            operator.finish(_ -> true);
            return reserved;
        }
    }

    @Test
    void testCompiledSumMaskReusesPositions()
    {
        // A stable reservation alone cannot distinguish reuse from replacing
        // the array with a new one of the same size.
        var builder = SUM.getFactory().createAggregationMaskBuilder();
        Page input = maskedSumPage(2, false);
        Page arguments = input.getColumns(1);
        var all = builder.buildAggregationMask(arguments, Optional.of(RunLengthEncodedBlock.create(BOOLEAN, true, MASK_POSITIONS)));
        assertThat(all.isSelectAll()).isTrue();
        assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(0));

        var first = builder.buildAggregationMask(arguments, Optional.of(input.getBlock(2)));
        assertThat(first.getSelectedPositionCount()).isEqualTo(128);
        int[] positions = first.getSelectedPositions();
        assertThat(positions).hasSize(MASK_POSITIONS);
        assertThat(builder.getRetainedSizeInBytes()).isEqualTo(sizeOfIntArray(MASK_POSITIONS));
        var second = builder.buildAggregationMask(arguments, Optional.of(input.getBlock(3)));
        assertThat(second.getSelectedPositionCount()).isEqualTo(256);
        assertThat(second.getSelectedPositions()).isSameAs(positions);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 64})
    void testPartialMaskGrowth(int masks)
    {
        var pool = harness.memoryPool();
        var reader = harness.task().aggregateUserMemoryContext().newLocalMemoryContext("reader");
        try (PageOperator operator = bind(maskedSums(masks, LIMIT));
                var pressure = MemoryPressureFixture.on(harness.task())) {
            Page input = primeMaskedSums(operator, masks, reader);
            DriverContext driver = drivers.getLast();
            long baseline = driver.getMemoryUsage();
            long reserved = pool.getReservedBytes();
            assertThat(reserved).isEqualTo(baseline + input.getRetainedSizeInBytes());

            // Pool snapshots are relative to the warmed builder and the one
            // reader-owned page. Group-id scratch stays held at its high-water
            // mark across batches, so only mask growth reserves and an identical
            // second batch makes no pool reservation.
            long growth = masks * (sizeOfIntArray(MASK_POSITIONS) - sizeOfIntArray(0));
            List<Long> reservations = new ArrayList<>();
            pressure.onReserve(memory -> reservations.add(memory.getReservedBytes() - reserved));
            assertThat(operator.process(input, NO_OUTPUT)).isTrue();
            assertThat(reservations).containsExactly(growth);
            assertThat(driver.getMemoryUsage()).isEqualTo(baseline + growth);

            reservations.clear();
            assertThat(operator.process(input, NO_OUTPUT)).isTrue();
            assertThat(reservations).isEmpty();
            assertThat(driver.getMemoryUsage()).isEqualTo(baseline + growth);

            List<Page> results = new ArrayList<>();
            operator.finish(results::add);
            assertMaskedSums(getOnlyElement(results), masks, 2);
            assertThat(driver.getMemoryUsage()).isZero();
        }
        finally {
            reader.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testFullPartialWaitsForMaskGrowth(boolean cancel)
    {
        int masks = 64;
        long growth = masks * (sizeOfIntArray(MASK_POSITIONS) - sizeOfIntArray(0));
        long headroom = sizeOfIntArray(MASK_POSITIONS) + 1;
        var pool = harness.memoryPool();
        var reader = harness.task().aggregateUserMemoryContext().newLocalMemoryContext("reader");
        TestingControl control = new TestingControl();
        try (PageOperator operator = bind(maskedSums(masks, DataSize.ofBytes(growth)), control);
                var pressure = MemoryPressureFixture.on(harness.task())) {
            Page input = primeMaskedSums(operator, masks, reader);
            DriverContext driver = drivers.getLast();
            long baseline = driver.getMemoryUsage();
            assertThat(baseline + headroom).isLessThan(growth);
            getDone(pressure.leave(headroom));

            // The ids fit. The measured builder alone is now over the partial
            // limit, but process waits before the first flush checkpoint.
            List<Page> results = new ArrayList<>();
            control.onCheckpoint = () -> assertThat(control.blockedBytes).isPositive();
            control.onBlock = () -> {
                assertThat(control.blockedBytes).isZero();
                control.blockedBytes = driver.getMemoryUsage();
                assertThat(control.blockedBytes).isEqualTo(baseline + growth).isGreaterThan(growth);
                assertThat(pool.getFreeBytes()).isEqualTo(headroom - growth);
                assertThat(results).isEmpty();
                assertThat(driver.getV2Accounting().operators().getFirst().operatorMemory().primarySlotBytesOpaque()).isZero();
                if (cancel) {
                    throw new CancellationException();
                }
                // Only this external grant lets the waiting call reach flush.
                pressure.relieveBy(growth);
            };
            if (cancel) {
                assertThatThrownBy(() -> operator.process(input, NO_OUTPUT)).isInstanceOf(CancellationException.class);
                assertThat(driver.getMemoryUsage()).isEqualTo(baseline + growth);
            }
            else {
                assertThat(operator.process(input, page -> {
                    assertThat(driver.getMemoryUsage()).isEqualTo(roundUp64KiB(page.getRetainedSizeInBytes()));
                    return results.add(page);
                })).isTrue();
                assertMaskedSums(getOnlyElement(results), masks, 1);
                assertThat(driver.getMemoryUsage()).isZero();
                operator.finish(NO_OUTPUT);
            }
        }
        finally {
            reader.close();
        }
    }

    private static OperatorFactory maskedSums(int masks, DataSize limit)
    {
        // Pre-size for the hash work batch so no rehash changes the charge.
        return hashAggregation(
                0,
                new PlanNodeId("masked_sums"),
                ImmutableList.of(BIGINT),
                ImmutableList.of(0),
                PARTIAL,
                range(0, masks)
                        .mapToObj(mask -> SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(1), OptionalInt.of(2 + mask)))
                        .collect(toImmutableList()),
                MASK_POSITIONS,
                limit,
                HASH_STRATEGY_COMPILER);
    }

    private static Page primeMaskedSums(PageOperator operator, int masks, LocalMemoryContext reader)
    {
        // Establish both groups and their SUM states without position arrays.
        Page all = maskedSumPage(masks, true);
        getDone(reader.setBytes(all.getRetainedSizeInBytes()));
        assertThat(operator.process(all, NO_OUTPUT)).isTrue();
        Page input = maskedSumPage(masks, false);
        getDone(reader.setBytes(input.getRetainedSizeInBytes()));
        return input;
    }

    private static Page maskedSumPage(int masks, boolean all)
    {
        Block[] columns = new Block[2 + masks];
        columns[0] = new LongArrayBlock(MASK_POSITIONS, Optional.empty(), range(0, MASK_POSITIONS).mapToLong(position -> position % 2).toArray());
        columns[1] = createLongSequenceBlock(1, MASK_POSITIONS + 1);
        for (int mask = 0; mask < masks; mask++) {
            if (all) {
                columns[2 + mask] = RunLengthEncodedBlock.create(BOOLEAN, true, MASK_POSITIONS);
            }
            else {
                long[] bits = Bitmap.allocateWords(MASK_POSITIONS, false);
                Bitmap.setBits(bits, 0, 0, 128 * (mask + 1));
                columns[2 + mask] = new BitArrayBlock(MASK_POSITIONS, Optional.empty(), bits);
            }
        }
        return new Page(columns);
    }

    private static void assertMaskedSums(Page output, int masks, int maskedPages)
    {
        assertThat(output.getPositionCount()).isEqualTo(2);
        assertThat(output.getChannelCount()).isEqualTo(masks + 1);
        Block keys = output.getBlock(0);
        assertThat(ImmutableList.of(BIGINT.getObjectValue(keys, 0), BIGINT.getObjectValue(keys, 1))).containsExactlyInAnyOrder(0L, 1L);
        for (int row = 0; row < 2; row++) {
            // Key 0 receives the first n odd numbers and key 1 the first n
            // even numbers, including one full page for the RLE control.
            long key = BIGINT.getLong(keys, row);
            long all = MASK_POSITIONS / 2;
            for (int mask = 0; mask < masks; mask++) {
                long selected = 64L * (mask + 1);
                long expected = all * (all + key) + maskedPages * selected * (selected + key);
                assertThat(BIGINT.getObjectValue(output.getBlock(mask + 1), row)).isEqualTo(expected);
            }
        }
    }

    @Test
    void testDeniedReservation()
    {
        harness.task().getQueryContext().initializeMemoryLimits(false, 1);
        try (PageOperator operator = bind(factory(PARTIAL, LIMIT))) {
            Page page = rowPagesBuilder(BIGINT, VARCHAR, BIGINT).row(3L, "O", 23L).buildPage();
            assertThatThrownBy(() -> operator.process(page, NO_OUTPUT)).isInstanceOf(ExceededMemoryLimitException.class);
        }
    }

    @ParameterizedTest
    @CsvSource({"1, false", "1, true", "50000, false", "50000, true"})
    void testStopDuringPartialFlush(int positions, boolean fail)
    {
        Page input = new Page(createRepeatedValuesBlock(7L, positions), createStringSequenceBlock(0, positions), createLongSequenceBlock(0, positions));
        try (PageOperator operator = bind(factory(PARTIAL, DataSize.ofBytes(1)))) {
            List<Page> result = new ArrayList<>();
            Predicate<Page> stop = page -> {
                long retained = drivers.getFirst().getMemoryUsage();
                if (positions == 1) {
                    assertThat(page.getPositionCount()).isOne();
                    assertThat(retained).isEqualTo(roundUp64KiB(page.getRetainedSizeInBytes()));
                }
                else {
                    assertThat(page.getPositionCount()).isBetween(1, positions - 1);
                    assertThat(retained).isGreaterThan(page.getRetainedSizeInBytes());
                }
                result.add(page);
                if (fail) {
                    throw new IllegalStateException("consumer failed");
                }
                return false;
            };
            if (fail) {
                assertThatThrownBy(() -> operator.process(input, stop)).hasMessage("consumer failed");
            }
            else {
                assertThat(operator.process(input, stop)).isFalse();
            }
            assertThat(result).hasSize(1);
            assertThat(drivers.getFirst().getMemoryUsage()).isZero();
        }
    }

    @ParameterizedTest
    @EnumSource(Step.class)
    void testMultiPageFlush(Step step)
    {
        int positions = 50_000;
        Page expected = new Page(
                createStringSequenceBlock(0, positions),
                createRepeatedValuesBlock(step.isInputRaw() ? 1L : 2L, positions),
                createLongSequenceBlock(0, positions),
                createRepeatedValuesBlock(7L, positions));
        List<Page> results = new ArrayList<>();
        List<Long> duringDelivery = new ArrayList<>();
        List<Long> afterDelivery = new ArrayList<>();
        TestingControl control = new TestingControl();
        try (PageOperator operator = bind(factory(step, DataSize.ofBytes(1)), control)) {
            DriverContext driver = drivers.getFirst();
            Predicate<Page> output = page -> {
                results.add(page);
                long retained = driver.getMemoryUsage();
                if (results.stream().mapToInt(Page::getPositionCount).sum() == positions) {
                    assertThat(retained).isEqualTo(roundUp64KiB(page.getRetainedSizeInBytes()));
                }
                else {
                    assertThat(retained).isGreaterThan(page.getRetainedSizeInBytes());
                    duringDelivery.add(retained);
                }
                // Only nonfinal pages survive to the next checkpoint.
                control.onCheckpoint = () -> afterDelivery.add(driver.getMemoryUsage());
                return true;
            };
            Page input = step.isInputRaw() ? expected.getColumns(3, 0, 2) : expected;
            if (step.isOutputPartial()) {
                assertThat(operator.process(input, output)).isTrue();
                assertThat(driver.getMemoryUsage()).isZero();
                operator.finish(NO_OUTPUT);
            }
            else {
                assertThat(operator.process(input, NO_OUTPUT)).isTrue();
                operator.finish(output);
            }
            assertThat(driver.getMemoryUsage()).isZero();
        }
        assertThat(results).hasSizeGreaterThan(1);
        assertThat(afterDelivery).containsExactlyElementsOf(duringDelivery);
        assertSameDataInOrder(OUTPUT_TYPES, results, ImmutableList.of(expected));
    }

    private enum PeerPressure
    {
        PREVIOUS_ZERO,
        ZERO,
        ONE_BYTE_DEFICIT,
    }

    @ParameterizedTest
    @CsvSource({
            // 1,131 groups keep the builder, with their flat state rows, one 64 KiB step above its single page
            "PARTIAL, 1131, ZERO",
            "PARTIAL, 1131, ONE_BYTE_DEFICIT",
            "PARTIAL, 2047, PREVIOUS_ZERO",
            "PARTIAL, 2047, ZERO",
            "INTERMEDIATE, 2047, ONE_BYTE_DEFICIT",
            "FINAL, 2047, ZERO",
            "SINGLE, 2047, ONE_BYTE_DEFICIT",
    })
    void testFinalPageTransfer(Step step, int groups, PeerPressure pressure)
    {
        // One row per key. A BIGINT SUM state is the same as the raw value,
        // so the input is also the expected output for all four steps.
        Page input = new Page(sumColumns(groups));
        OperatorFactory factory = groupedFactory(step, BIGINT, sums(step), groups, LIMIT);

        // Size independent long arrays on this VM. The first builder grows from
        // eight slots. An ordinary reset would reserve ceil(1793 * 1.25) slots.
        // The single page holds 1,131 groups in 1,132 slots, few enough that the builder, with
        // their flat state rows of 576 bytes each, is charged one 64 KiB step above the page.
        List<Long> sizes = groups == 1131
                ? ImmutableList.of(bigintPageBytes(1131, 1132))
                : ImmutableList.of(bigintPageBytes(1793, 2550), bigintPageBytes(254, 254));
        long lastPageBytes = sizes.getLast();
        long lastPageCharged = roundUp64KiB(lastPageBytes);
        long previousBytes = groups == 1131 ? lastPageBytes : bigintPageBytes(254, 2242);
        long previousCharged = roundUp64KiB(previousBytes);

        var pool = harness.memoryPool();
        var pending = new AtomicReference<ListenableFuture<Void>>();
        List<Long> wakeups = new ArrayList<>();
        List<Long> awaits = new ArrayList<>();
        List<Page> output = new ArrayList<>();
        TestingControl control = new TestingControl();
        DriverContext driver = newDriver();
        var context = V2DriverHarness.executionContext(driver, 0, factory.planNodeId(), factory.name(), control);
        try (var peer = MemoryPressureFixture.onPeer(harness.task());
                var operator = (HashAggregationOperator) factory.createOperator(context)) {
            assertThat(operator.process(fromPage(input), _ -> {
                throw new AssertionError("Unexpected early flush");
            })).isTrue();
            long builder = driver.getMemoryUsage();
            long beforeTransfer = groups == 1131 ? builder : roundUp64KiB(operator.builderBytes() + sizes.getFirst());
            assertThat(beforeTransfer).isGreaterThan(lastPageCharged + 1);
            long deficit = switch (pressure) {
                case PREVIOUS_ZERO -> beforeTransfer - previousCharged;
                case ZERO -> beforeTransfer - lastPageCharged;
                case ONE_BYTE_DEFICIT -> 1;
            };
            long available = beforeTransfer - lastPageCharged - deficit;
            if (pressure == PeerPressure.PREVIOUS_ZERO) {
                assertThat(available).isEqualTo(983_040);
            }
            boolean positiveFree = pressure != PeerPressure.ZERO;
            control.onCheckpoint = () -> {
                assertThat(operator.isBuilderReleased()).isFalse();
                assertThat(driver.getMemoryUsage()).isEqualTo(output.isEmpty() ? builder : beforeTransfer);
                if (output.size() + 1 == sizes.size()) {
                    // Neither the query limit nor the peer allows a transient
                    // charge for the old storage plus the last page.
                    assertThat(pending.get()).isNull();
                    harness.task().getQueryContext().initializeMemoryLimits(false, beforeTransfer);
                    var future = peer.hold(pool.getFreeBytes() + deficit);
                    assertThat(pool.getFreeBytes()).isEqualTo(-deficit);
                    assertThat(future.isDone()).isFalse();
                    future.addListener(() -> wakeups.add(pool.getFreeBytes()), directExecutor());
                    pending.set(future);
                }
            };
            control.onAwait = () -> {
                awaits.add(driver.getMemoryUsage());
                assertThat(operator.isBuilderReleased()).isEqualTo(pending.get() != null);
                if (pending.get() != null) {
                    assertThat(pool.getFreeBytes()).isEqualTo(available);
                    assertThat(pending.get().isDone()).isEqualTo(positiveFree);
                    if (positiveFree) {
                        assertThat(wakeups).containsExactly(available);
                    }
                    else {
                        assertThat(wakeups).isEmpty();
                    }
                }
            };
            operator.finish(batch -> {
                Page page = requireNonNull(batch.stablePage());
                assertThat(page.getRetainedSizeInBytes()).isEqualTo(sizes.get(output.size()));
                assertLongArrayCapacity(page, switch (page.getPositionCount()) {
                    case 1131 -> 1132;
                    case 1793 -> 2550;
                    case 254 -> 254;
                    default -> throw new AssertionError("Unexpected page length");
                });
                output.add(page);
                if (output.size() < sizes.size()) {
                    assertThat(operator.isBuilderReleased()).isFalse();
                    assertThat(driver.getMemoryUsage()).isEqualTo(beforeTransfer);
                    return true;
                }
                assertThat(operator.isBuilderReleased()).isTrue();
                assertThat(driver.getMemoryUsage()).isEqualTo(lastPageCharged);
                assertThat(pool.getFreeBytes()).isEqualTo(available);
                assertThat(pending.get().isDone()).isEqualTo(positiveFree);
                if (positiveFree) {
                    assertThat(peer.tryHold(peer.held() + available)).isTrue();
                }
                assertThat(pool.getFreeBytes()).isZero();
                assertThat(peer.tryHold(peer.held() + 1)).isFalse();
                return true;
            });
            operator.verifyReleased();
            assertThat(driver.getMemoryUsage()).isZero();
            getDone(pending.get());
            assertThat(wakeups).containsExactly(positiveFree ? available : lastPageCharged);
            List<Integer> rows = output.stream().map(Page::getPositionCount).collect(toImmutableList());
            if (groups == 1131) {
                assertThat(rows).containsExactly(1131);
                assertThat(awaits).containsExactly(builder, lastPageCharged);
            }
            else {
                assertThat(rows).containsExactly(1793, 254);
                assertThat(awaits).containsExactly(builder, beforeTransfer, lastPageCharged);
            }
            assertSameDataInOrder(nCopies(SUM_COLUMNS, BIGINT), output, ImmutableList.of(input));
        }
        assertThat(pool.getReservedBytes()).isZero();
    }

    @ParameterizedTest
    @ValueSource(ints = {1793, 3585, 3586, 3587})
    void testBigintPageBoundaries(int groups)
    {
        Page input = new Page(sumColumns(groups));
        List<Page> pages = groupedOutput(SINGLE, BIGINT, sums(SINGLE), input);
        assertSameDataInOrder(nCopies(SUM_COLUMNS, BIGINT), pages, ImmutableList.of(input));
        List<Integer> rows = new ArrayList<>();
        for (int remaining = groups; remaining > 0; remaining -= 1793) {
            rows.add(Math.min(remaining, 1793));
        }
        assertThat(pages).extracting(Page::getPositionCount).containsExactlyElementsOf(rows);
        assertLongArrayCapacity(pages.getFirst(), 2550);
        for (int index = 1; index < pages.size(); index++) {
            int capacity = rows.get(index) == 1793 ? 2242 : rows.get(index);
            assertLongArrayCapacity(pages.get(index), capacity);
            assertThat(pages.get(index).getRetainedSizeInBytes()).isEqualTo(bigintPageBytes(rows.get(index), capacity));
        }
    }

    @Test
    void testNullableBigintTail()
    {
        int groups = 2047;
        Block[] columns = sumColumns(groups);
        long[] valid = Bitmap.allocateWords(groups, true);
        Bitmap.clear(valid, 0, 1793);
        Bitmap.clear(valid, 0, groups - 1);
        columns[1] = new LongArrayBlock(groups, Optional.of(valid), range(0, groups).asLongStream().toArray());
        columns[2] = RunLengthEncodedBlock.create(BIGINT, null, groups);
        Page input = new Page(columns);
        List<Page> pages = groupedOutput(PARTIAL, BIGINT, sums(PARTIAL), input);
        assertSameDataInOrder(nCopies(SUM_COLUMNS, BIGINT), pages, ImmutableList.of(input));
        assertThat(pages).extracting(Page::getPositionCount).containsExactly(1793, 254);
        assertThat(((LongArrayBlock) pages.getFirst().getBlock(1)).getRawValueIsValid()).isNull();
        LongArrayBlock nullable = (LongArrayBlock) pages.getLast().getBlock(1);
        assertThat(nullable.getRawValues()).hasSize(254);
        assertThat(nullable.getRawValueIsValid()).hasSize(4);
        for (Page page : pages) {
            assertThat(page.getBlock(2)).isInstanceOf(RunLengthEncodedBlock.class);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testStopAtBigintTail(boolean fail)
    {
        Page input = new Page(sumColumns(2047));
        List<Page> pages = new ArrayList<>();
        try (PageOperator operator = bind(groupedFactory(PARTIAL, BIGINT, sums(PARTIAL), 2047, DataSize.ofBytes(1)))) {
            DriverContext driver = drivers.getLast();
            Predicate<Page> output = page -> {
                pages.add(page);
                if (pages.size() == 1) {
                    assertThat(driver.getMemoryUsage()).isGreaterThan(page.getRetainedSizeInBytes());
                    return true;
                }
                assertLongArrayCapacity(page, 254);
                assertThat(driver.getMemoryUsage()).isEqualTo(roundUp64KiB(bigintPageBytes(254, 254)));
                if (fail) {
                    throw new IllegalStateException("tail failed");
                }
                return false;
            };
            if (fail) {
                assertThatThrownBy(() -> operator.process(input, output)).hasMessage("tail failed");
            }
            else {
                assertThat(operator.process(input, output)).isFalse();
            }
            assertThat(driver.getMemoryUsage()).isZero();
        }
        assertThat(pages).extracting(Page::getPositionCount).containsExactly(1793, 254);
        assertSameDataInOrder(nCopies(SUM_COLUMNS, BIGINT), pages, ImmutableList.of(input));
    }

    @ParameterizedTest
    @CsvSource({"512, 2042", "384, 2724"})
    void testVarcharTailKeepsResetCapacity(int rows, int width)
    {
        // Exactly 1 MiB including five bytes of metadata per key, then wider keys.
        VariableWidthBlock keys = createStringsBlock(range(0, 1024 + rows)
                .mapToObj(index -> (10000 + index) + "x".repeat((index < 1024 ? 1019 : width) - 5))
                .collect(toImmutableList()));
        Page input = new Page(keys);
        List<Page> pages = groupedOutput(SINGLE, VARCHAR, ImmutableList.of(), input);
        assertSameDataInOrder(ImmutableList.of(VARCHAR), pages, ImmutableList.of(input));
        assertThat(pages).extracting(Page::getPositionCount).containsExactly(1024, rows);
        assertThat(pages.getFirst().getSizeInBytes()).isEqualTo(1_048_576);
        VariableWidthBlock tail = (VariableWidthBlock) pages.getLast().getBlock(0);
        assertThat(tail.getRawSlice().byteArray()).hasSize(1_304_320);
        assertThat(tail.getRawOffsets()).hasSize(1281);
    }

    @ParameterizedTest
    @EnumSource(value = Step.class, names = {"PARTIAL", "SINGLE"})
    void testAverageKeepsResetCapacity(Step step)
    {
        // All inputs are BIGINT. The last output is either a nested AVG state
        // or a DOUBLE that happens to use the same block builder as BIGINT.
        int groups = 2047;
        Block[] columns = sumColumns(groups);
        List<AggregatorFactory> functions = new ArrayList<>(sums(step));
        var average = FUNCTIONS.getAggregateFunction("avg", fromTypes(BIGINT));
        functions.set(63, average.createAggregatorFactory(step, ImmutableList.of(64), OptionalInt.empty()));
        List<Page> pages = groupedOutput(step, BIGINT, functions, new Page(columns));
        List<Type> types = new ArrayList<>(nCopies(64, BIGINT));
        columns[64] = createDoubleSequenceBlock(64 * groups, 65 * groups);
        Page tail = pages.getLast();
        if (step == PARTIAL) {
            types.add(RowType.anonymous(ImmutableList.of(DOUBLE, BIGINT)));
            columns[64] = RowBlock.fromFieldBlocks(groups, new Block[] {columns[64], createRepeatedValuesBlock(1L, groups)});
            assertThat(pages).extracting(Page::getPositionCount).containsExactly(1751, 296);
            assertThat(((LongArrayBlock) tail.getBlock(0)).getRawValues()).hasSize(2189);
            RowBlock state = (RowBlock) tail.getBlock(64);
            for (Block field : state.getFieldBlocks()) {
                assertThat(((LongArrayBlock) field).getRawValues()).hasSize(2189);
            }
        }
        else {
            types.add(DOUBLE);
            assertThat(pages).extracting(Page::getPositionCount).containsExactly(1793, 254);
            assertLongArrayCapacity(tail, 2242);
        }
        assertSameDataInOrder(types, pages, ImmutableList.of(new Page(columns)));
    }

    private static long bigintPageBytes(int rows, int capacity)
    {
        LongArrayBlock block = new LongArrayBlock(rows, Optional.empty(), new long[capacity]);
        return Page.getInstanceSizeInBytes(SUM_COLUMNS) + SUM_COLUMNS * block.getRetainedSizeInBytes();
    }

    private static void assertLongArrayCapacity(Page page, int capacity)
    {
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            LongArrayBlock block = (LongArrayBlock) page.getBlock(channel);
            assertThat(block.getRawValues()).hasSize(capacity);
            assertThat(block.getRawValueIsValid()).isNull();
        }
    }

    private static Block[] sumColumns(int groups)
    {
        return range(0, SUM_COLUMNS)
                .mapToObj(channel -> createLongSequenceBlock(channel * groups, (channel + 1) * groups))
                .toArray(Block[]::new);
    }

    private static List<AggregatorFactory> sums(Step step)
    {
        return range(1, SUM_COLUMNS)
                .mapToObj(channel -> SUM.createAggregatorFactory(step, ImmutableList.of(channel), OptionalInt.empty()))
                .collect(toImmutableList());
    }

    private static OperatorFactory groupedFactory(Step step, Type key, List<AggregatorFactory> functions, int groups, DataSize maxPartialMemory)
    {
        return hashAggregation(
                0,
                new PlanNodeId("sums"),
                ImmutableList.of(key),
                ImmutableList.of(0),
                step,
                functions,
                groups,
                maxPartialMemory,
                HASH_STRATEGY_COMPILER);
    }

    private List<Page> groupedOutput(Step step, Type key, List<AggregatorFactory> functions, Page input)
    {
        List<Page> pages = new ArrayList<>();
        try (PageOperator operator = bind(groupedFactory(step, key, functions, input.getPositionCount(), LIMIT))) {
            assertThat(operator.process(input, NO_OUTPUT)).isTrue();
            operator.finish(pages::add);
            assertThat(drivers.getLast().getMemoryUsage()).isZero();
        }
        return pages;
    }

    @ParameterizedTest
    @CsvSource({
            "true,  false, false",
            "false, false, false",
            "true,  true,  false",
            "true,  true,  true",
    })
    void testAdaptivePartialAggregation(boolean highCardinality, boolean borrowedInput, boolean detachBorrowedInput)
    {
        DataSize partialLimit = DataSize.of(128, KILOBYTE);
        PartialAggregationController controller = new PartialAggregationController(partialLimit, 0.8);
        OperatorFactory partialFactory = HashAggregationOperator.createOperatorFactory(
                0,
                new PlanNodeId("adaptive_partial"),
                ImmutableList.of(VARCHAR),
                ImmutableList.of(1),
                ImmutableSet.of(),
                OptionalInt.empty(),
                PARTIAL,
                ImmutableList.of(
                        COUNT.createAggregatorFactory(PARTIAL, ImmutableList.of(), OptionalInt.empty()),
                        SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(2), OptionalInt.empty()),
                        SUM.createAggregatorFactory(PARTIAL, ImmutableList.of(0), OptionalInt.empty())),
                1,
                partialLimit,
                HASH_STRATEGY_COMPILER,
                FUSED_AGGREGATION_COMPILER,
                null,
                Optional.of(controller),
                detachBorrowedInput);

        int batchCount = 16;
        int rowsPerBatch = 1_000;
        List<Page> inputs = new ArrayList<>(batchCount);
        for (int b = 0; b < batchCount; b++) {
            Block keys = highCardinality
                    ? createStringSequenceBlock(b * rowsPerBatch, (b + 1) * rowsPerBatch)
                    : DictionaryBlock.create(rowsPerBatch, createStringSequenceBlock(0, 20), range(0, rowsPerBatch).map(i -> i % 20).toArray());
            inputs.add(new Page(
                    createRepeatedValuesBlock(3L, rowsPerBatch),
                    keys,
                    createLongSequenceBlock(b, b + rowsPerBatch)));
        }

        List<Page> partialPages = new ArrayList<>();
        DriverContext driver = newDriver();
        ExecutionContext context = V2DriverHarness.executionContext(driver, 0, new PlanNodeId("adaptive_partial"), HashAggregationOperator.class.getSimpleName(), new TestingControl());
        try (HashAggregationOperator operator = (HashAggregationOperator) partialFactory.createOperator(context)) {
            for (Page page : inputs) {
                if (borrowedInput) {
                    Page mutable = TestingBatches.copy(fromPage(page));
                    Batch borrowed = Batch.source(mutable.getPositionCount(), mutable.getChannelCount(), _ -> false, mutable::getBlock);
                    if (detachBorrowedInput) {
                        // The operator owns its output, so keep it without a copy
                        assertThat(operator.process(borrowed, batch -> partialPages.add(requireNonNull(batch.stablePage())))).isTrue();
                    }
                    else {
                        assertThat(operator.process(borrowed, batch -> TestingBatches.withAcquired(batch, acquired -> partialPages.add(TestingBatches.copy(acquired))))).isTrue();
                    }
                    // Overwrite borrowed VARCHAR backing immediately to prove bypass does not alias borrowed blocks.
                    ((VariableWidthBlock) mutable.getBlock(1)).getRawSlice().fill((byte) 'X');
                }
                else {
                    assertThat(operator.process(Batch.stable(page), batch -> partialPages.add(requireNonNull(batch.stablePage())))).isTrue();
                }
                if (controller.isPartialAggregationDisabled()) {
                    assertThat(driver.getMemoryUsage()).isZero();
                }
            }
            operator.finish(batch -> partialPages.add(TestingBatches.copy(batch)));
            operator.verifyReleased();
        }
        assertThat(driver.getMemoryUsage()).isZero();
        V2DriverHarness.closeLeaseAfterRelease(context);
        assertThat(harness.memoryPool().getReservedBytes()).isZero();

        long bypassedRows = ((LongCount) context.stats().toOperatorStats().getMetrics().getMetrics()
                .get("Input rows processed without partial aggregation enabled")).getTotal();
        if (highCardinality) {
            assertThat(controller.isPartialAggregationDisabled()).isTrue();
            assertThat(bypassedRows).isPositive();
        }
        else {
            assertThat(controller.isPartialAggregationDisabled()).isFalse();
            assertThat(bypassedRows).isZero();
            assertThat(partialPages.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(20);
        }

        List<Page> finalized = new ArrayList<>();
        try (PageOperator finalOp = bind(factory(FINAL, LIMIT))) {
            partialPages.forEach(page -> assertThat(finalOp.process(page, NO_OUTPUT)).isTrue());
            finalOp.finish(finalized::add);
        }
        List<Page> expected = new ArrayList<>();
        try (PageOperator single = bind(factory(SINGLE, LIMIT))) {
            inputs.forEach(page -> assertThat(single.process(page, NO_OUTPUT)).isTrue());
            single.finish(expected::add);
        }
        assertEqualsIgnoreOrder(
                toMaterializedResult(OUTPUT_TYPES, finalized).getMaterializedRows(),
                toMaterializedResult(OUTPUT_TYPES, expected).getMaterializedRows());
    }

    @Test
    void testEmptyInput()
    {
        for (Step step : Step.values()) {
            try (PageOperator operator = bind(factory(step, LIMIT))) {
                assertThat(operator.process(new Page(0), NO_OUTPUT)).isTrue();
                operator.finish(NO_OUTPUT);
            }
        }
    }

    private static OperatorFactory factory(Step step, DataSize maxPartialMemory)
    {
        return factory(step, maxPartialMemory, VARCHAR);
    }

    private static OperatorFactory factory(Step step, DataSize maxPartialMemory, Type keyType)
    {
        return hashAggregation(
                0,
                new PlanNodeId("aggregate"),
                ImmutableList.of(keyType),
                ImmutableList.of(step.isInputRaw() ? 1 : 0),
                step,
                ImmutableList.of(
                        COUNT.createAggregatorFactory(step, step.isInputRaw() ? ImmutableList.of() : ImmutableList.of(1), OptionalInt.empty()),
                        SUM.createAggregatorFactory(step, ImmutableList.of(2), OptionalInt.empty()),
                        SUM.createAggregatorFactory(step, ImmutableList.of(step.isInputRaw() ? 0 : 3), OptionalInt.empty())),
                1,
                maxPartialMemory,
                HASH_STRATEGY_COMPILER);
    }

    @Test
    void testRepeatedBatchesWithinStepAvoidParentMemoryUpdates()
    {
        int positions = 1_024;
        Page repeated = new Page(
                createRepeatedValuesBlock(7L, positions),
                createStringSequenceBlock(0, positions),
                createLongSequenceBlock(0, positions));
        try (PageOperator operator = bind(factory(SINGLE, LIMIT, VARCHAR));
                var pressure = MemoryPressureFixture.on(harness.task())) {
            // Warm up the builder (two batches reach 4,096 slots, with room for 1,024 + 1,500)
            // and the group-id scratch high-water mark.
            assertThat(operator.process(repeated, NO_OUTPUT)).isTrue();
            assertThat(operator.process(repeated, NO_OUTPUT)).isTrue();
            long warmed = drivers.getLast().getMemoryUsage();

            List<Long> reservations = new ArrayList<>();
            pressure.onReserve(pool -> reservations.add(pool.getReservedBytes()));
            for (int batch = 0; batch < 50; batch++) {
                assertThat(operator.process(repeated, NO_OUTPUT)).isTrue();
            }
            // Repeated batches must not bounce the parent memory context at all.
            assertThat(reservations).isEmpty();
            assertThat(warmed % 65_536).isZero();
            assertThat(drivers.getLast().getMemoryUsage()).isEqualTo(warmed);

            // Adding 1,500 small new keys across 50 batches grows the flat state rows of count and two sums, 26 bytes each,
            // from 1,024 rows in slab 0 to 1,536, 2,304 and 3,456: each growth to half as many rows again, while the old
            // slab is still alive.
            for (int batch = 0; batch < 50; batch++) {
                Page smallNewKeys = new Page(
                        createRepeatedValuesBlock(1L, 30),
                        createStringSequenceBlock(positions + batch * 30, positions + (batch + 1) * 30),
                        createLongSequenceBlock(0, 30));
                assertThat(operator.process(smallNewKeys, NO_OUTPUT)).isTrue();
            }
            // Batch 17 grows the rows past 1,536 and batch 42 past 2,304. The rows report each larger slab 0 with the
            // group ids of the batch before they allocate it, and the report reserves the next 64 KiB step. After batch
            // 42 the slab 0 it replaced is released again, and the growth of the hash in batch 47, measured after the batch
            // as before, keeps the builder in the second step.
            assertThat(reservations).containsExactly(warmed + 65_536L, warmed + 131_072L, warmed + 131_072L);
            assertThat(drivers.getLast().getMemoryUsage()).isEqualTo(warmed + 131_072L);

            // A batch whose group-id array exceeds 64 KiB reserves its full scratch during the
            // batch and releases the excess back to at most one held 64 KiB step when idle.
            int largePositions = 32_768;
            int[] repeatedIndices = range(0, largePositions).map(i -> i % positions).toArray();
            // Not a dictionary, for which the hash would also take an array of combination ids
            Page largeBatch = repeated.copyPositions(repeatedIndices, 0, largePositions);
            long rawBeforeLarge = operator.builderBytes();
            long expectedPeak = roundUp64KiB(rawBeforeLarge + sizeOfIntArray(largePositions));
            reservations.clear();
            assertThat(operator.process(largeBatch, NO_OUTPUT)).isTrue();
            assertThat(reservations).containsExactly(expectedPeak);
            long tableCharged = roundUp64KiB(operator.builderBytes());
            assertThat(drivers.getLast().getMemoryUsage()).isEqualTo(tableCharged + 65_536L);

            // Subsequent smaller batches reuse the capped 64 KiB held scratch with zero reserves.
            reservations.clear();
            assertThat(operator.process(repeated, NO_OUTPUT)).isTrue();
            assertThat(reservations).isEmpty();
            assertThat(drivers.getLast().getMemoryUsage()).isEqualTo(tableCharged + 65_536L);

            List<Page> results = new ArrayList<>();
            operator.finish(results::add);
            assertThat(drivers.getLast().getMemoryUsage()).isZero();
            assertThat(results.stream().mapToInt(Page::getPositionCount).sum()).isEqualTo(positions + 1_500);
        }
    }

    private static long roundUp64KiB(long bytes)
    {
        return bytes == 0 ? 0 : ((bytes + 65_535L) & ~65_535L);
    }

    private PageOperator bind(OperatorFactory factory)
    {
        return bind(factory, new TestingControl());
    }

    private DriverContext newDriver()
    {
        DriverContext driver = harness.newDriver();
        drivers.add(driver);
        return driver;
    }

    private PageOperator bind(OperatorFactory factory, TestingControl control)
    {
        DriverContext driver = newDriver();
        ExecutionContext context = V2DriverHarness.executionContext(driver, factory.operatorId(), factory.planNodeId(), factory.name(), control);
        HashAggregationOperator operator = (HashAggregationOperator) factory.createOperator(context);
        assertThat(operator.inputDemand(1)).isEqualTo(Long.MAX_VALUE);
        return new PageOperator()
        {
            @Override
            public boolean process(Page page, Predicate<Page> output)
            {
                return operator.process(fromPage(page), batch -> output.test(requireNonNull(batch.stablePage())));
            }

            @Override
            public void finish(Predicate<Page> output)
            {
                operator.finish(batch -> output.test(requireNonNull(batch.stablePage())));
                operator.verifyReleased();
            }

            @Override
            public long builderBytes()
            {
                return operator.builderBytes();
            }

            @Override
            public void close()
            {
                operator.close();
            }
        };
    }

    private interface PageOperator
            extends AutoCloseable
    {
        boolean process(Page page, Predicate<Page> output);

        void finish(Predicate<Page> output);

        long builderBytes();

        @Override
        void close();
    }

    private static class TestingControl
            implements DriverControl
    {
        private long blockedBytes;
        private Runnable onCheckpoint = () -> {};
        private Runnable onAwait = () -> {};
        private Runnable onBlock = () -> {
            throw new AssertionError("Unexpected memory wait");
        };

        @Override
        public void checkpoint()
        {
            onCheckpoint.run();
        }

        @Override
        public void await(ListenableFuture<?> future, BlockedReason reason)
        {
            assertThat(reason).isEqualTo(MEMORY);
            onAwait.run();
            if (!future.isDone()) {
                onBlock.run();
            }
            getDone(future);
        }

        @Override
        public void observe(ListenableFuture<?> future)
        {
            throw new AssertionError("Unexpected observation");
        }
    }
}
