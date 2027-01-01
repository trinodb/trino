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
import com.google.common.collect.ImmutableSet;
import com.google.common.primitives.Ints;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.HashAggregationOperator.HashAggregationOperatorFactory;
import io.trino.operator.aggregation.AccumulatorFactory;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.OrderedAccumulatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout;
import io.trino.operator.aggregation.state.FlatStateFactory;
import io.trino.operator.aggregation.state.FlatStateRows;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.SqlDecimal;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.UuidType;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.TestingTaskContext;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.parallel.Execution;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.IntFunction;
import java.util.stream.IntStream;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.FLAT_AGGREGATION_STATE_ENABLED;
import static io.trino.SystemSessionProperties.FUSED_AGGREGATION_UPDATE_ENABLED;
import static io.trino.memory.context.CoarseGrainLocalMemoryContext.DEFAULT_GRANULARITY;
import static io.trino.operator.OperatorAssertion.finishOperator;
import static io.trino.operator.OperatorAssertion.toPagesPartial;
import static io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder.MAX_CACHED_STATE_ROWS_BYTES;
import static io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder.STATE_ROWS_STRIP_POSITIONS;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.connector.SortOrder.ASC_NULLS_LAST;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.MAX_UNSCALED_DECIMAL;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKey;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.INTERMEDIATE;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.testing.assertions.Assert.assertEqualsIgnoreOrder;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static java.lang.Math.ceilDiv;
import static java.lang.Math.max;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;
import static org.junit.jupiter.api.parallel.ExecutionMode.CONCURRENT;

@TestInstance(PER_CLASS)
@Execution(CONCURRENT)
public class TestHashAggregationOperatorFlatState
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();

    private static final int ORACLE_ITERATIONS = 40;
    // their states are InOut, so hash aggregation never fuses their updates
    private static final Set<String> IN_OUT_AGGREGATIONS = ImmutableSet.of("min", "max", "min_by", "max_by", "arbitrary");
    // their input functions call a state accessor on a branch only some values take, so hash aggregation never fuses them
    private static final Set<String> CONDITIONALLY_UPDATED_AGGREGATIONS = ImmutableSet.of("count_if", "bool_and", "bool_or");
    // the value columns of the flat state oracle, after the group keys and before the two mask columns
    private static final int ORACLE_BIGINT = 0;
    private static final int ORACLE_DOUBLE = 1;
    private static final int ORACLE_BOOLEAN = 2;
    private static final int ORACLE_DATE = 3;
    private static final int ORACLE_VARCHAR = 4;
    private static final int ORACLE_DECIMAL = 5;
    private static final int ORACLE_OTHER_DOUBLE = 6;
    private static final int ORACLE_SHORT_DECIMAL = 7;
    // near the largest decimal(38, 2), so the sum of two values with the same sign wraps past the 128-bit range
    private static final int ORACLE_HUGE_DECIMAL = 8;
    private static final int ORACLE_TIMESTAMP = 9;
    private static final int ORACLE_TIMESTAMP_TZ = 10;
    private static final int ORACLE_UUID = 11;
    private static final int ORACLE_INTERVAL_DAY_TIME = 12;
    private static final List<Type> ORACLE_VALUE_TYPES = ImmutableList.of(
            BIGINT, DOUBLE, BOOLEAN, DATE, VARCHAR, createDecimalType(38, 2), DOUBLE, createDecimalType(12, 2), createDecimalType(38, 2), TIMESTAMP_NANOS, TIMESTAMP_TZ_NANOS, UuidType.UUID, INTERVAL_DAY_TIME);

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    private final FlatHashStrategyCompiler hashStrategyCompiler = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()));
    private final FusedAggregationCompiler fusedAggregationCompiler = new FusedAggregationCompiler();

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    // every flat aggregation of the oracle's pool fuses exactly when its states are neither InOut nor conditionally
    // updated, including those of two arguments (approx_distinct) and of a long decimal (avg), and their loops
    // compile and run, so no kind silently falls back to updates of its own
    @Test
    public void testFusedAggregationUpdateCoversOraclePool()
            throws Exception
    {
        List<OracleAggregation> flatAggregations = createOracleAggregationPool().stream()
                .filter(OracleAggregation::flat)
                .collect(toImmutableList());
        // the value columns follow one key column
        List<AggregatorFactory> aggregatorFactories = flatAggregations.stream()
                .map(aggregation -> aggregation.createAggregatorFactory(
                        SINGLE,
                        aggregation.arguments().stream().map(argument -> 1 + argument).collect(toImmutableList()),
                        OptionalInt.empty()))
                .collect(toImmutableList());
        HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                0,
                new PlanNodeId("test"),
                ImmutableList.of(BIGINT),
                Ints.asList(0),
                ImmutableList.of(),
                SINGLE,
                aggregatorFactories,
                OptionalInt.empty(),
                100,
                Optional.of(DataSize.of(16, MEGABYTE)),
                hashStrategyCompiler,
                fusedAggregationCompiler,
                Optional.empty());

        // no value is null, so every aggregation selects every position and the page fuses
        List<Object> values = ImmutableList.of(
                1L,
                1.0,
                true,
                1L,
                utf8Slice("value"),
                Int128.valueOf(1),
                1.0,
                1L,
                Int128.valueOf(1),
                new LongTimestamp(0, 0),
                LongTimestampWithTimeZone.fromEpochMillisAndFraction(0, 0, UTC_KEY),
                javaUuidToTrinoUuid(new UUID(0, 1)),
                1L);
        Block[] blocks = new Block[1 + ORACLE_VALUE_TYPES.size()];
        blocks[0] = RunLengthEncodedBlock.create(BIGINT, 1L, 1);
        for (int channel = 1; channel < blocks.length; channel++) {
            blocks[channel] = RunLengthEncodedBlock.create(ORACLE_VALUE_TYPES.get(channel - 1), values.get(channel - 1), 1);
        }
        try (Operator operator = operatorFactory.createOperator(createDriverContext(Integer.MAX_VALUE, true, true))) {
            operator.addInput(new Page(1, blocks));
            InMemoryHashAggregationBuilder aggregationBuilder = (InMemoryHashAggregationBuilder) ((HashAggregationOperator) operator).getAggregationBuilder();
            assertThat(aggregationBuilder.getFusedBatches().stream().flatMap(List::stream).sorted())
                    .as("fused aggregations of %s", flatAggregations)
                    .containsExactlyElementsOf(IntStream.range(0, flatAggregations.size())
                            .filter(index -> flatAggregations.get(index).fuses())
                            .boxed()
                            .toList());
            // the loops of every batch are generated together, so a fused page shows that they all compiled
            assertThat(aggregationBuilder.getFusedPageCount()).isEqualTo(1);
        }
    }

    // every aggregation in the pool that fuses updates its rows without calling the accessors of its state, which the JIT
    // may not inline
    @Test
    public void testFusedAggregationsHaveRowInputFunctions()
    {
        for (OracleAggregation aggregation : createOracleAggregationPool()) {
            if (!aggregation.flat() || !aggregation.fuses()) {
                continue;
            }
            List<FlatStateFactory<?>> stateFactories = aggregation.createAggregatorFactory(SINGLE, aggregation.arguments(), OptionalInt.empty()).getFlatStateFactories().orElseThrow();
            assertThat(getOnlyElement(stateFactories).rowInputFunction()).as("row input function of %s", aggregation).isPresent();
        }
    }

    // flat aggregation state, updated per aggregation or fused, produces the same rows as per-field
    // state for any mix of flat and per-field aggregations, group counts, masks, value encodings,
    // steps, spills, and update strips
    @Test
    public void testFlatAggregationStateMatchesPerField()
    {
        List<OracleAggregation> pool = createOracleAggregationPool();
        int flatSpills = 0;
        int flatStrips = 0;
        int fusedUpdates = 0;
        int singleFlatStates = 0;
        int singleFlatSpills = 0;
        for (int seed = 0; seed < ORACLE_ITERATIONS; seed++) {
            OracleCase oracleCase = OracleCase.draw(new Random(seed), pool);
            String description = "seed %s: %s".formatted(seed, oracleCase);
            try {
                List<Page> input = oracleCase.createInput();
                List<List<Object>> perField = runOracleCase(oracleCase, input, false, false, new DummySpillerFactory()).rows();
                DummySpillerFactory flatSpillerFactory = new DummySpillerFactory();
                List<List<Object>> flat = runOracleCase(oracleCase, input, true, false, flatSpillerFactory).rows();
                assertEqualsIgnoreOrder(flat, perField);
                DummySpillerFactory fusedSpillerFactory = new DummySpillerFactory();
                OracleRun fused = runOracleCase(oracleCase, input, true, true, fusedSpillerFactory);
                assertEqualsIgnoreOrder(fused.rows(), perField);
                if (oracleCase.canFuseFlatStateUpdates()) {
                    fusedUpdates++;
                }
                // count only spills of flat state
                if (flatSpillerFactory.getSpillsCount() > 0 && oracleCase.sharesFlatRows()) {
                    flatSpills++;
                }
                if (oracleCase.updatesFlatStateInStrips()) {
                    flatStrips++;
                }
                if (oracleCase.flatAggregationCount() == 1 && fused.requestedLoops()) {
                    singleFlatStates++;
                    // a final aggregation also spills, but without flat state for a single aggregation
                    if (oracleCase.steps().equals(ImmutableList.of(SINGLE)) && fusedSpillerFactory.getSpillsCount() > 0) {
                        singleFlatSpills++;
                    }
                }
            }
            catch (Exception | AssertionError e) {
                throw new AssertionError(description, e);
            }
        }
        assertThat(flatSpills).as("iterations that spill flat state").isGreaterThanOrEqualTo(ORACLE_ITERATIONS / 10);
        assertThat(flatStrips).as("iterations that update flat state in strips").isGreaterThanOrEqualTo(ORACLE_ITERATIONS / 10);
        assertThat(fusedUpdates).as("iterations that can fuse flat state updates").isGreaterThanOrEqualTo(ORACLE_ITERATIONS / 4);
        assertThat(singleFlatStates).as("iterations with flat state and a page to fuse of a single aggregation").isGreaterThanOrEqualTo(ORACLE_ITERATIONS / 10);
        assertThat(singleFlatSpills).as("iterations that spill flat state of a single aggregation").isPositive();
    }

    // a decimal sum has flat state even on its own when it adds raw input, and the counter of its overflows of the
    // 128-bit range, which is outside the flat rows, passes through partial output and spills; in a fused update, the
    // overflows of several members in one row, and in rows some member does not select, reach their counters, from
    // value and dictionary blocks alike
    @Test
    public void testDecimalOverflow()
            throws Exception
    {
        int groupCount = 1_000;
        BigInteger maxDecimal = MAX_UNSCALED_DECIMAL.toBigInteger();
        // the first page takes the sum of each group past the range, and the second takes it back to the group's number:
        // the odd positions of the first page overflow, through its last, and the even positions of the second, from its
        // first
        Page overflowing = createHugeDecimalPage(groupCount, _ -> maxDecimal, _ -> maxDecimal);
        List<Page> input = ImmutableList.of(
                overflowing,
                createHugeDecimalPage(groupCount, _ -> maxDecimal.negate(), group -> BigInteger.valueOf(group).subtract(maxDecimal)));
        // three times the largest decimal wraps around to a valid decimal, so only the counter tells that the sum is too large
        List<Page> overflowingInput = ImmutableList.of(overflowing, createHugeDecimalPage(groupCount, _ -> maxDecimal, _ -> BigInteger.ZERO));
        // the same input with the decimals in dictionary blocks, which the fused update reads through its loops for encoded pages
        List<Page> encodedOverflowingInput = overflowingInput.stream()
                .map(TestHashAggregationOperatorFlatState::withDictionaryHugeDecimals)
                .collect(toImmutableList());

        OracleCase sumCase = createDecimalCase(groupCount, ImmutableList.of(oracleAggregation("sum", true, ORACLE_HUGE_DECIMAL)), ImmutableList.of(-1), ImmutableList.of(SINGLE), false, OracleSpill.SETTINGS.getFirst());
        // the sum of each group is the group's number
        assertThat(runOracleCase(sumCase, input, false, false, new DummySpillerFactory()).rows())
                .allSatisfy(row -> assertThat(row.get(1)).isEqualTo(new SqlDecimal(BigInteger.valueOf((long) row.get(0)), 38, 2)));

        List<DecimalCase> decimalCases = ImmutableList.<DecimalCase>builder()
                .addAll(createDecimalCases(groupCount, ImmutableList.of(oracleAggregation("sum", true, ORACLE_HUGE_DECIMAL)), ImmutableList.of(-1), true))
                // an average alone runs the loop over every position, and matches per-field state on the overflowing input
                // only if each overflow reaches its counter exactly once
                .addAll(createDecimalCases(groupCount, ImmutableList.of(oracleAggregation("avg", true, ORACLE_HUGE_DECIMAL)), ImmutableList.of(-1), false))
                // the mask makes the batch run the loop over the selected members; the sum adds only the second row of each
                // group, which keeps it in range on the overflowing input, and the two averages overflow in the same rows in
                // opposite directions, so each overflow must reach its own counter
                .addAll(createDecimalCases(
                        groupCount,
                        ImmutableList.of(
                                oracleAggregation("sum", true, ORACLE_HUGE_DECIMAL),
                                oracleAggregation("avg", true, ORACLE_HUGE_DECIMAL),
                                oracleAggregation("avg", true, ORACLE_DECIMAL)),
                        ImmutableList.of(0, -1, -1),
                        false))
                .build();
        for (DecimalCase decimalCase : decimalCases) {
            OracleCase oracleCase = decimalCase.oracleCase();
            List<List<Object>> perField = runOracleCase(oracleCase, input, false, false, new DummySpillerFactory()).rows();
            DummySpillerFactory spillerFactory = new DummySpillerFactory();
            OracleRun run = runOracleCase(oracleCase, input, true, true, spillerFactory);
            assertEqualsIgnoreOrder(run.rows(), perField);
            assertThat(run.requestedLoops()).isTrue();
            // a spill or flush replaces the builder that counts the pages
            if (!oracleCase.spill().enabled() && !oracleCase.flushPartialEveryPage()) {
                assertThat(run.fusedPageCount()).isEqualTo(input.size());
            }
            assertThat(spillerFactory.getSpillsCount() > 0).isEqualTo(oracleCase.spill().enabled());
            for (List<Page> pages : ImmutableList.of(overflowingInput, encodedOverflowingInput)) {
                if (decimalCase.overflowOutOfRange()) {
                    assertTrinoExceptionThrownBy(() -> runOracleCase(oracleCase, pages, true, true, new DummySpillerFactory()))
                            .hasErrorCode(NUMERIC_VALUE_OUT_OF_RANGE);
                }
                else {
                    assertEqualsIgnoreOrder(
                            runOracleCase(oracleCase, pages, true, true, new DummySpillerFactory()).rows(),
                            runOracleCase(oracleCase, pages, false, false, new DummySpillerFactory()).rows());
                }
            }
        }
    }

    /**
     * @param overflowOutOfRange whether the aggregations fail on the overflowing input, or match per-field state on it
     */
    private record DecimalCase(OracleCase oracleCase, boolean overflowOutOfRange) {}

    private static List<DecimalCase> createDecimalCases(int groupCount, List<OracleAggregation> aggregations, List<Integer> masks, boolean overflowOutOfRange)
    {
        ImmutableList.Builder<DecimalCase> decimalCases = ImmutableList.builder();
        for (OracleSpill spill : OracleSpill.SETTINGS) {
            decimalCases.add(new DecimalCase(createDecimalCase(groupCount, aggregations, masks, ImmutableList.of(SINGLE), false, spill), overflowOutOfRange));
        }
        // the cases of partial and final steps run without spilling, which the single step covers: partial aggregation
        // does not spill, and final aggregation adds no raw input to fuse
        OracleSpill noSpill = OracleSpill.SETTINGS.getFirst();
        for (boolean flushPartialEveryPage : new boolean[] {false, true}) {
            decimalCases.add(new DecimalCase(createDecimalCase(groupCount, aggregations, masks, ImmutableList.of(PARTIAL, FINAL), flushPartialEveryPage, noSpill), overflowOutOfRange));
        }
        return decimalCases.build();
    }

    private static OracleCase createDecimalCase(int groupCount, List<OracleAggregation> aggregations, List<Integer> masks, List<Step> steps, boolean flushPartialEveryPage, OracleSpill spill)
    {
        return new OracleCase(
                ImmutableList.of(BIGINT),
                false,
                groupCount,
                4 * groupCount,
                2,
                ImmutableList.of(),
                0,
                aggregations,
                masks,
                steps,
                flushPartialEveryPage,
                spill,
                0);
    }

    // two rows for each group, with the key, value, and mask columns of the oracle, all values null but the huge
    // decimal and the decimal, which holds the huge decimal negated, and the first mask selecting the second row of each
    // group
    private static Page createHugeDecimalPage(int groupCount, IntFunction<BigInteger> firstValue, IntFunction<BigInteger> secondValue)
    {
        BlockBuilder keys = BIGINT.createFixedSizeBlockBuilder(2 * groupCount);
        BlockBuilder values = ORACLE_VALUE_TYPES.get(ORACLE_HUGE_DECIMAL).createBlockBuilder(null, 2 * groupCount);
        BlockBuilder negatedValues = ORACLE_VALUE_TYPES.get(ORACLE_DECIMAL).createBlockBuilder(null, 2 * groupCount);
        BlockBuilder secondRows = BOOLEAN.createFixedSizeBlockBuilder(2 * groupCount);
        for (int group = 0; group < groupCount; group++) {
            for (int row = 0; row < 2; row++) {
                BIGINT.writeLong(keys, group);
                BigInteger value = (row == 0 ? firstValue : secondValue).apply(group);
                writeNativeValue(ORACLE_VALUE_TYPES.get(ORACLE_HUGE_DECIMAL), values, Int128.valueOf(value));
                writeNativeValue(ORACLE_VALUE_TYPES.get(ORACLE_DECIMAL), negatedValues, Int128.valueOf(value.negate()));
                BOOLEAN.writeBoolean(secondRows, row == 1);
            }
        }
        Block[] blocks = new Block[1 + ORACLE_VALUE_TYPES.size() + 2];
        blocks[0] = keys.build();
        for (int channel = 1; channel <= ORACLE_VALUE_TYPES.size(); channel++) {
            blocks[channel] = RunLengthEncodedBlock.create(ORACLE_VALUE_TYPES.get(channel - 1), null, 2 * groupCount);
        }
        blocks[1 + ORACLE_HUGE_DECIMAL] = values.build();
        blocks[1 + ORACLE_DECIMAL] = negatedValues.build();
        blocks[1 + ORACLE_VALUE_TYPES.size()] = secondRows.build();
        blocks[2 + ORACLE_VALUE_TYPES.size()] = RunLengthEncodedBlock.create(BOOLEAN, true, 2 * groupCount);
        return new Page(blocks);
    }

    // the page with its huge decimals and decimals in dictionary blocks
    private static Page withDictionaryHugeDecimals(Page page)
    {
        int positionCount = page.getPositionCount();
        Block[] blocks = new Block[page.getChannelCount()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = page.getBlock(channel);
        }
        for (int channel : new int[] {1 + ORACLE_HUGE_DECIMAL, 1 + ORACLE_DECIMAL}) {
            blocks[channel] = DictionaryBlock.create(positionCount, blocks[channel], IntStream.range(0, positionCount).toArray());
        }
        return new Page(positionCount, blocks);
    }

    private OracleRun runOracleCase(
            OracleCase oracleCase,
            List<Page> input,
            boolean flatAggregationState,
            boolean fusedAggregationUpdate,
            DummySpillerFactory spillerFactory)
            throws Exception
    {
        // used only by this run, so its requests tell whether the run had a page to fuse
        FusedAggregationCompiler runCompiler = new FusedAggregationCompiler();
        long fusedPageCount = 0;
        int keyCount = oracleCase.keyTypes().size();
        List<Integer> keyChannels = IntStream.range(0, keyCount).boxed().collect(toImmutableList());
        List<Page> pages = input;
        for (Step step : oracleCase.steps()) {
            ImmutableList.Builder<AggregatorFactory> aggregatorFactories = ImmutableList.builder();
            for (int i = 0; i < oracleCase.aggregations().size(); i++) {
                OracleAggregation aggregation = oracleCase.aggregations().get(i);
                if (step.isInputRaw()) {
                    List<Integer> inputChannels = aggregation.arguments().stream()
                            .map(argument -> keyCount + argument)
                            .collect(toImmutableList());
                    int mask = oracleCase.masks().get(i);
                    OptionalInt maskChannel = mask < 0 ? OptionalInt.empty() : OptionalInt.of(keyCount + ORACLE_VALUE_TYPES.size() + mask);
                    aggregatorFactories.add(aggregation.createAggregatorFactory(step, inputChannels, maskChannel));
                }
                else {
                    aggregatorFactories.add(aggregation.createAggregatorFactory(step, ImmutableList.of(keyCount + i), OptionalInt.empty()));
                }
            }

            boolean spillEnabled = !step.isOutputPartial() && oracleCase.spill().enabled();
            // an aggregation that cannot spill keeps the whole operator in memory
            boolean spills = spillEnabled && oracleCase.aggregations().stream().allMatch(OracleAggregation::spillable);
            HashAggregationOperatorFactory operatorFactory = new HashAggregationOperatorFactory(
                    0,
                    new PlanNodeId("test"),
                    oracleCase.keyTypes(),
                    keyChannels,
                    ImmutableList.of(),
                    step,
                    false,
                    aggregatorFactories.build(),
                    OptionalInt.empty(),
                    10,
                    // flushing after every page or never keeps the partial rows independent of the state size
                    Optional.of(oracleCase.flushPartialEveryPage() ? DataSize.ofBytes(1) : DataSize.of(1, GIGABYTE)),
                    OptionalInt.empty(),
                    spillEnabled,
                    succinctBytes(oracleCase.spill().memoryLimitForMerge()),
                    succinctBytes(oracleCase.spill().memoryLimitForMergeWithMemory()),
                    spillerFactory,
                    hashStrategyCompiler,
                    runCompiler,
                    Optional.empty(),
                    DEFAULT_GRANULARITY);
            DriverContext driverContext = createDriverContext(spills ? oracleCase.spill().memoryLimitForMerge() : Integer.MAX_VALUE, flatAggregationState, fusedAggregationUpdate);
            ImmutableList.Builder<Page> output = ImmutableList.builder();
            try (Operator operator = operatorFactory.createOperator(driverContext)) {
                output.addAll(toPagesPartial(operator, pages.iterator(), !spills || oracleCase.spill().revokeMemoryWhenAddingPages()));
                if (((HashAggregationOperator) operator).getAggregationBuilder() instanceof InMemoryHashAggregationBuilder aggregationBuilder) {
                    fusedPageCount += aggregationBuilder.getFusedPageCount();
                }
                output.addAll(finishOperator(operator));
            }
            pages = output.build();
        }

        List<Type> outputTypes = ImmutableList.<Type>builder()
                .addAll(oracleCase.keyTypes())
                .addAll(oracleCase.aggregations().stream()
                        .map(aggregation -> aggregation.function().getFinalType())
                        .iterator())
                .build();
        List<List<Object>> rows = new ArrayList<>();
        for (Page page : pages) {
            for (int position = 0; position < page.getPositionCount(); position++) {
                List<Object> row = new ArrayList<>();
                for (int channel = 0; channel < outputTypes.size(); channel++) {
                    row.add(outputTypes.get(channel).getObjectValue(page.getBlock(channel), position));
                }
                rows.add(row);
            }
        }
        assertThat(rows).hasSize(oracleCase.groupCount());
        return new OracleRun(rows, runCompiler.getFusedUpdatesStats().getRequestCount() > 0, fusedPageCount);
    }

    /**
     * @param requestedLoops whether an operator had a page to fuse, since the fused update requests its loops on the first one
     * @param fusedPageCount the pages that fused updates added, without those of operators that can spill or have flushed
     */
    private record OracleRun(List<List<Object>> rows, boolean requestedLoops, long fusedPageCount) {}

    private static List<OracleAggregation> createOracleAggregationPool()
    {
        List<OracleAggregation> pool = ImmutableList.of(
                // every state is fixed-width, so these can share flat rows
                oracleAggregation("count", true),
                oracleAggregation("count", true, ORACLE_BIGINT),
                oracleAggregation("count", true, ORACLE_VARCHAR),
                oracleAggregation("count_if", true, ORACLE_BOOLEAN),
                oracleAggregation("sum", true, ORACLE_BIGINT),
                oracleAggregation("sum", true, ORACLE_DOUBLE),
                oracleAggregation("sum", true, ORACLE_INTERVAL_DAY_TIME),
                oracleAggregation("avg", true, ORACLE_BIGINT),
                oracleAggregation("avg", true, ORACLE_DOUBLE),
                oracleAggregation("min", true, ORACLE_BIGINT),
                oracleAggregation("max", true, ORACLE_DOUBLE),
                oracleAggregation("max", true, ORACLE_BOOLEAN),
                oracleAggregation("min", true, ORACLE_DATE),
                oracleAggregation("min_by", true, ORACLE_BIGINT, ORACLE_DOUBLE),
                oracleAggregation("max_by", true, ORACLE_DOUBLE, ORACLE_DATE),
                oracleAggregation("max_by", true, ORACLE_BOOLEAN, ORACLE_BIGINT),
                oracleAggregation("arbitrary", true, ORACLE_DOUBLE),
                oracleAggregation("arbitrary", true, ORACLE_BOOLEAN),
                oracleAggregation("bool_and", true, ORACLE_BOOLEAN),
                oracleAggregation("bool_or", true, ORACLE_BOOLEAN),
                // unlike the rest of this group, their states update in a default method every class of the state shares,
                // so they keep their own state
                oracleAggregation("variance", false, ORACLE_BIGINT),
                oracleAggregation("corr", false, ORACLE_DOUBLE, ORACLE_OTHER_DOUBLE),
                // two arguments; the input function ignores the second, the maximum standard error
                oracleAggregation("approx_distinct", true, ORACLE_BOOLEAN, ORACLE_OTHER_DOUBLE),
                oracleAggregation("bitwise_and_agg", true, ORACLE_BIGINT),
                oracleAggregation("checksum", true, ORACLE_BIGINT),
                oracleAggregation("sum", true, ORACLE_DECIMAL),
                oracleAggregation("avg", true, ORACLE_DECIMAL),
                oracleAggregation("sum", true, ORACLE_SHORT_DECIMAL),
                oracleAggregation("avg", true, ORACLE_SHORT_DECIMAL),
                // the running sum overflows the 128-bit range and later returns into it, while the average of in-range values always fits
                oracleAggregation("avg", true, ORACLE_HUGE_DECIMAL),
                // object values with a fixed-size flat form
                oracleAggregation("max", true, ORACLE_DECIMAL),
                oracleAggregation("min", true, ORACLE_TIMESTAMP),
                oracleAggregation("max_by", true, ORACLE_UUID, ORACLE_BIGINT),
                oracleAggregation("min_by", true, ORACLE_TIMESTAMP_TZ, ORACLE_HUGE_DECIMAL),
                oracleAggregation("arbitrary", true, ORACLE_TIMESTAMP_TZ),
                // some state is variable-width or comes from a custom factory, so these keep their own state
                oracleAggregation("approx_distinct", false, ORACLE_BIGINT),
                oracleAggregation("array_agg", false, ORACLE_BIGINT),
                oracleAggregation("max", false, ORACLE_VARCHAR),
                oracleAggregation("min_by", false, ORACLE_VARCHAR, ORACLE_BIGINT),
                oracleAggregation("max_by", false, ORACLE_BIGINT, ORACLE_VARCHAR),
                oracleAggregation("count", OracleAggregationKind.DISTINCT, false, ORACLE_BIGINT),
                oracleAggregation("sum", OracleAggregationKind.DISTINCT, false, ORACLE_DOUBLE),
                oracleAggregation("array_agg", OracleAggregationKind.ORDERED, false, ORACLE_BIGINT));

        // the oracle only exercises flat state while the pool's flat aggregations still get flat states
        for (OracleAggregation aggregation : pool) {
            assertThat(aggregation.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()).getFlatStateFactories().isPresent())
                    .as("flat states of %s", aggregation)
                    .isEqualTo(aggregation.flat());
        }
        return pool;
    }

    private static OracleAggregation oracleAggregation(String name, boolean flat, int... arguments)
    {
        return oracleAggregation(name, OracleAggregationKind.PLAIN, flat, arguments);
    }

    private static OracleAggregation oracleAggregation(String name, OracleAggregationKind kind, boolean flat, int... arguments)
    {
        List<Integer> argumentList = ImmutableList.copyOf(Ints.asList(arguments));
        List<Type> argumentTypes = argumentList.stream()
                .map(ORACLE_VALUE_TYPES::get)
                .collect(toImmutableList());
        TestingAggregationFunction function = FUNCTION_RESOLUTION.getAggregateFunction(name, fromTypes(argumentTypes));
        return new OracleAggregation(name, function, argumentList, kind, flat);
    }

    private DriverContext createDriverContext(long memoryLimit, boolean flatAggregationState, boolean fusedAggregationUpdate)
    {
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(FLAT_AGGREGATION_STATE_ENABLED, Boolean.toString(flatAggregationState))
                .setSystemProperty(FUSED_AGGREGATION_UPDATE_ENABLED, Boolean.toString(fusedAggregationUpdate))
                .build();
        return TestingTaskContext.builder(executor, scheduledExecutor, session)
                .setMemoryPoolSize(succinctBytes(memoryLimit))
                .build()
                .addPipelineContext(0, true, true, false)
                .addDriverContext();
    }

    private enum OracleAggregationKind
    {
        PLAIN, DISTINCT, ORDERED
    }

    private record OracleAggregation(String name, TestingAggregationFunction function, List<Integer> arguments, OracleAggregationKind kind, boolean flat)
    {
        AggregatorFactory createAggregatorFactory(Step step, List<Integer> inputChannels, OptionalInt maskChannel)
        {
            AccumulatorFactory accumulatorFactory = switch (kind) {
                case PLAIN -> function.getFactory();
                case DISTINCT -> function.getDistinctFactory();
                // the aggregation orders by its own argument
                case ORDERED -> new OrderedAccumulatorFactory(
                        function.getFactory(),
                        function.getParameterTypes(),
                        ImmutableList.of(0),
                        ImmutableList.of(0),
                        ImmutableList.of(ASC_NULLS_LAST),
                        new PagesIndex.TestingFactory(false),
                        true,
                        new FlatSortCodecCompiler(new TypeOperators()));
            };
            return new AggregatorFactory(
                    accumulatorFactory,
                    step,
                    function.getIntermediateType(),
                    function.getFinalType(),
                    inputChannels,
                    maskChannel,
                    spillable(),
                    ImmutableList.of());
        }

        // like the planner, distinct and ordered aggregations disable spilling
        boolean spillable()
        {
            return kind == OracleAggregationKind.PLAIN;
        }

        // hash aggregation fuses the updates of flat states, unless they are InOut or conditionally updated
        boolean fuses()
        {
            return flat && !IN_OUT_AGGREGATIONS.contains(name) && !CONDITIONALLY_UPDATED_AGGREGATIONS.contains(name);
        }

        // without a mask, an aggregation is fused even on its own if its states have several fields
        boolean fusesAlone()
        {
            return fuses() && createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()).getFlatStateFactories().orElseThrow().stream()
                    .mapToInt(FlatStateFactory::rowFieldCount)
                    .sum() > 1;
        }

        @Override
        public String toString()
        {
            String argumentNames = arguments.stream()
                    .map(argument -> ORACLE_VALUE_TYPES.get(argument).getDisplayName())
                    .collect(joining(", "));
            return switch (kind) {
                case PLAIN -> "%s(%s)".formatted(name, argumentNames);
                case DISTINCT -> "%s(DISTINCT %s)".formatted(name, argumentNames);
                case ORDERED -> "%s(%2$s ORDER BY %2$s)".formatted(name, argumentNames);
            };
        }
    }

    private record OracleSpill(boolean enabled, boolean revokeMemoryWhenAddingPages, long memoryLimitForMerge, long memoryLimitForMergeWithMemory)
    {
        // the spill settings of testHashAggregation
        static final List<OracleSpill> SETTINGS = ImmutableList.of(
                new OracleSpill(false, false, 0, 0),
                new OracleSpill(true, true, 8, Integer.MAX_VALUE),
                new OracleSpill(true, false, 8, Integer.MAX_VALUE),
                new OracleSpill(true, true, 0, 0),
                new OracleSpill(true, false, 0, 0),
                new OracleSpill(true, true, 8, 0),
                new OracleSpill(true, false, 8, 0));
    }

    private record OracleCase(
            List<Type> keyTypes,
            boolean nullGroupKey,
            int groupCount,
            int rowCount,
            int pageCount,
            List<Double> valueNullRates,
            double maskNullRate,
            List<OracleAggregation> aggregations,
            List<Integer> masks,
            List<Step> steps,
            boolean flushPartialEveryPage,
            OracleSpill spill,
            long inputSeed)
    {
        static OracleCase draw(Random random, List<OracleAggregation> pool)
        {
            List<Type> keyTypes = switch (random.nextInt(3)) {
                case 0 -> ImmutableList.of(BIGINT);
                case 1 -> ImmutableList.of(VARCHAR);
                default -> ImmutableList.of(BIGINT, VARCHAR);
            };
            // a slab holds at most MAX_SLAB_BYTES (512 KiB less 64 bytes) of rows, so tens of thousands of groups span several slabs
            int groupCount = switch (random.nextInt(4)) {
                case 0 -> 1;
                case 1 -> 2 + random.nextInt(100);
                case 2 -> 100 + random.nextInt(5_000);
                default -> 40_000 + random.nextInt(40_000);
            };
            int rowCount = groupCount == 1 ? 1 + random.nextInt(5_000) : groupCount + random.nextInt(2 * groupCount);

            List<Step> steps = switch (random.nextInt(3)) {
                case 0 -> ImmutableList.of(SINGLE);
                case 1 -> ImmutableList.of(PARTIAL, FINAL);
                default -> ImmutableList.of(PARTIAL, INTERMEDIATE, FINAL);
            };
            // a quarter of the cases have a single aggregation, one that has flat state on its own
            boolean single = random.nextInt(4) == 0;
            // the planner runs distinct and ordered aggregations in a single step
            List<OracleAggregation> candidates = pool.stream()
                    .filter(aggregation -> steps.size() == 1 || aggregation.kind() == OracleAggregationKind.PLAIN)
                    .filter(aggregation -> !single || aggregation.fusesAlone())
                    .collect(toImmutableList());
            int aggregationCount = single ? 1 : 1 + random.nextInt(12);
            ImmutableList.Builder<OracleAggregation> aggregations = ImmutableList.builder();
            ImmutableList.Builder<Integer> masks = ImmutableList.builder();
            for (int i = 0; i < aggregationCount; i++) {
                aggregations.add(candidates.get(random.nextInt(candidates.size())));
                // half have no mask, the rest use one of the two mask columns; a single aggregation has flat state only without a mask
                masks.add(single ? -1 : max(-1, random.nextInt(4) - 2));
            }

            List<Double> nullRateOptions = ImmutableList.of(0.0, 0.0, 0.3, 0.9, 1.0);
            ImmutableList.Builder<Double> valueNullRates = ImmutableList.builder();
            for (int i = 0; i < ORACLE_VALUE_TYPES.size(); i++) {
                valueNullRates.add(nullRateOptions.get(random.nextInt(nullRateOptions.size())));
            }

            return new OracleCase(
                    keyTypes,
                    random.nextBoolean(),
                    groupCount,
                    rowCount,
                    1 + random.nextInt(20),
                    valueNullRates.build(),
                    random.nextBoolean() ? 0.0 : 0.2,
                    aggregations.build(),
                    masks.build(),
                    steps,
                    random.nextBoolean(),
                    OracleSpill.SETTINGS.get(random.nextInt(OracleSpill.SETTINGS.size())),
                    random.nextLong());
        }

        long flatAggregationCount()
        {
            return aggregations.stream().filter(OracleAggregation::flat).count();
        }

        // two or more flat aggregations always use flat rows
        boolean sharesFlatRows()
        {
            return flatAggregationCount() >= 2;
        }

        // two or more aggregations can fuse their updates, and the flat rows of every group fit in cache;
        // whether a page then runs a fused loop depends on which aggregations select every position of it
        boolean canFuseFlatStateUpdates()
        {
            return aggregations.stream().filter(OracleAggregation::fuses).count() >= 2 && flatStateRowsBytes() <= MAX_CACHED_STATE_ROWS_BYTES;
        }

        // the flat rows of every group outgrow the cache, and each input page spans several strips
        boolean updatesFlatStateInStrips()
        {
            return sharesFlatRows() && flatStateRowsBytes() > MAX_CACHED_STATE_ROWS_BYTES && rowCount / pageCount > STATE_ROWS_STRIP_POSITIONS;
        }

        private long flatStateRowsBytes()
        {
            List<FlatStateFactory<?>> flatStateFactories = aggregations.stream()
                    .map(aggregation -> aggregation.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()).getFlatStateFactories())
                    .flatMap(Optional::stream)
                    .flatMap(List::stream)
                    .collect(toImmutableList());
            FlatStateRows rows = FlatAggregationStateLayout.create(flatStateFactories).orElseThrow().createRows();
            rows.ensureCapacity(groupCount);
            return rows.retainedSizeInBytes();
        }

        List<Page> createInput()
        {
            Random random = new Random(inputSeed);
            Random encodings = new Random(~inputSeed);
            List<Type> types = ImmutableList.<Type>builder()
                    .addAll(keyTypes)
                    .addAll(ORACLE_VALUE_TYPES)
                    .add(BOOLEAN, BOOLEAN)
                    .build();
            int rowsPerPage = ceilDiv(rowCount, pageCount);
            ImmutableList.Builder<Page> pages = ImmutableList.builder();
            PageBuilder pageBuilder = new PageBuilder(types);
            for (int row = 0; row < rowCount; row++) {
                // every group gets a row before groups repeat
                int group = row < groupCount ? row : random.nextInt(groupCount);
                pageBuilder.declarePosition();
                int channel = 0;
                boolean nullKey = nullGroupKey && group == 0;
                if (keyTypes.size() == 1) {
                    Type keyType = keyTypes.getFirst();
                    Object key;
                    if (keyType == BIGINT) {
                        key = group * 31L - 1_000;
                    }
                    else {
                        key = utf8Slice("group-" + group);
                    }
                    writeNativeValue(keyType, pageBuilder.getBlockBuilder(channel++), nullKey ? null : key);
                }
                else {
                    writeNativeValue(BIGINT, pageBuilder.getBlockBuilder(channel++), nullKey ? null : (long) (group % 13));
                    writeNativeValue(VARCHAR, pageBuilder.getBlockBuilder(channel++), utf8Slice("group-" + group / 13));
                }
                for (int value = 0; value < ORACLE_VALUE_TYPES.size(); value++) {
                    Object nativeValue = switch (value) {
                        case ORACLE_BIGINT -> (long) random.nextInt(2_001) - 1_000;
                        case ORACLE_DOUBLE -> random.nextGaussian() * 100;
                        case ORACLE_BOOLEAN -> random.nextBoolean();
                        case ORACLE_DATE -> (long) random.nextInt(20_000);
                        case ORACLE_VARCHAR -> utf8Slice("value-" + random.nextInt(500));
                        case ORACLE_DECIMAL -> Int128.valueOf(random.nextLong());
                        case ORACLE_OTHER_DOUBLE -> random.nextGaussian() * 10;
                        case ORACLE_SHORT_DECIMAL -> random.nextLong(-999_999_999_999L, 1_000_000_000_000L);
                        case ORACLE_HUGE_DECIMAL -> {
                            BigInteger magnitude = MAX_UNSCALED_DECIMAL.toBigInteger().subtract(BigInteger.valueOf(random.nextInt(1_000_000)));
                            yield Int128.valueOf(random.nextBoolean() ? magnitude : magnitude.negate());
                        }
                        case ORACLE_TIMESTAMP -> new LongTimestamp(random.nextLong(-1_000_000_000_000L, 1_000_000_000_000L), random.nextInt(1_000) * 1_000);
                        case ORACLE_TIMESTAMP_TZ -> LongTimestampWithTimeZone.fromEpochMillisAndFraction(
                                random.nextLong(-1_000_000_000_000L, 1_000_000_000_000L),
                                random.nextInt(1_000_000) * 1_000,
                                random.nextBoolean() ? UTC_KEY : getTimeZoneKey("Asia/Kathmandu"));
                        case ORACLE_UUID -> javaUuidToTrinoUuid(new UUID(random.nextLong(), random.nextLong()));
                        case ORACLE_INTERVAL_DAY_TIME -> random.nextLong(-1_000_000_000_000L, 1_000_000_000_000L);
                        default -> throw new IllegalArgumentException("Unknown value column: " + value);
                    };
                    boolean isNull = random.nextDouble() < valueNullRates.get(value);
                    writeNativeValue(ORACLE_VALUE_TYPES.get(value), pageBuilder.getBlockBuilder(channel++), isNull ? null : nativeValue);
                }
                for (int mask = 0; mask < 2; mask++) {
                    boolean isNull = random.nextDouble() < maskNullRate;
                    boolean maskValue = random.nextBoolean();
                    writeNativeValue(BOOLEAN, pageBuilder.getBlockBuilder(channel++), isNull ? null : maskValue);
                }
                if (pageBuilder.getPositionCount() == rowsPerPage) {
                    pages.add(encodeValues(pageBuilder.build(), encodings));
                    pageBuilder.reset();
                }
            }
            if (!pageBuilder.isEmpty()) {
                pages.add(encodeValues(pageBuilder.build(), encodings));
            }
            return pages.build();
        }

        // a value column may arrive as a dictionary or run-length encoded block
        private Page encodeValues(Page page, Random random)
        {
            int positionCount = page.getPositionCount();
            Block[] blocks = new Block[page.getChannelCount()];
            for (int channel = 0; channel < blocks.length; channel++) {
                Block block = page.getBlock(channel);
                if (channel >= keyTypes.size() && channel < keyTypes.size() + ORACLE_VALUE_TYPES.size()) {
                    block = switch (random.nextInt(4)) {
                        case 0 -> DictionaryBlock.create(positionCount, block, random.ints(positionCount, 0, positionCount).toArray());
                        case 1 -> RunLengthEncodedBlock.create(block.getSingleValueBlock(random.nextInt(positionCount)), positionCount);
                        default -> block;
                    };
                }
                blocks[channel] = block;
            }
            return new Page(positionCount, blocks);
        }

        @Override
        public String toString()
        {
            String aggregationList = IntStream.range(0, aggregations.size())
                    .mapToObj(i -> aggregations.get(i) + (masks.get(i) < 0 ? "" : " FILTER mask" + masks.get(i)))
                    .collect(joining(", "));
            return toStringHelper(this)
                    .add("keyTypes", keyTypes)
                    .add("nullGroupKey", nullGroupKey)
                    .add("groupCount", groupCount)
                    .add("rowCount", rowCount)
                    .add("pageCount", pageCount)
                    .add("valueNullRates", valueNullRates)
                    .add("maskNullRate", maskNullRate)
                    .add("aggregations", aggregationList)
                    .add("steps", steps)
                    .add("flushPartialEveryPage", flushPartialEveryPage)
                    .add("spill", spill)
                    .toString();
        }
    }
}
