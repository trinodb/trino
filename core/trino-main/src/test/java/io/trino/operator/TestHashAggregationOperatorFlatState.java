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
import com.google.common.primitives.Ints;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.HashAggregationOperator.HashAggregationOperatorFactory;
import io.trino.operator.aggregation.AccumulatorFactory;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.OrderedAccumulatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.aggregation.state.FlatAggregationStateLayout;
import io.trino.operator.aggregation.state.FlatStateFactory;
import io.trino.operator.aggregation.state.FlatStateRows;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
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
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.stream.IntStream;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.FLAT_AGGREGATION_STATE_ENABLED;
import static io.trino.memory.context.CoarseGrainLocalMemoryContext.DEFAULT_GRANULARITY;
import static io.trino.operator.OperatorAssertion.toPages;
import static io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder.MAX_CACHED_STATE_ROWS_BYTES;
import static io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder.STATE_ROWS_STRIP_POSITIONS;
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
    private static final List<Type> ORACLE_VALUE_TYPES = ImmutableList.of(
            BIGINT, DOUBLE, BOOLEAN, DATE, VARCHAR, createDecimalType(38, 2), DOUBLE, createDecimalType(12, 2), createDecimalType(38, 2), TIMESTAMP_NANOS, TIMESTAMP_TZ_NANOS, UuidType.UUID);

    private final ExecutorService executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
    private final ScheduledExecutorService scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));
    private final FlatHashStrategyCompiler hashStrategyCompiler = new FlatHashStrategyCompiler(new TypeOperators(), new NullSafeHashCompiler(new TypeOperators()));

    @AfterAll
    public void tearDown()
    {
        executor.shutdownNow();
        scheduledExecutor.shutdownNow();
    }

    // flat aggregation state produces the same rows as per-field state for any mix of
    // flat and per-field aggregations, group counts, masks, steps, spills, and update strips
    @Test
    public void testFlatAggregationStateMatchesPerField()
    {
        List<OracleAggregation> pool = createOracleAggregationPool();
        int flatSpills = 0;
        int flatStrips = 0;
        for (int seed = 0; seed < ORACLE_ITERATIONS; seed++) {
            OracleCase oracleCase = OracleCase.draw(new Random(seed), pool);
            String description = "seed %s: %s".formatted(seed, oracleCase);
            try {
                List<Page> input = oracleCase.createInput();
                List<List<Object>> perField = runOracleCase(oracleCase, input, false, new DummySpillerFactory());
                DummySpillerFactory flatSpillerFactory = new DummySpillerFactory();
                List<List<Object>> flat = runOracleCase(oracleCase, input, true, flatSpillerFactory);
                assertEqualsIgnoreOrder(flat, perField);
                // count only spills of flat state: flat rows are built only for two or more flat aggregations
                if (flatSpillerFactory.getSpillsCount() > 0 && oracleCase.aggregations().stream().filter(OracleAggregation::flat).count() >= 2) {
                    flatSpills++;
                }
                if (oracleCase.updatesFlatStateInStrips()) {
                    flatStrips++;
                }
            }
            catch (RuntimeException | AssertionError e) {
                throw new AssertionError(description, e);
            }
        }
        assertThat(flatSpills).as("iterations that spill flat state").isGreaterThanOrEqualTo(ORACLE_ITERATIONS / 10);
        assertThat(flatStrips).as("iterations that update flat state in strips").isGreaterThanOrEqualTo(ORACLE_ITERATIONS / 10);
    }

    private List<List<Object>> runOracleCase(OracleCase oracleCase, List<Page> input, boolean flatAggregationState, DummySpillerFactory spillerFactory)
    {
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
                    spillEnabled,
                    succinctBytes(oracleCase.spill().memoryLimitForMerge()),
                    succinctBytes(oracleCase.spill().memoryLimitForMergeWithMemory()),
                    spillerFactory,
                    hashStrategyCompiler,
                    Optional.empty(),
                    DEFAULT_GRANULARITY);
            DriverContext driverContext = createDriverContext(spills ? oracleCase.spill().memoryLimitForMerge() : Integer.MAX_VALUE, flatAggregationState);
            pages = toPages(operatorFactory, driverContext, pages, !spills || oracleCase.spill().revokeMemoryWhenAddingPages());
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
        return rows;
    }

    private static List<OracleAggregation> createOracleAggregationPool()
    {
        List<OracleAggregation> pool = ImmutableList.of(
                // every state is fixed-width, so these share flat rows
                oracleAggregation("count", true),
                oracleAggregation("count", true, ORACLE_BIGINT),
                oracleAggregation("count", true, ORACLE_VARCHAR),
                oracleAggregation("count_if", true, ORACLE_BOOLEAN),
                oracleAggregation("sum", true, ORACLE_BIGINT),
                oracleAggregation("sum", true, ORACLE_DOUBLE),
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
                oracleAggregation("variance", true, ORACLE_BIGINT),
                oracleAggregation("stddev", true, ORACLE_DOUBLE),
                oracleAggregation("skewness", true, ORACLE_DOUBLE),
                oracleAggregation("covar_samp", true, ORACLE_DOUBLE, ORACLE_OTHER_DOUBLE),
                oracleAggregation("corr", true, ORACLE_DOUBLE, ORACLE_OTHER_DOUBLE),
                oracleAggregation("regr_slope", true, ORACLE_DOUBLE, ORACLE_OTHER_DOUBLE),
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

    private DriverContext createDriverContext(long memoryLimit, boolean flatAggregationState)
    {
        Session session = Session.builder(TEST_SESSION)
                .setSystemProperty(FLAT_AGGREGATION_STATE_ENABLED, Boolean.toString(flatAggregationState))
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
            // the planner runs distinct and ordered aggregations in a single step
            List<OracleAggregation> candidates = pool.stream()
                    .filter(aggregation -> steps.size() == 1 || aggregation.kind() == OracleAggregationKind.PLAIN)
                    .collect(toImmutableList());
            int aggregationCount = 2 + random.nextInt(11);
            ImmutableList.Builder<OracleAggregation> aggregations = ImmutableList.builder();
            ImmutableList.Builder<Integer> masks = ImmutableList.builder();
            for (int i = 0; i < aggregationCount; i++) {
                aggregations.add(candidates.get(random.nextInt(candidates.size())));
                // half have no mask, the rest use one of the two mask columns
                masks.add(max(-1, random.nextInt(4) - 2));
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

        // the flat rows of every group outgrow the cache, and each input page spans several strips
        boolean updatesFlatStateInStrips()
        {
            if (aggregations.stream().filter(OracleAggregation::flat).count() < 2) {
                return false;
            }
            List<FlatStateFactory<?>> flatStateFactories = aggregations.stream()
                    .map(aggregation -> aggregation.createAggregatorFactory(SINGLE, ImmutableList.of(), OptionalInt.empty()).getFlatStateFactories())
                    .flatMap(Optional::stream)
                    .flatMap(List::stream)
                    .collect(toImmutableList());
            FlatStateRows rows = FlatAggregationStateLayout.create(flatStateFactories).orElseThrow().createRows();
            rows.ensureCapacity(groupCount);
            return rows.retainedSizeInBytes() > MAX_CACHED_STATE_ROWS_BYTES && rowCount / pageCount > STATE_ROWS_STRIP_POSITIONS;
        }

        List<Page> createInput()
        {
            Random random = new Random(inputSeed);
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
                    pages.add(pageBuilder.build());
                    pageBuilder.reset();
                }
            }
            if (!pageBuilder.isEmpty()) {
                pages.add(pageBuilder.build());
            }
            return pages.build();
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
