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
import com.google.common.primitives.Longs;
import io.airlift.units.DataSize;
import io.trino.RowPagesBuilder;
import io.trino.Session;
import io.trino.jmh.Benchmarks;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.HashAggregationOperator.HashAggregationOperatorFactory;
import io.trino.operator.aggregation.AggregatorFactory;
import io.trino.operator.aggregation.TestingAggregationFunction;
import io.trino.operator.aggregation.builder.FusedAggregationCompiler;
import io.trino.operator.aggregation.builder.InMemoryHashAggregationBuilder;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.spi.type.UuidType;
import io.trino.spiller.SpillerFactory;
import io.trino.sql.gen.JoinCompiler;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.testing.MaterializedRow;
import io.trino.testing.TestingTaskContext;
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

import java.util.Collections;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.IntFunction;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.concurrent.Threads.daemonThreadsNamed;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.airlift.units.DataSize.succinctBytes;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.FLAT_AGGREGATION_STATE_ENABLED;
import static io.trino.SystemSessionProperties.FUSED_AGGREGATION_UPDATE_ENABLED;
import static io.trino.block.BlockAssertions.createDoubleSequenceBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.memory.context.CoarseGrainLocalMemoryContext.DEFAULT_GRANULARITY;
import static io.trino.operator.BenchmarkHashAndStreamingAggregationOperators.Context.ROWS_PER_PAGE;
import static io.trino.operator.OperatorAssertion.toMaterializedResult;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.TimestampType.TIMESTAMP_NANOS;
import static io.trino.spi.type.TypeUtils.writeNativeValue;
import static io.trino.spi.type.UuidType.javaUuidToTrinoUuid;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static java.lang.Math.toIntExact;
import static java.util.concurrent.Executors.newCachedThreadPool;
import static java.util.concurrent.Executors.newScheduledThreadPool;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.openjdk.jmh.annotations.Mode.AverageTime;
import static org.openjdk.jmh.annotations.Scope.Thread;

@State(Thread)
@OutputTimeUnit(MILLISECONDS)
@BenchmarkMode(AverageTime)
@Fork(value = 3, jvmArgsAppend = "--add-modules=jdk.incubator.vector")
@Warmup(iterations = 10)
@Measurement(iterations = 10, time = 2, timeUnit = SECONDS)
public class BenchmarkHashAndStreamingAggregationOperators
{
    private static final TypeOperators TYPE_OPERATORS = new TypeOperators();
    private static final Type LONG_DECIMAL = createDecimalType(38, 2);
    private static final Type SHORT_DECIMAL = createDecimalType(12, 2);

    private static final List<String> AGGREGATION_MIXES = ImmutableList.of("count_sum", "mix4", "mix10", "decimal", "object_min_max");

    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final TestingAggregationFunction LONG_SUM = FUNCTION_RESOLUTION.getAggregateFunction("sum", fromTypes(BIGINT));
    private static final TestingAggregationFunction COUNT = FUNCTION_RESOLUTION.getAggregateFunction("count", ImmutableList.of());
    private static final TestingAggregationFunction LONG_COUNT = FUNCTION_RESOLUTION.getAggregateFunction("count", fromTypes(BIGINT));
    private static final TestingAggregationFunction DOUBLE_AVERAGE = FUNCTION_RESOLUTION.getAggregateFunction("avg", fromTypes(DOUBLE));
    private static final TestingAggregationFunction LONG_MIN = FUNCTION_RESOLUTION.getAggregateFunction("min", fromTypes(BIGINT));
    private static final TestingAggregationFunction LONG_MAX = FUNCTION_RESOLUTION.getAggregateFunction("max", fromTypes(BIGINT));
    private static final TestingAggregationFunction LONG_DECIMAL_SUM = FUNCTION_RESOLUTION.getAggregateFunction("sum", fromTypes(LONG_DECIMAL));
    private static final TestingAggregationFunction SHORT_DECIMAL_SUM = FUNCTION_RESOLUTION.getAggregateFunction("sum", fromTypes(SHORT_DECIMAL));
    private static final TestingAggregationFunction SHORT_DECIMAL_AVERAGE = FUNCTION_RESOLUTION.getAggregateFunction("avg", fromTypes(SHORT_DECIMAL));
    private static final TestingAggregationFunction LONG_DECIMAL_MAX = FUNCTION_RESOLUTION.getAggregateFunction("max", fromTypes(LONG_DECIMAL));
    private static final TestingAggregationFunction TIMESTAMP_MIN = FUNCTION_RESOLUTION.getAggregateFunction("min", fromTypes(TIMESTAMP_NANOS));
    private static final TestingAggregationFunction UUID_MAX = FUNCTION_RESOLUTION.getAggregateFunction("max", fromTypes(UuidType.UUID));

    // The defaults cover the cells where flat state matters, hash aggregation over many groups.
    // The key type mostly changes hashing cost, and at 1000 rows per group the states fit in cache;
    // add those cells with -p groupByTypes=bigint,integer,varchar,long_varchar,mixed -p rowsPerGroup=1,10,1000.
    // The dictionary key always has six groups, so run it with a single rowsPerGroup, and with
    // -p rowOrder=shuffled, without which most pages have a single combination of its entries. Streaming
    // aggregation never stores state flat, so streaming runs (-p operatorType=streaming) need
    // -p flatAggregationState=false. Sequential input visits each group once, in order; add
    // -p rowOrder=shuffled -p rowsPerGroup=4 to revisit two million groups in random order, where
    // per-field state arrays miss the cache the most.
    @State(Thread)
    public static class Context
    {
        public static final int TOTAL_PAGES = 140;
        public static final int ROWS_PER_PAGE = 10_000;
        public static final int SHUFFLED_TOTAL_ROWS = 8_000_000;

        private static final String LONG_VARCHAR_PREFIX = "https://www.example.com/catalog/products/";
        private static final List<String> FIRST_DICTIONARY = ImmutableList.of("A", "N", "R");
        private static final List<String> SECOND_DICTIONARY = ImmutableList.of("F", "O");

        // does not apply to the dictionary key, which has one group for each combination of its entries
        @Param({"1", "10"})
        public int rowsPerGroup;

        @Param("hash")
        public String operatorType;

        // bigint, integer
        // varchar: up to 7 characters
        // long_varchar: 82 characters, the first 41 the same in every group, with the group key at the end
        // dictionary: two varchar columns of three and two values, dictionaries shared by all pages
        // mixed: bigint, varchar, double
        @Param("bigint")
        public String groupByTypes;

        // count_sum: count(*), sum(bigint)
        // mix4: sum(bigint), avg(double), min(bigint), max(bigint)
        // mix10: 4 x sum(bigint), 2 x avg(double), count(*), count(bigint), min(bigint), max(bigint)
        // decimal: sum(decimal(38,2)), avg(decimal(12,2)), sum(decimal(12,2))
        // object_min_max: max(decimal(38,2)), min(timestamp(9)), max(uuid), count(*)
        @Param({"count_sum", "mix4", "mix10", "decimal", "object_min_max"})
        public String aggregations;

        @Param({"false", "true"})
        public boolean flatAggregationState;

        // fused updates apply only to flat state rows that fit in cache, as with -p rowsPerGroup=1000;
        // -p fusedAggregationUpdate=false,true compares them
        @Param("true")
        public boolean fusedAggregationUpdate;

        // sequential: each group's rows are contiguous and groups arrive in key order
        // shuffled: SHUFFLED_TOTAL_ROWS rows in random order, so each group is revisited after others
        @Param("sequential")
        public String rowOrder;

        // 0: no limit; otherwise the hash aggregation stops adding groups once a page brings it to this many, as under an unordered LIMIT
        @Param("0")
        public int groupLimit;

        private ExecutorService executor;
        private ScheduledExecutorService scheduledExecutor;
        private List<AggregatorFactory> aggregatorFactories;
        private List<Type> outputTypes;
        private OperatorFactory operatorFactory;
        private List<Page> pages;

        @Setup
        public void setup()
        {
            executor = newCachedThreadPool(daemonThreadsNamed(getClass().getSimpleName() + "-%s"));
            scheduledExecutor = newScheduledThreadPool(2, daemonThreadsNamed(getClass().getSimpleName() + "-scheduledExecutor-%s"));

            checkArgument(ROWS_PER_PAGE % rowsPerGroup == 0, "rowsPerGroup must divide %s", ROWS_PER_PAGE);

            boolean hashAggregation = operatorType.equalsIgnoreCase("hash");
            checkArgument(hashAggregation || rowOrder.equals("sequential"), "streaming aggregation needs -p rowOrder=sequential");
            checkArgument(hashAggregation || groupLimit == 0, "streaming aggregation needs -p groupLimit=0");

            List<Type> hashTypes;
            List<Integer> hashChannels;
            int valueChannel;
            switch (groupByTypes) {
                case "bigint" -> {
                    hashTypes = ImmutableList.of(BIGINT);
                    hashChannels = ImmutableList.of(0);
                    valueChannel = 1;
                }
                case "integer" -> {
                    hashTypes = ImmutableList.of(INTEGER);
                    hashChannels = ImmutableList.of(0);
                    valueChannel = 1;
                }
                case "varchar", "long_varchar" -> {
                    hashTypes = ImmutableList.of(VARCHAR);
                    hashChannels = ImmutableList.of(0);
                    valueChannel = 1;
                }
                case "dictionary" -> {
                    hashTypes = ImmutableList.of(VARCHAR, VARCHAR);
                    hashChannels = ImmutableList.of(0, 1);
                    valueChannel = 2;
                }
                case "mixed" -> {
                    hashTypes = ImmutableList.of(BIGINT, VARCHAR, DOUBLE);
                    hashChannels = ImmutableList.of(0, 1, 2);
                    valueChannel = 3;
                }
                default -> throw new IllegalStateException();
            }

            // value columns: four bigint, the second with nulls, then two double, the second with nulls,
            // then random decimal(38,2) with nulls, decimal(12,2), timestamp(9) with nulls, and uuid
            RowPagesBuilder pagesBuilder = RowPagesBuilder.rowPagesBuilder(
                    ImmutableList.<Type>builder()
                            .addAll(hashTypes)
                            .add(BIGINT, BIGINT, BIGINT, BIGINT, DOUBLE, DOUBLE)
                            .add(LONG_DECIMAL, SHORT_DECIMAL, TIMESTAMP_NANOS, UuidType.UUID)
                            .build());
            int totalPages = getTotalPages();
            long[] groupKeys = new long[totalPages * ROWS_PER_PAGE];
            int groupCount = getGroupCount();
            for (int row = 0; row < groupKeys.length; row++) {
                groupKeys[row] = (long) row * groupCount / groupKeys.length;
            }
            if (rowOrder.equals("shuffled")) {
                Collections.shuffle(Longs.asList(groupKeys), new Random(7));
            }

            Block firstDictionary = createStringsBlock(FIRST_DICTIONARY);
            Block secondDictionary = createStringsBlock(SECOND_DICTIONARY);

            Random random = new Random(42);
            for (int i = 0; i < totalPages; i++) {
                BlockBuilder bigintBlockBuilder = BIGINT.createFixedSizeBlockBuilder(ROWS_PER_PAGE);
                BlockBuilder integerBlockBuilder = INTEGER.createFixedSizeBlockBuilder(ROWS_PER_PAGE);
                BlockBuilder varcharBlockBuilder = VARCHAR.createBlockBuilder(null, ROWS_PER_PAGE);
                BlockBuilder doubleBlockBuilder = DOUBLE.createFixedSizeBlockBuilder(ROWS_PER_PAGE);
                int[] firstDictionaryIds = new int[ROWS_PER_PAGE];
                int[] secondDictionaryIds = new int[ROWS_PER_PAGE];

                for (int position = 0; position < ROWS_PER_PAGE; position++) {
                    long groupKey = groupKeys[i * ROWS_PER_PAGE + position];

                    switch (groupByTypes) {
                        case "bigint" -> BIGINT.writeLong(bigintBlockBuilder, groupKey);
                        case "integer" -> INTEGER.writeLong(integerBlockBuilder, groupKey);
                        case "varchar" -> VARCHAR.writeString(varcharBlockBuilder, Long.toString(groupKey));
                        case "long_varchar" -> VARCHAR.writeString(varcharBlockBuilder, createLongVarchar(groupKey));
                        case "dictionary" -> {
                            firstDictionaryIds[position] = toIntExact(groupKey / SECOND_DICTIONARY.size());
                            secondDictionaryIds[position] = toIntExact(groupKey % SECOND_DICTIONARY.size());
                        }
                        case "mixed" -> {
                            BIGINT.writeLong(bigintBlockBuilder, groupKey);
                            VARCHAR.writeString(varcharBlockBuilder, Long.toString(groupKey));
                            DOUBLE.writeDouble(doubleBlockBuilder, groupKey);
                        }
                        default -> throw new IllegalStateException();
                    }
                }

                List<Block> blocks = switch (groupByTypes) {
                    case "bigint" -> ImmutableList.of(bigintBlockBuilder.build());
                    case "integer" -> ImmutableList.of(integerBlockBuilder.build());
                    case "varchar", "long_varchar" -> ImmutableList.of(varcharBlockBuilder.build());
                    case "dictionary" -> ImmutableList.of(
                            DictionaryBlock.create(ROWS_PER_PAGE, firstDictionary, firstDictionaryIds),
                            DictionaryBlock.create(ROWS_PER_PAGE, secondDictionary, secondDictionaryIds));
                    case "mixed" -> ImmutableList.of(bigintBlockBuilder.build(), varcharBlockBuilder.build(), doubleBlockBuilder.build());
                    default -> throw new IllegalStateException();
                };

                pagesBuilder.addBlocksPage(
                        ImmutableList.<Block>builder()
                                .addAll(blocks)
                                .add(createLongSequenceBlock(0, ROWS_PER_PAGE))
                                .add(createBlock(BIGINT, true, position -> (long) position))
                                .add(createLongSequenceBlock(-ROWS_PER_PAGE, 0))
                                .add(createLongSequenceBlock(i, i + ROWS_PER_PAGE))
                                .add(createDoubleSequenceBlock(0, ROWS_PER_PAGE))
                                .add(createBlock(DOUBLE, true, position -> (double) position))
                                .add(createBlock(LONG_DECIMAL, true, _ -> Int128.valueOf(random.nextLong())))
                                .add(createBlock(SHORT_DECIMAL, false, _ -> random.nextLong(-999_999_999_999L, 1_000_000_000_000L)))
                                .add(createBlock(TIMESTAMP_NANOS, true, _ -> new LongTimestamp(
                                        random.nextLong(-1_000_000_000_000_000L, 1_000_000_000_000_000L),
                                        random.nextInt(1_000) * 1_000)))
                                .add(createBlock(UuidType.UUID, false, _ -> javaUuidToTrinoUuid(new UUID(random.nextLong(), random.nextLong()))))
                                .build());
            }

            pages = pagesBuilder.build();

            aggregatorFactories = createAggregatorFactories(valueChannel);
            outputTypes = ImmutableList.<Type>builder()
                    .addAll(hashTypes)
                    .addAll(aggregatorFactories.stream().map(AggregatorFactory::getOutputType).iterator())
                    .build();
            if (hashAggregation) {
                operatorFactory = createHashAggregationOperatorFactory(hashTypes, hashChannels, aggregatorFactories);
            }
            else {
                operatorFactory = createStreamingAggregationOperatorFactory(hashTypes, hashChannels, aggregatorFactories);
            }
        }

        @TearDown
        public void cleanup()
        {
            executor.shutdownNow();
            scheduledExecutor.shutdownNow();
        }

        private List<AggregatorFactory> createAggregatorFactories(int valueChannel)
        {
            int nullableBigintChannel = valueChannel + 1;
            int negativeBigintChannel = valueChannel + 2;
            int pageOffsetBigintChannel = valueChannel + 3;
            int doubleChannel = valueChannel + 4;
            int nullableDoubleChannel = valueChannel + 5;
            int nullableLongDecimalChannel = valueChannel + 6;
            int shortDecimalChannel = valueChannel + 7;
            int nullableTimestampChannel = valueChannel + 8;
            int uuidChannel = valueChannel + 9;
            return switch (aggregations) {
                case "count_sum" -> ImmutableList.of(
                        createAggregatorFactory(COUNT, 0),
                        createAggregatorFactory(LONG_SUM, valueChannel));
                case "mix4" -> ImmutableList.of(
                        createAggregatorFactory(LONG_SUM, valueChannel),
                        createAggregatorFactory(DOUBLE_AVERAGE, nullableDoubleChannel),
                        createAggregatorFactory(LONG_MIN, negativeBigintChannel),
                        createAggregatorFactory(LONG_MAX, pageOffsetBigintChannel));
                case "mix10" -> ImmutableList.of(
                        createAggregatorFactory(LONG_SUM, valueChannel),
                        createAggregatorFactory(LONG_SUM, nullableBigintChannel),
                        createAggregatorFactory(LONG_SUM, negativeBigintChannel),
                        createAggregatorFactory(LONG_SUM, pageOffsetBigintChannel),
                        createAggregatorFactory(DOUBLE_AVERAGE, doubleChannel),
                        createAggregatorFactory(DOUBLE_AVERAGE, nullableDoubleChannel),
                        createAggregatorFactory(COUNT, 0),
                        createAggregatorFactory(LONG_COUNT, nullableBigintChannel),
                        createAggregatorFactory(LONG_MIN, negativeBigintChannel),
                        createAggregatorFactory(LONG_MAX, pageOffsetBigintChannel));
                case "decimal" -> ImmutableList.of(
                        createAggregatorFactory(LONG_DECIMAL_SUM, nullableLongDecimalChannel),
                        createAggregatorFactory(SHORT_DECIMAL_AVERAGE, shortDecimalChannel),
                        createAggregatorFactory(SHORT_DECIMAL_SUM, shortDecimalChannel));
                case "object_min_max" -> ImmutableList.of(
                        createAggregatorFactory(LONG_DECIMAL_MAX, nullableLongDecimalChannel),
                        createAggregatorFactory(TIMESTAMP_MIN, nullableTimestampChannel),
                        createAggregatorFactory(UUID_MAX, uuidChannel),
                        createAggregatorFactory(COUNT, 0));
                default -> throw new IllegalStateException();
            };
        }

        private static AggregatorFactory createAggregatorFactory(TestingAggregationFunction function, int channel)
        {
            return function.createAggregatorFactory(SINGLE, ImmutableList.of(channel), OptionalInt.empty());
        }

        private OperatorFactory createStreamingAggregationOperatorFactory(
                List<Type> hashTypes,
                List<Integer> hashChannels,
                List<AggregatorFactory> aggregatorFactories)
        {
            return StreamingAggregationOperator.createOperatorFactory(
                    0,
                    new PlanNodeId("test"),
                    hashTypes,
                    hashTypes,
                    hashChannels,
                    aggregatorFactories,
                    new JoinCompiler(TYPE_OPERATORS));
        }

        private OperatorFactory createHashAggregationOperatorFactory(
                List<Type> hashTypes,
                List<Integer> hashChannels,
                List<AggregatorFactory> aggregatorFactories)
        {
            SpillerFactory spillerFactory = (_, _, _) -> null;

            NullSafeHashCompiler hashCompiler = new NullSafeHashCompiler(TYPE_OPERATORS);
            return new HashAggregationOperatorFactory(
                    0,
                    new PlanNodeId("test"),
                    hashTypes,
                    hashChannels,
                    ImmutableList.of(),
                    SINGLE,
                    false,
                    aggregatorFactories,
                    OptionalInt.empty(),
                    100_000,
                    Optional.of(DataSize.of(16, MEGABYTE)),
                    groupLimit == 0 ? OptionalInt.empty() : OptionalInt.of(groupLimit),
                    false,
                    succinctBytes(8),
                    succinctBytes(Integer.MAX_VALUE),
                    spillerFactory,
                    new FlatHashStrategyCompiler(TYPE_OPERATORS, hashCompiler),
                    new FusedAggregationCompiler(),
                    Optional.empty(),
                    DEFAULT_GRANULARITY);
        }

        // the middle also differs between groups, so that only the prefix is common
        private static String createLongVarchar(long groupKey)
        {
            HexFormat hexFormat = HexFormat.of();
            return LONG_VARCHAR_PREFIX + hexFormat.toHexDigits(groupKey * 0x9E3779B97F4A7C15L) + "/item?id=" + hexFormat.toHexDigits(groupKey);
        }

        // every tenth position is null when the block has nulls
        private static Block createBlock(Type type, boolean withNulls, IntFunction<Object> values)
        {
            BlockBuilder blockBuilder = type.createBlockBuilder(null, ROWS_PER_PAGE);
            for (int position = 0; position < ROWS_PER_PAGE; position++) {
                if (withNulls && position % 10 == 0) {
                    blockBuilder.appendNull();
                }
                else {
                    writeNativeValue(type, blockBuilder, values.apply(position));
                }
            }
            return blockBuilder.build();
        }

        public TaskContext createTaskContext()
        {
            Session session = Session.builder(TEST_SESSION)
                    .setSystemProperty(FLAT_AGGREGATION_STATE_ENABLED, Boolean.toString(flatAggregationState))
                    .setSystemProperty(FUSED_AGGREGATION_UPDATE_ENABLED, Boolean.toString(fusedAggregationUpdate))
                    .build();
            // the default 1 GB memory pool would block the operator at about 8 million groups
            return TestingTaskContext.builder(executor, scheduledExecutor, session)
                    .setQueryMaxMemory(DataSize.of(2, GIGABYTE))
                    .setMemoryPoolSize(DataSize.of(2, GIGABYTE))
                    .build();
        }

        public int getTotalPages()
        {
            return switch (rowOrder) {
                case "sequential" -> TOTAL_PAGES;
                case "shuffled" -> SHUFFLED_TOTAL_ROWS / ROWS_PER_PAGE;
                default -> throw new IllegalStateException();
            };
        }

        public int getGroupCount()
        {
            if (groupByTypes.equals("dictionary")) {
                return FIRST_DICTIONARY.size() * SECOND_DICTIONARY.size();
            }
            return getTotalPages() * ROWS_PER_PAGE / rowsPerGroup;
        }

        public List<AggregatorFactory> getAggregatorFactories()
        {
            return aggregatorFactories;
        }

        public List<Type> getOutputTypes()
        {
            return outputTypes;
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
    public List<Page> benchmark(Context context)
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
    public void verifyStreaming()
    {
        for (String aggregations : AGGREGATION_MIXES) {
            verify(1, "streaming", "bigint", aggregations, false, false);
        }
        verify(10, "streaming", "varchar", "count_sum", false, false);
        verify(1000, "streaming", "mixed", "count_sum", false, false);
    }

    @Test
    public void verifyHash()
    {
        for (String aggregations : AGGREGATION_MIXES) {
            verify(1, "hash", "bigint", aggregations, false, false);
            verify(1, "hash", "bigint", aggregations, true, false);
            verify(1, "hash", "bigint", aggregations, true, true);
        }
        verify(10, "hash", "varchar", "count_sum", true, true);
        verify(10, "hash", "long_varchar", "count_sum", true, true);
        verify(10, "hash", "integer", "count_sum", true, true);
        verify(10, "hash", "dictionary", "count_sum", true, true);
        verify(1000, "hash", "mixed", "count_sum", true, true);
    }

    @Test
    public void verifyHashWithGroupLimit()
    {
        // the dictionary key's six groups each span many pages, so later pages add rows to the kept groups and skip others
        for (String aggregations : AGGREGATION_MIXES) {
            verifyGroupLimit(1, "dictionary", aggregations, 2);
        }
        verifyGroupLimit(1_000, "bigint", "count_sum", 5);
    }

    private void verifyGroupLimit(int rowsPerGroup, String groupByTypes, String aggregations, int groupLimit)
    {
        Context unrestricted = createContext(rowsPerGroup, "hash", groupByTypes, aggregations, true, true, 0);
        Set<MaterializedRow> allGroups = ImmutableSet.copyOf(toMaterializedResult(unrestricted.getOutputTypes(), benchmark(unrestricted)).getMaterializedRows());
        unrestricted.cleanup();

        Context limited = createContext(rowsPerGroup, "hash", groupByTypes, aggregations, true, true, groupLimit);
        List<MaterializedRow> keptGroups = toMaterializedResult(limited.getOutputTypes(), benchmark(limited)).getMaterializedRows();
        limited.cleanup();

        // the page that reaches the limit adds all of its groups, and each kept group has the values of the unrestricted run
        assertThat(keptGroups)
                .hasSizeBetween(groupLimit, allGroups.size() - 1)
                .doesNotHaveDuplicates()
                .allMatch(allGroups::contains);
    }

    private void verify(int rowsPerGroup, String operatorType, String groupByTypes, String aggregations, boolean flatAggregationState, boolean fusedAggregationUpdate)
    {
        Context context = createContext(rowsPerGroup, operatorType, groupByTypes, aggregations, flatAggregationState, fusedAggregationUpdate, 0);

        if (operatorType.equalsIgnoreCase("hash")) {
            // each mix has at least two aggregates, all with fixed-width state, so hash aggregation stores every one flat
            assertThat(context.getAggregatorFactories()).allMatch(factory -> factory.getFlatStateFactories().isPresent());
            DriverContext driverContext = context.createTaskContext().addPipelineContext(0, true, true, false).addDriverContext();
            try (HashAggregationOperator operator = (HashAggregationOperator) context.getOperatorFactory().createOperator(driverContext)) {
                operator.addInput(context.getPages().getFirst());
                InMemoryHashAggregationBuilder aggregationBuilder = (InMemoryHashAggregationBuilder) operator.getAggregationBuilder();
                assertThat(aggregationBuilder.getStateRows().isPresent()).isEqualTo(flatAggregationState);
                // and, with both flags on, every one but min and max is a member of the fused update, unless that leaves
                // only one whose state has a single field, as the count of object_min_max
                int fusedAggregations = 0;
                if (flatAggregationState && fusedAggregationUpdate) {
                    fusedAggregations = switch (aggregations) {
                        case "count_sum", "mix4" -> 2;
                        case "mix10" -> 8;
                        case "decimal" -> 3;
                        case "object_min_max" -> 0;
                        default -> throw new IllegalArgumentException(aggregations);
                    };
                }
                assertThat(aggregationBuilder.getFusedBatches().stream().mapToInt(List::size).sum()).isEqualTo(fusedAggregations);
            }
        }

        int totalPages = context.getTotalPages();
        assertThat(totalPages).isEqualTo(context.getPages().size());
        for (int i = 0; i < totalPages; i++) {
            assertThat(ROWS_PER_PAGE).isEqualTo(context.getPages().get(i).getPositionCount());
        }

        List<Page> outputPages = benchmark(context);
        assertThat(context.getGroupCount()).isEqualTo(outputPages.stream().mapToInt(Page::getPositionCount).sum());

        context.cleanup();
    }

    private static Context createContext(
            int rowsPerGroup,
            String operatorType,
            String groupByTypes,
            String aggregations,
            boolean flatAggregationState,
            boolean fusedAggregationUpdate,
            int groupLimit)
    {
        Context context = new Context();
        context.operatorType = operatorType;
        context.rowsPerGroup = rowsPerGroup;
        context.groupByTypes = groupByTypes;
        context.aggregations = aggregations;
        context.flatAggregationState = flatAggregationState;
        context.fusedAggregationUpdate = fusedAggregationUpdate;
        context.rowOrder = "sequential";
        context.groupLimit = groupLimit;
        context.setup();
        return context;
    }

    static void main()
            throws RunnerException
    {
        Benchmarks.benchmark(BenchmarkHashAndStreamingAggregationOperators.class).run();
    }
}
