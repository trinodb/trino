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
package io.trino.sql.gen;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.WorkProcessor;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProcessorMetrics;
import io.trino.spi.Page;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;
import java.util.stream.LongStream;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.columnar.FilterEvaluator.createColumnarFilterEvaluator;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.sql.ir.TestingIr.between;
import static io.trino.sql.ir.TestingIr.comparison;
import static java.lang.Double.doubleToLongBits;
import static java.lang.Math.toIntExact;
import static org.openjdk.jmh.annotations.Scope.Thread;

@State(Thread)
@OutputTimeUnit(TimeUnit.SECONDS)
@Fork(1)
@Warmup(iterations = 15, time = 1)
@Measurement(iterations = 15, time = 1)
public class BenchmarkColumnarFilter
{
    private static final long SEED = 5376453765L;
    private static final long CONSTANT = 8456;
    private static final int POSITIONS = 8192;
    private static final int PAGE_COUNT = 30;
    private static final int DICTIONARY_SIZE = 1024;
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final String COL_0 = "$col_0";
    private static final String COL_1 = "$col_1";
    private static final String ROW_ID = "$row_id";

    private PageProcessor compiledProcessor;
    private List<Page> inputPages;
    private Random random;
    @Param({"true", "false"})
    public boolean columnarEvaluationEnabled;
    @Param("false")
    public boolean vectorized;
    @Param({"0", "10"})
    public int nullsPercentage;
    @Param
    public FilterProvider filterProvider;
    @Param(StandardTypes.INTEGER)
    public String dataType = StandardTypes.INTEGER;
    @Param("MIXED")
    public PageShape pageShape = PageShape.MIXED;
    // percentage of the non-null values that EMPTY and NOT_EMPTY select, which the other filters ignore
    @Param("50")
    public int selectedPercentage = 50;

    public enum PageShape
    {
        FLAT,
        DICTIONARY,
        MIXED,
    }

    public enum FilterProvider
    {
        BETWEEN {
            @Override
            Expression getExpression(Type type)
            {
                return between(new Reference(type, COL_0),
                        constant(type, CONSTANT - 5),
                        constant(type, CONSTANT + 5));
            }
        },
        LESS_THAN {
            @Override
            Expression getExpression(Type type)
            {
                return comparison(
                        ComparisonOperator.LESS_THAN,
                        constant(type, CONSTANT),
                        new Reference(type, COL_0));
            }
        },
        COLUMN_LESS_THAN_CONSTANT {
            @Override
            Expression getExpression(Type type)
            {
                return comparison(
                        ComparisonOperator.LESS_THAN,
                        new Reference(type, COL_0),
                        constant(type, CONSTANT));
            }
        },
        LESS_THAN_TWO_COLUMNS {
            @Override
            Expression getExpression(Type type)
            {
                return comparison(
                        ComparisonOperator.LESS_THAN,
                        new Reference(type, COL_0),
                        new Reference(type, COL_1));
            }
        },
        EQUAL_TWO_COLUMNS {
            @Override
            Expression getExpression(Type type)
            {
                return comparison(
                        ComparisonOperator.EQUAL,
                        new Reference(type, COL_0),
                        new Reference(type, COL_1));
            }
        },
        NOT_EQUAL {
            @Override
            Expression getExpression(Type type)
            {
                return comparison(
                        ComparisonOperator.NOT_EQUAL,
                        new Reference(type, COL_0),
                        constant(type, CONSTANT));
            }
        },
        EMPTY {
            @Override
            Expression getExpression(Type type)
            {
                return comparison(ComparisonOperator.EQUAL, new Reference(type, COL_0), new Constant(type, EMPTY_SLICE));
            }
        },
        NOT_EMPTY {
            @Override
            Expression getExpression(Type type)
            {
                return comparison(ComparisonOperator.NOT_EQUAL, new Reference(type, COL_0), new Constant(type, EMPTY_SLICE));
            }
        },
        IDENTICAL_TWO_COLUMNS {
            @Override
            Expression getExpression(Type type)
            {
                return comparison(
                        ComparisonOperator.IDENTICAL,
                        new Reference(type, COL_0),
                        new Reference(type, COL_1));
            }
        },
        IN {
            @Override
            Expression getExpression(Type type)
            {
                List<Expression> values = LongStream.range(0, 10)
                        .<Expression>mapToObj(index -> constant(type, CONSTANT - 10 + index * 2))
                        .collect(toImmutableList());
                return new In(new Reference(type, COL_0), values);
            }
        },
        NOT_IN {
            @Override
            Expression getExpression(Type type)
            {
                return call(
                        FUNCTION_RESOLUTION.resolveFunction("$not", fromTypes(BOOLEAN)),
                        IN.getExpression(type));
            }
        },
        NOT_AND {
            @Override
            Expression getExpression(Type type)
            {
                return call(
                        FUNCTION_RESOLUTION.resolveFunction("$not", fromTypes(BOOLEAN)),
                        new Logical(Logical.Operator.AND, ImmutableList.of(
                                comparison(ComparisonOperator.GREATER_THAN_OR_EQUAL, new Reference(type, COL_0), constant(type, CONSTANT)),
                                comparison(ComparisonOperator.LESS_THAN, new Reference(type, COL_1), constant(type, CONSTANT)))));
            }
        },
        IS_NULL {
            @Override
            Expression getExpression(Type type)
            {
                return new IsNull(new Reference(type, COL_0));
            }
        },
        IS_NOT_NULL {
            @Override
            Expression getExpression(Type type)
            {
                return call(
                        FUNCTION_RESOLUTION.resolveFunction("$not", fromTypes(BOOLEAN)),
                        new IsNull(new Reference(type, COL_0)));
            }
        },
        BOOLEAN_VALUE {
            @Override
            Expression getExpression(Type type)
            {
                return new Reference(type, COL_0);
            }
        },
        NOT_BOOLEAN_VALUE {
            @Override
            Expression getExpression(Type type)
            {
                return call(
                        FUNCTION_RESOLUTION.resolveFunction("$not", fromTypes(BOOLEAN)),
                        new Reference(type, COL_0));
            }
        },
        BOOLEAN_VALUE_OR_FALSE {
            @Override
            Expression getExpression(Type type)
            {
                return new Coalesce(new Reference(type, COL_0), new Constant(BOOLEAN, false));
            }
        },
        NOT_BOOLEAN_VALUE_OR_FALSE {
            @Override
            Expression getExpression(Type type)
            {
                return call(
                        FUNCTION_RESOLUTION.resolveFunction("$not", fromTypes(BOOLEAN)),
                        BOOLEAN_VALUE_OR_FALSE.getExpression(type));
            }
        },
        AND_ROW_WISE_LAST {
            @Override
            Expression getExpression(Type type)
            {
                return Logical.and(comparison(ComparisonOperator.EQUAL, new Reference(type, COL_0), constant(type, CONSTANT)), rowWiseTerm(type));
            }
        },
        AND_ROW_WISE_FIRST {
            @Override
            Expression getExpression(Type type)
            {
                return Logical.and(rowWiseTerm(type), comparison(ComparisonOperator.EQUAL, new Reference(type, COL_0), constant(type, CONSTANT)));
            }
        },
        UNSELECTIVE_AND_ROW_WISE_LAST {
            @Override
            Expression getExpression(Type type)
            {
                return Logical.and(comparison(ComparisonOperator.NOT_EQUAL, new Reference(type, COL_0), constant(type, CONSTANT)), rowWiseTerm(type));
            }
        },
        OR_ROW_WISE_LAST {
            @Override
            Expression getExpression(Type type)
            {
                return Logical.or(comparison(ComparisonOperator.EQUAL, new Reference(type, COL_0), constant(type, CONSTANT)), rowWiseTerm(type));
            }
        }
        /**/;

        abstract Expression getExpression(Type type);

        boolean readsBooleanColumn()
        {
            // these filters read a BOOLEAN column whatever the dataType
            return this == BOOLEAN_VALUE || this == NOT_BOOLEAN_VALUE || this == BOOLEAN_VALUE_OR_FALSE || this == NOT_BOOLEAN_VALUE_OR_FALSE;
        }

        boolean comparesWithEmptyVarchar()
        {
            // these filters read a VARCHAR column whatever the dataType
            return this == EMPTY || this == NOT_EMPTY;
        }

        private static Expression rowWiseTerm(Type type)
        {
            // COALESCE is not evaluated columnarly
            return comparison(
                    ComparisonOperator.LESS_THAN,
                    new Coalesce(new Reference(type, COL_1), constant(type, CONSTANT)),
                    constant(type, CONSTANT));
        }
    }

    @Setup
    public void setup()
    {
        random = new Random(SEED);
        Type type = toType(columnType());
        Expression filter = filterProvider.getExpression(type);
        List<Symbol> referencedSymbols = SymbolsExtractor.extractUnique(filter).stream()
                .sorted(Comparator.comparing(Symbol::name))
                .collect(toImmutableList());
        int channelCount = referencedSymbols.size();
        ImmutableMap.Builder<Symbol, Integer> layoutBuilder = ImmutableMap.builder();
        for (int channel = 0; channel < channelCount; channel++) {
            layoutBuilder.put(referencedSymbols.get(channel), channel);
        }
        layoutBuilder.put(new Symbol(BIGINT, ROW_ID), channelCount);
        Map<Symbol, Integer> layout = layoutBuilder.buildOrThrow();

        inputPages = createPages(channelCount);

        if (columnarEvaluationEnabled) {
            checkState(
                    createColumnarFilterEvaluator(
                            getCharVarcharCoercion(TEST_SESSION),
                            true,
                            Optional.of(filter),
                            layout,
                            FUNCTION_RESOLUTION.getColumnarFilterCompiler(),
                            (expression, filterLayout) -> FUNCTION_RESOLUTION.getPageFunctionCompiler().compileFilter(expression, filterLayout, getCharVarcharCoercion(TEST_SESSION), Optional.empty()),
                            true).isPresent(),
                    "%s on %s is not evaluated columnar",
                    filterProvider,
                    columnType());
        }

        ExpressionCompiler expressionCompiler = FUNCTION_RESOLUTION.getExpressionCompiler();
        compiledProcessor = expressionCompiler.compilePageProcessor(
                        getCharVarcharCoercion(TEST_SESSION),
                        columnarEvaluationEnabled,
                        true,
                        true,
                        vectorized,
                        Optional.of(filter),
                        Optional.empty(),
                        ImmutableList.of(outputSymbol(referencedSymbols).toSymbolReference()),
                        layout,
                        Optional.empty(),
                        OptionalInt.empty())
                .apply(DynamicFilter.EMPTY);
    }

    private Symbol outputSymbol(List<Symbol> referencedSymbols)
    {
        // copying strings would hide the cost of the filter, and equal strings do not show which rows were selected
        if (filterProvider.comparesWithEmptyVarchar()) {
            return new Symbol(BIGINT, ROW_ID);
        }
        return referencedSymbols.getFirst();
    }

    private List<Page> createPages(int channelCount)
    {
        ImmutableList.Builder<Page> pages = ImmutableList.builder();
        switch (pageShape) {
            case FLAT -> {
                for (int pageCount = 0; pageCount < PAGE_COUNT; pageCount++) {
                    pages.add(buildPage(channelCount, _ -> createValueBlock(POSITIONS, nullsPercentage)));
                }
            }
            case DICTIONARY -> {
                for (int pageCount = 0; pageCount < PAGE_COUNT; pageCount++) {
                    pages.add(buildPage(channelCount, _ -> createDictionaryBlock(nullsPercentage)));
                }
            }
            case MIXED -> {
                // 12 value pages, then 6 each of dictionary, mixed-shape and RLE pages
                // RLE pages hold one non-null value and ignore nullsPercentage, except one all-null RLE page when it is positive
                for (int pageCount = 0; pageCount < 12; pageCount++) {
                    pages.add(buildPage(channelCount, _ -> createValueBlock(POSITIONS, nullsPercentage)));
                }
                for (int pageCount = 0; pageCount < 6; pageCount++) {
                    pages.add(buildPage(channelCount, _ -> createDictionaryBlock(nullsPercentage)));
                    pages.add(buildPage(channelCount, this::createMixedShapeBlock));
                    if (pageCount == 0 && nullsPercentage > 0) {
                        pages.add(buildPage(channelCount, _ -> createRleNullBlock(POSITIONS)));
                    }
                    else {
                        pages.add(buildPage(channelCount, _ -> createRleBlock(POSITIONS)));
                    }
                }
            }
        }
        List<Page> built = pages.build();
        checkState(built.size() == PAGE_COUNT, "%s produced %s pages", pageShape, built.size());
        return built;
    }

    private Block createMixedShapeBlock(int channel)
    {
        if (channel == 0) {
            return createValueBlock(POSITIONS, nullsPercentage);
        }
        return createDictionaryBlock(nullsPercentage);
    }

    private static Page buildPage(int channelCount, IntFunction<Block> blockForChannel)
    {
        Block[] blocks = new Block[channelCount + 1];
        for (int channel = 0; channel < channelCount; channel++) {
            blocks[channel] = blockForChannel.apply(channel);
        }
        blocks[channelCount] = createLongSequenceBlock(0, POSITIONS);
        return new Page(blocks);
    }

    @Benchmark
    public long evaluateFilter()
    {
        LocalMemoryContext context = newSimpleAggregatedMemoryContext().newLocalMemoryContext(PageProcessor.class.getSimpleName());
        long outputRows = 0;
        for (Page inputPage : inputPages) {
            WorkProcessor<Page> workProcessor = compiledProcessor.createWorkProcessor(
                    null,
                    context,
                    new PageProcessorMetrics(),
                    SourcePage.create(inputPage));
            while (workProcessor.process() && !workProcessor.isFinished()) {
                outputRows += workProcessor.getResult().getPositionCount();
            }
        }
        return outputRows;
    }

    private List<Object> outputValues()
    {
        Type type = filterProvider.comparesWithEmptyVarchar() ? BIGINT : toType(columnType());
        LocalMemoryContext context = newSimpleAggregatedMemoryContext().newLocalMemoryContext(PageProcessor.class.getSimpleName());
        List<Object> values = new ArrayList<>();
        for (Page inputPage : inputPages) {
            WorkProcessor<Page> workProcessor = compiledProcessor.createWorkProcessor(
                    null,
                    context,
                    new PageProcessorMetrics(),
                    SourcePage.create(inputPage));
            while (workProcessor.process() && !workProcessor.isFinished()) {
                Block block = workProcessor.getResult().getBlock(0);
                for (int position = 0; position < block.getPositionCount(); position++) {
                    values.add(type.getObjectValue(block, position));
                }
            }
        }
        return values;
    }

    public static void runAllCombinations()
    {
        for (FilterProvider filterProvider : FilterProvider.values()) {
            List<String> dataTypes = ImmutableList.of(StandardTypes.BIGINT, StandardTypes.INTEGER, StandardTypes.SMALLINT, StandardTypes.DOUBLE, StandardTypes.VARCHAR);
            if (filterProvider.readsBooleanColumn()) {
                dataTypes = ImmutableList.of(StandardTypes.BOOLEAN);
            }
            if (filterProvider.comparesWithEmptyVarchar()) {
                dataTypes = ImmutableList.of(StandardTypes.VARCHAR);
            }
            for (String dataType : dataTypes) {
                for (int nullsPercentage : ImmutableList.of(0, 10)) {
                    // MIXED covers value, dictionary, RLE and mixed-shape pages
                    List<Object> rowWiseValues = createBenchmark(filterProvider, dataType, nullsPercentage, false, false).outputValues();
                    List<Object> columnarValues = createBenchmark(filterProvider, dataType, nullsPercentage, true, false).outputValues();
                    List<Object> vectorizedValues = createBenchmark(filterProvider, dataType, nullsPercentage, true, true).outputValues();
                    checkSameValues(columnarValues, rowWiseValues, "%s %s nulls %s".formatted(filterProvider, dataType, nullsPercentage));
                    checkSameValues(vectorizedValues, rowWiseValues, "%s %s nulls %s vectorized".formatted(filterProvider, dataType, nullsPercentage));
                }
            }
        }
    }

    private static void checkSameValues(List<Object> columnarValues, List<Object> rowWiseValues, String description)
    {
        int commonSize = Math.min(columnarValues.size(), rowWiseValues.size());
        for (int index = 0; index < commonSize; index++) {
            checkState(Objects.equals(columnarValues.get(index), rowWiseValues.get(index)), "%s: columnar value %s differs from row-wise value %s at index %s", description, columnarValues.get(index), rowWiseValues.get(index), index);
        }
        checkState(columnarValues.size() == rowWiseValues.size(), "%s: columnar output has %s values, row-wise output has %s values", description, columnarValues.size(), rowWiseValues.size());
    }

    private String columnType()
    {
        if (filterProvider.readsBooleanColumn()) {
            return StandardTypes.BOOLEAN;
        }
        if (filterProvider.comparesWithEmptyVarchar()) {
            return StandardTypes.VARCHAR;
        }
        return dataType;
    }

    private static BenchmarkColumnarFilter createBenchmark(FilterProvider filterProvider, String dataType, int nullsPercentage, boolean columnarEvaluationEnabled, boolean vectorized)
    {
        BenchmarkColumnarFilter benchmark = new BenchmarkColumnarFilter();
        benchmark.filterProvider = filterProvider;
        benchmark.dataType = dataType;
        benchmark.nullsPercentage = nullsPercentage;
        benchmark.pageShape = PageShape.MIXED;
        benchmark.columnarEvaluationEnabled = columnarEvaluationEnabled;
        benchmark.vectorized = vectorized;
        benchmark.setup();
        benchmark.evaluateFilter();
        return benchmark;
    }

    private Block createValueBlock(int positions, int nullsPercentage)
    {
        return switch (columnType()) {
            case StandardTypes.BIGINT -> createLongsBlock(positions, nullsPercentage);
            case StandardTypes.INTEGER -> createIntsBlock(positions, nullsPercentage);
            case StandardTypes.SMALLINT -> createShortsBlock(positions, nullsPercentage);
            case StandardTypes.DOUBLE -> createDoublesBlock(positions, nullsPercentage);
            case StandardTypes.VARCHAR -> createVarcharsBlock(positions, nullsPercentage);
            case StandardTypes.BOOLEAN -> createBooleansBlock(positions, nullsPercentage);
            default -> throw new UnsupportedOperationException();
        };
    }

    private Block createDictionaryBlock(int nullsPercentage)
    {
        Block dictionary = createValueBlock(DICTIONARY_SIZE, nullsPercentage);
        int[] ids = new int[POSITIONS];
        for (int position = 0; position < POSITIONS; position++) {
            ids[position] = random.nextInt(DICTIONARY_SIZE);
        }
        return DictionaryBlock.create(POSITIONS, dictionary, ids);
    }

    private Block createRleBlock(int positions)
    {
        Block valueBlock = createValueBlock(1, 0);
        return RunLengthEncodedBlock.create(valueBlock, positions);
    }

    private Block createRleNullBlock(int positions)
    {
        return RunLengthEncodedBlock.create(toType(columnType()), null, positions);
    }

    private Block createShortsBlock(int positionsCount, int nullsPercentage)
    {
        long[] validity = new long[wordsForBits(positionsCount)];
        long[] randomValues = fillRandomValues(positionsCount, nullsPercentage, validity);
        short[] values = new short[positionsCount];
        for (int position = 0; position < positionsCount; position++) {
            values[position] = (short) randomValues[position];
        }
        return new ShortArrayBlock(positionsCount, validityOrEmpty(validity, nullsPercentage), values);
    }

    private Block createIntsBlock(int positionsCount, int nullsPercentage)
    {
        long[] validity = new long[wordsForBits(positionsCount)];
        long[] randomValues = fillRandomValues(positionsCount, nullsPercentage, validity);
        int[] values = new int[positionsCount];
        for (int position = 0; position < positionsCount; position++) {
            values[position] = (int) randomValues[position];
        }
        return new IntArrayBlock(positionsCount, validityOrEmpty(validity, nullsPercentage), values);
    }

    private Block createLongsBlock(int positionsCount, int nullsPercentage)
    {
        long[] validity = new long[wordsForBits(positionsCount)];
        long[] values = fillRandomValues(positionsCount, nullsPercentage, validity);
        return new LongArrayBlock(positionsCount, validityOrEmpty(validity, nullsPercentage), values);
    }

    // sets the validity bit and draws randomValue() for every non-null position
    private long[] fillRandomValues(int positionsCount, int nullsPercentage, long[] validity)
    {
        long[] values = new long[positionsCount];
        for (int position = 0; position < positionsCount; position++) {
            if (random.nextInt(100) >= nullsPercentage) {
                values[position] = randomValue();
                set(validity, 0, position);
            }
        }
        return values;
    }

    private static Optional<long[]> validityOrEmpty(long[] validity, int nullsPercentage)
    {
        if (nullsPercentage == 0) {
            return Optional.empty();
        }
        return Optional.of(validity);
    }

    private Block createDoublesBlock(int positionsCount, int nullsPercentage)
    {
        long[] validity = new long[wordsForBits(positionsCount)];
        long[] values = fillRandomValues(positionsCount, nullsPercentage, validity);
        for (int position = 0; position < positionsCount; position++) {
            values[position] = doubleToLongBits(values[position]);
        }
        return new LongArrayBlock(positionsCount, validityOrEmpty(validity, nullsPercentage), values);
    }

    private Block createVarcharsBlock(int positionsCount, int nullsPercentage)
    {
        BlockBuilder builder = VARCHAR.createBlockBuilder(null, positionsCount);
        for (int position = 0; position < positionsCount; position++) {
            if (random.nextInt(100) >= nullsPercentage) {
                VARCHAR.writeSlice(builder, isEmptyValue() ? EMPTY_SLICE : utf8Slice(varcharValue(randomValue())));
            }
            else {
                builder.appendNull();
            }
        }
        return builder.buildValueBlock();
    }

    private boolean isEmptyValue()
    {
        if (!filterProvider.comparesWithEmptyVarchar()) {
            return false;
        }
        boolean selected = random.nextInt(100) < selectedPercentage;
        return selected == (filterProvider == FilterProvider.EMPTY);
    }

    private long randomValue()
    {
        return random.nextInt(toIntExact(CONSTANT - 10), toIntExact(CONSTANT + 10));
    }

    private static Constant constant(Type type, long value)
    {
        if (type.equals(DOUBLE)) {
            return new Constant(type, (double) value);
        }
        if (type.equals(VARCHAR)) {
            return new Constant(type, utf8Slice(varcharValue(value)));
        }
        return new Constant(type, value);
    }

    private static String varcharValue(long value)
    {
        return "value" + value;
    }

    private Block createBooleansBlock(int positionsCount, int nullsPercentage)
    {
        long[] values = new long[wordsForBits(positionsCount)];
        long[] validity = new long[wordsForBits(positionsCount)];
        for (int position = 0; position < positionsCount; position++) {
            if (random.nextBoolean()) {
                set(values, 0, position);
            }
            if (random.nextInt(100) >= nullsPercentage) {
                set(validity, 0, position);
            }
        }
        return new BitArrayBlock(positionsCount, validityOrEmpty(validity, nullsPercentage), values);
    }

    private static Type toType(String dataType)
    {
        return switch (dataType) {
            case StandardTypes.BIGINT -> BIGINT;
            case StandardTypes.INTEGER -> INTEGER;
            case StandardTypes.SMALLINT -> SMALLINT;
            case StandardTypes.DOUBLE -> DOUBLE;
            case StandardTypes.VARCHAR -> VARCHAR;
            case StandardTypes.BOOLEAN -> BOOLEAN;
            default -> throw new UnsupportedOperationException();
        };
    }

    static {
        try {
            // pollute the profile
            runAllCombinations();
        }
        catch (Throwable throwable) {
            throw new RuntimeException(throwable);
        }
    }

    static void main()
            throws Throwable
    {
        benchmark(BenchmarkColumnarFilter.class)
                .withOptions(optionsBuilder -> optionsBuilder.jvmArgsAppend("-Xmx4g", "-Xms4g"))
                .run();
    }
}
