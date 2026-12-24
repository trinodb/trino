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
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.GeneratedPageProjection;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.tile.TilePageProjection;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.runner.RunnerException;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.gen.tile.TileProgramCompiler.compileTileProgram;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static org.assertj.core.api.Assertions.assertThat;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(2)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkTiledProjection
{
    private static final int POSITIONS = MAX_BATCH_SIZE;
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();

    /// The types of the inputs, which are named `a`, `b`, and so on, and an expression over them.
    public enum BenchmarkExpression
    {
        INTEGER_ADD_TO_BIGINT(INTEGER) {
            @Override
            Expression create()
            {
                return addToBigint(1);
            }

            @Override
            Expression createOther()
            {
                return new Cast(operator(ADD, new Constant(INTEGER, 2L), input(0)), BIGINT);
            }
        },
        /// price * (1 - discount)
        DISCOUNTED_PRICE(createDecimalType(12, 2), createDecimalType(12, 2)) {
            @Override
            Expression create()
            {
                return operator(MULTIPLY, input(0), operator(SUBTRACT, new Constant(createDecimalType(10, 0), 1L), input(1)));
            }

            @Override
            Expression createOther()
            {
                return operator(MULTIPLY, input(0), operator(SUBTRACT, input(1), new Constant(createDecimalType(10, 0), 2L)));
            }

            /// Discounts are 0.00 to 0.10, as in TPC-H. Larger ones would make the sign of the product vary by row.
            @Override
            int valueBound(int channel)
            {
                return channel == 1 ? 11 : super.valueBound(channel);
            }
        },
        /// CAST(quantity AS decimal(10,0)) * price
        QUANTITY_TIMES_PRICE(INTEGER, createDecimalType(7, 2)) {
            @Override
            Expression create()
            {
                return operator(MULTIPLY, new Cast(input(0), createDecimalType(10, 0)), input(1));
            }

            @Override
            Expression createOther()
            {
                return operator(MULTIPLY, new Cast(input(0), createDecimalType(11, 0)), input(1));
            }
        },
        /// COALESCE(CAST(return_amount AS decimal(12,2)), 0.00)
        RETURN_AMOUNT_OR_ZERO(createDecimalType(7, 2)) {
            @Override
            Expression create()
            {
                return returnAmountOr(0);
            }

            @Override
            Expression createOther()
            {
                return returnAmountOr(1);
            }

            private Expression returnAmountOr(long unscaledValue)
            {
                Type type = createDecimalType(12, 2);
                return new Coalesce(new Cast(input(0), type, REINTERPRET), new Constant(type, unscaledValue));
            }

            @Override
            double coldStartNullRate()
            {
                return MOSTLY_NULL;
            }
        },
        /// quantity - COALESCE(return_quantity, 0)
        QUANTITY_WITHOUT_RETURNS(INTEGER, INTEGER) {
            @Override
            Expression create()
            {
                return subtractReturnsOr(0);
            }

            @Override
            Expression createOther()
            {
                return subtractReturnsOr(1);
            }

            private Expression subtractReturnsOr(long value)
            {
                return operator(SUBTRACT, input(0), new Coalesce(input(1), new Constant(INTEGER, value)));
            }

            /// Every sale has a quantity, but not every sale has a return.
            @Override
            double nullRate(int channel, double nullRate)
            {
                return channel == 0 ? 0 : super.nullRate(channel, nullRate);
            }

            @Override
            int dictionaryChannel()
            {
                return 1;
            }

            @Override
            double coldStartNullRate()
            {
                return MOSTLY_NULL;
            }
        };

        /// Most sales have no return.
        private static final double MOSTLY_NULL = 0.9;

        private final List<Type> inputTypes;

        BenchmarkExpression(Type... inputTypes)
        {
            this.inputTypes = ImmutableList.copyOf(inputTypes);
        }

        abstract Expression create();

        /// Creates a different expression over the same inputs that uses the same tile kernels.
        abstract Expression createOther();

        PageProjection compile(PageFunctionCompiler compiler, Expression expression, boolean vectorized)
        {
            return compiler.compileProjection(expression, createLayout(), SQL_STANDARD, Optional.empty(), true, vectorized).get();
        }

        /// Verifies that the projection is the variant that was measured, and that it returns the result of the other variant.
        /// This runs after the measurement, as the profile of the other variant would affect it.
        void verify(PageProjection projection, Expression expression, boolean vectorized, SourcePage page, SelectedPositions selectedPositions)
        {
            assertThat(projection).isExactlyInstanceOf(vectorized ? TilePageProjection.class : GeneratedPageProjection.class);
            Block result = projection.project(SESSION, page, selectedPositions);
            assertBlockEquals(expression.type(), result, compile(createCompiler(), expression, !vectorized).project(SESSION, page, selectedPositions));

            // A compiled projection numbers its channels in the order in which the expression reads them. The benchmarks pass the
            // page as it is, so that must be the order of the inputs, which this projection always uses.
            // A replay would measure the generated projection.
            Map<Symbol, Integer> layout = createLayout();
            Block expected = new TilePageProjection(
                    expression,
                    compileTileProgram(expression, layout).orElseThrow(),
                    new InputChannels(ImmutableList.copyOf(layout.values())),
                    () -> {
                        throw new AssertionError("Tiles replay the page: " + expression);
                    })
                    .project(SESSION, page, selectedPositions);
            assertBlockEquals(expression.type(), result, expected);
        }

        private Map<Symbol, Integer> createLayout()
        {
            ImmutableMap.Builder<Symbol, Integer> layout = ImmutableMap.builder();
            for (int channel = 0; channel < inputTypes.size(); channel++) {
                layout.put(new Symbol(inputTypes.get(channel), inputName(channel)), channel);
            }
            return layout.buildOrThrow();
        }

        Page createPage(double nullRate, boolean dictionary)
        {
            Random random = new Random(42);
            Block[] blocks = new Block[inputTypes.size()];
            for (int channel = 0; channel < blocks.length; channel++) {
                blocks[channel] = createBlock(inputTypes.get(channel), random, valueBound(channel), nullRate(channel, nullRate));
            }
            if (dictionary) {
                blocks[dictionaryChannel()] = DictionaryBlock.create(
                        POSITIONS,
                        blocks[dictionaryChannel()].copyRegion(0, 1000),
                        IntStream.generate(() -> random.nextInt(1000)).limit(POSITIONS).toArray());
            }
            return new Page(blocks);
        }

        /// The unscaled values are from zero to this bound, exclusive.
        int valueBound(int channel)
        {
            return 10_000;
        }

        double nullRate(int channel, double nullRate)
        {
            return nullRate;
        }

        int dictionaryChannel()
        {
            return 0;
        }

        /// The null rate of the pages of [BenchmarkTiledProjectionColdStart].
        double coldStartNullRate()
        {
            return 0;
        }

        Reference input(int channel)
        {
            return new Reference(inputTypes.get(channel), inputName(channel));
        }

        private static String inputName(int channel)
        {
            return String.valueOf((char) ('a' + channel));
        }
    }

    @State(Scope.Thread)
    public static class ProjectionState
    {
        @Param
        BenchmarkExpression expression;

        @Param({"false", "true"})
        boolean vectorized;

        @Param({"1.0", "0.2"})
        double selectivity;

        @Param({"0.0", "0.1", "0.9"})
        double nullRate;

        @Param({"false", "true"})
        boolean dictionary;

        private PageProjection projection;
        private SourcePage page;
        private SelectedPositions selectedPositions;

        private Expression projectedExpression;

        @Setup
        public void setup()
        {
            page = SourcePage.create(expression.createPage(nullRate, dictionary));
            if (selectivity == 1.0) {
                selectedPositions = SelectedPositions.positionsRange(0, POSITIONS);
            }
            else {
                Random random = new Random(7);
                int[] positions = IntStream.range(0, POSITIONS)
                        .filter(_ -> random.nextDouble() < selectivity)
                        .toArray();
                selectedPositions = SelectedPositions.positionsList(positions, 0, positions.length);
            }

            projectedExpression = expression.create();
            projection = expression.compile(createCompiler(), projectedExpression, vectorized);
        }

        @TearDown
        public void verify()
        {
            expression.verify(projection, projectedExpression, vectorized, page, selectedPositions);
        }
    }

    /// The shape of ClickBench query 29, which sums a column plus each of 90 constants.
    @State(Scope.Thread)
    public static class ProcessorState
    {
        private static final int PROJECTIONS = 90;

        @Param({"false", "true"})
        boolean vectorized;

        private List<PageProjection> projections;
        private PageProcessor processor;
        private Page page;

        @Setup
        public void setup()
        {
            page = BenchmarkExpression.INTEGER_ADD_TO_BIGINT.createPage(0, false);
            PageFunctionCompiler compiler = createCompiler();
            projections = IntStream.range(0, PROJECTIONS)
                    .mapToObj(value -> BenchmarkExpression.INTEGER_ADD_TO_BIGINT.compile(compiler, addToBigint(value), vectorized))
                    .collect(toImmutableList());
            processor = new PageProcessor(Optional.empty(), Optional.empty(), projections, OptionalInt.of(MAX_BATCH_SIZE));
        }

        @TearDown
        public void verify()
        {
            SelectedPositions allPositions = SelectedPositions.positionsRange(0, POSITIONS);
            for (int value = 0; value < PROJECTIONS; value++) {
                BenchmarkExpression.INTEGER_ADD_TO_BIGINT.verify(projections.get(value), addToBigint(value), vectorized, SourcePage.create(page), allPositions);
            }
        }
    }

    @Benchmark
    public Block project(ProjectionState state)
    {
        return state.projection.project(SESSION, state.page, state.selectedPositions);
    }

    @Benchmark
    public Page processManyProjections(ProcessorState state)
    {
        return process(state.processor, state.page);
    }

    /// Without a class cache, every projection is compiled.
    static PageFunctionCompiler createCompiler()
    {
        return new PageFunctionCompiler(FUNCTIONS.getPlannerContext().getFunctionManager(), FUNCTIONS.getMetadata(), FUNCTIONS.getPlannerContext().getTypeManager(), 0);
    }

    private static Page process(PageProcessor processor, Page page)
    {
        // The batch size covers the page, so there is one output page
        return processor.process(SESSION, newSimpleAggregatedMemoryContext().newLocalMemoryContext("benchmark"), SourcePage.create(page))
                .next()
                .orElseThrow();
    }

    private static Expression addToBigint(int value)
    {
        return new Cast(operator(ADD, new Reference(INTEGER, "a"), new Constant(INTEGER, (long) value)), BIGINT);
    }

    private static Expression operator(OperatorType operator, Expression left, Expression right)
    {
        return call(FUNCTIONS.resolveOperator(operator, ImmutableList.of(left.type(), right.type())), left, right);
    }

    private static Block createBlock(Type type, Random random, int valueBound, double nullRate)
    {
        BlockBuilder builder = type.createBlockBuilder(null, POSITIONS);
        for (int position = 0; position < POSITIONS; position++) {
            if (random.nextDouble() < nullRate) {
                builder.appendNull();
            }
            else {
                type.writeLong(builder, random.nextInt(valueBound));
            }
        }
        return builder.build();
    }

    @Test
    void testBenchmark()
    {
        ProjectionState projectionState = new ProjectionState();
        projectionState.vectorized = true;
        for (BenchmarkExpression expression : BenchmarkExpression.values()) {
            projectionState.expression = expression;
            for (double selectivity : ImmutableList.of(1.0, 0.2)) {
                projectionState.selectivity = selectivity;
                for (double nullRate : ImmutableList.of(0.0, 0.1, 0.9)) {
                    projectionState.nullRate = nullRate;
                    for (boolean dictionary : ImmutableList.of(false, true)) {
                        projectionState.dictionary = dictionary;
                        projectionState.setup();
                        project(projectionState);
                        projectionState.verify();
                    }
                }
            }
        }

        ProcessorState processorState = new ProcessorState();
        processorState.vectorized = true;
        processorState.setup();
        processManyProjections(processorState);
        processorState.verify();
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkTiledProjection.class).run();
    }
}
