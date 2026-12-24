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
import io.trino.operator.project.PageFilter;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.PageProjectionGroup;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.columnar.FilterEvaluator;
import io.trino.sql.gen.columnar.PageFilterEvaluator;
import io.trino.sql.gen.tile.FunctionKernelCompiler;
import io.trino.sql.gen.tile.TilePageProjection;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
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

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.jmh.Benchmarks.benchmark;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.operator.project.PageProcessor.MAX_BATCH_SIZE;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.gen.tile.TileProgramCompiler.compileTileProgram;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.ir.IrExpressions.call;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static java.util.stream.Collectors.toCollection;
import static org.assertj.core.api.Assertions.assertThat;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Fork(2)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 5, time = 1)
public class BenchmarkTiledProjection
{
    private static final int POSITIONS = MAX_BATCH_SIZE;
    private static final double EVEN_MATCH_RATE = 0.5;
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
        },
        /// CAST(CASE WHEN 30 < returned - sold AND returned - sold <= 60 THEN 1 ELSE 0 END AS bigint)
        RETURNED_WITHIN_DAYS(BIGINT, BIGINT) {
            @Override
            Expression create()
            {
                return countDays(30, 60);
            }

            @Override
            Expression createOther()
            {
                return countDays(60, 90);
            }

            private Expression countDays(long from, long to)
            {
                Expression days = operator(SUBTRACT, input(0), input(1));
                return new Cast(
                        new Case(
                                ImmutableList.of(new WhenClause(
                                        Logical.and(
                                                operator(LESS_THAN, new Constant(BIGINT, from), days),
                                                operator(LESS_THAN_OR_EQUAL, days, new Constant(BIGINT, to))),
                                        new Constant(INTEGER, 1L))),
                                new Constant(INTEGER, 0L)),
                        BIGINT);
            }

            /// The first comparison holds for half of the rows, and the second one for half of those.
            @Override
            int valueBound(int channel)
            {
                return channel == 0 ? 120 : 60;
            }
        },
        /// CASE WHEN date < DATE '...' THEN price - COALESCE(refund, 0.00) ELSE 0.00 END
        PRICE_WITHOUT_REFUND_BEFORE_DATE(DATE, createDecimalType(12, 2), createDecimalType(12, 2)) {
            @Override
            Expression create()
            {
                return priceBefore(5_000);
            }

            @Override
            Expression createOther()
            {
                return priceBefore(4_000);
            }

            /// The dates are spread evenly over 10,000 days.
            private Expression priceBefore(long epochDay)
            {
                Expression price = operator(SUBTRACT, input(1), new Coalesce(input(2), new Constant(input(2).type(), 0L)));
                return new Case(
                        ImmutableList.of(new WhenClause(operator(LESS_THAN, input(0), new Constant(DATE, epochDay)), price)),
                        new Constant(price.type(), 0L));
            }

            /// Every sale has a date and a price, but not every sale has a refund.
            @Override
            double nullRate(int channel, double nullRate)
            {
                return channel == 2 ? super.nullRate(channel, nullRate) : 0;
            }

            @Override
            double coldStartNullRate()
            {
                return MOSTLY_NULL;
            }
        },
        /// CASE WHEN x < 1 THEN price ELSE 0.00 END
        PRICE_OR_ZERO(INTEGER, createDecimalType(12, 2)) {
            @Override
            Expression create()
            {
                return priceOr(0);
            }

            @Override
            Expression createOther()
            {
                return priceOr(1);
            }

            private Expression priceOr(long unscaledValue)
            {
                return new Case(
                        ImmutableList.of(new WhenClause(operator(LESS_THAN, input(0), new Constant(INTEGER, 1L)), input(1))),
                        new Constant(input(1).type(), unscaledValue));
            }

            @Override
            Block createInput(int channel, Random random, int positions, double nullRate, double matchRate, WideValues wideValues)
            {
                if (channel == 0) {
                    return createUnmatched(random, positions, matchRate);
                }
                return super.createInput(channel, random, positions, nullRate, matchRate, wideValues);
            }
        },
        /// A cheap function without a kernel of its own, so the cost of the calls would show
        BIGINT_MULTIPLY(BIGINT, BIGINT) {
            @Override
            Expression create()
            {
                return operator(MULTIPLY, input(0), input(1));
            }

            @Override
            Expression createOther()
            {
                return operator(MULTIPLY, input(1), input(0));
            }
        },
        /// Every value is converted between its bits and a double
        DOUBLE_MULTIPLY(DOUBLE, DOUBLE) {
            @Override
            Expression create()
            {
                return operator(MULTIPLY, input(0), input(1));
            }

            @Override
            Expression createOther()
            {
                return operator(MULTIPLY, input(1), input(0));
            }
        },
        /// Short arrays, and a check that the result fits
        SMALLINT_ADD(SMALLINT, SMALLINT) {
            @Override
            Expression create()
            {
                return operator(ADD, input(0), input(1));
            }

            @Override
            Expression createOther()
            {
                return operator(ADD, input(1), input(0));
            }
        },
        YEAR_OF_DATE(DATE) {
            @Override
            Expression create()
            {
                return function("year", input(0));
            }

            @Override
            Expression createOther()
            {
                return operator(MULTIPLY, function("year", input(0)), new Constant(BIGINT, 1L));
            }
        },
        /// An expensive function, from ClickBench query 42
        TIMESTAMP_TRUNCATE(createTimestampType(6)) {
            @Override
            Expression create()
            {
                return function("date_trunc", new Constant(createVarcharType(6), utf8Slice("minute")), input(0));
            }

            @Override
            Expression createOther()
            {
                return function("date_trunc", new Constant(createVarcharType(4), utf8Slice("hour")), input(0));
            }

            /// The values are microseconds, and the usual bound would put all of them in one minute
            @Override
            int valueBound(int channel)
            {
                return Integer.MAX_VALUE;
            }
        },
        /// price * (1 - discount) * (1 + tax), as in TPC-H query 1
        CHARGE(createDecimalType(12, 2), createDecimalType(12, 2), createDecimalType(12, 2)) {
            @Override
            Expression create()
            {
                return charge(1);
            }

            @Override
            Expression createOther()
            {
                return charge(2);
            }

            private Expression charge(long base)
            {
                Constant constant = new Constant(createDecimalType(10, 0), base);
                return operator(
                        MULTIPLY,
                        operator(MULTIPLY, input(0), operator(SUBTRACT, constant, input(1))),
                        operator(ADD, constant, input(2)));
            }

            /// Discounts are 0.00 to 0.10, and taxes are 0.00 to 0.08.
            @Override
            int valueBound(int channel)
            {
                return switch (channel) {
                    case 1 -> 11;
                    case 2 -> 9;
                    default -> super.valueBound(channel);
                };
            }

            /// The inputs are short, but price * (1 - discount) needs more than 64 bits if the discount is a large negative number.
            @Override
            BigInteger wideOffset(int channel)
            {
                return switch (channel) {
                    case 0 -> BigInteger.valueOf(900_000_000_000L);
                    case 1 -> BigInteger.valueOf(-900_000_000_000L);
                    default -> BigInteger.ZERO;
                };
            }
        },
        LONG_SUBTRACT(createDecimalType(38, 2), createDecimalType(38, 2)) {
            @Override
            Expression create()
            {
                return operator(SUBTRACT, input(0), input(1));
            }

            @Override
            Expression createOther()
            {
                return operator(SUBTRACT, input(1), input(0));
            }
        },
        /// 0.950000 * sum, as in TPC-DS query 23. The product has more digits after the decimal point than the result.
        LONG_MULTIPLY_ROUND(createDecimalType(38, 2)) {
            @Override
            Expression create()
            {
                return operator(MULTIPLY, input(0), new Constant(createDecimalType(17, 6), 950_000L));
            }

            @Override
            Expression createOther()
            {
                return operator(MULTIPLY, input(0), new Constant(createDecimalType(17, 6), 900_000L));
            }
        },
        /// sum / CAST(integer AS decimal(10,0)), as in TPC-DS query 66
        DIVIDE_BY_INTEGER(createDecimalType(38, 2), INTEGER) {
            @Override
            Expression create()
            {
                return operator(DIVIDE, input(0), new Cast(input(1), createDecimalType(10, 0)));
            }

            @Override
            Expression createOther()
            {
                return operator(DIVIDE, input(0), new Cast(input(1), createDecimalType(11, 0)));
            }

            @Override
            int minValue()
            {
                return 1;
            }
        },
        /// The ratio of two sums, as in TPC-DS query 59
        LONG_RATIO(createDecimalType(38, 2), createDecimalType(38, 2)) {
            @Override
            Expression create()
            {
                return operator(DIVIDE, input(0), input(1));
            }

            @Override
            Expression createOther()
            {
                return operator(DIVIDE, input(1), input(0));
            }

            @Override
            int minValue()
            {
                return 1;
            }
        },
        /// The ratio of two short decimals, as in TPC-DS query 49. The dividend is scaled by 10^20, so it has more than 64 bits.
        SHORT_RATIO(createDecimalType(15, 4), createDecimalType(15, 4)) {
            @Override
            Expression create()
            {
                return operator(DIVIDE, input(0), input(1));
            }

            @Override
            Expression createOther()
            {
                return operator(DIVIDE, input(1), input(0));
            }

            @Override
            int minValue()
            {
                return 1;
            }
        },
        /// CAST(a + b.field AS bigint)
        COLUMN_ADD_ROW_FIELD_TO_BIGINT(INTEGER, RowType.anonymous(ImmutableList.of(INTEGER))) {
            @Override
            Expression create()
            {
                return new Cast(operator(ADD, input(0), new FieldReference(input(1), 0)), BIGINT);
            }

            @Override
            Expression createOther()
            {
                return new Cast(operator(ADD, operator(ADD, input(0), new FieldReference(input(1), 0)), new Constant(INTEGER, 1L)), BIGINT);
            }
        },
        /// CAST(a.field + b.field AS bigint)
        ROW_FIELDS_ADD_TO_BIGINT(RowType.anonymous(ImmutableList.of(INTEGER)), RowType.anonymous(ImmutableList.of(INTEGER))) {
            @Override
            Expression create()
            {
                return new Cast(operator(ADD, new FieldReference(input(0), 0), new FieldReference(input(1), 0)), BIGINT);
            }

            @Override
            Expression createOther()
            {
                return new Cast(operator(ADD, operator(ADD, new FieldReference(input(0), 0), new FieldReference(input(1), 0)), new Constant(INTEGER, 1L)), BIGINT);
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

        /// A vectorized projection also tries tiles for the pages for which a query would use the generated projection.
        PageProjection compile(PageFunctionCompiler compiler, Expression expression, boolean vectorized)
        {
            PageProjection projection = compiler.compileProjection(expression, createLayout(), SQL_STANDARD, Optional.empty(), true, vectorized).get();
            return vectorized ? ((TilePageProjection) projection).withAlwaysTryTiles() : projection;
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
                    compileTileProgram(
                            expression,
                            layout,
                            new FunctionKernelCompiler(FUNCTIONS.getPlannerContext().getFunctionManager(), 0),
                            cast -> FUNCTIONS.getMetadata().getCoercion(SQL_STANDARD, cast.expression().type(), cast.type())).orElseThrow(),
                    new InputChannels(ImmutableList.copyOf(layout.values())),
                    () -> {
                        throw new AssertionError("Tiles replay the page: " + expression);
                    })
                    .withAlwaysTryTiles()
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
            return createPage(POSITIONS, nullRate, dictionary, EVEN_MATCH_RATE, WideValues.NONE);
        }

        Page createPage(int positions, double nullRate, boolean dictionary, double matchRate, WideValues wideValues)
        {
            Random random = new Random(42);
            Block[] blocks = new Block[inputTypes.size()];
            for (int channel = 0; channel < blocks.length; channel++) {
                blocks[channel] = createInput(channel, random, positions, nullRate, matchRate, wideValues);
            }
            if (dictionary) {
                int dictionarySize = Math.min(1000, positions);
                blocks[dictionaryChannel()] = DictionaryBlock.create(
                        positions,
                        blocks[dictionaryChannel()].copyRegion(0, dictionarySize),
                        IntStream.generate(() -> random.nextInt(dictionarySize)).limit(positions).toArray());
            }
            return new Page(blocks);
        }

        Block createInput(int channel, Random random, int positions, double nullRate, double matchRate, WideValues wideValues)
        {
            return createBlock(inputTypes.get(channel), random, positions, minValue(), valueBound(channel), nullRate(channel, nullRate), wideValues, wideOffset(channel));
        }

        /// The smallest unscaled value. Divisions use one, because a zero divisor would fail.
        int minValue()
        {
            return 0;
        }

        /// The unscaled values are from the minimum to this bound, exclusive.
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

        /// This is added to the unscaled values of wide rows.
        BigInteger wideOffset(int channel)
        {
            return inputTypes.get(channel).getJavaType() == Int128.class ? BigInteger.TEN.pow(20) : BigInteger.ZERO;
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

    /// The rows with long decimals that do not fit in 64 bits. This only affects [BenchmarkExpression#CHARGE], and expressions
    /// with a long decimal input.
    public enum WideValues
    {
        NONE,
        /// One row in each 1,024, which is a tile when every row is selected
        ONE_PER_TILE,
        ALL;

        boolean isWide(int position)
        {
            return switch (this) {
                case NONE -> false;
                case ONE_PER_TILE -> position % 1024 == 500;
                case ALL -> true;
            };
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

        /// The share of the rows that match the condition of `PRICE_OR_ZERO`. The other expressions ignore it.
        @Param("0.5")
        double matchRate;

        @Param("8192")
        int positions;

        @Param("NONE")
        WideValues wideValues;

        private PageProjection projection;
        private SourcePage page;
        private SelectedPositions selectedPositions;

        private Expression projectedExpression;

        @Setup
        public void setup()
        {
            page = SourcePage.create(expression.createPage(positions, nullRate, dictionary, matchRate, wideValues));
            if (selectivity == 1.0) {
                selectedPositions = SelectedPositions.positionsRange(0, positions);
            }
            else {
                Random random = new Random(7);
                int[] selected = IntStream.range(0, positions)
                        .filter(_ -> random.nextDouble() < selectivity)
                        .toArray();
                selectedPositions = SelectedPositions.positionsList(selected, 0, selected.length);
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

    /// Two projections that share operations
    public enum SharedExpression
    {
        /// The shape of TPC-H query 1: price * (1 - discount) and price * (1 - discount) * (1 + tax)
        DISCOUNTED_PRICE_AND_CHARGE {
            @Override
            List<Expression> create()
            {
                Expression discountedPrice = operator(MULTIPLY, PRICE, operator(SUBTRACT, ONE, FIRST_RATE));
                return ImmutableList.of(discountedPrice, operator(MULTIPLY, discountedPrice, operator(ADD, ONE, SECOND_RATE)));
            }
        },
        /// Only a cast is shared: CAST(quantity AS decimal(10,0)) * rate, for two rates
        QUANTITY_TIMES_RATE {
            @Override
            List<Expression> create()
            {
                Expression quantity = new Cast(QUANTITY, createDecimalType(10, 0));
                return ImmutableList.of(operator(MULTIPLY, quantity, FIRST_RATE), operator(MULTIPLY, quantity, SECOND_RATE));
            }
        };

        private static final Reference QUANTITY = new Reference(INTEGER, "quantity");
        private static final Reference PRICE = new Reference(createDecimalType(7, 2), "price");
        private static final Reference FIRST_RATE = new Reference(createDecimalType(4, 2), "first_rate");
        private static final Reference SECOND_RATE = new Reference(createDecimalType(4, 2), "second_rate");
        private static final Constant ONE = new Constant(createDecimalType(1, 0), 1L);
        private static final List<Reference> INPUTS = ImmutableList.of(QUANTITY, PRICE, FIRST_RATE, SECOND_RATE);

        abstract List<Expression> create();
    }

    public enum Evaluation
    {
        GENERATED,
        SEPARATE_TILES,
        GROUPED_TILES,
    }

    @State(Scope.Thread)
    public static class SharedState
    {
        @Param
        SharedExpression shared;

        @Param
        Evaluation evaluation;

        @Param({"1.0", "0.2"})
        double sharedSelectivity;

        private PageProcessor processor;
        private Page page;

        @Setup
        public void setup()
        {
            Random random = new Random(42);
            page = new Page(
                    createBlock(INTEGER, random, POSITIONS, 0, 10_000, 0, WideValues.NONE, BigInteger.ZERO),
                    createBlock(createDecimalType(7, 2), random, POSITIONS, 0, 10_000, 0, WideValues.NONE, BigInteger.ZERO),
                    createBlock(createDecimalType(4, 2), random, POSITIONS, 0, 11, 0, WideValues.NONE, BigInteger.ZERO),
                    createBlock(createDecimalType(4, 2), random, POSITIONS, 0, 11, 0, WideValues.NONE, BigInteger.ZERO));
            processor = createProcessor(evaluation);
        }

        private static Map<Symbol, Integer> createLayout()
        {
            ImmutableMap.Builder<Symbol, Integer> layout = ImmutableMap.builder();
            for (int channel = 0; channel < SharedExpression.INPUTS.size(); channel++) {
                layout.put(Symbol.from(SharedExpression.INPUTS.get(channel)), channel);
            }
            return layout.buildOrThrow();
        }

        private PageProcessor createProcessor(Evaluation evaluation)
        {
            Map<Symbol, Integer> layout = createLayout();
            List<Expression> expressions = shared.create();
            PageFunctionCompiler compiler = createCompiler();
            List<PageProjection> projections = expressions.stream()
                    .map(expression -> compiler.compileProjection(expression, layout, SQL_STANDARD, Optional.empty(), true, evaluation != Evaluation.GENERATED).get())
                    .collect(toImmutableList());
            assertThat(projections).hasOnlyElementsOfType(evaluation == Evaluation.GENERATED ? GeneratedPageProjection.class : TilePageProjection.class);
            List<PageProjectionGroup> groups = ImmutableList.of();
            if (evaluation == Evaluation.GROUPED_TILES) {
                groups = ImmutableList.of(getOnlyElement(createCompiler().compileProjectionGroups(expressions, layout, SQL_STANDARD)).get());
            }

            Random random = new Random(7);
            int[] positions = IntStream.range(0, POSITIONS)
                    .filter(_ -> random.nextDouble() < sharedSelectivity)
                    .toArray();
            Optional<FilterEvaluator> filter = Optional.empty();
            if (sharedSelectivity < 1) {
                filter = Optional.of(new PageFilterEvaluator(new SelectedPositionsFilter(SelectedPositions.positionsList(positions, 0, positions.length))));
            }
            return new PageProcessor(filter, Optional.empty(), projections, groups, OptionalInt.of(MAX_BATCH_SIZE));
        }

        @TearDown
        public void verify()
        {
            // Without this, the measurement could be of the separate projections
            Map<Symbol, Integer> layout = createLayout();
            PageProjectionGroup group = getOnlyElement(createCompiler().compileProjectionGroups(shared.create(), layout, SQL_STANDARD)).get();
            assertThat(group.project(
                    group.getInputChannels().getInputChannels(SourcePage.create(page)),
                    SelectedPositions.positionsRange(0, POSITIONS)))
                    .isPresent();

            Evaluation other = evaluation == Evaluation.GENERATED ? Evaluation.GROUPED_TILES : Evaluation.GENERATED;
            assertPageEquals(
                    shared.create().stream().map(Expression::type).collect(toImmutableList()),
                    process(processor, page),
                    process(createProcessor(other), page));
        }
    }

    /// Selects the same positions of every page, so a page processor evaluates projections for some of the rows.
    private record SelectedPositionsFilter(SelectedPositions selectedPositions)
            implements PageFilter
    {
        @Override
        public boolean isDeterministic()
        {
            return true;
        }

        @Override
        public InputChannels getInputChannels()
        {
            return new InputChannels();
        }

        @Override
        public SelectedPositions filter(ConnectorSession session, SourcePage page, SelectedPositions activePositions)
        {
            return selectedPositions;
        }
    }

    @Benchmark
    public Page processSharedProjections(SharedState state)
    {
        return process(state.processor, state.page);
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

    private static Expression function(String name, Expression... arguments)
    {
        return call(
                FUNCTIONS.resolveFunction(name, fromTypes(Arrays.stream(arguments).map(Expression::type).toArray(Type[]::new))),
                arguments);
    }

    private static Expression operator(OperatorType operator, Expression left, Expression right)
    {
        return call(FUNCTIONS.resolveOperator(operator, ImmutableList.of(left.type(), right.type())), left, right);
    }

    private static Block createBlock(Type type, Random random, int positions, int minValue, int valueBound, double nullRate, WideValues wideValues, BigInteger wideOffset)
    {
        if (type instanceof RowType rowType) {
            return RowBlock.fromFieldBlocks(positions, rowType.getFieldTypes().stream()
                    .map(fieldType -> createBlock(fieldType, random, positions, minValue, valueBound, nullRate, wideValues, wideOffset))
                    .toArray(Block[]::new));
        }
        BlockBuilder builder = type.createBlockBuilder(null, positions);
        for (int position = 0; position < positions; position++) {
            if (random.nextDouble() < nullRate) {
                builder.appendNull();
                continue;
            }
            BigInteger value = BigInteger.valueOf(random.nextInt(minValue, valueBound));
            if (wideValues.isWide(position)) {
                value = value.add(wideOffset);
            }
            if (type.equals(DOUBLE)) {
                type.writeDouble(builder, value.doubleValue());
            }
            else if (type.getJavaType() == Int128.class) {
                type.writeObject(builder, Int128.valueOf(value));
            }
            else {
                type.writeLong(builder, value.longValueExact());
            }
        }
        return builder.build();
    }

    /// Creates 0 for the rows that match a condition and 1 for the others, in random order.
    private static Block createUnmatched(Random random, int positions, double matchRate)
    {
        List<Integer> unmatched = IntStream.range(0, positions)
                .mapToObj(position -> (position + 0.5) / positions < matchRate ? 0 : 1)
                .collect(toCollection(ArrayList::new));
        Collections.shuffle(unmatched, random);
        BlockBuilder builder = INTEGER.createBlockBuilder(null, positions);
        unmatched.forEach(value -> INTEGER.writeLong(builder, value));
        return builder.build();
    }

    @Test
    void testBenchmark()
    {
        ProjectionState projectionState = new ProjectionState();
        projectionState.vectorized = true;
        projectionState.matchRate = EVEN_MATCH_RATE;
        projectionState.positions = POSITIONS;
        projectionState.wideValues = WideValues.NONE;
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

        // The other match rates, and small pages
        projectionState.selectivity = 1.0;
        projectionState.nullRate = 0.1;
        projectionState.dictionary = false;
        projectionState.positions = 100;
        for (BenchmarkExpression expression : BenchmarkExpression.values()) {
            projectionState.expression = expression;
            for (double matchRate : ImmutableList.of(0.01, 0.9, 0.99)) {
                projectionState.matchRate = matchRate;
                projectionState.setup();
                project(projectionState);
                projectionState.verify();
            }
        }

        projectionState.nullRate = 0.0;
        projectionState.matchRate = EVEN_MATCH_RATE;
        projectionState.positions = POSITIONS;
        for (BenchmarkExpression expression : BenchmarkExpression.values()) {
            projectionState.expression = expression;
            for (WideValues wideValues : ImmutableList.of(WideValues.ONE_PER_TILE, WideValues.ALL)) {
                projectionState.wideValues = wideValues;
                projectionState.setup();
                project(projectionState);
                projectionState.verify();
            }
        }

        ProcessorState processorState = new ProcessorState();
        processorState.vectorized = true;
        processorState.setup();
        processManyProjections(processorState);
        processorState.verify();

        SharedState sharedState = new SharedState();
        for (SharedExpression shared : SharedExpression.values()) {
            sharedState.shared = shared;
            for (Evaluation evaluation : Evaluation.values()) {
                sharedState.evaluation = evaluation;
                for (double selectivity : ImmutableList.of(1.0, 0.2)) {
                    sharedState.sharedSelectivity = selectivity;
                    sharedState.setup();
                    processSharedProjections(sharedState);
                    sharedState.verify();
                }
            }
        }
    }

    static void main()
            throws RunnerException
    {
        benchmark(BenchmarkTiledProjection.class).run();
    }
}
