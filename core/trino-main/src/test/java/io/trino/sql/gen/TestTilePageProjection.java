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
import io.airlift.slice.DynamicSliceOutput;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockEncoding;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.ColumnarProjectionAssertions.Input;
import io.trino.sql.gen.tile.FunctionKernelCompiler;
import io.trino.sql.gen.tile.TilePageProjection;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.function.IntPredicate;
import java.util.function.IntToLongFunction;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.metadata.InternalFunctionBundle.extractFunctions;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.MODULO;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.gen.ColumnarProjectionAssertions.dictionaryOverRegion;
import static io.trino.sql.gen.ColumnarProjectionAssertions.region;
import static io.trino.sql.gen.tile.TileProgramCompiler.compileTileProgram;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static java.lang.Float.floatToRawIntBits;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTilePageProjection
{
    // More than two tiles, and not a multiple of the rows in a validity word
    private static final int POSITIONS = 2500;
    private static final IntPredicate NO_NULLS = _ -> false;

    private static final Reference A = new Reference(INTEGER, "a");
    private static final Reference B = new Reference(INTEGER, "b");
    private static final Reference X = new Reference(INTEGER, "x");

    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ColumnarProjectionAssertions GENERATED = new ColumnarProjectionAssertions(FUNCTIONS);
    private static final ColumnarProjectionAssertions TILES = GENERATED.withVectorizedExpressions();
    private static final ColumnarProjectionAssertions TEST_FUNCTION_TILES = new ColumnarProjectionAssertions(new TestingFunctionResolution(extractFunctions(ImmutableList.of(TestFunctions.class, StatefulFunction.class))))
            .withVectorizedExpressions();

    @Test
    void testIntegerOperations()
    {
        Input boundaries = input(A, position -> position % 7 == 3, position -> switch (position % 5) {
            case 0 -> Integer.MIN_VALUE;
            case 1 -> Integer.MAX_VALUE;
            default -> position - 1000;
        });
        // -1 - MIN_VALUE is MAX_VALUE
        TILES.assertEquivalent(TILES.operator(SUBTRACT, integer(-1), A), boundaries);
        TILES.assertEquivalent(TILES.operator(ADD, A, integer(0)), boundaries);
        TILES.assertEquivalent(TILES.cast(A, BIGINT), boundaries);

        // The sum reaches MIN_VALUE, and does not overflow for any pair of rows
        Input a = input(A, position -> position % 7 == 3, position -> position % 3 == 0 ? -(1 << 30) : (1 << 30) - 1 - position);
        Input b = input(B, position -> position % 11 == 5, position -> position % 2 == 0 ? -(1 << 30) : position);
        TILES.assertEquivalent(TILES.operator(ADD, A, B), a, b);
        TILES.assertEquivalent(TILES.operator(ADD, A, A), a);
        TILES.assertEquivalent(
                TILES.cast(TILES.operator(SUBTRACT, TILES.operator(ADD, A, B), TILES.operator(SUBTRACT, B, integer(1))), BIGINT),
                input(A, position -> position % 7 == 3, position -> position),
                input(B, position -> position % 11 == 5, position -> -position));

        // The right side reuses the scratch registers of the left side, and only the right side has nulls
        TILES.assertEquivalent(
                TILES.operator(
                        ADD,
                        TILES.operator(ADD, TILES.operator(ADD, X, integer(1)), TILES.operator(SUBTRACT, X, integer(2))),
                        TILES.operator(SUBTRACT, TILES.operator(ADD, A, B), TILES.operator(SUBTRACT, B, integer(3)))),
                input(X, NO_NULLS, position -> 7L * position),
                input(A, position -> position % 7 == 3, position -> position),
                input(B, position -> position % 11 == 5, position -> -position));
    }

    @Test
    void testShortDecimalOperations()
    {
        DecimalType smallType = createDecimalType(7, 2);
        DecimalType wideType = createDecimalType(12, 4);
        DecimalType maxType = createDecimalType(18, 2);
        Reference small = new Reference(smallType, "small");
        Reference wide = new Reference(wideType, "wide");
        Reference otherWide = new Reference(createDecimalType(7, 4), "otherWide");
        Reference max = new Reference(maxType, "max");
        Input smallInput = decimalInput(small, position -> position % 7 == 3);
        Input wideInput = decimalInput(wide, position -> position % 11 == 5);
        Input otherWideInput = decimalInput(otherWide, position -> position % 7 == 3);

        // Each operand is scaled in one of the two orders
        TILES.assertEquivalent(TILES.operator(ADD, small, wide), smallInput, wideInput);
        TILES.assertEquivalent(TILES.operator(SUBTRACT, small, wide), smallInput, wideInput);
        TILES.assertEquivalent(TILES.operator(SUBTRACT, wide, small), wideInput, smallInput);
        TILES.assertEquivalent(TILES.operator(ADD, wide, new Constant(createDecimalType(3, 1), 995L)), wideInput);

        // Operands with the scale of the result
        TILES.assertEquivalent(TILES.operator(ADD, wide, otherWide), wideInput, otherWideInput);
        TILES.assertEquivalent(TILES.operator(SUBTRACT, wide, otherWide), wideInput, otherWideInput);
        TILES.assertEquivalent(TILES.operator(ADD, wide, wide), wideInput);

        TILES.assertEquivalent(TILES.operator(MULTIPLY, small, new Constant(createDecimalType(11, 0), 99_999_999_999L)), smallInput);
        TILES.assertEquivalent(TILES.operator(MULTIPLY, small, wide), smallInput, wideInput);
        TILES.assertEquivalent(TILES.operator(MULTIPLY, max, max), decimalInput(max, position -> position % 7 == 3));

        // price * (1 - discount), where a wider type of the same scale adds no operation
        TILES.assertEquivalent(
                TILES.operator(
                        MULTIPLY,
                        TILES.cast(small, createDecimalType(12, 2)),
                        TILES.operator(SUBTRACT, new Constant(createDecimalType(10, 0), 1L), wide)),
                smallInput,
                wideInput);

        // The projection is that of the sum
        TILES.assertEquivalent(TILES.cast(TILES.operator(ADD, small, wide), createDecimalType(18, 4)), smallInput, wideInput);
    }

    @Test
    void testIntegerToShortDecimal()
    {
        Input integers = input(A, position -> position % 7 == 3, position -> switch (position % 5) {
            case 0 -> Integer.MIN_VALUE;
            case 1 -> Integer.MAX_VALUE;
            default -> position - 1000;
        });
        TILES.assertEquivalent(TILES.cast(A, createDecimalType(10, 0)), integers);
        TILES.assertEquivalent(TILES.cast(A, createDecimalType(18, 8)), integers);
        TILES.assertEquivalent(TILES.cast(A, createDecimalType(3, 3)), input(A, position -> position % 7 == 3, _ -> 0));

        // The same positions when the assertions reverse the input
        IntPredicate outOfRange = position -> position % 500 == 249 || position % 500 == 250;
        TILES.assertEquivalentForValidPositions(
                TILES.cast(A, createDecimalType(5, 2)),
                outOfRange,
                NUMERIC_VALUE_OUT_OF_RANGE,
                input(A, NO_NULLS, position -> outOfRange.test(position) ? 1000 : position % 2 == 0 ? 999 : -999));

        TILES.assertSameFailure(TILES.cast(A, createDecimalType(3, 3)), input(A, NO_NULLS, position -> position == 2100 ? -1 : 0));
        TILES.assertSameFailure(TILES.cast(A, createDecimalType(18, 9)), input(A, NO_NULLS, position -> position == 2100 ? Integer.MIN_VALUE : 0));
        // The product wraps to a value that fits the precision
        TILES.assertSameFailure(TILES.cast(A, createDecimalType(18, 10)), input(A, NO_NULLS, position -> position == 2100 ? 1_844_674_407 : 0));
    }

    @Test
    void testFunctions()
    {
        Reference x = new Reference(BIGINT, "x");
        Reference y = new Reference(BIGINT, "y");
        Reference date = new Reference(DATE, "date");
        Reference otherDate = new Reference(DATE, "otherDate");
        Input xInput = input(x, position -> position % 7 == 3, position -> switch (position % 5) {
            case 0 -> Long.MIN_VALUE + 1;
            case 1 -> Long.MAX_VALUE;
            default -> position - 1000;
        });
        Input yInput = input(y, position -> position % 11 == 5, position -> position % 9 - 10);
        // No row has a null
        TILES.assertEquivalent(TILES.function("abs", x), input(x, NO_NULLS, position -> position - 1000));
        TILES.assertEquivalent(TILES.function("abs", x), xInput);
        TILES.assertEquivalent(TILES.operator(MODULO, x, y), xInput, yInput);
        TILES.assertEquivalent(TILES.operator(MODULO, x, y), xInput, input(y, NO_NULLS, position -> position + 1));
        TILES.assertEquivalent(TILES.operator(SUBTRACT, y, y), yInput);

        // Constants are on either side
        TILES.assertEquivalent(TILES.operator(DIVIDE, x, new Constant(BIGINT, 7L)), xInput);
        TILES.assertEquivalent(TILES.operator(DIVIDE, new Constant(BIGINT, 1000L), y), yInput);
        TILES.assertEquivalent(
                TILES.function("date_diff", new Constant(createVarcharType(5), utf8Slice("month")), date, otherDate),
                input(date, position -> position % 7 == 3, position -> position * 20L),
                input(otherDate, position -> position % 11 == 5, position -> 20_000 - position));

        // Functions among other operations, with results of both storages
        TILES.assertEquivalent(TILES.operator(ADD, TILES.cast(TILES.operator(ADD, A, integer(1)), BIGINT), TILES.function("abs", y)),
                input(A, position -> position % 3 == 1, position -> position),
                yInput);
        TILES.assertEquivalent(
                TILES.cast(TILES.function("last_day_of_month", date), createTimestampType(6)),
                input(date, position -> position % 7 == 3, position -> position * 20L));
        Reference real = new Reference(REAL, "real");
        TILES.assertEquivalent(TILES.operator(MULTIPLY, real, real), input(real, position -> position % 7 == 3, position -> switch (position % 5) {
            case 0 -> floatToRawIntBits(Float.NaN);
            case 1 -> floatToRawIntBits(-0.0f);
            case 2 -> floatToRawIntBits(Float.MAX_VALUE);
            default -> floatToRawIntBits(position / 7.0f);
        }));
    }

    @Test
    void testFunctionFailures()
    {
        Reference x = new Reference(BIGINT, "x");
        Reference y = new Reference(BIGINT, "y");
        Input xInput = input(x, NO_NULLS, position -> position);
        TILES.assertSameFailure(TILES.operator(DIVIDE, x, y), xInput, input(y, NO_NULLS, position -> position == 2100 ? 0 : 1));
        TILES.assertEquivalentForValidPositions(
                TILES.operator(DIVIDE, x, y),
                position -> position % 500 == 249 || position % 500 == 250,
                DIVISION_BY_ZERO,
                xInput,
                input(y, NO_NULLS, position -> position % 500 == 249 || position % 500 == 250 ? 0 : 3));

        // The row-wise code does not evaluate the second argument of a null
        Expression division = TILES.operator(DIVIDE, x, y);
        TILES.assertEquivalent(TILES.operator(ADD, new Reference(BIGINT, "z"), division), input(new Reference(BIGINT, "z"), _ -> true, _ -> 0), xInput, input(y, NO_NULLS, _ -> 0));

        // The result does not fit the type
        TEST_FUNCTION_TILES.assertSameFailure(TEST_FUNCTION_TILES.function("invalid_integer", A), input(A, NO_NULLS, position -> position));
    }

    /// The function must not be called for a null, so a value that it rejects does not replay the page.
    @Test
    void testFunctionIsNotCalledForNulls()
    {
        IntPredicate dividendIsNull = position -> position % 5 == 2;
        IntPredicate divisorIsNull = position -> position % 3 == 1 || (position >= 1024 && position < 1200);
        IntPredicate isNull = dividendIsNull.or(divisorIsNull);
        Block dividends = block(INTEGER, POSITIONS, dividendIsNull, position -> position);
        Block divisors = new IntArrayBlock(
                POSITIONS,
                Optional.of(validity(divisorIsNull)),
                IntStream.range(0, POSITIONS).map(position -> isNull.test(position) ? 0 : 3).toArray());
        Block expected = block(INTEGER, POSITIONS, isNull, position -> (position / 3) % 7);

        // The rows do not start at a validity word
        int offset = 100;
        int length = POSITIONS - offset;
        Expression expression = TILES.operator(MODULO, TILES.operator(DIVIDE, A, B), integer(7));
        assertBlockEquals(
                INTEGER,
                projectWithoutReplay(expression, new Page(dividends.getRegion(offset, length), divisors.getRegion(offset, length))),
                expected.getRegion(offset, length));
    }

    @Test
    void testUnsupportedFunctions()
    {
        Input a = input(A, NO_NULLS, position -> position);
        Input b = input(B, NO_NULLS, position -> position);
        Input x = input(X, NO_NULLS, position -> position);
        for (String function : ImmutableList.of("nullable_result", "nullable_argument", "not_deterministic", "with_session", "with_state")) {
            TEST_FUNCTION_TILES.assertGenerated(TEST_FUNCTION_TILES.function(function, A), a);
        }
        TEST_FUNCTION_TILES.assertGenerated(TEST_FUNCTION_TILES.function("three_operands", A, B, X), a, b, x);
        TEST_FUNCTION_TILES.assertEquivalent(TEST_FUNCTION_TILES.function("three_operands", A, integer(5), X), a, x);
        TILES.assertGenerated(TILES.operator(MODULO, A, new Constant(INTEGER, null)), a);
    }

    /// The class of a kernel is for the function, so other expressions and constants must not generate another one.
    @Test
    void testFunctionClassIsShared()
    {
        PageFunctionCompiler compiler = FUNCTIONS.getPageFunctionCompiler(100);
        SourcePage page = SourcePage.create(new Page(block(INTEGER, POSITIONS, NO_NULLS, position -> position)));
        for (int divisor = 5; divisor < 8; divisor++) {
            int constant = divisor;
            assertBlockEquals(
                    INTEGER,
                    compileTiles(compiler, TILES.operator(MODULO, A, integer(divisor))).project(SESSION, page, SelectedPositions.positionsRange(0, POSITIONS)),
                    block(INTEGER, POSITIONS, NO_NULLS, position -> position % constant));
        }
        compileTiles(compiler, TILES.operator(ADD, TILES.operator(MODULO, A, integer(7)), A));
        assertThat(compiler.getFunctionKernelCache().getLoadCount()).isEqualTo(1);

        // The constant is the other argument
        compileTiles(compiler, TILES.operator(MODULO, integer(5), A));
        assertThat(compiler.getFunctionKernelCache().getLoadCount()).isEqualTo(2);
    }

    private static PageProjection compileTiles(PageFunctionCompiler compiler, Expression expression)
    {
        PageProjection projection = compiler.compileProjection(expression, ImmutableMap.of(Symbol.from(A), 0), SQL_STANDARD, Optional.empty(), true, true).get();
        assertThat(projection).isInstanceOf(TilePageProjection.class);
        return projection;
    }

    @Test
    void testInputEncodings()
    {
        // The assertions encode the first input, and the second input does not start at the first position of its arrays
        Expression sum = TILES.operator(ADD, A, B);
        Input a = input(A, position -> position % 7 == 3, position -> position);
        Block values = block(INTEGER, POSITIONS, position -> position % 11 == 5, position -> 3L * position);
        TILES.assertEquivalent(sum, a, new Input("b", INTEGER, region(INTEGER, values)));
        TILES.assertEquivalent(sum, a, new Input("b", INTEGER, DictionaryBlock.create(
                POSITIONS,
                values.getRegion(100, 50),
                IntStream.range(0, POSITIONS).map(position -> position % 50).toArray())));
        TILES.assertEquivalent(sum, a, new Input("b", INTEGER, dictionaryOverRegion(INTEGER, values)));
        TILES.assertEquivalent(sum, a, new Input("b", INTEGER, RunLengthEncodedBlock.create(INTEGER, null, POSITIONS)));
    }

    @Test
    void testFailures()
    {
        Expression sum = TILES.operator(ADD, A, B);
        IntPredicate overflows = position -> position == 1500 || position == 2100;
        Input a = input(A, NO_NULLS, position -> overflows.test(position) ? Integer.MAX_VALUE - position : position);
        Input b = input(B, NO_NULLS, position -> overflows.test(position) ? Integer.MAX_VALUE : 1);
        TILES.assertSameFailure(sum, a, b);
        TILES.assertSameFailure(TILES.operator(SUBTRACT, A, integer(Integer.MIN_VALUE)), a);
        TILES.assertEquivalentForValidPositions(sum, overflows, NUMERIC_VALUE_OUT_OF_RANGE, a, b);

        // The outer addition fails for an earlier row than the inner addition
        TILES.assertSameFailure(
                TILES.operator(ADD, sum, X),
                a,
                b,
                input(X, NO_NULLS, position -> position == 1400 ? Integer.MAX_VALUE : 0));

        // The row-wise code stops at the first null argument, so the order of the arguments matters
        Input nulls = input(X, _ -> true, _ -> 0);
        TILES.assertEquivalent(TILES.operator(ADD, X, sum), nulls, a, b);
        TILES.assertSameFailure(TILES.operator(ADD, sum, X), a, b, nulls);
    }

    @Test
    void testGeneratedProjection()
    {
        Input a = input(A, NO_NULLS, position -> position);
        Input b = input(B, NO_NULLS, position -> position);
        TEST_FUNCTION_TILES.assertGenerated(TILES.operator(ADD, A, TEST_FUNCTION_TILES.function("nullable_result", B)), a, b);
        GENERATED.assertGenerated(TILES.operator(ADD, A, B), a, b);

        // Unlike a sum, the result of another function can have a smaller scale than its arguments
        ColumnarProjectionAssertions decimalFunction = new ColumnarProjectionAssertions(new TestingFunctionResolution(extractFunctions(DecimalFunction.class)))
                .withVectorizedExpressions();
        Reference left = new Reference(createDecimalType(5, 4), "left");
        Reference right = new Reference(createDecimalType(5, 2), "right");
        decimalFunction.assertGenerated(decimalFunction.function("second_decimal", left, right), decimalInput(left, NO_NULLS), decimalInput(right, NO_NULLS));
        decimalFunction.assertGenerated(decimalFunction.function("second_decimal", new Constant(left.type(), 12345L), right), decimalInput(right, NO_NULLS));

        TILES.assertGenerated(TILES.operator(ADD, right, new Constant(createDecimalType(3, 1), null)), decimalInput(right, NO_NULLS));
    }

    /// Generating the class is the cost that a tile projection avoids, so it must wait until a row fails.
    @Test
    void testClassIsNotGeneratedWithoutFailure()
    {
        Expression sum = TILES.operator(ADD, A, B);
        IntPredicate isNull = position -> position % 7 == 3;
        Page page = new Page(
                block(INTEGER, POSITIONS, isNull, position -> position),
                block(INTEGER, POSITIONS, NO_NULLS, position -> 2L * position));
        assertBlockEquals(INTEGER, projectWithoutReplay(sum, page), block(INTEGER, POSITIONS, isNull, position -> 3L * position));
    }

    /// An exchange leaves arbitrary values under nulls, and these can overflow on every page.
    @Test
    void testArbitraryValuesUnderNulls()
    {
        IntPredicate isNull = position -> position % 2 == 1;
        IntArrayBlockEncoding encoding = new IntArrayBlockEncoding(false, false);
        DynamicSliceOutput output = new DynamicSliceOutput(0);
        encoding.writeBlock(TESTING_BLOCK_ENCODING_SERDE, output, block(INTEGER, POSITIONS, isNull, _ -> Integer.MAX_VALUE));
        IntArrayBlock exchanged = encoding.readBlock(TESTING_BLOCK_ENCODING_SERDE, output.slice().getInput());
        assertThat(exchanged.isNull(1)).isTrue();
        assertThat(exchanged.getRawValues()[1]).isEqualTo(Integer.MAX_VALUE);

        PageProjection projection = FUNCTIONS.getPageFunctionCompiler()
                .compileProjection(TILES.operator(ADD, A, B), ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1), SQL_STANDARD, Optional.empty(), true, true)
                .get();
        assertThat(projection).isInstanceOf(TilePageProjection.class);
        Page page = new Page(exchanged, block(INTEGER, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 1 : -position));
        Block expected = block(INTEGER, POSITIONS, isNull, position -> Integer.MAX_VALUE - position);
        // More pages than the projection replays before it only uses the generated projection
        for (int call = 0; call < 5; call++) {
            assertBlockEquals(INTEGER, projection.project(SESSION, SourcePage.create(page), SelectedPositions.positionsRange(0, POSITIONS)), expected);
        }
    }

    /// Fails if the projection needs the generated class. The columns of the page are the inputs of the expression, in order.
    private static Block projectWithoutReplay(Expression expression, Page page)
    {
        Map<Symbol, Integer> layout = new LinkedHashMap<>();
        for (Symbol symbol : SymbolsExtractor.extractAll(expression)) {
            layout.putIfAbsent(symbol, layout.size());
        }
        PageProjection projection = new TilePageProjection(
                expression,
                compileTileProgram(
                        expression,
                        layout,
                        new FunctionKernelCompiler(FUNCTIONS.getPlannerContext().getFunctionManager(), 0),
                        cast -> FUNCTIONS.getMetadata().getCoercion(SQL_STANDARD, cast.expression().type(), cast.type())).orElseThrow(),
                new InputChannels(ImmutableList.copyOf(layout.values())),
                () -> {
                    throw new AssertionError("Unexpected replay");
                });
        return projection.project(SESSION, SourcePage.create(page), SelectedPositions.positionsRange(0, page.getPositionCount()));
    }

    private static long[] validity(IntPredicate isNull)
    {
        long[] validity = new long[wordsForBits(POSITIONS)];
        IntStream.range(0, POSITIONS)
                .filter(isNull.negate())
                .forEach(position -> Bitmap.set(validity, 0, position));
        return validity;
    }

    public static final class TestFunctions
    {
        private TestFunctions() {}

        @ScalarFunction("nullable_result")
        @SqlNullable
        @SqlType("integer")
        public static Long nullableResult(@SqlType("integer") long value)
        {
            return value % 2 == 0 ? null : value;
        }

        @ScalarFunction("nullable_argument")
        @SqlType("integer")
        public static long nullableArgument(@SqlNullable @SqlType("integer") Long value)
        {
            return value == null ? -1 : value;
        }

        @ScalarFunction(value = "not_deterministic", deterministic = false)
        @SqlType("integer")
        public static long notDeterministic(@SqlType("integer") long value)
        {
            return value;
        }

        @ScalarFunction("with_session")
        @SqlType("integer")
        public static long withSession(ConnectorSession session, @SqlType("integer") long value)
        {
            return value;
        }

        @ScalarFunction("three_operands")
        @SqlType("integer")
        public static long threeOperands(@SqlType("integer") long first, @SqlType("integer") long second, @SqlType("integer") long third)
        {
            return 2 * first + 3 * second + 5 * third;
        }

        @ScalarFunction("invalid_integer")
        @SqlType("integer")
        public static long invalidInteger(@SqlType("integer") long value)
        {
            return value + Integer.MAX_VALUE;
        }
    }

    @ScalarFunction("with_state")
    public static final class StatefulFunction
    {
        private long calls;

        @SqlType("integer")
        public long withState(@SqlType("integer") long value)
        {
            calls++;
            return value + calls;
        }
    }

    public static final class DecimalFunction
    {
        private DecimalFunction() {}

        @ScalarFunction("second_decimal")
        @SqlType("decimal(5,2)")
        public static long secondDecimal(@SqlType("decimal(5,4)") long left, @SqlType("decimal(5,2)") long right)
        {
            return right;
        }
    }

    private static Constant integer(int value)
    {
        return new Constant(INTEGER, (long) value);
    }

    private static Input input(Reference reference, IntPredicate isNull, IntToLongFunction value)
    {
        return new Input(reference.name(), reference.type(), block(reference.type(), POSITIONS, isNull, value));
    }

    /// The largest value, the smallest value, and small values.
    private static Input decimalInput(Reference reference, IntPredicate isNull)
    {
        long maxValue = longTenToNth(((DecimalType) reference.type()).getPrecision()) - 1;
        return input(reference, isNull, position -> switch (position % 5) {
            case 0 -> maxValue;
            case 1 -> -maxValue;
            default -> position - 1000;
        });
    }

    private static Block block(Type type, int positionCount, IntPredicate isNull, IntToLongFunction value)
    {
        BlockBuilder builder = type.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            if (isNull.test(position)) {
                builder.appendNull();
            }
            else {
                type.writeLong(builder, value.applyAsLong(position));
            }
        }
        return builder.build();
    }
}
