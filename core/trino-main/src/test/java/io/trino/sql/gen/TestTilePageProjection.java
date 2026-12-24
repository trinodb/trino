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

import com.google.common.collect.ImmutableMap;
import io.airlift.slice.DynamicSliceOutput;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockEncoding;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.ColumnarProjectionAssertions.Input;
import io.trino.sql.gen.tile.TilePageProjection;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Optional;
import java.util.function.IntPredicate;
import java.util.function.IntToLongFunction;
import java.util.stream.IntStream;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.metadata.InternalFunctionBundle.extractFunctions;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.gen.ColumnarProjectionAssertions.dictionaryOverRegion;
import static io.trino.sql.gen.ColumnarProjectionAssertions.region;
import static io.trino.sql.gen.tile.TileProgramCompiler.compileTileProgram;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static java.util.Objects.requireNonNull;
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

        // The subtraction needs a copy of the column that the first cast could read in place
        DecimalType type = createDecimalType(10, 0);
        TILES.assertEquivalent(
                TILES.operator(ADD, TILES.cast(A, type), TILES.cast(TILES.operator(SUBTRACT, A, integer(1)), type)),
                input(A, position -> position % 7 == 3, position -> position));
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
        TILES.assertGenerated(TILES.operator(ADD, A, TILES.operator(MULTIPLY, A, B)), a, b);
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
        PageProjection projection = new TilePageProjection(
                sum,
                compileTileProgram(sum, ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1)).orElseThrow(),
                new InputChannels(0, 1),
                () -> {
                    throw new AssertionError("Unexpected replay");
                });

        IntPredicate isNull = position -> position % 7 == 3;
        Page page = new Page(
                block(INTEGER, POSITIONS, isNull, position -> position),
                block(INTEGER, POSITIONS, NO_NULLS, position -> 2L * position));
        assertBlockEquals(
                INTEGER,
                projection.project(SESSION, SourcePage.create(page), SelectedPositions.positionsRange(0, POSITIONS)),
                block(INTEGER, POSITIONS, isNull, position -> 3L * position));
    }

    /// An exchange leaves arbitrary values under nulls, and these can overflow on every page. After three such pages, the
    /// projection stops using tiles.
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

        Expression sum = TILES.operator(ADD, A, B);
        Map<Symbol, Integer> layout = ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1);
        CountingProjection generated = new CountingProjection(FUNCTIONS.getPageFunctionCompiler()
                .compileProjection(sum, layout, SQL_STANDARD, Optional.empty(), false, false)
                .get());
        PageProjection projection = new TilePageProjection(sum, compileTileProgram(sum, layout).orElseThrow(), new InputChannels(0, 1), () -> generated);
        SelectedPositions allPositions = SelectedPositions.positionsRange(0, POSITIONS);

        Page overflow = new Page(exchanged, block(INTEGER, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 1 : -position));
        Block overflowSum = block(INTEGER, POSITIONS, isNull, position -> Integer.MAX_VALUE - position);
        Page noOverflow = new Page(
                block(INTEGER, POSITIONS, isNull, position -> position),
                block(INTEGER, POSITIONS, NO_NULLS, position -> 2L * position));
        Block noOverflowSum = block(INTEGER, POSITIONS, isNull, position -> 3L * position);
        for (int replay = 1; replay <= 3; replay++) {
            assertBlockEquals(INTEGER, projection.project(SESSION, SourcePage.create(noOverflow), allPositions), noOverflowSum);
            assertThat(generated.calls).isEqualTo(replay - 1);
            assertBlockEquals(INTEGER, projection.project(SESSION, SourcePage.create(overflow), allPositions), overflowSum);
            assertThat(generated.calls).isEqualTo(replay);
        }

        // Tiles could evaluate this page
        assertBlockEquals(INTEGER, projection.project(SESSION, SourcePage.create(noOverflow), allPositions), noOverflowSum);
        assertThat(generated.calls).isEqualTo(4);
    }

    private static final class CountingProjection
            implements PageProjection
    {
        private final PageProjection delegate;
        private int calls;

        public CountingProjection(PageProjection delegate)
        {
            this.delegate = requireNonNull(delegate, "delegate is null");
        }

        @Override
        public boolean isDeterministic()
        {
            return delegate.isDeterministic();
        }

        @Override
        public InputChannels getInputChannels()
        {
            return delegate.getInputChannels();
        }

        @Override
        public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
        {
            calls++;
            return delegate.project(session, page, selectedPositions);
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
