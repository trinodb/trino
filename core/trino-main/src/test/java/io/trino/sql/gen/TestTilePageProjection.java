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
import com.google.common.collect.Streams;
import io.airlift.slice.DynamicSliceOutput;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.SqlScalarFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.TestingSourcePage;
import io.trino.operator.project.ConstantPageProjection;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProcessor;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.PageProjectionGroup;
import io.trino.operator.project.SelectedPositions;
import io.trino.operator.scalar.ChoicesSpecializedSqlScalarFunction;
import io.trino.operator.scalar.SpecializedSqlScalarFunction;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.Int128ArrayBlockEncoding;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.IntArrayBlockEncoding;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlockBuilder;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.gen.ColumnarProjectionAssertions.Input;
import io.trino.sql.gen.tile.FunctionKernelCompiler;
import io.trino.sql.gen.tile.TilePageProjection;
import io.trino.sql.gen.tile.TileProgram;
import io.trino.sql.gen.tile.TileProjectionGroup;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.IntToLongFunction;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.memory.context.AggregatedMemoryContext.newSimpleAggregatedMemoryContext;
import static io.trino.metadata.InternalBlockEncodingSerde.TESTING_BLOCK_ENCODING_SERDE;
import static io.trino.metadata.InternalFunctionBundle.extractFunctions;
import static io.trino.operator.PageAssertions.assertPageEquals;
import static io.trino.spi.StandardErrorCode.DIVISION_BY_ZERO;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.VALUE_BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.ADD;
import static io.trino.spi.function.OperatorType.DIVIDE;
import static io.trino.spi.function.OperatorType.EQUAL;
import static io.trino.spi.function.OperatorType.LESS_THAN;
import static io.trino.spi.function.OperatorType.LESS_THAN_OR_EQUAL;
import static io.trino.spi.function.OperatorType.MODULO;
import static io.trino.spi.function.OperatorType.MULTIPLY;
import static io.trino.spi.function.OperatorType.SUBTRACT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DateTimeEncoding.packDateTimeWithZone;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.Decimals.bigIntegerTenToNth;
import static io.trino.spi.type.Decimals.longTenToNth;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKeyForOffset;
import static io.trino.spi.type.TimestampType.createTimestampType;
import static io.trino.spi.type.TimestampWithTimeZoneType.createTimestampWithTimeZoneType;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.gen.ColumnarProjectionAssertions.dictionaryOverRegion;
import static io.trino.sql.gen.ColumnarProjectionAssertions.region;
import static io.trino.sql.gen.tile.TileProgramCompiler.MAX_EXPRESSION_SIZE;
import static io.trino.sql.gen.tile.TileProgramCompiler.MIN_CONDITION_ROWS;
import static io.trino.sql.gen.tile.TileProgramCompiler.compileTileProgram;
import static io.trino.sql.gen.tile.TileProjectionGroup.MAX_PROJECTIONS;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;
import static io.trino.type.CharVarcharCoercion.SQL_STANDARD;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.Double.doubleToLongBits;
import static java.lang.Double.doubleToRawLongBits;
import static java.lang.Double.longBitsToDouble;
import static java.lang.Float.floatToRawIntBits;
import static java.math.BigInteger.ONE;
import static java.math.BigInteger.TWO;
import static java.math.BigInteger.ZERO;
import static java.util.Collections.nCopies;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

final class TestTilePageProjection
{
    // More than two tiles, and not a multiple of the rows in a validity word
    private static final int POSITIONS = 2500;
    private static final IntPredicate NO_NULLS = _ -> false;

    private static final Reference A = new Reference(INTEGER, "a");
    private static final Reference B = new Reference(INTEGER, "b");
    private static final Reference X = new Reference(INTEGER, "x");
    private static final Reference ITEM = new Reference(RowType.anonymous(ImmutableList.of(INTEGER)), "item");
    private static final Reference P = new Reference(BOOLEAN, "p");
    private static final Reference Q = new Reference(BOOLEAN, "q");
    private static final Reference R = new Reference(BOOLEAN, "r");
    private static final Reference WIDE = new Reference(createDecimalType(12, 2), "wide");
    private static final Reference SMALL = new Reference(createDecimalType(7, 2), "small");
    private static final Reference LEFT = new Reference(BIGINT, "left");
    private static final Reference RIGHT = new Reference(BIGINT, "right");

    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ColumnarProjectionAssertions GENERATED = new ColumnarProjectionAssertions(FUNCTIONS);
    private static final ColumnarProjectionAssertions TILES = GENERATED.withVectorizedExpressions();
    private static final TestingFunctionResolution TEST_FUNCTIONS = new TestingFunctionResolution(InternalFunctionBundle.builder()
            .functions(TestFunctions.class)
            .functions(StatefulFunction.class)
            .function(new BlockPositionFunction())
            .build());
    private static final ColumnarProjectionAssertions TEST_FUNCTION_TILES = new ColumnarProjectionAssertions(TEST_FUNCTIONS)
            .withVectorizedExpressions();

    private static final AtomicInteger COUNTED_CALLS = new AtomicInteger();
    private static final AtomicInteger OUT_OF_MEMORY_CALLS = new AtomicInteger();
    private static final List<Object> RECORDED_ARGUMENTS = new ArrayList<>();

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
        TILES.assertEquivalent(TILES.operator(ADD, A, new Constant(INTEGER, null)), boundaries);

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

        // The sum of A and B is read again after other steps used scratch registers
        Expression sum = TILES.operator(ADD, A, B);
        TILES.assertEquivalent(
                TILES.operator(ADD, TILES.operator(ADD, TILES.operator(ADD, sum, X), TILES.operator(SUBTRACT, X, integer(2))), sum),
                input(X, NO_NULLS, position -> 7L * position),
                input(A, position -> position % 7 == 3, position -> position),
                input(B, position -> position % 11 == 5, position -> 3L * position));
    }

    @Test
    void testBigintOperations()
    {
        Input boundaries = input(LEFT, position -> position % 7 == 3, position -> switch (position % 5) {
            case 0 -> Long.MIN_VALUE;
            case 1 -> Long.MAX_VALUE;
            default -> position - 1000;
        });
        // -1 - MIN_VALUE is MAX_VALUE
        TILES.assertEquivalent(TILES.operator(SUBTRACT, bigint(-1), LEFT), boundaries);
        TILES.assertEquivalent(TILES.operator(ADD, LEFT, bigint(0)), boundaries);

        // The sum reaches MIN_VALUE, and the difference MAX_VALUE, and neither overflows for any pair of rows
        long half = 1L << 62;
        Input left = input(LEFT, position -> position % 7 == 3, position -> position % 3 == 1 ? -half : half - 1 - position);
        Input right = input(RIGHT, position -> position % 11 == 5, position -> position % 2 == 0 ? -half : position);
        TILES.assertEquivalent(TILES.operator(ADD, LEFT, RIGHT), left, right);
        TILES.assertEquivalent(TILES.operator(SUBTRACT, LEFT, RIGHT), left, right);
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
    void testCoalesce()
    {
        // The period of the nulls does not divide the size of a tile, so every tile has them at other rows
        IntPredicate isNull = position -> position % 7 == 3;
        Input a = input(A, isNull, position -> position);
        Input b = input(B, position -> position % 3 == 1, position -> -3L * position - 1);
        Input noNulls = input(X, NO_NULLS, position -> 7L * position);

        Input boundaries = input(A, isNull, position -> switch (position % 5) {
            case 0 -> Integer.MIN_VALUE;
            case 1 -> Integer.MAX_VALUE;
            default -> position - 1000;
        });
        TILES.assertEquivalent(TILES.cast(new Coalesce(A, integer(5)), BIGINT), boundaries);
        TILES.assertEquivalent(TILES.cast(new Coalesce(A, A), BIGINT), boundaries);

        // The first argument reads both columns, so the fallbacks need no guards. It is null if either column is.
        Expression sumOrColumn = new Coalesce(TILES.operator(ADD, A, B), A, B);
        TILES.assertEquivalent(sumOrColumn, a, b);
        TILES.assertEquivalent(sumOrColumn, a, input(B, _ -> true, _ -> 0));
        TILES.assertEquivalent(sumOrColumn, a, input(B, NO_NULLS, position -> 7L * position));
        TILES.assertEquivalent(TILES.operator(SUBTRACT, new Coalesce(A, B), B), a, b);

        // The outer operation combines the nulls of its operands, which COALESCE can have removed
        TILES.assertEquivalent(TILES.operator(SUBTRACT, B, new Coalesce(A, integer(0))), b, a);
        TILES.assertEquivalent(TILES.cast(new Coalesce(TILES.operator(ADD, A, B), A), BIGINT), a, b);

        // The values of the first argument are an intermediate result, and its nulls are those of the column
        TILES.assertEquivalent(new Coalesce(TILES.operator(ADD, A, integer(1)), integer(0)), a);
        TILES.assertEquivalent(new Coalesce(TILES.cast(A, BIGINT), new Constant(BIGINT, 0L)), a);

        // The fallback is a column that is read in place
        TILES.assertEquivalent(new Coalesce(TILES.operator(ADD, A, integer(1)), B), a, b);
        TILES.assertEquivalent(new Coalesce(TILES.cast(A, BIGINT), RIGHT), a, input(RIGHT, position -> position % 3 == 1, position -> -3L * position));

        // The first argument has no nulls, and is a column that is read in place
        TILES.assertEquivalent(new Coalesce(X, TILES.operator(ADD, X, integer(1))), noNulls);

        DecimalType maxType = createDecimalType(18, 2);
        Reference large = new Reference(createDecimalType(17, 2), "large");
        Expression largeOrMin = new Coalesce(TILES.cast(large, maxType), new Constant(maxType, 1 - longTenToNth(18)));
        TILES.assertEquivalent(largeOrMin, decimalInput(large, isNull));
        TILES.assertEquivalent(largeOrMin, decimalInput(large, NO_NULLS));
        TILES.assertEquivalent(new Coalesce(TILES.cast(large, maxType), new Constant(maxType, null)), decimalInput(large, isNull));

        Reference otherSmall = new Reference(SMALL.type(), "otherSmall");
        TILES.assertEquivalent(
                TILES.operator(SUBTRACT, new Coalesce(TILES.cast(SMALL, WIDE.type()), TILES.cast(otherSmall, WIDE.type())), otherSmall),
                decimalInput(SMALL, isNull),
                input(otherSmall, position -> position % 11 == 5, position -> 3L * position));
    }

    /// Only one tile needs the fallback. The results of the others have the bitmap of the first argument, or none.
    @Test
    void testCoalesceWithFallbackForOneTile()
    {
        Block fallback = block(INTEGER, POSITIONS, position -> position % 11 == 5, position -> 3L * position);
        Input x = input(X, position -> position % 5 == 2, position -> 7L * position);
        for (int tile = 0; tile < 3; tile++) {
            int nullTile = tile;
            Input a = input(A, position -> position / 1024 == nullTile && position % 3 == 1, position -> position);
            for (Block block : ImmutableList.of(
                    fallback,
                    region(INTEGER, fallback),
                    dictionaryOverRegion(INTEGER, fallback),
                    RunLengthEncodedBlock.create(INTEGER, 5L, POSITIONS),
                    RunLengthEncodedBlock.create(INTEGER, null, POSITIONS))) {
                Input b = new Input("b", INTEGER, block);
                TILES.assertEquivalent(new Coalesce(A, TILES.operator(ADD, B, integer(1))), a, b);
                // The rows where the first operand of a sum is null do not need the second one
                TILES.assertEquivalent(TILES.operator(ADD, X, new Coalesce(A, B)), x, a, b);
                TILES.assertEquivalent(new Coalesce(A, TILES.operator(ADD, B, X), TILES.operator(SUBTRACT, X, integer(1))), a, b, x);
            }
        }
    }

    @Test
    void testComparisons()
    {
        assertComparisons(INTEGER, integers(Integer.MIN_VALUE, Integer.MAX_VALUE));
        assertComparisons(DATE, integers(Integer.MIN_VALUE, Integer.MAX_VALUE));
        assertComparisons(BIGINT, integers(Long.MIN_VALUE, Long.MAX_VALUE));
        assertComparisons(createDecimalType(18, 2), integers(1 - longTenToNth(18), longTenToNth(18) - 1));
        for (Type type : ImmutableList.of(INTEGER, DATE, BIGINT, createDecimalType(18, 2))) {
            Reference left = new Reference(type, "left");
            for (OperatorType operator : ImmutableList.of(EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL)) {
                TILES.assertEquivalent(
                        caseWhen(TILES.operator(operator, left, new Constant(type, null)), integer(10), integer(4)),
                        input(left, position -> position % 11 == 5, position -> position % 3 - 1));
            }
        }

        // The bits of these types do not compare like their values
        double[] doubles = {Double.NaN, 0.0, -0.0, -1.5, -2.5, 1.5, Double.NEGATIVE_INFINITY};
        assertComparisons(DOUBLE, Arrays.stream(doubles).mapToLong(Double::doubleToRawLongBits).toArray());
        assertComparisons(REAL, Arrays.stream(doubles).mapToLong(value -> floatToRawIntBits((float) value)).toArray());
        // The same instants in two zones, before and after the epoch
        assertComparisons(createTimestampWithTimeZoneType(3), new long[] {
                packDateTimeWithZone(-1, UTC_KEY),
                packDateTimeWithZone(-1, getTimeZoneKeyForOffset(60)),
                packDateTimeWithZone(0, getTimeZoneKeyForOffset(-60)),
                packDateTimeWithZone(0, UTC_KEY),
                packDateTimeWithZone(1, UTC_KEY),
                packDateTimeWithZone(1, getTimeZoneKeyForOffset(60)),
                packDateTimeWithZone(1000, UTC_KEY),
        });
    }

    /// Values whose differences often overflow.
    private static long[] integers(long min, long max)
    {
        return new long[] {min, min + 1, -1, 0, 1, max - 1, max};
    }

    /// Compares every pair of the seven values.
    private static void assertComparisons(Type type, long[] values)
    {
        Reference left = new Reference(type, "left");
        Reference right = new Reference(type, "right");
        Input leftInput = input(left, position -> position % 11 == 5, position -> values[position % 7]);
        Input rightInput = input(right, position -> position % 13 == 7, position -> values[position / 7 % 7]);
        for (OperatorType operator : ImmutableList.of(EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL)) {
            // NOT is true for the nulls if the comparison stores them as true, or as false without a bitmap
            Expression comparison = TILES.operator(operator, left, right);
            TILES.assertEquivalent(not(comparison), leftInput, rightInput);
            // The results differ in several bits, and a condition must select all of them
            TILES.assertEquivalent(caseWhen(comparison, integer(10), integer(4)), leftInput, rightInput);
        }
    }

    @Test
    void testLogicalOperations()
    {
        // Every combination of false, true and null in each tile
        Input p = booleanInput(P, position -> position % 3);
        Input q = booleanInput(Q, position -> position / 3 % 3);
        // One value for each tile, so that some tiles do not need the second term
        Input tiles = booleanInput(P, position -> position / 1024);
        for (Logical.Operator operator : Logical.Operator.values()) {
            Expression logical = new Logical(operator, ImmutableList.of(P, Q));
            TILES.assertEquivalent(logical, p, q);
            TILES.assertEquivalent(logical, tiles, q);
            TILES.assertEquivalent(not(logical), p, q);
            TILES.assertEquivalent(new IsNull(logical), p, q);
            // A condition is true only if the whole expression is, and not if it is null
            TILES.assertEquivalent(caseWhen(logical, integer(1), integer(0)), p, q);
            // Only one of the terms can be null
            TILES.assertEquivalent(new Logical(operator, ImmutableList.of(new IsNull(P), Q)), p, q);
            TILES.assertEquivalent(new Logical(operator, ImmutableList.of(Q, new IsNull(P))), q, p);
            TILES.assertEquivalent(new Logical(operator, ImmutableList.of(P, new Constant(BOOLEAN, null))), p);
        }
        // Only the nulls of a long decimal are read
        TILES.assertEquivalent(new IsNull(TILES.operator(MULTIPLY, WIDE, WIDE)), decimalInput(WIDE, position -> position % 7 == 3));
        Reference longDecimal = new Reference(createDecimalType(38, 2), "longDecimal");
        TILES.assertEquivalent(not(new IsNull(longDecimal)), decimalInput(longDecimal, position -> position % 7 == 3, BigInteger::valueOf));
        // The operand is computed, and has no nulls
        TILES.assertEquivalent(new IsNull(new Coalesce(TILES.operator(ADD, A, integer(1)), integer(0))), input(A, position -> position % 7 == 3, position -> position));
    }

    @Test
    void testBooleanColumns()
    {
        Input p = booleanInput(P, position -> position % 5 % 3);
        Input noNulls = booleanInput(P, position -> position % 5 % 2);
        Block values = booleanInput(Q, position -> position % 7 % 3).block();
        Input r = booleanInput(R, position -> position % 11 % 3);
        for (Block block : ImmutableList.of(
                values,
                region(BOOLEAN, values),
                dictionaryOverRegion(BOOLEAN, values),
                RunLengthEncodedBlock.create(BOOLEAN, true, POSITIONS),
                RunLengthEncodedBlock.create(BOOLEAN, null, POSITIONS))) {
            Input q = new Input("q", BOOLEAN, block);
            TILES.assertEquivalent(caseWhen(P, Q, R), p, q, r);
            TILES.assertEquivalent(caseWhen(P, Q, R), noNulls, q, r);
            TILES.assertEquivalent(not(new Coalesce(P, Q)), p, q);
            TILES.assertEquivalent(not(caseWhen(P, new Constant(BOOLEAN, true), Q)), p, q);
            TILES.assertEquivalent(caseWhen(new Coalesce(Q, new Constant(BOOLEAN, true)), integer(10), integer(4)), q);
            // Functions with boolean arguments
            TILES.assertEquivalent(caseWhen(TILES.operator(EQUAL, P, Q), TILES.cast(Q, INTEGER), integer(4)), p, q);
        }

        // An exchange leaves arbitrary values under nulls, and a condition must not take them for true
        long[] valid = new long[wordsForBits(POSITIONS)];
        long[] allTrue = new long[wordsForBits(POSITIONS)];
        Arrays.fill(valid, 0x5555_5555_5555_5555L);
        Arrays.fill(allTrue, -1);
        Block trueUnderNulls = new BitArrayBlock(POSITIONS, Optional.of(valid), allTrue);
        for (Block block : ImmutableList.of(trueUnderNulls, DictionaryBlock.create(POSITIONS, trueUnderNulls, IntStream.range(0, POSITIONS).toArray()))) {
            assertProjection(caseWhen(P, integer(1), integer(0)), block(INTEGER, POSITIONS, NO_NULLS, position -> 1 - position % 2), block);
        }
    }

    /// The bits of a result that do not belong to a value are zero, and so are those of nulls.
    @Test
    void testBooleanResult()
    {
        BitArrayBlock result = (BitArrayBlock) tileProjection(not(TILES.operator(LESS_THAN, A, integer(0))), () -> {
            throw new AssertionError("Unexpected replay");
        }).project(
                SESSION,
                SourcePage.create(block(INTEGER, POSITIONS, position -> position % 2 == 1, position -> position)),
                SelectedPositions.positionsRange(0, POSITIONS));
        long[] expected = new long[wordsForBits(POSITIONS)];
        for (int position = 0; position < POSITIONS; position += 2) {
            set(expected, 0, position);
        }
        assertThat(result.getRawValues()).isEqualTo(expected);
        assertThat(result.getRawValueIsValid()).isEqualTo(expected);
    }

    @Test
    void testCase()
    {
        Input a = input(A, position -> position % 7 == 3, position -> position % 100);
        Input b = input(B, position -> position % 11 == 5, position -> position % 90);
        Input x = input(X, position -> position % 13 == 7, position -> 3L * position);
        Expression aIsSmaller = TILES.operator(LESS_THAN, A, B);
        Expression sum = TILES.operator(ADD, B, X);
        Constant nullInteger = new Constant(INTEGER, null);

        // Branches are columns, constants and operations, and can be null
        TILES.assertEquivalent(caseWhen(aIsSmaller, X, nullInteger), a, b, x);
        TILES.assertEquivalent(caseWhen(aIsSmaller, nullInteger, sum), a, b, x);
        TILES.assertEquivalent(caseWhen(aIsSmaller, sum, X), a, b, x);
        TILES.assertEquivalent(caseWhen(aIsSmaller, integer(1), integer(0)), a, b);
        // The branches compute booleans, as the condition does
        TILES.assertEquivalent(caseWhen(aIsSmaller, TILES.operator(LESS_THAN, B, X), new IsNull(A)), a, b, x);

        // CASE inside of arithmetic and COALESCE, and COALESCE inside of CASE
        TILES.assertEquivalent(TILES.operator(SUBTRACT, caseWhen(aIsSmaller, X, nullInteger), sum), a, b, x);
        TILES.assertEquivalent(new Coalesce(caseWhen(aIsSmaller, X, nullInteger), sum, integer(7)), a, b, x);
        TILES.assertEquivalent(caseWhen(aIsSmaller, new Coalesce(X, sum), new Coalesce(sum, B)), a, b, x);

        // The storage of the other types
        TILES.assertEquivalent(TILES.cast(caseWhen(aIsSmaller, sum, integer(0)), BIGINT), a, b, x);
        TILES.assertEquivalent(caseWhen(aIsSmaller, TILES.cast(X, BIGINT), new Constant(BIGINT, null)), a, b, x);
        for (Type type : ImmutableList.of(DATE, BIGINT, createDecimalType(12, 2))) {
            Reference left = new Reference(type, "left");
            Reference right = new Reference(type, "right");
            TILES.assertEquivalent(
                    caseWhen(TILES.operator(LESS_THAN, left, new Constant(type, 500L)), right, left),
                    input(left, position -> position % 7 == 3, position -> position % 1000),
                    input(right, position -> position % 11 == 5, position -> -position));
        }
    }

    /// Each branch is needed by one tile, or by every other tile, so the other tiles do not evaluate it.
    @Test
    void testCaseWithBranchForSomeTiles()
    {
        Input b = input(B, position -> position % 11 == 5, position -> 3L * position);
        Input x = input(X, NO_NULLS, position -> 7L * position);
        for (int tile = 0; tile < 3; tile++) {
            int trueTile = tile;
            Input a = input(A, NO_NULLS, position -> position / 1024 == trueTile ? 1 : 0);
            Expression condition = TILES.operator(EQUAL, A, integer(1));
            Expression withNulls = TILES.operator(ADD, B, integer(1));
            Expression withoutNulls = TILES.operator(ADD, X, integer(1));
            TILES.assertEquivalent(caseWhen(condition, withNulls, withoutNulls), a, b, x);
            TILES.assertEquivalent(caseWhen(condition, withoutNulls, withNulls), a, x, b);
            TILES.assertEquivalent(caseWhen(condition, B, X), a, b, x);

            // The comparison is true in one tile. The others do not need its second argument, and must not reuse that result.
            Input oneTile = input(A, position -> position / 1024 != trueTile, _ -> -1);
            TILES.assertEquivalent(caseWhen(TILES.operator(LESS_THAN, A, new Coalesce(B, X)), integer(1), integer(0)), oneTile, b, x);
        }
    }

    @Test
    void testLongDecimalAddAndSubtract()
    {
        for (List<DecimalType> types : ImmutableList.of(
                ImmutableList.of(createDecimalType(18, 2), createDecimalType(18, 2)),
                ImmutableList.of(createDecimalType(18, 0), createDecimalType(18, 18)),
                ImmutableList.of(createDecimalType(37, 2), createDecimalType(37, 2)),
                ImmutableList.of(createDecimalType(18, 4), createDecimalType(30, 2)),
                ImmutableList.of(createDecimalType(30, 2), createDecimalType(18, 4)),
                ImmutableList.of(createDecimalType(25, 0), createDecimalType(25, 12)))) {
            Reference left = new Reference(types.getFirst(), "left");
            Reference right = new Reference(types.getLast(), "right");
            assertAllPairs(TILES.operator(ADD, left, right), left, extremes(types.getFirst()), right, extremes(types.getLast()));
            assertAllPairs(TILES.operator(SUBTRACT, left, right), left, extremes(types.getFirst()), right, extremes(types.getLast()));
        }

        // Constants with a smaller scale
        Reference fraction = new Reference(createDecimalType(36, 4), "fraction");
        Input fractions = decimalInput(fraction, position -> position % 7 == 3, extremes(createDecimalType(36, 4)));
        assertEvaluatedInTiles(TILES.operator(ADD, fraction, new Constant(createDecimalType(3, 1), -995L)), fractions);
        assertEvaluatedInTiles(TILES.operator(SUBTRACT, new Constant(createDecimalType(20, 0), Int128.valueOf(TWO.pow(64))), fraction), fractions);

        // The largest precision has no room for a carry
        DecimalType maxType = createDecimalType(38, 2);
        Reference left = new Reference(maxType, "left");
        Reference right = new Reference(maxType, "right");
        BigInteger max = maxUnscaledValue(maxType);
        Input extremes = decimalInput(left, position -> position % 7 == 3, extremes(maxType));
        assertEvaluatedInTiles(TILES.operator(SUBTRACT, left, left), extremes);
        assertEvaluatedInTiles(TILES.operator(ADD, left, new Constant(maxType, Int128.ZERO)), extremes);
        assertEvaluatedInTiles(TILES.operator(ADD, left, new Constant(maxType, null)), extremes);
        assertEvaluatedInTiles(TILES.operator(SUBTRACT, new Constant(createDecimalType(1, 0), 0L), left), extremes);
        assertAllPairs(TILES.operator(ADD, left, right), left, positiveAndNegative(max.subtract(ONE)), right, positiveAndNegative(ONE));
        assertAllPairs(TILES.operator(SUBTRACT, left, right), left, positiveAndNegative(max.subtract(ONE)), right, positiveAndNegative(ONE));
        for (BigInteger sign : positiveAndNegative(ONE)) {
            // One more than the limit, and a sum that does not fit in 128 bits
            for (BigInteger value : ImmutableList.of(sign, max.multiply(sign))) {
                TILES.assertSameFailure(TILES.operator(ADD, left, right), decimalInput(left, max.multiply(sign)), decimalInput(right, value));
                TILES.assertSameFailure(TILES.operator(SUBTRACT, left, right), decimalInput(left, max.multiply(sign)), decimalInput(right, value.negate()));
            }
        }
    }

    /// Loading a column can be expensive, so a column that the row-wise code does not read must not be loaded.
    @Test
    void testUnusedColumnIsNotLoaded()
    {
        IntPredicate isNull = position -> position % 7 == 3;
        Block noNulls = block(INTEGER, POSITIONS, NO_NULLS, position -> position);
        Block withNulls = block(INTEGER, POSITIONS, isNull, position -> position);

        Expression sumOrFallback = new Coalesce(A, TILES.operator(ADD, B, X));
        assertProjection(sumOrFallback, noNulls, noNulls, null, null);
        // The first operand of the sum is null in every row that needs the sum
        assertProjection(sumOrFallback, withNulls, withNulls, withNulls, null);
        Block allNull = RunLengthEncodedBlock.create(INTEGER, null, POSITIONS);
        assertProjection(sumOrFallback, allNull, allNull, allNull, null);
        // The first argument of a function is null in every row that needs the function
        assertProjection(new Coalesce(A, TILES.operator(MODULO, B, X)), withNulls, withNulls, withNulls, null);
        // The left operand of a long decimal operation decides whether the right one is loaded, also when the left one is short
        DecimalType shortType = createDecimalType(10, 0);
        for (OperatorType operator : ImmutableList.of(ADD, SUBTRACT, MULTIPLY, DIVIDE)) {
            Expression operation = TILES.operator(operator, TILES.cast(B, shortType), TILES.cast(X, createDecimalType(20, 5)));
            assertProjection(
                    new Coalesce(TILES.cast(A, shortType), TILES.cast(operation, shortType)),
                    block(shortType, POSITIONS, isNull, position -> position),
                    withNulls,
                    withNulls,
                    null);
        }
        // One row in the last tile needs both columns
        assertProjection(
                sumOrFallback,
                block(INTEGER, POSITIONS, NO_NULLS, position -> position == POSITIONS - 1 ? 2L * position : position),
                block(INTEGER, POSITIONS, position -> position == POSITIONS - 1, position -> position),
                noNulls,
                noNulls);

        // Every row, or no row, takes the branch
        Expression isNegative = TILES.operator(LESS_THAN, A, integer(0));
        assertProjection(caseWhen(isNegative, TILES.operator(ADD, B, X), A), noNulls, noNulls, null, null);
        assertProjection(caseWhen(not(isNegative), A, TILES.operator(ADD, B, X)), noNulls, noNulls, null, null);
        assertProjection(caseWhen(isNegative, B, X), noNulls, noNulls, null, noNulls);
        assertProjection(caseWhen(not(isNegative), B, X), noNulls, noNulls, noNulls, null);
        // The branch reads a field of a row
        assertProjection(caseWhen(isNegative, new FieldReference(ITEM, 0), A), noNulls, noNulls, null);
        // No row needs the CASE
        assertProjection(new Coalesce(A, caseWhen(TILES.operator(LESS_THAN, B, X), B, X)), noNulls, noNulls, null, null);
        // A null condition does not take the branch
        assertProjection(caseWhen(isNegative, B, X), noNulls, allNull, null, noNulls);
        // The first term decides the result
        assertProjection(new Logical(AND, ImmutableList.of(isNegative, Q)), RunLengthEncodedBlock.create(BOOLEAN, false, POSITIONS), noNulls, null);
        assertProjection(new Logical(OR, ImmutableList.of(not(isNegative), Q)), RunLengthEncodedBlock.create(BOOLEAN, true, POSITIONS), noNulls, null);
        // No row reaches the terms
        Expression terms = new Logical(AND, ImmutableList.of(TILES.operator(LESS_THAN, A, integer(100)), Q));
        assertProjection(caseWhen(not(isNegative), new Constant(BOOLEAN, true), terms), RunLengthEncodedBlock.create(BOOLEAN, true, POSITIONS), noNulls, null);
        // Only the rows that reach the terms have a first term that is false
        assertProjection(
                caseWhen(new IsNull(A), new Constant(BOOLEAN, true), new Logical(AND, ImmutableList.of(isNegative, Q))),
                block(BOOLEAN, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 1 : 0),
                withNulls,
                null);

        // The fallback is only needed in rows where the outer sum does not need it
        assertProjection(
                TILES.operator(ADD, A, new Coalesce(TILES.operator(ADD, A, integer(0)), B)),
                block(INTEGER, POSITIONS, isNull, position -> 2L * position),
                withNulls,
                null);

        // A wider type of the same scale adds no operation to the column
        Block decimals = decimalInput(WIDE, NO_NULLS).block();
        assertProjection(new Coalesce(WIDE, TILES.cast(SMALL, WIDE.type())), decimals, decimals, null);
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
        TILES.assertEquivalent(TILES.operator(MULTIPLY, y, new Constant(BIGINT, 7L)), yInput);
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
    void testDoubleFunctions()
    {
        Reference x = new Reference(DOUBLE, "x");
        Reference y = new Reference(DOUBLE, "y");
        Input xInput = input(x, position -> position % 7 == 3, position -> doubleToRawLongBits(switch (position % 6) {
            case 0 -> Double.NaN;
            case 1 -> -0.0;
            case 2 -> Double.MAX_VALUE;
            case 3 -> Double.NEGATIVE_INFINITY;
            default -> position / 7.0;
        }));
        Input yInput = input(y, position -> position % 11 == 5, position -> doubleToRawLongBits(position % 9 - 4));
        TILES.assertEquivalent(TILES.operator(DIVIDE, x, y), xInput, yInput);
        TILES.assertEquivalent(TILES.operator(MULTIPLY, new Constant(DOUBLE, 0.1), x), xInput);
        TILES.assertEquivalent(TILES.operator(MULTIPLY, new Coalesce(x, y), y), xInput, yInput);
        TILES.assertEquivalent(TILES.function("sqrt", TILES.operator(SUBTRACT, x, new Constant(DOUBLE, 3.0))), xInput);

        // Another NaN becomes the only one that a block stores
        long[] otherNans = new long[POSITIONS];
        Arrays.fill(otherNans, 0xFFF8_0000_0000_0001L);
        LongArrayBlock products = (LongArrayBlock) projectWithoutReplay(
                TILES.operator(MULTIPLY, x, new Constant(DOUBLE, 2.0)),
                new Page(new LongArrayBlock(POSITIONS, Optional.empty(), otherNans)));
        assertThat(products.getRawValues()).containsOnly(doubleToLongBits(Double.NaN));

        // Conversions with other types
        TILES.assertEquivalent(TILES.operator(MULTIPLY, TILES.cast(A, DOUBLE), y), input(A, position -> position % 3 == 1, position -> position), yInput);
        TILES.assertEquivalent(TILES.cast(y, BIGINT), yInput);
        TILES.assertEquivalent(TILES.cast(x, REAL), xInput);

        // Constants in the branches of CASE
        Input a = input(A, position -> position % 3 == 1, position -> position);
        Expression isSmall = TILES.operator(LESS_THAN, A, integer(1500));
        for (double constant : new double[] {0.0, -0.0, -2.5, Double.NaN}) {
            TILES.assertEquivalent(caseWhen(isSmall, x, new Constant(DOUBLE, constant)), a, xInput);
            Reference real = new Reference(REAL, "real");
            TILES.assertEquivalent(
                    caseWhen(isSmall, real, new Constant(REAL, (long) floatToRawIntBits((float) constant))),
                    a,
                    input(real, position -> position % 7 == 3, position -> floatToRawIntBits(position / 7.0f)));
        }
    }

    @Test
    void testSmallintAndTinyintFunctions()
    {
        for (Type type : ImmutableList.of(SMALLINT, TINYINT)) {
            long maxValue = type.equals(SMALLINT) ? Short.MAX_VALUE : Byte.MAX_VALUE;
            Reference x = new Reference(type, "x");
            Reference y = new Reference(type, "y");
            Input xInput = input(x, position -> position % 7 == 3, position -> switch (position % 5) {
                case 0 -> -maxValue;
                case 1 -> maxValue;
                default -> position % 100;
            });
            Block yValues = block(type, POSITIONS, position -> position % 11 == 5, position -> position % 9 - 10);
            // The second input does not start at the first position of its array
            Input yInput = new Input("y", type, region(type, yValues));
            TILES.assertEquivalent(TILES.operator(MODULO, x, y), xInput, yInput);
            TILES.assertEquivalent(TILES.operator(DIVIDE, new Constant(type, 100L), y), new Input("y", type, yValues));
            TILES.assertEquivalent(TILES.cast(TILES.function("abs", x), BIGINT), xInput);
            TILES.assertEquivalent(TILES.cast(A, type), input(A, position -> position % 3 == 1, position -> position % 128));
            // These types have no kernels for COALESCE and CASE
            TILES.assertGenerated(new Coalesce(TILES.function("abs", x), y), xInput, yInput);
            TILES.assertGenerated(caseWhen(TILES.operator(EQUAL, TILES.cast(x, BIGINT), bigint(1)), x, y), xInput, yInput);
        }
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

        // One result is too large for its type, by one
        for (String function : ImmutableList.of("invalid_integer", "invalid_smallint", "invalid_tinyint")) {
            TEST_FUNCTION_TILES.assertSameFailure(TEST_FUNCTION_TILES.function(function, A), input(A, NO_NULLS, position -> position == 1500 ? 1 : 0));
        }
    }

    /// Running out of memory fails the query. It is not the failure of a row, which evaluates the page again.
    @Test
    void testFunctionRunsOutOfMemory()
    {
        // The function is called for every row, or only for the needed ones
        for (IntPredicate isInputNull : ImmutableList.<IntPredicate>of(NO_NULLS, position -> position % 2 == 0)) {
            PageProjection projection = TEST_FUNCTIONS.getPageFunctionCompiler()
                    .compileProjection(TEST_FUNCTION_TILES.function("out_of_memory", A), ImmutableMap.of(Symbol.from(A), 0), SQL_STANDARD, Optional.empty(), true, true)
                    .get();
            assertThat(projection).isInstanceOf(TilePageProjection.class);
            SourcePage input = SourcePage.create(new Page(block(INTEGER, POSITIONS, isInputNull, position -> position)));
            OUT_OF_MEMORY_CALLS.set(0);
            assertThatThrownBy(() -> projection.project(SESSION, input, SelectedPositions.positionsRange(0, POSITIONS)))
                    .isInstanceOf(OutOfMemoryError.class);
            assertThat(OUT_OF_MEMORY_CALLS).hasValue(1);
        }

        // Only a row that does not need the function runs out of memory
        IntPredicate isNull = position -> position == 1501;
        PageProjection sum = TEST_FUNCTIONS.getPageFunctionCompiler()
                .compileProjection(
                        TEST_FUNCTION_TILES.operator(ADD, A, TEST_FUNCTION_TILES.function("out_of_memory", B)),
                        ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1),
                        SQL_STANDARD,
                        Optional.empty(),
                        true,
                        true)
                .get();
        assertThat(sum).isInstanceOf(TilePageProjection.class);
        Page page = new Page(block(INTEGER, POSITIONS, isNull, _ -> 7), block(INTEGER, POSITIONS, NO_NULLS, position -> position));
        assertBlockEquals(
                INTEGER,
                sum.project(SESSION, SourcePage.create(page), SelectedPositions.positionsRange(0, POSITIONS)),
                block(INTEGER, POSITIONS, isNull, position -> position + 7));
    }

    /// The function must not be called for a null, so a value that it rejects does not replay the page.
    @Test
    void testFunctionIsNotCalledForNulls()
    {
        IntPredicate dividendIsNull = position -> position % 5 == 2;
        IntPredicate divisorIsNull = position -> position % 3 == 1 || (position >= 1024 && position < 1200);
        IntPredicate isNull = dividendIsNull.or(divisorIsNull);
        // The rows do not start at a validity word
        int offset = 100;
        int length = POSITIONS - offset;
        for (Type type : ImmutableList.of(TINYINT, SMALLINT, INTEGER, BIGINT)) {
            Block dividends = block(type, POSITIONS, dividendIsNull, position -> position % 100 - 50);
            // The value under a null is zero too
            Block divisors = block(type, POSITIONS, divisorIsNull, position -> isNull.test(position) ? 0 : 3);
            Block expected = block(type, POSITIONS, isNull, position -> Math.abs((position % 100 - 50) / 3));
            Expression quotient = TILES.operator(DIVIDE, new Reference(type, "x"), new Reference(type, "y"));
            assertBlockEquals(
                    type,
                    projectWithoutReplay(
                            TILES.function("abs", quotient),
                            new Page(dividends.getRegion(offset, length), divisors.getRegion(offset, length))),
                    expected.getRegion(offset, length));
        }
    }

    /// A function can be expensive, so it must be called for few other rows, and never for a null.
    @Test
    void testFunctionCalls()
    {
        int neededPosition = 1500;
        Expression function = TEST_FUNCTION_TILES.function("counted", B);
        Block b = block(INTEGER, POSITIONS, NO_NULLS, position -> 2L * position);

        assertCalls(
                1,
                1,
                new Coalesce(A, function),
                block(INTEGER, POSITIONS, NO_NULLS, position -> position == neededPosition ? 3000 : position),
                block(INTEGER, POSITIONS, position -> position == neededPosition, position -> position),
                b);
        assertCalls(
                1,
                1,
                TEST_FUNCTION_TILES.operator(ADD, A, function),
                block(INTEGER, POSITIONS, position -> position != neededPosition, _ -> 3007),
                block(INTEGER, POSITIONS, position -> position != neededPosition, _ -> 7),
                b);
        Expression isNeeded = TEST_FUNCTION_TILES.operator(EQUAL, A, integer(neededPosition));
        for (Expression expression : ImmutableList.of(caseWhen(isNeeded, function, A), caseWhen(not(isNeeded), A, function))) {
            assertCalls(
                    1,
                    1,
                    expression,
                    block(INTEGER, POSITIONS, NO_NULLS, position -> position == neededPosition ? 3000 : position),
                    block(INTEGER, POSITIONS, NO_NULLS, position -> position),
                    b);
        }

        IntPredicate isOdd = position -> position % 2 == 1;
        assertCalls(
                POSITIONS / 2,
                POSITIONS / 2,
                TEST_FUNCTION_TILES.operator(ADD, A, function),
                block(INTEGER, POSITIONS, isOdd, position -> 2L * position + 7),
                block(INTEGER, POSITIONS, isOdd, _ -> 7),
                b);

        // If most rows need a function, it is also called for the others, but not if they are null
        IntPredicate isNull = position -> position % 10 == 3;
        int validPositions = POSITIONS * 9 / 10;
        Block sevenOrNull = block(INTEGER, POSITIONS, isNull, _ -> 7);
        assertCalls(
                POSITIONS,
                POSITIONS,
                TEST_FUNCTION_TILES.operator(ADD, A, function),
                block(INTEGER, POSITIONS, isNull, position -> 2L * position + 7),
                sevenOrNull,
                b);
        assertCalls(
                validPositions,
                validPositions,
                TEST_FUNCTION_TILES.operator(ADD, A, function),
                block(INTEGER, POSITIONS, isNull, position -> position + 7),
                block(INTEGER, POSITIONS, NO_NULLS, _ -> 7),
                block(INTEGER, POSITIONS, isNull, position -> position));
        // No row needs the second operand of the COALESCE, so its result is not computed for the rows where b is null
        Expression coalesce = new Coalesce(B, TEST_FUNCTION_TILES.operator(ADD, B, integer(1)));
        assertCalls(
                validPositions,
                validPositions,
                TEST_FUNCTION_TILES.operator(ADD, A, TEST_FUNCTION_TILES.function("counted", coalesce)),
                block(INTEGER, POSITIONS, isNull, position -> position + 7),
                sevenOrNull,
                block(INTEGER, POSITIONS, isNull, position -> position));

        // The division by zero in the first tile is not needed. From then on, functions are only called for needed rows.
        assertCalls(
                1024 + 1329,
                validPositions,
                TEST_FUNCTION_TILES.operator(ADD, A, TEST_FUNCTION_TILES.operator(DIVIDE, function, B)),
                block(INTEGER, POSITIONS, isNull, _ -> 8),
                sevenOrNull,
                block(INTEGER, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 0 : position + 1));

        // Half of the rows need the first branch, so its function is not called where a is null, and its result is arbitrary there
        Expression branch = caseWhen(TEST_FUNCTION_TILES.operator(LESS_THAN, integer(0), B), function, B);
        IntToLongFunction positiveIfOdd = position -> position % 2 == 1 ? position : -position;
        assertCalls(
                validPositions + 1000,
                validPositions + 1000,
                TEST_FUNCTION_TILES.operator(ADD, A, TEST_FUNCTION_TILES.function("counted", branch)),
                block(INTEGER, POSITIONS, isNull, position -> positiveIfOdd.applyAsLong(position) + 7),
                sevenOrNull,
                block(INTEGER, POSITIONS, NO_NULLS, positiveIfOdd));

        // A null constant decides the result without the function
        assertCalls(0, 0, TEST_FUNCTION_TILES.operator(ADD, new Constant(INTEGER, null), function), RunLengthEncodedBlock.create(INTEGER, null, POSITIONS), sevenOrNull, b);

        // This is not a test of its own, because tests run in parallel and the counter is shared
        assertCallsOfRepeatedFunction();
    }

    /// Sharing the result of a function must not add calls.
    private static void assertCallsOfRepeatedFunction()
    {
        int nullPosition = 1500;
        Expression function = TEST_FUNCTION_TILES.function("counted", B);
        Block a = block(INTEGER, POSITIONS, position -> position == nullPosition, position -> position);
        Block b = block(INTEGER, POSITIONS, NO_NULLS, position -> 2L * position);
        Block x = block(INTEGER, POSITIONS, position -> position == nullPosition + 1, position -> position);

        // One use needs every row, in either order
        Expression sum = TEST_FUNCTION_TILES.operator(ADD, function, A);
        assertGroupCalls(POSITIONS, ImmutableList.of(new Coalesce(A, function), sum), a, b, x);
        assertGroupCalls(POSITIONS, ImmutableList.of(sum, new Coalesce(A, function)), a, b, x);
        // Both uses need the same rows
        assertGroupCalls(1, ImmutableList.of(new Coalesce(A, function), new Coalesce(A, TEST_FUNCTION_TILES.operator(ADD, function, integer(1)))), a, b, x);
        // No use needs the rows of the other, so each one calls the function for its own
        assertGroupCalls(2, ImmutableList.of(new Coalesce(A, function), new Coalesce(X, function)), a, b, x);
        // Most rows are needed, so the function is called for all of them
        assertGroupCalls(
                2 * POSITIONS,
                ImmutableList.of(TEST_FUNCTION_TILES.operator(ADD, A, function), TEST_FUNCTION_TILES.operator(ADD, X, function)),
                a,
                b,
                x);

        // The same for the branches of CASE
        Expression isOne = TEST_FUNCTION_TILES.operator(EQUAL, A, integer(1));
        Expression whenOne = caseWhen(isOne, function, A);
        assertGroupCalls(POSITIONS, ImmutableList.of(whenOne, sum), a, b, x);
        assertGroupCalls(1, ImmutableList.of(whenOne, caseWhen(isOne, TEST_FUNCTION_TILES.operator(ADD, function, integer(1)), X)), a, b, x);
        assertGroupCalls(1 + POSITIONS, ImmutableList.of(whenOne, caseWhen(isOne, A, function)), a, b, x);

        // The page processor evaluates the projections together if vectorized expressions are enabled
        List<Input> inputs = ImmutableList.of(new Input("a", INTEGER, a), new Input("b", INTEGER, b), new Input("x", INTEGER, x));
        for (boolean vectorized : new boolean[] {false, true}) {
            COUNTED_CALLS.set(0);
            process(createPageProcessor(ImmutableList.of(sum, TEST_FUNCTION_TILES.operator(ADD, function, X)), inputs, vectorized, POSITIONS), new Page(a, b, x));
            assertThat(COUNTED_CALLS).hasValue(vectorized ? POSITIONS : 2 * POSITIONS);
        }
    }

    /// If most rows need a function, it is also called for the others, and their failures must not replay the page.
    @Test
    void testFunctionFailureOfUnneededRow()
    {
        IntPredicate isNull = position -> position % 10 == 3;
        Expression expression = TILES.operator(ADD, A, TILES.operator(DIVIDE, B, X));
        Block a = block(INTEGER, POSITIONS, isNull, _ -> 7);
        Block b = block(INTEGER, POSITIONS, NO_NULLS, position -> position);
        Block result = projectWithoutReplay(expression, new Page(a, b, block(INTEGER, POSITIONS, NO_NULLS, position -> position == 1503 ? 0 : 1)));
        assertBlockEquals(INTEGER, result, block(INTEGER, POSITIONS, isNull, position -> position + 7));

        TILES.assertSameFailure(
                expression,
                new Input("a", INTEGER, a),
                new Input("b", INTEGER, b),
                input(X, NO_NULLS, position -> position == 1503 || position == 1504 ? 0 : 1));
    }

    /// The operand of a function can have values of another step or tile in the rows that do not need it. The function must not be
    /// called with them.
    @Test
    void testFunctionArguments()
    {
        IntPredicate isNull = position -> position % 10 == 3;
        IntPredicate isHalfOfNulls = position -> position % 20 == 3;
        Block a = block(INTEGER, POSITIONS, isNull, _ -> 7);
        Block b = block(INTEGER, POSITIONS, isHalfOfNulls, position -> position + 1);
        Expression absolute = TEST_FUNCTION_TILES.function("abs", B);

        // The inner function is not called where a is null, and the operation around it removes the nulls of b
        for (Expression argument : ImmutableList.of(
                new Coalesce(absolute, integer(1)),
                caseWhen(TEST_FUNCTION_TILES.operator(LESS_THAN, absolute, integer(1500)), integer(1), integer(2)))) {
            assertArguments(TEST_FUNCTION_TILES.operator(ADD, A, TEST_FUNCTION_TILES.function("recorded", argument)), a, b);
        }
        // The rows that need the sum have no x, so it is not computed
        assertArguments(
                new Coalesce(A, TEST_FUNCTION_TILES.function("recorded", new Coalesce(TEST_FUNCTION_TILES.operator(ADD, X, B), integer(1)))),
                block(INTEGER, POSITIONS, isNull.negate(), _ -> 7),
                b,
                block(INTEGER, POSITIONS, isNull.negate(), position -> position));

        Expression condition = TEST_FUNCTION_TILES.cast(B, BOOLEAN);
        for (Logical.Operator operator : Logical.Operator.values()) {
            int decidingValue = operator == AND ? 0 : 1;
            // The first term is not computed where a is null, and the second one decides the result where b is null
            assertArguments(
                    TEST_FUNCTION_TILES.operator(
                            ADD,
                            TEST_FUNCTION_TILES.operator(ADD, A, TEST_FUNCTION_TILES.cast(P, INTEGER)),
                            TEST_FUNCTION_TILES.function("recorded_boolean", new Logical(operator, ImmutableList.of(condition, P)))),
                    a,
                    block(INTEGER, POSITIONS, isHalfOfNulls, position -> position % 3),
                    booleanInput(P, position -> isHalfOfNulls.test(position) ? decidingValue : 1 - decidingValue).block());
            // The second term is only computed for some rows, and decides the result where the first one is null
            assertArguments(
                    TEST_FUNCTION_TILES.operator(ADD, A, TEST_FUNCTION_TILES.function("recorded_boolean", new Logical(operator, ImmutableList.of(P, condition)))),
                    a,
                    block(INTEGER, POSITIONS, NO_NULLS, position -> position % 5 == 2 ? decidingValue : position % 3),
                    booleanInput(P, position -> position % 5 == 2 ? 2 : position % 2).block());
        }
    }

    /// Asserts that tiles call the recording function with the same arguments as the row-wise code, for the columns `a`, `b`, and `x` or
    /// `p`.
    private static void assertArguments(Expression expression, Block... blocks)
    {
        Map<Symbol, Integer> layout = ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1, Symbol.from(X), 2, Symbol.from(P), 2);
        SourcePage page = SourcePage.create(new Page(blocks));
        List<Block> results = new ArrayList<>();
        List<List<Object>> arguments = new ArrayList<>();
        for (boolean vectorized : new boolean[] {false, true}) {
            PageProjection projection = TEST_FUNCTIONS.getPageFunctionCompiler()
                    .compileProjection(expression, layout, SQL_STANDARD, Optional.empty(), vectorized, vectorized)
                    .get();
            assertThat(projection instanceof TilePageProjection).isEqualTo(vectorized);
            RECORDED_ARGUMENTS.clear();
            results.add(projection.project(SESSION, projection.getInputChannels().getInputChannels(page), SelectedPositions.positionsRange(0, POSITIONS)));
            arguments.add(ImmutableList.copyOf(RECORDED_ARGUMENTS));
        }
        assertBlockEquals(INTEGER, results.getLast(), results.getFirst());
        assertThat(arguments.getLast()).isEqualTo(arguments.getFirst());
    }

    /// The expression must read `a` first, because a compiled projection expects its columns in that order.
    private static void assertCalls(int firstPageCalls, int nextPageCalls, Expression expression, Block expected, Block a, Block b)
    {
        PageProjection projection = TEST_FUNCTIONS.getPageFunctionCompiler()
                .compileProjection(expression, ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1), SQL_STANDARD, Optional.empty(), true, true)
                .get();
        assertThat(projection).isInstanceOf(TilePageProjection.class);
        for (int expectedCalls : new int[] {firstPageCalls, nextPageCalls}) {
            COUNTED_CALLS.set(0);
            assertBlockEquals(INTEGER, projection.project(SESSION, SourcePage.create(new Page(a, b)), SelectedPositions.positionsRange(0, POSITIONS)), expected);
            assertThat(COUNTED_CALLS).hasValue(expectedCalls);
        }
    }

    @Test
    void testUnsupportedFunctions()
    {
        Input a = input(A, NO_NULLS, position -> position);
        Input b = input(B, NO_NULLS, position -> position);
        Input x = input(X, NO_NULLS, position -> position);
        for (String function : ImmutableList.of("nullable_result", "nullable_argument", "not_deterministic", "with_session", "with_state", "block_position")) {
            TEST_FUNCTION_TILES.assertGenerated(TEST_FUNCTION_TILES.function(function, A), a);
        }
        TEST_FUNCTION_TILES.assertGenerated(TEST_FUNCTION_TILES.function("three_operands", A, B, X), a, b, x);
        TEST_FUNCTION_TILES.assertEquivalent(TEST_FUNCTION_TILES.function("three_operands", A, integer(5), X), a, x);
        TILES.assertGenerated(TILES.operator(MODULO, new Constant(INTEGER, null), A), a);

        // The JIT compiler can replace the division in generated code
        for (Type type : ImmutableList.of(TINYINT, SMALLINT, INTEGER, BIGINT)) {
            Reference y = new Reference(type, "y");
            Constant divisor = new Constant(type, 10L);
            Input yInput = input(y, NO_NULLS, position -> position % 100);
            TILES.assertGenerated(TILES.operator(DIVIDE, y, divisor), yInput);
            TILES.assertGenerated(TILES.operator(MODULO, y, divisor), yInput);
            TILES.assertGenerated(TILES.function("mod", y, divisor), yInput);
        }
    }

    /// The class of a kernel is for the function, so other expressions and constants must not generate another one.
    @Test
    void testFunctionClassIsShared()
    {
        PageFunctionCompiler compiler = FUNCTIONS.getPageFunctionCompiler(100);
        SourcePage page = SourcePage.create(new Page(block(INTEGER, POSITIONS, NO_NULLS, position -> position)));
        for (int factor = 5; factor < 8; factor++) {
            long constant = factor;
            assertBlockEquals(
                    INTEGER,
                    compileTiles(compiler, TILES.operator(MULTIPLY, A, integer(factor))).project(SESSION, page, SelectedPositions.positionsRange(0, POSITIONS)),
                    block(INTEGER, POSITIONS, NO_NULLS, position -> position * constant));
        }
        compileTiles(compiler, TILES.operator(ADD, TILES.operator(MULTIPLY, A, integer(7)), A));
        assertThat(compiler.getFunctionKernelCache().getLoadCount()).isEqualTo(1);

        // The constant is the other argument
        compileTiles(compiler, TILES.operator(MULTIPLY, integer(5), A));
        assertThat(compiler.getFunctionKernelCache().getLoadCount()).isEqualTo(2);
    }

    private static PageProjection compileTiles(PageFunctionCompiler compiler, Expression expression)
    {
        PageProjection projection = compiler.compileProjection(expression, ImmutableMap.of(Symbol.from(A), 0), SQL_STANDARD, Optional.empty(), true, true).get();
        assertThat(projection).isInstanceOf(TilePageProjection.class);
        return projection;
    }

    @Test
    void testLongDecimalSumWithSmallerScale()
    {
        // The right side is multiplied by 10, and the sum is divided by 10
        Reference left = new Reference(createDecimalType(38, 3), "left");
        Reference right = new Reference(createDecimalType(38, 2), "right");
        Expression sum = TILES.operator(ADD, left, right);
        Expression difference = TILES.operator(SUBTRACT, left, right);
        assertThat(sum.type()).isEqualTo(createDecimalType(38, 2));
        List<BigInteger> addends = positiveAndNegative(ZERO, ONE, TWO.pow(64), BigInteger.TEN.pow(36));
        List<BigInteger> smallValues = roundingValues(30, 1);
        assertAllPairs(sum, left, smallValues, right, addends);
        assertAllPairs(difference, left, smallValues, right, addends);

        // The sum has to fit in 128 bits, although the result is ten times smaller
        BigInteger maxIntermediate = TWO.pow(127).subtract(ONE);
        BigInteger maxRight = maxIntermediate.divide(BigInteger.TEN);
        BigInteger maxLeft = maxIntermediate.mod(BigInteger.TEN);
        for (BigInteger sign : positiveAndNegative(ONE)) {
            Input addend = decimalInput(right, maxRight.multiply(sign));
            assertEvaluatedInTiles(sum, decimalInput(left, maxLeft.multiply(sign)), addend);
            TILES.assertSameFailure(sum, decimalInput(left, maxLeft.add(ONE).multiply(sign)), addend);
            TILES.assertSameFailure(difference, decimalInput(left, maxLeft.add(ONE).multiply(sign).negate()), addend);
            // These wrap to a value that is far from the limit
            Input largest = decimalInput(left, maxUnscaledValue(createDecimalType(38, 3)).multiply(sign));
            TILES.assertSameFailure(sum, largest, addend);
            TILES.assertSameFailure(difference, largest, decimalInput(right, maxRight.multiply(sign).negate()));
            TILES.assertSameFailure(sum, decimalInput(left, ZERO), decimalInput(right, maxRight.add(ONE).multiply(sign)));
        }
        // This constant cannot be scaled
        TILES.assertGenerated(TILES.operator(ADD, left, new Constant(right.type(), Int128.valueOf(maxRight.add(ONE)))), decimalInput(left, ZERO));
    }

    @Test
    void testLongDecimalMultiply()
    {
        for (List<DecimalType> types : ImmutableList.of(
                ImmutableList.of(createDecimalType(18, 9), createDecimalType(20, 9)),
                ImmutableList.of(createDecimalType(20, 9), createDecimalType(18, 9)),
                ImmutableList.of(createDecimalType(30, 2), createDecimalType(8, 2)),
                ImmutableList.of(createDecimalType(20, 2), createDecimalType(8, 2)),
                ImmutableList.of(createDecimalType(19, 0), createDecimalType(19, 0)))) {
            Reference left = new Reference(types.getFirst(), "left");
            Reference right = new Reference(types.getLast(), "right");
            assertAllPairs(TILES.operator(MULTIPLY, left, right), left, extremes(types.getFirst()), right, extremes(types.getLast()));
        }

        DecimalType maxType = createDecimalType(38, 0);
        Reference left = new Reference(maxType, "left");
        for (DecimalType type : ImmutableList.of(createDecimalType(1, 0), maxType)) {
            Reference right = new Reference(type, "right");
            Expression product = TILES.operator(MULTIPLY, left, right);
            assertAllPairs(product, left, extremes(maxType), right, positiveAndNegative(ZERO, ONE));
            BigInteger half = BigInteger.TEN.pow(38).shiftRight(1);
            assertAllPairs(product, left, positiveAndNegative(half.subtract(ONE)), right, positiveAndNegative(TWO));
            for (BigInteger sign : positiveAndNegative(ONE)) {
                TILES.assertSameFailure(product, decimalInput(left, NO_NULLS, position -> position == 2100 ? half.multiply(sign) : ONE), decimalInput(right, TWO));
                TILES.assertSameFailure(product, decimalInput(left, maxUnscaledValue(maxType)), decimalInput(right, sign.multiply(BigInteger.valueOf(9))));
            }
        }
        // The low 128 bits of these products are zero
        Reference right = new Reference(maxType, "right");
        for (int bits : new int[] {4, 63, 64, 65, 124}) {
            TILES.assertSameFailure(TILES.operator(MULTIPLY, left, right), decimalInput(left, TWO.pow(bits)), decimalInput(right, TWO.pow(128 - bits)));
        }
        Reference shortRight = new Reference(createDecimalType(18, 0), "shortRight");
        TILES.assertSameFailure(TILES.operator(MULTIPLY, left, shortRight), decimalInput(left, TWO.pow(124)), decimalInput(shortRight, TWO.pow(4)));

        // price * (1 - discount) * (1 + tax)
        DecimalType priceType = createDecimalType(12, 2);
        Reference price = new Reference(priceType, "price");
        Reference discount = new Reference(priceType, "discount");
        Reference tax = new Reference(priceType, "tax");
        Constant one = new Constant(createDecimalType(10, 0), 1L);
        assertEvaluatedInTiles(
                TILES.operator(
                        MULTIPLY,
                        TILES.operator(MULTIPLY, price, TILES.operator(SUBTRACT, one, discount)),
                        TILES.operator(ADD, one, tax)),
                decimalInput(price, position -> position % 7 == 3),
                decimalInput(discount, position -> position % 11 == 5),
                decimalInput(tax, position -> position % 13 == 6));
    }

    @Test
    void testLongDecimalProductWithSmallerScale()
    {
        Reference left = new Reference(createDecimalType(38, 2), "left");
        for (DecimalType type : ImmutableList.of(createDecimalType(17, 6), createDecimalType(38, 6))) {
            Reference right = new Reference(type, "right");
            Expression product = TILES.operator(MULTIPLY, left, right);
            assertThat(product.type()).isEqualTo(createDecimalType(38, 6));
            assertAllPairs(product, left, roundingValues(38, 2), right, positiveAndNegative(ONE));

            // The product has to fit in 128 bits, although the result is a hundred times smaller
            BigInteger maxValue = TWO.pow(127).subtract(ONE).divide(BigInteger.TEN);
            assertAllPairs(product, left, positiveAndNegative(maxValue), right, positiveAndNegative(BigInteger.TEN));
            for (BigInteger sign : positiveAndNegative(ONE)) {
                TILES.assertSameFailure(product, decimalInput(left, maxValue.add(ONE).multiply(sign)), decimalInput(right, BigInteger.TEN));
            }
        }
        Input values = decimalInput(left, position -> position % 7 == 3, roundingValues(30, 2));
        assertEvaluatedInTiles(TILES.operator(MULTIPLY, left, new Constant(createDecimalType(17, 6), 1L)), values);
        assertEvaluatedInTiles(TILES.operator(MULTIPLY, new Constant(createDecimalType(38, 6), Int128.valueOf(-950_001)), left), values);
    }

    @Test
    void testLongDecimalDivide()
    {
        for (List<DecimalType> types : ImmutableList.of(
                ImmutableList.of(createDecimalType(15, 4), createDecimalType(15, 4)),
                ImmutableList.of(createDecimalType(18, 0), createDecimalType(20, 2)),
                ImmutableList.of(createDecimalType(30, 2), createDecimalType(18, 2)),
                ImmutableList.of(createDecimalType(32, 2), createDecimalType(38, 2)),
                ImmutableList.of(createDecimalType(38, 6), createDecimalType(10, 0)))) {
            Reference left = new Reference(types.getFirst(), "left");
            Reference right = new Reference(types.getLast(), "right");
            List<BigInteger> divisors = extremes(types.getLast()).stream()
                    .filter(value -> value.signum() != 0)
                    .collect(toImmutableList());
            assertAllPairs(TILES.operator(DIVIDE, left, right), left, extremes(types.getFirst()), right, divisors);
        }

        // The dividend is not scaled, so these are the values that are divided
        Reference dividend = new Reference(createDecimalType(38, 6), "dividend");
        Reference divisor = new Reference(createDecimalType(38, 0), "divisor");
        for (BigInteger value : ImmutableList.of(BigInteger.valueOf(7), BigInteger.TEN, TWO.pow(32).subtract(ONE), TWO.pow(63), TWO.pow(64).subtract(ONE), TWO.pow(64), TWO.pow(64).add(ONE), BigInteger.TEN.pow(37))) {
            List<BigInteger> dividends = roundingValues(value, BigInteger.TEN.pow(38).divide(value).subtract(ONE));
            assertAllPairs(TILES.operator(DIVIDE, dividend, divisor), dividend, dividends, divisor, positiveAndNegative(value));
        }

        DecimalType sumType = createDecimalType(38, 2);
        Reference left = new Reference(sumType, "left");
        Reference right = new Reference(sumType, "right");
        Expression ratio = TILES.operator(DIVIDE, left, right);
        assertThat(ratio.type()).isEqualTo(createDecimalType(38, 6));
        // The result is -10^38
        TILES.assertSameFailure(ratio, decimalInput(left, BigInteger.TEN.pow(32)), decimalInput(right, ONE.negate()));
        // The scaled dividend does not fit in 128 bits, but this is not an error
        TILES.assertEquivalent(ratio, decimalInput(left, maxUnscaledValue(sumType)), decimalInput(right, BigInteger.TEN.pow(30)));

        Input values = decimalInput(left, position -> position % 7 == 3, positiveAndNegative(ONE, BigInteger.valueOf(150), TWO.pow(64)));
        assertEvaluatedInTiles(TILES.operator(DIVIDE, left, new Constant(createDecimalType(10, 0), -3L)), values);
        assertEvaluatedInTiles(TILES.operator(DIVIDE, new Constant(createDecimalType(20, 0), Int128.valueOf(TWO.pow(64))), left), values);
        assertEvaluatedInTiles(TILES.operator(DIVIDE, left, new Constant(sumType, null)), values);

        // The share of one of three channels in a sum, divided by three, as in TPC-DS query 58
        Reference store = new Reference(sumType, "store");
        Reference catalog = new Reference(sumType, "catalog");
        Reference web = new Reference(sumType, "web");
        Expression share = TILES.operator(DIVIDE, store, TILES.operator(ADD, TILES.operator(ADD, store, catalog), web));
        Expression thirdOfShare = TILES.operator(DIVIDE, share, new Constant(createDecimalType(10, 0), 3L));
        assertEvaluatedInTiles(
                TILES.cast(TILES.operator(MULTIPLY, thirdOfShare, new Constant(createDecimalType(10, 0), 100L)), createDecimalType(7, 2)),
                decimalInput(store, position -> position % 7 == 3, position -> BigInteger.valueOf(position + 1)),
                decimalInput(catalog, position -> position % 11 == 5, position -> BigInteger.valueOf(3L * position)),
                decimalInput(web, position -> position % 13 == 6, position -> BigInteger.valueOf(POSITIONS - position)));
    }

    @Test
    void testDivisionByZero()
    {
        DecimalType type = createDecimalType(38, 2);
        Reference left = new Reference(type, "left");
        Reference right = new Reference(type, "right");
        Expression ratio = TILES.operator(DIVIDE, left, right);
        IntFunction<BigInteger> dividend = position -> BigInteger.valueOf(position - 1000);

        // A block builder stores zero under a null divisor
        Input dividends = decimalInput(left, position -> position % 7 == 3, dividend);
        Block divisors = decimalInput(right, position -> position % 11 == 5, position -> BigInteger.valueOf(position + 1)).block();
        for (Block block : ImmutableList.of(divisors, region(type, divisors), dictionaryOverRegion(type, divisors))) {
            assertEvaluatedInTiles(ratio, dividends, new Input("right", type, block));
        }

        // These zero divisors are valid, but the dividend is null, also when the assertions repeat position 2 or reverse the dividends
        IntPredicate isNullDividend = position -> position == 2 || position == POSITIONS - 3;
        assertEvaluatedInTiles(
                ratio,
                decimalInput(left, isNullDividend, dividend),
                decimalInput(right, NO_NULLS, position -> isNullDividend.test(position) ? ZERO : ONE));

        // A row without nulls fails, even if other rows have nulls
        Input validDividends = decimalInput(left, NO_NULLS, dividend);
        IntFunction<BigInteger> zeroDivisor = position -> position == 2100 ? ZERO : ONE;
        Input zeroDivisors = decimalInput(right, NO_NULLS, zeroDivisor);
        TILES.assertSameFailure(ratio, validDividends, zeroDivisors);
        TILES.assertSameFailure(ratio, decimalInput(left, TWO.pow(64)), zeroDivisors);
        TILES.assertSameFailure(ratio, dividends, zeroDivisors);
        TILES.assertSameFailure(ratio, validDividends, decimalInput(right, position -> position % 11 == 5, zeroDivisor));
        // The region starts at another position, so its row 2100 is not the null
        Block nullAtFailure = decimalInput(left, position -> position == 2100, dividend).block();
        TILES.assertSameFailure(ratio, new Input("left", type, region(type, nullAtFailure)), zeroDivisors);
    }

    @Test
    void testDivisionInBranch()
    {
        Reference left = new Reference(createDecimalType(38, 2), "left");
        Reference right = new Reference(createDecimalType(7, 2), "right");
        Expression ratio = TILES.cast(TILES.operator(DIVIDE, left, right), INTEGER);
        Constant nullInteger = new Constant(INTEGER, null);
        Input dividends = decimalInput(left, position -> position % 7 == 3, position -> BigInteger.valueOf(position - 1000));
        Input divisors = decimalInput(right, position -> position % 11 == 5, position -> BigInteger.valueOf(position % 4));

        // Only a zero divisor in a row that needs the quotient is a failure
        assertEvaluatedInTiles(
                caseWhen(TILES.operator(EQUAL, right, new Constant(right.type(), 0L)), nullInteger, ratio),
                dividends,
                divisors);
        assertEvaluatedInTiles(
                caseWhen(TILES.operator(LESS_THAN, new Constant(right.type(), 0L), right), ratio, integer(0)),
                dividends,
                divisors);
        TILES.assertSameFailure(
                caseWhen(TILES.operator(EQUAL, right, new Constant(right.type(), 1L)), nullInteger, ratio),
                dividends,
                divisors);
    }

    @Test
    void testCastToInteger()
    {
        BigInteger min = BigInteger.valueOf(Integer.MIN_VALUE);
        BigInteger max = BigInteger.valueOf(Integer.MAX_VALUE);
        Reference whole = new Reference(createDecimalType(38, 0), "whole");
        assertEvaluatedInTiles(TILES.cast(whole, INTEGER), decimalInput(whole, position -> position % 7 == 3, ImmutableList.of(min, ONE.negate(), ZERO, max)));
        // The low 32 or 64 bits of the last three would fit
        for (BigInteger value : ImmutableList.of(min.subtract(ONE), max.add(ONE), TWO.pow(32), TWO.pow(64), TWO.pow(64).add(ONE).negate())) {
            TILES.assertSameFailure(TILES.cast(whole, INTEGER), decimalInput(whole, value));
        }

        Reference fraction = new Reference(createDecimalType(38, 2), "fraction");
        BigInteger hundred = BigInteger.valueOf(100);
        BigInteger lowest = min.multiply(hundred).subtract(BigInteger.valueOf(49));
        BigInteger highest = max.multiply(hundred).add(BigInteger.valueOf(49));
        assertEvaluatedInTiles(TILES.cast(fraction, INTEGER), decimalInput(fraction, position -> position % 7 == 3, ImmutableList.of(lowest, highest)));
        assertEvaluatedInTiles(TILES.cast(fraction, INTEGER), decimalInput(fraction, position -> position % 7 == 3, roundingValues(11, 2)));
        TILES.assertSameFailure(TILES.cast(fraction, INTEGER), decimalInput(fraction, lowest.subtract(ONE)));
        TILES.assertSameFailure(TILES.cast(fraction, INTEGER), decimalInput(fraction, highest.add(ONE)));
    }

    @Test
    void testCastToLongDecimal()
    {
        Input integers = input(A, position -> position % 7 == 3, position -> switch (position % 5) {
            case 0 -> Integer.MIN_VALUE;
            case 1 -> Integer.MAX_VALUE;
            default -> position - 1000;
        });
        assertEvaluatedInTiles(TILES.cast(A, createDecimalType(19, 9)), integers);
        assertEvaluatedInTiles(TILES.cast(A, createDecimalType(38, 28)), integers);
        TILES.assertSameFailure(TILES.cast(A, createDecimalType(38, 29)), integers);

        Reference bigint = new Reference(BIGINT, "bigint");
        Input bigints = input(bigint, position -> position % 7 == 3, position -> switch (position % 5) {
            case 0 -> Long.MIN_VALUE;
            case 1 -> Long.MAX_VALUE;
            default -> position - 1000;
        });
        for (int scale : new int[] {0, 18, 19}) {
            assertEvaluatedInTiles(TILES.cast(bigint, createDecimalType(38, scale)), bigints);
        }
        TILES.assertSameFailure(TILES.cast(bigint, createDecimalType(38, 20)), bigints);
        // The magnitude of the smallest value does not fit in a signed number
        Reference whole = new Reference(createDecimalType(38, 0), "whole");
        TILES.assertSameFailure(TILES.cast(bigint, createDecimalType(38, 20)), input(bigint, NO_NULLS, _ -> Long.MIN_VALUE));
        TILES.assertSameFailure(TILES.cast(whole, createDecimalType(38, 20)), decimalInput(whole, TWO.pow(63).negate()));

        // Without a scale change, with a larger scale, and with a smaller scale
        assertCast(createDecimalType(18, 2), createDecimalType(19, 2));
        assertCast(createDecimalType(18, 2), createDecimalType(38, 22));
        assertCast(createDecimalType(18, 18), createDecimalType(19, 0));
        assertCast(createDecimalType(28, 2), createDecimalType(38, 12));
        assertCast(createDecimalType(19, 0), createDecimalType(38, 19));
        assertCastLimit(createDecimalType(18, 2), createDecimalType(19, 4), BigInteger.TEN.pow(17));
        assertCastLimit(createDecimalType(38, 2), createDecimalType(37, 2), BigInteger.TEN.pow(37));
        assertCastLimit(createDecimalType(38, 2), createDecimalType(38, 4), BigInteger.TEN.pow(36));
        assertCastLimit(createDecimalType(38, 0), createDecimalType(38, 20), BigInteger.TEN.pow(18));
        assertCastLimit(createDecimalType(38, 0), createDecimalType(38, 32), BigInteger.TEN.pow(6));
        // Only zero fits
        assertCastLimit(BIGINT, createDecimalType(19, 19), ONE);
        assertCastLimit(createDecimalType(38, 0), createDecimalType(38, 38), ONE);

        for (int scale : new int[] {1, 9, 18, 19, 20, 29, 37, 38}) {
            assertCast(createDecimalType(38, scale), createDecimalType(38, 0));
        }
        // Rounding up adds a digit
        assertCastLimit(createDecimalType(38, 1), createDecimalType(37, 0), BigInteger.TEN.pow(38).subtract(BigInteger.valueOf(5)));
    }

    @Test
    void testCastToShortDecimal()
    {
        Reference bigint = new Reference(BIGINT, "bigint");
        assertCastLimit(BIGINT, createDecimalType(18, 2), BigInteger.TEN.pow(16));
        TILES.assertSameFailure(TILES.cast(bigint, createDecimalType(18, 0)), input(bigint, NO_NULLS, _ -> Long.MIN_VALUE));

        assertCast(createDecimalType(7, 2), createDecimalType(18, 13));
        assertCastLimit(createDecimalType(18, 2), createDecimalType(16, 2), BigInteger.TEN.pow(16));
        assertCastLimit(createDecimalType(18, 0), createDecimalType(18, 9), BigInteger.TEN.pow(9));
        // The product wraps to a value that fits the precision
        Reference wide = new Reference(createDecimalType(18, 0), "wide");
        TILES.assertSameFailure(TILES.cast(wide, createDecimalType(18, 9)), input(wide, NO_NULLS, _ -> 18_446_744_074L));

        assertCastLimit(createDecimalType(38, 2), createDecimalType(18, 2), BigInteger.TEN.pow(18));
        assertCastLimit(createDecimalType(20, 2), createDecimalType(18, 4), BigInteger.TEN.pow(16));
        assertCast(createDecimalType(38, 21), createDecimalType(18, 0));
        assertCast(createDecimalType(38, 38), createDecimalType(1, 0));
        // 999.995 rounds to 1000.00, and 9.5 rounds to 10
        assertCastLimit(createDecimalType(20, 3), createDecimalType(5, 2), BigInteger.valueOf(999_995));
        assertCastLimit(createDecimalType(38, 37), createDecimalType(1, 0), BigInteger.TEN.pow(36).multiply(BigInteger.valueOf(95)));
        // The low half would fit
        Reference tooLarge = new Reference(createDecimalType(38, 0), "tooLarge");
        TILES.assertSameFailure(TILES.cast(tooLarge, createDecimalType(18, 0)), decimalInput(tooLarge, TWO.pow(64)));
    }

    @Test
    void testRandomLongDecimals()
    {
        Random random = new Random(42);
        for (int scale : new int[] {1, 7, 18, 19, 24, 38}) {
            Reference value = new Reference(createDecimalType(38, scale), "value");
            assertEvaluatedInTiles(TILES.cast(value, createDecimalType(38, 0)), randomInput(value, random, 126));
        }

        // The scale of a product is reduced by 0, 2, and 34 digits
        for (List<DecimalType> types : ImmutableList.of(
                ImmutableList.of(createDecimalType(38, 2), createDecimalType(38, 3)),
                ImmutableList.of(createDecimalType(38, 2), createDecimalType(38, 6)),
                ImmutableList.of(createDecimalType(38, 20), createDecimalType(38, 20)),
                ImmutableList.of(createDecimalType(38, 2), createDecimalType(18, 3)),
                ImmutableList.of(createDecimalType(38, 2), createDecimalType(18, 6)))) {
            Reference left = new Reference(types.getFirst(), "left");
            Reference right = new Reference(types.getLast(), "right");
            for (int leftBits : new int[] {30, 67, 110}) {
                int rightBits = Math.min(125 - leftBits, types.getLast().isShort() ? 59 : 126);
                assertEvaluatedInTiles(TILES.operator(MULTIPLY, left, right), randomInput(left, random, leftBits), randomInput(right, random, rightBits));
            }
        }

        Reference dividend = new Reference(createDecimalType(38, 6), "dividend");
        Reference divisor = new Reference(createDecimalType(38, 0), "divisor");
        assertEvaluatedInTiles(
                TILES.operator(DIVIDE, dividend, divisor),
                randomInput(dividend, random, 126),
                decimalInput(divisor, NO_NULLS, _ -> {
                    BigInteger magnitude = new BigInteger(random.nextInt(127), random).add(ONE);
                    return random.nextBoolean() ? magnitude : magnitude.negate();
                }));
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

        // Every value of a long decimal has two elements in its array
        DecimalType type = createDecimalType(37, 2);
        Reference left = new Reference(type, "left");
        Reference right = new Reference(type, "right");
        Expression difference = TILES.operator(SUBTRACT, left, right);
        Input leftInput = decimalInput(left, position -> position % 7 == 3, position -> TWO.pow(100).add(BigInteger.valueOf(position)));
        Block decimals = decimalInput(right, position -> position % 11 == 5, position -> TWO.pow(64).multiply(BigInteger.valueOf(position)).subtract(ONE)).block();
        assertEvaluatedInTiles(difference, leftInput, new Input("right", type, region(type, decimals)));
        assertEvaluatedInTiles(difference, leftInput, new Input("right", type, DictionaryBlock.create(
                POSITIONS,
                decimals.getRegion(100, 50),
                IntStream.range(0, POSITIONS).map(position -> position % 50).toArray())));
        assertEvaluatedInTiles(difference, leftInput, new Input("right", type, dictionaryOverRegion(type, decimals)));
        assertEvaluatedInTiles(difference, leftInput, new Input("right", type, RunLengthEncodedBlock.create(type, null, POSITIONS)));
    }

    @Test
    void testRowFields()
    {
        DecimalType priceType = createDecimalType(7, 2);
        RowType itemType = RowType.anonymous(ImmutableList.of(priceType, INTEGER));
        RowType orderType = RowType.anonymous(ImmutableList.of(INTEGER, itemType));
        Block prices = decimalInput(new Reference(priceType, "price"), position -> position % 7 == 3).block();
        Block quantities = block(INTEGER, POSITIONS, position -> position % 11 == 5, position -> position);
        Input item = new Input("item", itemType, rowBlock(itemType, position -> position % 13 == 6, prices, quantities));
        Input order = new Input("order", orderType, rowBlock(orderType, position -> position % 5 == 4, quantities, item.block()));

        // The page processor unwraps the encoding of a single input, so the tiles only see it if there is a second one
        Input a = input(A, NO_NULLS, position -> position);
        // item.price * (item.quantity + a)
        Reference itemReference = new Reference(itemType, "item");
        TILES.assertEquivalent(
                TILES.operator(MULTIPLY, new FieldReference(itemReference, 0), TILES.cast(TILES.operator(ADD, new FieldReference(itemReference, 1), A), createDecimalType(10, 0))),
                item,
                a);
        // The field is a fallback, which is read for the rows that need it
        TILES.assertEquivalent(TILES.operator(ADD, new Coalesce(B, new FieldReference(itemReference, 1)), A), input(B, position -> position % 3 == 1, position -> -position), item, a);
        // The field is a branch
        TILES.assertEquivalent(caseWhen(TILES.operator(LESS_THAN, A, integer(1500)), new FieldReference(itemReference, 1), A), item, a);
        // Both fields have the same index, one in the order and one in its item
        Reference orderReference = new Reference(orderType, "order");
        TILES.assertEquivalent(
                TILES.operator(
                        MULTIPLY,
                        new FieldReference(new FieldReference(orderReference, 1), 0),
                        TILES.cast(TILES.operator(ADD, new FieldReference(orderReference, 0), A), createDecimalType(10, 0))),
                order,
                a);

        // Two fields of one column are not two columns, so these projections stay separate like others of one column
        Expression total = TILES.operator(MULTIPLY, new FieldReference(itemReference, 0), TILES.cast(new FieldReference(itemReference, 1), createDecimalType(10, 0)));
        assertThat(compileGroups(ImmutableList.of(total, TILES.operator(ADD, total, total)), layout(ImmutableList.of(item)))).isEmpty();
        Expression sum = TILES.operator(ADD, new FieldReference(itemReference, 1), A);
        assertGroup(ImmutableList.of(sum, TILES.operator(SUBTRACT, sum, new FieldReference(itemReference, 1))), ImmutableList.of(0, 1), ImmutableList.of(item, a));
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

        Input bigints = input(LEFT, NO_NULLS, position -> switch (position) {
            case 1500 -> Long.MAX_VALUE;
            case 2100 -> Long.MIN_VALUE;
            default -> position;
        });
        TILES.assertSameFailure(TILES.operator(ADD, LEFT, bigint(1)), bigints);
        TILES.assertSameFailure(TILES.operator(ADD, LEFT, bigint(-1)), bigints);
        TILES.assertSameFailure(TILES.operator(SUBTRACT, LEFT, bigint(1)), bigints);
        TILES.assertSameFailure(TILES.operator(SUBTRACT, LEFT, bigint(-1)), bigints);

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

        // The sum overflows for both rows, but only the later row needs it, as the first argument is null there
        TILES.assertSameFailure(
                new Coalesce(TILES.operator(ADD, TILES.operator(SUBTRACT, A, B), X), sum),
                a,
                b,
                input(X, position -> position == 2100, _ -> 0));

        // The sum overflows in four rows of a tile, but only one of them needs it
        IntPredicate fails = position -> position >= 2100 && position < 2104;
        TILES.assertSameFailure(
                new Coalesce(X, sum),
                input(X, position -> position == 2102 || (position % 7 == 3 && !fails.test(position)), _ -> 0),
                input(A, NO_NULLS, position -> fails.test(position) ? Integer.MAX_VALUE - position : 0),
                input(B, NO_NULLS, position -> fails.test(position) ? Integer.MAX_VALUE : 0));
    }

    /// A failure only counts in the rows that evaluate it.
    @Test
    void testFailuresOfBranches()
    {
        // The sum overflows in every tile, for rows that do not take the branch
        Block values = block(INTEGER, POSITIONS, NO_NULLS, position -> position % 3 == 1 ? Integer.MAX_VALUE : position);
        Expression sum = TILES.operator(ADD, A, integer(1));
        Expression overflows = TILES.operator(EQUAL, A, integer(Integer.MAX_VALUE));
        Block expected = block(INTEGER, POSITIONS, NO_NULLS, position -> position % 3 == 1 ? 0 : position + 1);
        assertProjection(caseWhen(overflows, integer(0), sum), expected, values);
        assertProjection(caseWhen(not(overflows), sum, integer(0)), expected, values);
        assertProjection(
                new Logical(OR, ImmutableList.of(overflows, TILES.operator(LESS_THAN, sum, integer(0)))),
                block(BOOLEAN, POSITIONS, NO_NULLS, position -> position % 3 == 1 ? 1 : 0),
                values);
        assertProjection(
                new Logical(AND, ImmutableList.of(not(overflows), TILES.operator(LESS_THAN, integer(0), sum))),
                block(BOOLEAN, POSITIONS, NO_NULLS, position -> position % 3 == 1 ? 0 : 1),
                values);
        // The rows that overflow meet the condition before the sum too, but do not reach it
        Expression isLargeSum = new Logical(AND, ImmutableList.of(TILES.operator(LESS_THAN_OR_EQUAL, integer(0), A), TILES.operator(LESS_THAN, integer(1000), sum)));
        assertProjection(
                caseWhen(overflows, new Constant(BOOLEAN, true), isLargeSum),
                block(BOOLEAN, POSITIONS, NO_NULLS, position -> position % 3 == 1 || position >= 1000 ? 1 : 0),
                values);

        // Every row needs x or only one of the branches, and the others overflow there
        assertProjection(
                new Coalesce(X, caseWhen(TILES.operator(LESS_THAN, A, B), sum, TILES.operator(ADD, B, integer(1)))),
                block(INTEGER, POSITIONS, NO_NULLS, position -> position % 3 == 2 ? -position : position + 1),
                block(INTEGER, POSITIONS, NO_NULLS, position -> position % 3 == 0 ? position : Integer.MAX_VALUE),
                block(INTEGER, POSITIONS, NO_NULLS, position -> position % 3 == 1 ? position : Integer.MAX_VALUE),
                block(INTEGER, POSITIONS, position -> position % 3 != 2, position -> -position));

        // One of the rows that overflow takes the branch
        TILES.assertSameFailure(
                caseWhen(TILES.operator(EQUAL, B, integer(0)), integer(0), TILES.operator(ADD, A, B)),
                new Input("a", INTEGER, values),
                input(B, NO_NULLS, position -> position % 3 == 1 && position != 2101 ? 0 : 1));
        // A null does not stop AND, so the second term fails
        TILES.assertSameFailure(
                new Logical(AND, ImmutableList.of(TILES.operator(EQUAL, B, integer(0)), TILES.operator(EQUAL, sum, integer(0)))),
                new Input("a", INTEGER, values),
                input(B, position -> position == 2101, _ -> 1));
    }

    /// The row-wise code stops at the first argument, which is null, but tiles evaluate the sum. After three pages, the
    /// projection stops using tiles. A constant stands in for the results of the generated projection.
    @Test
    void testRepeatedReplays()
    {
        PageProjection projection = tileProjection(
                TILES.operator(ADD, X, TILES.operator(ADD, A, B)),
                () -> new ConstantPageProjection(-1L, INTEGER));
        Block replayed = RunLengthEncodedBlock.create(INTEGER, -1L, POSITIONS);
        Block ones = block(INTEGER, POSITIONS, NO_NULLS, _ -> 1);
        Page overflow = new Page(
                block(INTEGER, POSITIONS, NO_NULLS, position -> position == 2100 ? Integer.MAX_VALUE : 1),
                ones,
                block(INTEGER, POSITIONS, position -> position == 2100, _ -> 1));
        Page noOverflow = new Page(ones, ones, ones);
        SelectedPositions allPositions = SelectedPositions.positionsRange(0, POSITIONS);
        for (int replay = 0; replay < 3; replay++) {
            assertBlockEquals(INTEGER, projection.project(SESSION, SourcePage.create(noOverflow), allPositions), block(INTEGER, POSITIONS, NO_NULLS, _ -> 3));
            assertBlockEquals(INTEGER, projection.project(SESSION, SourcePage.create(overflow), allPositions), replayed);
        }
        assertBlockEquals(INTEGER, projection.project(SESSION, SourcePage.create(noOverflow), allPositions), replayed);

        // A group also stops evaluating pages that must be evaluated again
        Expression sum = TILES.operator(ADD, X, TILES.operator(ADD, A, B));
        PageProjectionGroup group = getOnlyElement(compileGroups(
                ImmutableList.of(sum, TILES.cast(sum, BIGINT)),
                ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1, Symbol.from(X), 2))).get();
        SourcePage validPage = group.getInputChannels().getInputChannels(SourcePage.create(noOverflow));
        SourcePage failingPage = group.getInputChannels().getInputChannels(SourcePage.create(overflow));
        assertThat(group.project(validPage, allPositions)).isPresent();
        for (int call = 0; call < 3; call++) {
            assertThat(group.project(failingPage, allPositions)).isEmpty();
        }
        assertThat(group.project(validPage, allPositions)).isEmpty();
    }

    @Test
    void testPagesForGeneratedCode()
    {
        SelectedPositions list = SelectedPositions.positionsList(IntStream.range(0, POSITIONS).toArray(), 0, POSITIONS);
        SelectedPositions oneRow = SelectedPositions.positionsRange(0, 1);

        Expression aIsSmaller = TILES.operator(LESS_THAN, A, B);
        Expression bIsSmaller = TILES.operator(LESS_THAN, B, X);
        for (Expression expression : ImmutableList.of(
                TILES.cast(caseWhen(aIsSmaller, A, X), BIGINT),
                caseWhen(aIsSmaller, new Coalesce(A, B), X),
                not(new Logical(AND, ImmutableList.of(aIsSmaller, bIsSmaller))),
                not(new Logical(OR, ImmutableList.of(aIsSmaller, bIsSmaller))))) {
            TileProgram program = compileProgram(expression);
            assertThat(program.prefersGeneratedCode(list)).isTrue();
            assertThat(program.prefersGeneratedCode(oneRow)).isFalse();
            assertThat(program.isSmallPage(SelectedPositions.positionsRange(0, MIN_CONDITION_ROWS - 1))).isTrue();
            assertThat(program.isSmallPage(SelectedPositions.positionsRange(0, MIN_CONDITION_ROWS))).isFalse();
        }

        TileProgram coalesce = compileProgram(TILES.operator(ADD, X, new Coalesce(A, B)));
        assertThat(coalesce.prefersGeneratedCode(list)).isTrue();
        assertThat(coalesce.isSmallPage(oneRow)).isFalse();

        for (Expression expression : ImmutableList.of(TILES.operator(ADD, A, B), aIsSmaller)) {
            TileProgram program = compileProgram(expression);
            assertThat(program.prefersGeneratedCode(list)).isFalse();
            assertThat(program.isSmallPage(oneRow)).isFalse();
        }
    }

    /// A driver starts with batches of 1, 2, 4 ... 512 rows, which must not generate the class. After 100 small pages, or if
    /// another page has already needed it, the generated projection evaluates small pages. These are not replays, so any number
    /// of them does not turn tiles off.
    @Test
    void testSmallPages()
    {
        Expression expression = caseWhen(TILES.operator(LESS_THAN, A, B), A, X);
        AtomicBoolean generatedAllowed = new AtomicBoolean();
        PageProjection projection = tileProjection(expression, () -> {
            assertThat(generatedAllowed.get()).isTrue();
            return new ConstantPageProjection(-1L, INTEGER);
        });
        Block values = block(INTEGER, POSITIONS, NO_NULLS, position -> position);
        SourcePage page = SourcePage.create(new Page(values, values, values));
        SelectedPositions oneRow = SelectedPositions.positionsRange(0, 1);
        SelectedPositions allPositions = SelectedPositions.positionsRange(0, POSITIONS);
        for (int rows = 1; rows <= 512; rows *= 2) {
            assertBlockEquals(INTEGER, projection.project(SESSION, page, SelectedPositions.positionsRange(0, rows)), values.getRegion(0, rows));
        }
        assertBlockEquals(INTEGER, projection.project(SESSION, page, allPositions), values);
        // The batches above are the first 10 small pages
        for (int smallPage = 10; smallPage < 100; smallPage++) {
            assertBlockEquals(INTEGER, projection.project(SESSION, page, oneRow), values.getRegion(0, 1));
        }

        generatedAllowed.set(true);
        Block generated = RunLengthEncodedBlock.create(INTEGER, -1L, 1);
        for (int i = 0; i < 4; i++) {
            assertBlockEquals(INTEGER, projection.project(SESSION, page, oneRow), generated);
        }
        assertBlockEquals(INTEGER, projection.project(SESSION, page, allPositions), values);

        // Lists need the generated projection, and then the small page can use it. Lists are not replays either.
        PageProjection afterLists = tileProjection(expression, () -> new ConstantPageProjection(-1L, INTEGER));
        for (int i = 0; i < 4; i++) {
            assertBlockEquals(INTEGER, afterLists.project(SESSION, page, SelectedPositions.positionsList(new int[] {3}, 0, 1)), generated);
        }
        assertBlockEquals(INTEGER, afterLists.project(SESSION, page, oneRow), generated);
        assertBlockEquals(INTEGER, afterLists.project(SESSION, page, allPositions), values);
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

        // The product is a long decimal
        Reference max = new Reference(createDecimalType(18, 2), "max");
        Expression product = TILES.operator(MULTIPLY, max, max);
        TILES.assertGenerated(new Coalesce(product, product), decimalInput(max, NO_NULLS));
        TILES.assertGenerated(caseWhen(TILES.operator(LESS_THAN, max, max), product, new Constant(product.type(), null)), decimalInput(max, NO_NULLS));
        TILES.assertGenerated(TILES.operator(EQUAL, product, product), decimalInput(max, NO_NULLS));
        // Reducing the scale of a short decimal, a quotient that is a short decimal, and a dividend that is scaled by 38 digits
        TILES.assertGenerated(TILES.cast(left, right.type()), decimalInput(left, NO_NULLS));
        TILES.assertGenerated(TILES.operator(DIVIDE, right, new Constant(createDecimalType(1, 0), 3L)), decimalInput(right, NO_NULLS));
        Reference digit = new Reference(createDecimalType(1, 0), "digit");
        Reference smallest = new Reference(createDecimalType(32, 32), "smallest");
        TILES.assertGenerated(TILES.operator(DIVIDE, digit, smallest), decimalInput(digit, ZERO), decimalInput(smallest, ONE));
    }

    /// The limits count every level of the expression.
    @Test
    void testExpressionLimits()
    {
        Input a = input(A, position -> position % 7 == 3, position -> position);
        TILES.assertEquivalent(coalesceOfSize(MAX_EXPRESSION_SIZE), a);
        TILES.assertGenerated(coalesceOfSize(MAX_EXPRESSION_SIZE + 1), a);

        Expression isNegative = TILES.operator(LESS_THAN, A, integer(0));
        Expression oneClause = caseWhen(isNegative, integer(0), A);
        TILES.assertGenerated(new Case(nCopies(2, new WhenClause(isNegative, integer(0))), A), a);
        TILES.assertGenerated(caseWhen(isNegative, integer(0), oneClause), a);
        TILES.assertGenerated(TILES.operator(ADD, oneClause, oneClause), a);

        Expression twoTerms = new Logical(OR, ImmutableList.of(isNegative, new IsNull(A)));
        TILES.assertEquivalent(twoTerms, a);
        TILES.assertGenerated(new Logical(OR, nCopies(3, isNegative)), a);
        TILES.assertGenerated(new Logical(AND, ImmutableList.of(twoTerms, isNegative)), a);
        TILES.assertGenerated(new Coalesce(twoTerms, twoTerms), a);
    }

    private static Expression coalesceOfSize(int size)
    {
        Expression sum = TILES.operator(ADD, A, integer(1));
        // The other 5 nodes are the COALESCE, the three nodes of the sum, and the last constant
        return new Coalesce(ImmutableList.<Expression>builder()
                .add(sum)
                .addAll(nCopies(size - 5, A))
                .add(integer(0))
                .build());
    }

    /// Generating the class is the cost that a tile projection avoids, so it must wait until a page needs it.
    @Test
    void testClassIsNotGeneratedWithoutFailure()
    {
        IntPredicate isNull = position -> position % 7 == 3;
        assertProjection(
                TILES.operator(ADD, A, B),
                block(INTEGER, POSITIONS, isNull, position -> 3L * position),
                block(INTEGER, POSITIONS, isNull, position -> position),
                block(INTEGER, POSITIONS, NO_NULLS, position -> 2L * position));

        // The results have the sign of the operands, or of only one of them
        Block left = block(BIGINT, POSITIONS, NO_NULLS, position -> position - 1000);
        Block right = block(BIGINT, POSITIONS, NO_NULLS, _ -> 500);
        assertProjection(TILES.operator(ADD, LEFT, RIGHT), block(BIGINT, POSITIONS, NO_NULLS, position -> position - 500), left, right);
        assertProjection(TILES.operator(SUBTRACT, LEFT, RIGHT), block(BIGINT, POSITIONS, NO_NULLS, position -> position - 1500), left, right);
    }

    /// An exchange leaves arbitrary values under nulls, and other rows do not need every operand. When only such rows fail, the
    /// page is not replayed.
    @Test
    void testFailuresOfUnneededRows()
    {
        IntPredicate isNull = position -> position % 2 == 1;
        IntArrayBlockEncoding encoding = new IntArrayBlockEncoding(false, false);
        DynamicSliceOutput output = new DynamicSliceOutput(0);
        encoding.writeBlock(TESTING_BLOCK_ENCODING_SERDE, output, block(INTEGER, POSITIONS, isNull, _ -> Integer.MAX_VALUE));
        IntArrayBlock exchanged = encoding.readBlock(TESTING_BLOCK_ENCODING_SERDE, output.slice().getInput());
        assertThat(exchanged.isNull(1)).isTrue();
        assertThat(exchanged.getRawValues()[1]).isEqualTo(Integer.MAX_VALUE);

        Block other = block(INTEGER, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 1 : -position);
        Block sum = block(INTEGER, POSITIONS, isNull, position -> Integer.MAX_VALUE - position);
        assertProjection(TILES.operator(ADD, A, B), sum, exchanged, other);
        assertProjection(TILES.operator(ADD, B, A), sum, exchanged, other);
        // Every row that needs the sum has a null operand
        assertProjection(new Coalesce(A, TILES.operator(ADD, B, A)), exchanged, exchanged, other);
        // The difference has too many digits only under a null
        assertProjection(
                TILES.cast(TILES.operator(SUBTRACT, A, B), createDecimalType(4, 0)),
                block(createDecimalType(4, 0), POSITIONS, isNull, position -> position),
                exchanged,
                block(INTEGER, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 1 : Integer.MAX_VALUE - position));

        // The sum overflows only where the first argument is not null
        assertProjection(
                new Coalesce(LEFT, TILES.operator(ADD, RIGHT, bigint(1))),
                block(BIGINT, POSITIONS, NO_NULLS, position -> isNull.test(position) ? position + 1L : -position),
                block(BIGINT, POSITIONS, isNull, position -> -position),
                block(BIGINT, POSITIONS, NO_NULLS, position -> isNull.test(position) ? position : Long.MAX_VALUE));

        // The results have no nulls, so their blocks have no bitmap
        Block zeroForNull = block(BIGINT, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 0 : Integer.MAX_VALUE);
        assertProjection(TILES.cast(new Coalesce(A, integer(0)), BIGINT), zeroForNull, exchanged);
        assertProjection(new Coalesce(TILES.cast(A, BIGINT), new Constant(BIGINT, 0L)), zeroForNull, exchanged);

        // The difference overflows only where the first argument is not null
        assertProjection(
                TILES.operator(ADD, new Coalesce(A, TILES.operator(SUBTRACT, B, integer(Integer.MAX_VALUE))), B),
                block(INTEGER, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 2 - Integer.MAX_VALUE : Integer.MAX_VALUE - position),
                exchanged,
                other);

        // The last sum overflows in every row that does not need it, and these are the first 70 rows of a tile
        IntPredicate needsSum = position -> position % 1024 >= 70;
        Expression lastSum = TILES.operator(ADD, X, integer(1));
        Block zeroOrNull = block(INTEGER, POSITIONS, needsSum, _ -> 0);
        Block maxIfUnneeded = block(INTEGER, POSITIONS, NO_NULLS, position -> needsSum.test(position) ? position : Integer.MAX_VALUE);
        assertProjection(
                new Coalesce(A, TILES.operator(ADD, B, lastSum)),
                block(INTEGER, POSITIONS, NO_NULLS, position -> needsSum.test(position) ? 2L * position + 1 : 0),
                zeroOrNull,
                block(INTEGER, POSITIONS, NO_NULLS, position -> position),
                maxIfUnneeded);
        assertProjection(
                new Coalesce(A, new Coalesce(B, lastSum)),
                block(INTEGER, POSITIONS, NO_NULLS, position -> needsSum.test(position) ? position + 1L : 0),
                zeroOrNull,
                RunLengthEncodedBlock.create(INTEGER, null, POSITIONS),
                maxIfUnneeded);

        // The divisor is zero only where the first argument is not null
        assertProjection(
                new Coalesce(A, TILES.operator(DIVIDE, integer(12), B)),
                block(INTEGER, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 4 : position),
                block(INTEGER, POSITIONS, isNull, position -> position),
                block(INTEGER, POSITIONS, NO_NULLS, position -> isNull.test(position) ? 3 : 0));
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
                compileProgram(expression, layout),
                new InputChannels(ImmutableList.copyOf(layout.values())),
                () -> {
                    throw new AssertionError("Unexpected replay");
                });
        return projection.project(SESSION, SourcePage.create(page), SelectedPositions.positionsRange(0, page.getPositionCount()));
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

        @ScalarFunction("counted")
        @SqlType("integer")
        public static long counted(@SqlType("integer") long value)
        {
            COUNTED_CALLS.incrementAndGet();
            return value;
        }

        @ScalarFunction("out_of_memory")
        @SqlType("integer")
        public static long outOfMemory(@SqlType("integer") long value)
        {
            if (value == 1501) {
                OUT_OF_MEMORY_CALLS.incrementAndGet();
                throw new OutOfMemoryError("test");
            }
            return value;
        }

        @ScalarFunction("recorded")
        @SqlType("integer")
        public static long recorded(@SqlType("integer") long value)
        {
            RECORDED_ARGUMENTS.add(value);
            return value;
        }

        @ScalarFunction("recorded_boolean")
        @SqlType("integer")
        public static long recordedBoolean(@SqlType("boolean") boolean value)
        {
            RECORDED_ARGUMENTS.add(value);
            return value ? 1 : 0;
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

        @ScalarFunction("invalid_smallint")
        @SqlType("smallint")
        public static long invalidSmallint(@SqlType("integer") long value)
        {
            return value + Short.MAX_VALUE;
        }

        @ScalarFunction("invalid_tinyint")
        @SqlType("tinyint")
        public static long invalidTinyint(@SqlType("integer") long value)
        {
            return value + Byte.MAX_VALUE;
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

    /// A function that only accepts a block and position, which the annotations do not allow.
    public static final class BlockPositionFunction
            extends SqlScalarFunction
    {
        private BlockPositionFunction()
        {
            super(FunctionMetadata.scalarBuilder("block_position")
                    .signature(Signature.builder()
                            .returnType(INTEGER)
                            .argumentType(INTEGER)
                            .build())
                    .description("Returns the value")
                    .build());
        }

        @Override
        public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
        {
            return new ChoicesSpecializedSqlScalarFunction(
                    boundSignature,
                    FAIL_ON_NULL,
                    ImmutableList.of(VALUE_BLOCK_POSITION_NOT_NULL),
                    methodHandle(BlockPositionFunction.class, "getValue", ValueBlock.class, int.class));
        }

        public static long getValue(ValueBlock block, int position)
        {
            return INTEGER.getLong(block, position);
        }
    }

    /// The null rows of a long decimal column can have bits that are not a decimal.
    @Test
    void testArbitraryLongDecimalsUnderNulls()
    {
        DecimalType type = createDecimalType(38, 20);
        Reference value = new Reference(type, "value");
        int positionCount = POSITIONS / 2;
        // The encoding stores the values without the nulls, and the reader leaves the value of row 2n under the null at row n.
        // Rows after the position count only provide such values.
        Block block = decimalInput(value, position -> position % 2 == 1, position -> {
            if (position < positionCount) {
                return BigInteger.valueOf(position + 1);
            }
            return position % 8 == 2 ? Int128.MIN_VALUE.toBigInteger() : ONE.negate();
        }).block();
        Int128ArrayBlockEncoding encoding = new Int128ArrayBlockEncoding();
        DynamicSliceOutput output = new DynamicSliceOutput(0);
        encoding.writeBlock(TESTING_BLOCK_ENCODING_SERDE, output, block);
        Int128ArrayBlock exchanged = encoding.readBlock(TESTING_BLOCK_ENCODING_SERDE, output.slice().getInput());
        for (int position : new int[] {1001, 1003}) {
            assertThat(exchanged.isNull(position)).isTrue();
        }
        assertThat(Arrays.copyOfRange(exchanged.getRawValues(), 2 * 1001, 2 * 1002)).containsExactly(Long.MIN_VALUE, 0);
        assertThat(Arrays.copyOfRange(exchanged.getRawValues(), 2 * 1003, 2 * 1004)).containsExactly(-1, -1);

        Input input = new Input("value", type, exchanged.getRegion(0, positionCount));
        assertEvaluatedInTiles(TILES.cast(value, createDecimalType(38, 0)), input);
        assertEvaluatedInTiles(TILES.cast(value, createDecimalType(38, 19)), input);
        assertEvaluatedInTiles(TILES.operator(ADD, value, value), input);
        assertEvaluatedInTiles(TILES.operator(MULTIPLY, value, value), input);
        assertEvaluatedInTiles(TILES.cast(value, INTEGER), input);
        // The dividend is not scaled
        Reference dividend = new Reference(createDecimalType(38, 6), "dividend");
        Reference divisor = new Reference(createDecimalType(38, 0), "divisor");
        assertEvaluatedInTiles(
                TILES.operator(DIVIDE, dividend, divisor),
                new Input("dividend", dividend.type(), input.block()),
                new Input("divisor", divisor.type(), input.block()));

        // The other operand has different nulls, and one or two elements for each value
        for (DecimalType otherType : ImmutableList.of(createDecimalType(5, 0), createDecimalType(38, 20))) {
            Reference other = new Reference(otherType, "other");
            Input otherInput = new Input("other", otherType, decimalInput(other, position -> position % 7 == 3, position -> BigInteger.valueOf(3L * position - 5000)).block().getRegion(0, positionCount));
            for (OperatorType operator : ImmutableList.of(SUBTRACT, MULTIPLY)) {
                assertEvaluatedInTiles(TILES.operator(operator, value, other), input, otherInput);
                assertEvaluatedInTiles(TILES.operator(operator, other, value), otherInput, input);
            }
        }
    }

    @Test
    void testProjectionGroup()
    {
        Reference price = new Reference(createDecimalType(7, 2), "price");
        Reference discount = new Reference(createDecimalType(4, 2), "discount");
        Reference tax = new Reference(createDecimalType(4, 2), "tax");
        Constant one = new Constant(createDecimalType(1, 0), 1L);
        List<Input> inputs = ImmutableList.of(
                decimalInput(price, NO_NULLS),
                decimalInput(discount, position -> position % 7 == 3),
                decimalInput(tax, position -> position % 11 == 5));

        Expression discountFactor = TILES.operator(SUBTRACT, one, discount);
        Expression discountedPrice = TILES.operator(MULTIPLY, price, discountFactor);
        Expression charge = TILES.operator(MULTIPLY, discountedPrice, TILES.operator(ADD, one, tax));

        // One result is an operand of the other
        assertGroup(ImmutableList.of(discountedPrice, tax, charge), ImmutableList.of(0, 2), inputs);
        assertGroup(ImmutableList.of(charge, tax, discountedPrice), ImmutableList.of(0, 2), inputs);
        // A result with a wider type of the same scale adds no operation
        assertGroup(ImmutableList.of(charge, TILES.cast(discountedPrice, createDecimalType(13, 4))), ImmutableList.of(0, 1), inputs);
        // The shared operation is not a result, and the projection of one column stays separate
        assertGroup(ImmutableList.of(discountFactor, discountedPrice, TILES.operator(MULTIPLY, discountFactor, tax)), ImmutableList.of(1, 2), inputs);

        // The results of TPC-H query 1 are long decimals
        DecimalType wideType = createDecimalType(12, 2);
        Expression widePrice = TILES.cast(price, wideType);
        Expression wideDiscountedPrice = TILES.operator(MULTIPLY, widePrice, TILES.operator(SUBTRACT, one, TILES.cast(discount, wideType)));
        Expression wideCharge = TILES.operator(MULTIPLY, wideDiscountedPrice, TILES.operator(ADD, one, TILES.cast(tax, wideType)));
        assertGroup(ImmutableList.of(wideDiscountedPrice, wideCharge), ImmutableList.of(0, 1), inputs);
        assertGroup(ImmutableList.of(wideCharge, wideDiscountedPrice), ImmutableList.of(0, 1), inputs);
        // The shared short decimal is scaled for each sum
        Expression wideTax = TILES.cast(tax, createDecimalType(20, 4));
        assertGroup(ImmutableList.of(TILES.operator(ADD, discountFactor, wideTax), TILES.operator(SUBTRACT, wideTax, discountFactor)), ImmutableList.of(0, 1), inputs);

        // The same column is not shared work
        assertThat(compileGroups(ImmutableList.of(TILES.operator(MULTIPLY, price, discount), TILES.operator(MULTIPLY, price, tax)), layout(inputs))).isEmpty();
    }

    @Test
    void testProjectionGroupWithCoalesce()
    {
        List<Input> inputs = ImmutableList.of(
                input(A, position -> position % 7 == 3, position -> position),
                input(B, position -> position % 11 == 5, position -> -2L * position),
                // The second tile has no nulls, so it skips the fallback of X
                input(X, position -> position % 5 == 2 && (position < 1024 || position >= 2048), position -> 3L * position));
        Expression sum = TILES.operator(ADD, A, B);

        assertGroup(ImmutableList.of(new Coalesce(sum, integer(1)), TILES.operator(ADD, new Coalesce(sum, integer(1)), B)), ImmutableList.of(0, 1), inputs);
        // Three operands are evaluated as two operations, and the first one is the result of the other projection
        assertGroup(ImmutableList.of(new Coalesce(sum, A, integer(0)), new Coalesce(sum, A)), ImmutableList.of(0, 1), inputs);

        // A sum for the rows where X is null does not have the results that other rows need
        Expression fallback = new Coalesce(X, sum);
        assertGroup(ImmutableList.of(fallback, sum), ImmutableList.of(0, 1), inputs);
        assertGroup(ImmutableList.of(sum, fallback), ImmutableList.of(0, 1), inputs);
        assertGroup(ImmutableList.of(fallback, TILES.operator(SUBTRACT, sum, integer(1))), ImmutableList.of(0, 1), inputs);
        assertGroup(ImmutableList.of(fallback, new Coalesce(A, sum)), ImmutableList.of(0, 1), inputs);
    }

    @Test
    void testProjectionGroupWithCase()
    {
        List<Input> inputs = ImmutableList.of(
                input(A, position -> position % 7 == 3, position -> position % 100),
                input(B, position -> position % 11 == 5, position -> position / 1024 == 1 ? 1000 : position % 90),
                input(X, position -> position % 13 == 7, position -> 3L * position));
        Expression days = TILES.operator(SUBTRACT, A, B);
        Expression isLate = TILES.operator(LESS_THAN, integer(30), days);
        Expression isInRange = new Logical(AND, ImmutableList.of(isLate, TILES.operator(LESS_THAN_OR_EQUAL, days, integer(60))));

        // Conditions over the same difference, as in TPC-DS query 50
        assertGroup(
                ImmutableList.of(
                        caseWhen(TILES.operator(LESS_THAN_OR_EQUAL, days, integer(30)), integer(1), integer(0)),
                        caseWhen(isInRange, integer(1), integer(0)),
                        caseWhen(TILES.operator(LESS_THAN, integer(60), days), integer(1), integer(0))),
                ImmutableList.of(0, 1, 2),
                inputs);
        // Booleans are results of their own, and conditions of other results
        assertGroup(
                ImmutableList.of(isLate, not(isLate), isInRange, new IsNull(isInRange), caseWhen(isInRange, X, B), caseWhen(isLate, X, days)),
                ImmutableList.of(0, 1, 2, 3, 4, 5),
                inputs);
        assertGroup(
                ImmutableList.of(caseWhen(isInRange, X, B), new IsNull(isInRange), isInRange, not(isLate), isLate),
                ImmutableList.of(0, 1, 2, 3, 4),
                inputs);

        // Different conditions and branches over the same sum
        Expression total = TILES.operator(ADD, A, B);
        assertGroup(
                ImmutableList.of(
                        caseWhen(TILES.operator(LESS_THAN, total, integer(10)), TILES.operator(ADD, total, integer(1)), X),
                        caseWhen(TILES.operator(LESS_THAN, total, integer(20)), TILES.operator(ADD, total, integer(2)), X)),
                ImmutableList.of(0, 1),
                inputs);

        // A sum for the rows of one branch does not have the results that other rows need
        Expression sum = TILES.operator(ADD, X, B);
        Expression whenLate = caseWhen(isLate, sum, A);
        Expression whenNotLate = caseWhen(isLate, A, sum);
        for (List<Expression> projections : ImmutableList.of(
                ImmutableList.of(whenLate, whenNotLate),
                ImmutableList.of(whenLate, sum),
                ImmutableList.of(sum, whenNotLate),
                ImmutableList.of(whenLate, new Logical(OR, ImmutableList.of(isLate, TILES.operator(LESS_THAN, sum, integer(500))))))) {
            assertGroup(projections, ImmutableList.of(0, 1), inputs);
        }
    }

    /// The rows of the second and third tile are not at the start of the block that another projection of the group writes.
    @Test
    void testProjectionGroupReadsResultOfOtherProjection()
    {
        List<Input> inputs = ImmutableList.of(
                input(A, position -> position % 7 == 3, position -> position),
                input(B, position -> position % 11 == 5, position -> -2L * position),
                input(X, position -> position % 13 == 7, position -> position % 3));
        Expression isZero = TILES.operator(LESS_THAN, X, integer(1));
        Expression sum = TILES.operator(ADD, A, B);
        Expression coalesce = new Coalesce(A, B);
        Expression bigintCoalesce = new Coalesce(TILES.cast(A, BIGINT), TILES.cast(B, BIGINT));
        for (Expression result : ImmutableList.of(sum, coalesce, bigintCoalesce)) {
            Constant zero = new Constant(result.type(), 0L);
            for (Expression reader : ImmutableList.of(caseWhen(isZero, result, zero), caseWhen(isZero, zero, result))) {
                assertGroup(ImmutableList.of(result, reader), ImmutableList.of(0, 1), inputs);
                assertGroup(ImmutableList.of(reader, result), ImmutableList.of(0, 1), inputs);
            }
        }
        for (Expression result : ImmutableList.of(sum, coalesce)) {
            for (OperatorType comparison : ImmutableList.of(EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL)) {
                assertGroup(ImmutableList.of(result, TILES.operator(comparison, result, X)), ImmutableList.of(0, 1), inputs);
            }
        }
    }

    /// One projection that needs the generated code for a page is enough to evaluate the whole group separately.
    @Test
    void testPagesForGeneratedCodeInGroup()
    {
        Map<Symbol, Integer> layout = ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1, Symbol.from(X), 2);
        Block values = block(INTEGER, POSITIONS, NO_NULLS, position -> position);
        SourcePage page = SourcePage.create(new Page(values, values, values));
        SelectedPositions allPositions = SelectedPositions.positionsRange(0, POSITIONS);
        SelectedPositions list = SelectedPositions.positionsList(IntStream.range(0, POSITIONS).toArray(), 0, POSITIONS);
        SelectedPositions smallPage = SelectedPositions.positionsRange(0, MIN_CONDITION_ROWS - 1);

        Expression sum = TILES.operator(ADD, A, B);
        Expression coalesce = new Coalesce(sum, X);
        Expression condition = caseWhen(TILES.operator(LESS_THAN, sum, X), A, X);
        PageProjectionGroup group = getOnlyElement(compileGroups(ImmutableList.of(condition, sum, coalesce), layout)).get();
        // The group evaluates the first 100 small pages. Lists do not count.
        assertThat(group.project(page, list)).isEmpty();
        for (int call = 0; call < 100; call++) {
            assertThat(group.project(page, smallPage)).isPresent();
        }
        // These pages are not failures, so any number of them does not turn the group off
        for (int call = 0; call < 4; call++) {
            assertThat(group.project(page, list)).isEmpty();
            assertThat(group.project(page, smallPage)).isEmpty();
        }
        assertThat(group.project(page, allPositions)).isPresent();

        group = getOnlyElement(compileGroups(ImmutableList.of(sum, coalesce), layout)).get();
        assertThat(group.project(page, list)).isEmpty();
        assertThat(group.project(page, smallPage)).isPresent();

        group = getOnlyElement(compileGroups(ImmutableList.of(sum, TILES.cast(sum, BIGINT)), layout)).get();
        assertThat(group.project(page, list)).isPresent();
        assertThat(group.project(page, smallPage)).isPresent();
    }

    @Test
    void testProjectionGroupDoesNotLoadUnusedColumn()
    {
        Expression sum = TILES.operator(ADD, A, B);
        PageProjectionGroup group = getOnlyElement(compileGroups(
                ImmutableList.of(new Coalesce(sum, X), TILES.cast(sum, BIGINT)),
                ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1, Symbol.from(X), 2))).get();
        Block noNulls = block(INTEGER, POSITIONS, NO_NULLS, position -> position);
        TestingSourcePage page = new TestingSourcePage(POSITIONS, noNulls, noNulls, null);
        assertThat(group.project(group.getInputChannels().getInputChannels(page), SelectedPositions.positionsRange(0, POSITIONS))).isPresent();
        assertThat(page.wasLoaded(2)).isFalse();
    }

    @Test
    void testRepeatedOperation()
    {
        Reference left = new Reference(createDecimalType(7, 2), "left");
        Reference right = new Reference(createDecimalType(7, 2), "right");
        // A wider type of the same scale adds no operation
        Expression sum = TILES.cast(TILES.operator(ADD, left, right), createDecimalType(9, 2));
        Expression square = TILES.operator(MULTIPLY, sum, sum);

        TileProgram program = compileProgram(square, ImmutableMap.of(Symbol.from(left), 0, Symbol.from(right), 1));
        assertThat(program.steps().size()).isEqualTo(2);
        TILES.assertEquivalent(square, decimalInput(left, position -> position % 7 == 3), decimalInput(right, position -> position % 11 == 5));
    }

    private static void assertGroupCalls(int expectedCalls, List<Expression> projections, Block... blocks)
    {
        Map<Symbol, Integer> layout = ImmutableMap.of(Symbol.from(A), 0, Symbol.from(B), 1, Symbol.from(X), 2);
        PageFunctionCompiler compiler = TEST_FUNCTIONS.getPageFunctionCompiler();
        PageProjectionGroup group = getOnlyElement(compiler.compileProjectionGroups(projections, layout, SQL_STANDARD)).get();
        SourcePage page = SourcePage.create(new Page(blocks));
        SelectedPositions positions = SelectedPositions.positionsRange(0, POSITIONS);

        COUNTED_CALLS.set(0);
        List<Block> results = group.project(group.getInputChannels().getInputChannels(page), positions).orElseThrow();
        assertThat(COUNTED_CALLS).hasValue(expectedCalls);
        for (int index = 0; index < projections.size(); index++) {
            PageProjection generated = compiler.compileProjection(projections.get(index), layout, SQL_STANDARD, Optional.empty(), false, false).get();
            assertBlockEquals(INTEGER, results.get(index), generated.project(SESSION, generated.getInputChannels().getInputChannels(page), positions));
        }
    }

    @Test
    void testProjectionGroupFailure()
    {
        Expression sum = TILES.operator(ADD, A, B);
        List<Input> inputs = ImmutableList.of(
                input(A, NO_NULLS, position -> position),
                input(B, NO_NULLS, position -> position),
                input(X, NO_NULLS, position -> switch (position) {
                    case 1400 -> Integer.MAX_VALUE - 2000;
                    case 2100 -> Integer.MAX_VALUE;
                    default -> 0;
                }));
        // The last projection fails for an earlier row than the projection between the members of the group
        List<Expression> projections = ImmutableList.of(
                TILES.cast(sum, BIGINT),
                TILES.operator(ADD, X, integer(1501)),
                TILES.operator(ADD, sum, X));
        assertThat(compileGroup(projections, inputs).getProjectionIndexes()).containsExactly(0, 2);

        Page page = new Page(inputs.stream().map(Input::block).toArray(Block[]::new));
        TrinoException expected = catchThrowableOfType(
                TrinoException.class,
                () -> process(createPageProcessor(projections, inputs, false, POSITIONS), page));
        assertThat(expected).isNotNull();
        assertTrinoExceptionThrownBy(() -> process(createPageProcessor(projections, inputs, true, POSITIONS), page))
                .hasErrorCode(expected::getErrorCode)
                .hasMessage(expected.getMessage());
    }

    @Test
    void testSeveralProjectionGroups()
    {
        List<Input> inputs = ImmutableList.of(
                input(A, position -> position % 7 == 3, position -> position),
                input(B, position -> position % 11 == 5, position -> -2L * position),
                input(X, position -> position % 13 == 7, position -> 3L * position));
        Expression sum = TILES.operator(ADD, A, B);
        Expression difference = TILES.operator(SUBTRACT, A, X);
        Expression nextSum = TILES.operator(ADD, sum, integer(1));
        assertGroups(
                ImmutableList.of(sum, difference, nextSum, TILES.operator(ADD, difference, integer(1))),
                ImmutableList.of(ImmutableList.of(0, 2), ImmutableList.of(1, 3)),
                inputs);

        // The projections after the largest group share their work in another one
        assertGroups(
                IntStream.range(0, MAX_PROJECTIONS + 2)
                        .mapToObj(addend -> TILES.operator(ADD, sum, integer(addend)))
                        .collect(toImmutableList()),
                ImmutableList.of(
                        IntStream.range(0, MAX_PROJECTIONS).boxed().collect(toImmutableList()),
                        ImmutableList.of(MAX_PROJECTIONS, MAX_PROJECTIONS + 1)),
                inputs);

        // Two equal projections are evaluated separately, and so are the others that share their work
        assertGroups(ImmutableList.of(sum, sum, nextSum), ImmutableList.of(), inputs);
    }

    private static void assertGroups(List<Expression> projections, List<List<Integer>> expectedGroups, List<Input> inputs)
    {
        assertThat(compileGroups(projections, layout(inputs)))
                .extracting(group -> group.get().getProjectionIndexes())
                .isEqualTo(expectedGroups);

        Page page = new Page(inputs.stream().map(Input::block).toArray(Block[]::new));
        for (int batchSize : new int[] {1, POSITIONS}) {
            List<Page> expected = process(createPageProcessor(projections, inputs, false, batchSize), page);
            List<Page> actual = process(createPageProcessor(projections, inputs, true, batchSize), page);
            assertThat(actual).hasSameSizeAs(expected);
            for (int index = 0; index < expected.size(); index++) {
                assertPageEquals(projections.stream().map(Expression::type).collect(toImmutableList()), actual.get(index), expected.get(index));
            }
        }
    }

    private static void assertGroup(List<Expression> projections, List<Integer> expectedGroup, List<Input> inputs)
    {
        assertGroups(projections, ImmutableList.of(expectedGroup), inputs);

        Page page = new Page(inputs.stream().map(Input::block).toArray(Block[]::new));
        // The processor evaluates the projections separately for some batches, and also if the group fails
        int[] everyThirdPosition = IntStream.range(0, POSITIONS).filter(position -> position % 3 == 0).toArray();
        List<SelectedPositions> selections = ImmutableList.<SelectedPositions>builder()
                .add(SelectedPositions.positionsRange(0, POSITIONS))
                .add(SelectedPositions.positionsList(everyThirdPosition, 0, everyThirdPosition.length))
                .addAll(IntStream.range(0, POSITIONS).mapToObj(position -> SelectedPositions.positionsRange(position, 1)).iterator())
                .build();
        PageProjectionGroup group = ((TileProjectionGroup) compileGroup(projections, inputs)).withAlwaysTryTiles();
        List<PageProjection> generated = expectedGroup.stream()
                .map(index -> FUNCTIONS.getPageFunctionCompiler().compileProjection(projections.get(index), layout(inputs), SQL_STANDARD, Optional.empty(), false, false).get())
                .collect(toImmutableList());
        for (SelectedPositions selection : selections) {
            List<Block> results = group.project(group.getInputChannels().getInputChannels(SourcePage.create(page)), selection).orElseThrow();
            for (int index = 0; index < results.size(); index++) {
                PageProjection projection = generated.get(index);
                assertBlockEquals(
                        projections.get(expectedGroup.get(index)).type(),
                        results.get(index),
                        projection.project(SESSION, projection.getInputChannels().getInputChannels(SourcePage.create(page)), selection));
            }
        }
    }

    private static TileProgram compileProgram(Expression expression, Map<Symbol, Integer> layout)
    {
        return compileTileProgram(
                expression,
                layout,
                new FunctionKernelCompiler(FUNCTIONS.getPlannerContext().getFunctionManager(), 0),
                cast -> FUNCTIONS.getMetadata().getCoercion(SQL_STANDARD, cast.expression().type(), cast.type())).orElseThrow();
    }

    private static List<Supplier<PageProjectionGroup>> compileGroups(List<Expression> projections, Map<Symbol, Integer> layout)
    {
        return FUNCTIONS.getPageFunctionCompiler().compileProjectionGroups(projections, layout, SQL_STANDARD);
    }

    private static PageProjectionGroup compileGroup(List<Expression> projections, List<Input> inputs)
    {
        return getOnlyElement(compileGroups(projections, layout(inputs))).get();
    }

    private static PageProcessor createPageProcessor(List<Expression> projections, List<Input> inputs, boolean vectorized, int batchSize)
    {
        return TEST_FUNCTIONS.getExpressionCompiler()
                .compilePageProcessor(SQL_STANDARD, true, true, true, vectorized, Optional.empty(), Optional.empty(), projections, layout(inputs), Optional.empty(), OptionalInt.of(batchSize))
                .apply(DynamicFilter.EMPTY);
    }

    private static List<Page> process(PageProcessor processor, Page page)
    {
        return Streams.stream(processor.process(SESSION, newSimpleAggregatedMemoryContext().newLocalMemoryContext("test"), SourcePage.create(page)))
                .flatMap(Optional::stream)
                .collect(toImmutableList());
    }

    private static Map<Symbol, Integer> layout(List<Input> inputs)
    {
        ImmutableMap.Builder<Symbol, Integer> layout = ImmutableMap.builder();
        for (int channel = 0; channel < inputs.size(); channel++) {
            layout.put(new Symbol(inputs.get(channel).type(), inputs.get(channel).name()), channel);
        }
        return layout.buildOrThrow();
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

    /// Asserts the result for the columns `a`, `b` and `x`, or the other columns of [#tileProjection]. The projection must load
    /// exactly the columns that are not null, and must not replay the page.
    private static void assertProjection(Expression expression, Block expected, Block... blocks)
    {
        PageProjection projection = tileProjection(expression, () -> {
            throw new AssertionError("Unexpected replay");
        });
        TestingSourcePage page = new TestingSourcePage(POSITIONS, blocks);
        Block actual = projection.project(SESSION, page, SelectedPositions.positionsRange(0, POSITIONS));
        assertBlockEquals(expression.type(), actual, expected);
        assertThat(actual.mayHaveNull()).isEqualTo(expected.mayHaveNull());
        for (int channel = 0; channel < blocks.length; channel++) {
            assertThat(page.wasLoaded(channel)).isEqualTo(blocks[channel] != null);
        }
    }

    private static PageProjection tileProjection(Expression expression, Supplier<PageProjection> generatedProjection)
    {
        return new TilePageProjection(expression, compileProgram(expression), new InputChannels(0, 1, 2), generatedProjection);
    }

    private static TileProgram compileProgram(Expression expression)
    {
        Map<Symbol, Integer> layout = ImmutableMap.of(
                Symbol.from(A), 0,
                Symbol.from(B), 1,
                Symbol.from(X), 2,
                Symbol.from(ITEM), 1,
                Symbol.from(P), 0,
                Symbol.from(Q), 1,
                Symbol.from(LEFT), 0,
                Symbol.from(RIGHT), 1,
                Symbol.from(WIDE), 0,
                Symbol.from(SMALL), 1);
        return compileProgram(expression, layout);
    }

    private static Expression not(Expression operand)
    {
        return TILES.function(NOT_FUNCTION_NAME, operand);
    }

    private static Expression caseWhen(Expression condition, Expression result, Expression defaultValue)
    {
        return new Case(ImmutableList.of(new WhenClause(condition, result)), defaultValue);
    }

    /// Tiles also return the correct result if they report a row that did not fail, because the generated projection then
    /// evaluates the page again. This fails instead of doing that.
    private static void assertEvaluatedInTiles(Expression expression, Input... inputs)
    {
        TILES.assertEquivalent(expression, inputs);

        ImmutableMap.Builder<Symbol, Integer> layout = ImmutableMap.builder();
        for (int channel = 0; channel < inputs.length; channel++) {
            layout.put(new Symbol(inputs[channel].type(), inputs[channel].name()), channel);
        }
        PageProjection projection = new TilePageProjection(
                expression,
                compileProgram(expression, layout.buildOrThrow()),
                new InputChannels(IntStream.range(0, inputs.length).toArray()),
                () -> {
                    throw new AssertionError("Unexpected replay: " + expression);
                })
                .withAlwaysTryTiles();
        SourcePage page = SourcePage.create(new Page(Stream.of(inputs).map(Input::block).toArray(Block[]::new)));
        int positionCount = page.getPositionCount();
        projection.project(SESSION, page, SelectedPositions.positionsRange(0, positionCount));
        int[] evenPositions = IntStream.range(0, positionCount).filter(position -> position % 2 == 0).toArray();
        projection.project(SESSION, page, SelectedPositions.positionsList(evenPositions, 0, evenPositions.length));
    }

    private static void assertAllPairs(Expression expression, Reference left, List<BigInteger> leftValues, Reference right, List<BigInteger> rightValues)
    {
        assertEvaluatedInTiles(
                expression,
                decimalInput(left, position -> position % 7 == 3, leftValues),
                decimalInput(right, position -> position % 11 == 5, position -> rightValues.get(position / leftValues.size() % rightValues.size())));
    }

    private static void assertCast(DecimalType source, DecimalType target)
    {
        Reference value = new Reference(source, "value");
        assertEvaluatedInTiles(TILES.cast(value, target), decimalInput(value, position -> position % 7 == 3, extremes(source)));
        if (source.getScale() > target.getScale()) {
            List<BigInteger> values = roundingValues(source.getPrecision(), source.getScale() - target.getScale());
            assertEvaluatedInTiles(TILES.cast(value, target), decimalInput(value, position -> position % 7 == 3, values));
        }
    }

    /// Asserts that this is the smallest magnitude for which the cast fails.
    private static void assertCastLimit(Type source, DecimalType target, BigInteger firstFailure)
    {
        Reference value = new Reference(source, "value");
        Expression cast = TILES.cast(value, target);
        assertEvaluatedInTiles(cast, decimalInput(value, position -> position % 7 == 3, positiveAndNegative(firstFailure.subtract(ONE))));
        for (BigInteger failure : positiveAndNegative(firstFailure)) {
            TILES.assertSameFailure(cast, decimalInput(value, NO_NULLS, position -> position == 2100 ? failure : ZERO));
        }
    }

    private static List<BigInteger> positiveAndNegative(BigInteger... values)
    {
        return Stream.of(values)
                .flatMap(value -> Stream.of(value, value.negate()))
                .collect(toImmutableList());
    }

    /// Values at the limit of the type, and values around the limits of signed and unsigned 64-bit numbers.
    private static List<BigInteger> extremes(DecimalType type)
    {
        BigInteger max = maxUnscaledValue(type);
        return positiveAndNegative(Stream.of(ZERO, ONE, TWO.pow(63).subtract(ONE), TWO.pow(63), TWO.pow(63).add(ONE), TWO.pow(64).subtract(ONE), TWO.pow(64), max)
                .filter(value -> value.compareTo(max) <= 0)
                .toArray(BigInteger[]::new));
    }

    /// Values just below, at, and just above half of the last digit that is left after the scale is reduced.
    private static List<BigInteger> roundingValues(int precision, int removedDigits)
    {
        return roundingValues(bigIntegerTenToNth(removedDigits), bigIntegerTenToNth(precision - removedDigits).subtract(ONE));
    }

    /// Values just below, at, and just above half of the divisor from a multiple of it.
    private static List<BigInteger> roundingValues(BigInteger divisor, BigInteger maxQuotient)
    {
        BigInteger half = divisor.shiftRight(1);
        // The largest low half carries into the high half when it is rounded up
        return positiveAndNegative(Stream.of(ZERO, ONE, TWO.pow(64).subtract(ONE), maxQuotient)
                .filter(quotient -> quotient.compareTo(maxQuotient) <= 0)
                .map(divisor::multiply)
                .flatMap(value -> Stream.of(ZERO, half.subtract(ONE), half, half.add(ONE), divisor.subtract(ONE)).map(value::add))
                .toArray(BigInteger[]::new));
    }

    private static BigInteger maxUnscaledValue(DecimalType type)
    {
        return bigIntegerTenToNth(type.getPrecision()).subtract(ONE);
    }

    private static Constant integer(int value)
    {
        return new Constant(INTEGER, (long) value);
    }

    private static Constant bigint(long value)
    {
        return new Constant(BIGINT, value);
    }

    private static Input input(Reference reference, IntPredicate isNull, IntToLongFunction value)
    {
        return new Input(reference.name(), reference.type(), block(reference.type(), POSITIONS, isNull, value));
    }

    /// The value is 0 for false, 1 for true, and 2 for null.
    private static Input booleanInput(Reference reference, IntToLongFunction value)
    {
        return input(reference, position -> value.applyAsLong(position) == 2, value);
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

    private static Block rowBlock(RowType type, IntPredicate isNull, Block... fields)
    {
        RowBlockBuilder builder = type.createBlockBuilder(null, POSITIONS);
        for (int position = 0; position < POSITIONS; position++) {
            if (isNull.test(position)) {
                builder.appendNull();
                continue;
            }
            int row = position;
            builder.buildEntry(fieldBuilders -> {
                for (int field = 0; field < fields.length; field++) {
                    fieldBuilders.get(field).append(fields[field].getUnderlyingValueBlock(), fields[field].getUnderlyingValuePosition(row));
                }
            });
        }
        return builder.build();
    }

    private static Input decimalInput(Reference reference, BigInteger value)
    {
        return decimalInput(reference, NO_NULLS, _ -> value);
    }

    private static Input decimalInput(Reference reference, IntPredicate isNull, List<BigInteger> values)
    {
        return decimalInput(reference, isNull, position -> values.get(position % values.size()));
    }

    /// The number of bits varies, so values of every size are equally likely.
    private static Input randomInput(Reference reference, Random random, int maxBits)
    {
        return decimalInput(reference, NO_NULLS, _ -> {
            BigInteger magnitude = new BigInteger(random.nextInt(maxBits + 1), random);
            return random.nextBoolean() ? magnitude : magnitude.negate();
        });
    }

    /// @param value the unscaled value of a short or long decimal, or a `bigint`
    private static Input decimalInput(Reference reference, IntPredicate isNull, IntFunction<BigInteger> value)
    {
        Type type = reference.type();
        if (type.getJavaType() == long.class) {
            return input(reference, isNull, position -> value.apply(position).longValueExact());
        }
        BlockBuilder builder = type.createBlockBuilder(null, POSITIONS);
        for (int position = 0; position < POSITIONS; position++) {
            if (isNull.test(position)) {
                builder.appendNull();
            }
            else {
                type.writeObject(builder, Int128.valueOf(value.apply(position)));
            }
        }
        return new Input(reference.name(), type, builder.build());
    }

    /// The value of a double is its bits, as for a real.
    private static Block block(Type type, int positionCount, IntPredicate isNull, IntToLongFunction value)
    {
        BlockBuilder builder = type.createBlockBuilder(null, positionCount);
        for (int position = 0; position < positionCount; position++) {
            if (isNull.test(position)) {
                builder.appendNull();
            }
            else if (type.equals(BOOLEAN)) {
                BOOLEAN.writeBoolean(builder, value.applyAsLong(position) == 1);
            }
            else if (type.equals(DOUBLE)) {
                type.writeDouble(builder, longBitsToDouble(value.applyAsLong(position)));
            }
            else {
                type.writeLong(builder, value.applyAsLong(position));
            }
        }
        return builder.build();
    }
}
