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
package io.trino.sql.gen.columnar;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import java.util.function.Supplier;
import java.util.stream.IntStream;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DateType.DATE;
import static io.trino.spi.type.DecimalType.createDecimalType;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.SmallintType.SMALLINT;
import static io.trino.spi.type.TimestampType.TIMESTAMP_MICROS;
import static io.trino.spi.type.TinyintType.TINYINT;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.testing.TestingConnectorSession.SESSION;
import static java.lang.Double.doubleToLongBits;
import static java.lang.Float.floatToRawIntBits;
import static java.lang.Float.intBitsToFloat;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRangeColumnarFilters
{
    private static final String COLUMN = "$col_0";
    private static final int POSITIONS = 150;
    private static final List<ComparisonOperator> OPERATORS = ImmutableList.of(EQUAL, NOT_EQUAL, LESS_THAN, LESS_THAN_OR_EQUAL, GREATER_THAN, GREATER_THAN_OR_EQUAL);
    private static final ColumnarFilterCompiler COMPILER = new TestingFunctionResolution().getColumnarFilterCompiler();

    private final Random random = new Random(42);

    @Test
    public void testIntegerTypes()
    {
        testType(BIGINT, longValues(Long.MIN_VALUE, Long.MAX_VALUE));
        testType(INTEGER, longValues(Integer.MIN_VALUE, Integer.MAX_VALUE));
        testType(DATE, longValues(Integer.MIN_VALUE, Integer.MAX_VALUE));
        testType(SMALLINT, longValues(Short.MIN_VALUE, Short.MAX_VALUE));
        testType(TINYINT, longValues(Byte.MIN_VALUE, Byte.MAX_VALUE));
        testType(createDecimalType(10, 2), longValues(-9_999_999_999L, 9_999_999_999L));
        testType(TIMESTAMP_MICROS, longValues(Long.MIN_VALUE, Long.MAX_VALUE));
    }

    @Test
    public void testDouble()
    {
        double[] doubles = {Double.NEGATIVE_INFINITY, -Double.MAX_VALUE, -1.5, -0.0, 0.0, Double.MIN_VALUE, 1.5, 3.0, Double.MAX_VALUE, Double.POSITIVE_INFINITY, Double.NaN};
        testType(DOUBLE, Arrays.stream(doubles).boxed().map(Object.class::cast).toList());
    }

    @Test
    public void testReal()
    {
        float[] floats = {Float.NEGATIVE_INFINITY, -Float.MAX_VALUE, -1.5f, -0.0f, 0.0f, Float.MIN_VALUE, 1.5f, 3.0f, Float.MAX_VALUE, Float.POSITIVE_INFINITY, Float.NaN};
        List<Object> values = new ArrayList<>();
        for (float value : floats) {
            values.add((long) floatToRawIntBits(value));
        }
        testType(REAL, values);
    }

    @Test
    public void testUnsupported()
    {
        Reference bigint = new Reference(BIGINT, COLUMN);
        // column compared with another column
        assertThat(RangeColumnarFilters.getRangeReference(ImmutableList.of(comparison(LESS_THAN, bigint, new Reference(BIGINT, "$col_1"))))).isEmpty();
        // two different columns
        assertThat(RangeColumnarFilters.getRangeReference(ImmutableList.of(
                comparison(LESS_THAN, bigint, new Constant(BIGINT, 1L)),
                comparison(LESS_THAN, new Reference(BIGINT, "$col_1"), new Constant(BIGINT, 1L))))).isEmpty();
        // <> is not combined with other comparisons
        assertThat(RangeColumnarFilters.getRangeReference(ImmutableList.of(
                comparison(LESS_THAN, bigint, new Constant(BIGINT, 5L)),
                comparison(NOT_EQUAL, bigint, new Constant(BIGINT, 1L))))).isEmpty();
        // types without a raw fixed-width representation
        assertThat(RangeColumnarFilters.getRangeReference(ImmutableList.of(
                comparison(LESS_THAN, new Reference(VARCHAR, COLUMN), new Constant(VARCHAR, utf8Slice("a")))))).isEmpty();
        assertThat(RangeColumnarFilters.getRangeReference(ImmutableList.of(
                comparison(LESS_THAN, new Reference(createDecimalType(20), COLUMN), new Constant(createDecimalType(20), Int128.valueOf(1)))))).isEmpty();
        // the BETWEEN of a column is one filter
        assertThat(RangeColumnarFilters.getRangeReference(ImmutableList.of(
                comparison(LESS_THAN_OR_EQUAL, new Constant(BIGINT, 1L), bigint),
                comparison(LESS_THAN_OR_EQUAL, bigint, new Constant(BIGINT, 5L))))).contains(bigint);
    }

    private static List<Object> longValues(long min, long max)
    {
        return ImmutableList.of(min, min + 1, -2L, -1L, 0L, 1L, 2L, 7L, max - 1, max);
    }

    private void testType(Type type, List<Object> domain)
    {
        List<Block> blocks = new ArrayList<>();
        for (NullMode nullMode : NullMode.values()) {
            blocks.add(createBlock(type, domain, nullMode));
        }
        Reference reference = new Reference(type, COLUMN);
        for (Object constantValue : domain) {
            Constant constant = new Constant(type, constantValue);
            for (ComparisonOperator operator : OPERATORS) {
                verify(type, blocks, ImmutableList.of(comparison(operator, reference, constant)), ImmutableList.of(new Term(operator, constantValue)));
                verify(type, blocks, ImmutableList.of(comparison(operator, constant, reference)), ImmutableList.of(new Term(operator.flip(), constantValue)));
            }
            for (Object otherValue : domain) {
                Constant other = new Constant(type, otherValue);
                verify(type,
                        blocks,
                        ImmutableList.of(comparison(LESS_THAN_OR_EQUAL, constant, reference), comparison(LESS_THAN_OR_EQUAL, reference, other)),
                        ImmutableList.of(new Term(GREATER_THAN_OR_EQUAL, constantValue), new Term(LESS_THAN_OR_EQUAL, otherValue)));
                verify(type,
                        blocks,
                        ImmutableList.of(comparison(GREATER_THAN, reference, constant), comparison(LESS_THAN, reference, other)),
                        ImmutableList.of(new Term(GREATER_THAN, constantValue), new Term(LESS_THAN, otherValue)));
                verify(type,
                        blocks,
                        ImmutableList.of(comparison(EQUAL, reference, constant), comparison(GREATER_THAN_OR_EQUAL, reference, other)),
                        ImmutableList.of(new Term(EQUAL, constantValue), new Term(GREATER_THAN_OR_EQUAL, otherValue)));
            }
        }
    }

    private void verify(Type type, List<Block> blocks, List<Expression> conjuncts, List<Term> terms)
    {
        ImmutableMap<Symbol, Integer> layout = ImmutableMap.of(new Symbol(type, COLUMN), 0);
        Supplier<ColumnarFilter> supplier = conjuncts.size() == 1
                ? COMPILER.generateFilter(getCharVarcharCoercion(TEST_SESSION), conjuncts.getFirst(), layout).orElseThrow()
                : COMPILER.generateRangeFilter(conjuncts, layout).orElseThrow();
        ColumnarFilter filter = supplier.get();
        // a hand-written filter, not a generated class
        assertThat(filter.getClass().isHidden()).isFalse();

        for (Block block : blocks) {
            int positionCount = block.getPositionCount();
            // full block and a range within it
            assertRange(filter, block, terms, type, 0, positionCount);
            assertRange(filter, block, terms, type, 3, positionCount - 10);
            // every third position, from an offset into the positions list
            int[] activePositions = IntStream.range(0, positionCount).filter(position -> position % 3 != 1).toArray();
            assertList(filter, block, terms, type, activePositions, 2, activePositions.length - 2);

            // a region with an offset in the raw arrays, not aligned with the validity words
            Block region = block.getRegion(5, positionCount - 12);
            assertRange(filter, region, terms, type, 0, region.getPositionCount());
            assertRange(filter, region, terms, type, 1, region.getPositionCount() - 1);

            // dictionary and RLE inputs, through the dictionary aware wrapper
            ColumnarFilter dictionaryAwareFilter = new DictionaryAwareColumnarFilter(supplier.get());
            int[] ids = new int[positionCount];
            for (int index = 0; index < positionCount; index++) {
                ids[index] = random.nextInt(positionCount);
            }
            Block dictionaryBlock = DictionaryBlock.create(positionCount, block, ids);
            assertRange(dictionaryAwareFilter, dictionaryBlock, terms, type, 0, positionCount);
            assertList(dictionaryAwareFilter, dictionaryBlock, terms, type, activePositions, 0, activePositions.length);
            for (int position : new int[] {0, 1, positionCount - 1}) {
                Block rleBlock = RunLengthEncodedBlock.create(block.getSingleValueBlock(position), 20);
                assertRange(new DictionaryAwareColumnarFilter(supplier.get()), rleBlock, terms, type, 0, 20);
            }
        }
    }

    private static void assertRange(ColumnarFilter filter, Block block, List<Term> terms, Type type, int offset, int size)
    {
        int[] outputPositions = new int[block.getPositionCount()];
        int count = filter.filterPositionsRange(SESSION, outputPositions, offset, size, SourcePage.create(new Page(block)));
        int[] expected = IntStream.range(offset, offset + size)
                .filter(position -> matches(type, block, position, terms))
                .toArray();
        assertThat(Arrays.copyOf(outputPositions, count))
                .describedAs("%s on %s, range %s+%s", terms, block, offset, size)
                .isEqualTo(expected);
    }

    private static void assertList(ColumnarFilter filter, Block block, List<Term> terms, Type type, int[] activePositions, int offset, int size)
    {
        int[] outputPositions = new int[block.getPositionCount()];
        int count = filter.filterPositionsList(SESSION, outputPositions, activePositions, offset, size, SourcePage.create(new Page(block)));
        int[] expected = Arrays.stream(activePositions, offset, offset + size)
                .filter(position -> matches(type, block, position, terms))
                .toArray();
        assertThat(Arrays.copyOf(outputPositions, count))
                .describedAs("%s on %s, list", terms, block)
                .isEqualTo(expected);
    }

    private static boolean matches(Type type, Block block, int position, List<Term> terms)
    {
        if (block.isNull(position)) {
            return false;
        }
        for (Term term : terms) {
            boolean matches;
            if (type.equals(DOUBLE) || type.equals(REAL)) {
                double value = type.equals(DOUBLE) ? type.getDouble(block, position) : intBitsToFloat((int) type.getLong(block, position));
                double constant = type.equals(DOUBLE) ? (double) term.value() : intBitsToFloat((int) (long) term.value());
                matches = switch (term.operator()) {
                    case EQUAL -> value == constant;
                    case NOT_EQUAL -> !(value == constant);
                    case LESS_THAN -> value < constant;
                    case LESS_THAN_OR_EQUAL -> value <= constant;
                    case GREATER_THAN -> value > constant;
                    case GREATER_THAN_OR_EQUAL -> value >= constant;
                    default -> throw new IllegalArgumentException();
                };
            }
            else {
                long value = type.getLong(block, position);
                long constant = (long) term.value();
                matches = switch (term.operator()) {
                    case EQUAL -> value == constant;
                    case NOT_EQUAL -> value != constant;
                    case LESS_THAN -> value < constant;
                    case LESS_THAN_OR_EQUAL -> value <= constant;
                    case GREATER_THAN -> value > constant;
                    case GREATER_THAN_OR_EQUAL -> value >= constant;
                    default -> throw new IllegalArgumentException();
                };
            }
            if (!matches) {
                return false;
            }
        }
        return true;
    }

    private ValueBlock createBlock(Type type, List<Object> domain, NullMode nullMode)
    {
        Optional<long[]> validity = Optional.empty();
        if (nullMode != NullMode.NO_VALIDITY) {
            long[] words = new long[wordsForBits(POSITIONS)];
            for (int position = 0; position < POSITIONS; position++) {
                if (nullMode == NullMode.ALL_VALID || random.nextInt(4) != 0) {
                    set(words, 0, position);
                }
            }
            validity = Optional.of(words);
        }
        // null positions keep a value from the domain, which must not be selected
        Object[] values = new Object[POSITIONS];
        for (int position = 0; position < POSITIONS; position++) {
            values[position] = domain.get(random.nextInt(domain.size()));
        }
        if (type.equals(DOUBLE)) {
            long[] raw = new long[POSITIONS];
            for (int position = 0; position < POSITIONS; position++) {
                raw[position] = doubleToLongBits((double) values[position]);
            }
            return new LongArrayBlock(POSITIONS, validity, raw);
        }
        Class<?> valueClass = type.equals(TINYINT) ? byte.class
                : type.equals(SMALLINT) ? short.class
                  : type.equals(INTEGER) || type.equals(DATE) || type.equals(REAL) ? int.class
                    : long.class;
        if (valueClass == byte.class) {
            byte[] raw = new byte[POSITIONS];
            for (int position = 0; position < POSITIONS; position++) {
                raw[position] = (byte) (long) values[position];
            }
            return new ByteArrayBlock(POSITIONS, validity, raw);
        }
        if (valueClass == short.class) {
            short[] raw = new short[POSITIONS];
            for (int position = 0; position < POSITIONS; position++) {
                raw[position] = (short) (long) values[position];
            }
            return new ShortArrayBlock(POSITIONS, validity, raw);
        }
        if (valueClass == int.class) {
            int[] raw = new int[POSITIONS];
            for (int position = 0; position < POSITIONS; position++) {
                raw[position] = (int) (long) values[position];
            }
            return new IntArrayBlock(POSITIONS, validity, raw);
        }
        long[] raw = new long[POSITIONS];
        for (int position = 0; position < POSITIONS; position++) {
            raw[position] = (long) values[position];
        }
        return new LongArrayBlock(POSITIONS, validity, raw);
    }

    private enum NullMode
    {
        NO_VALIDITY,
        ALL_VALID,
        RANDOM_NULLS,
    }

    private record Term(ComparisonOperator operator, Object value)
    {
        @Override
        public String toString()
        {
            return operator.getValue() + " " + value;
        }
    }
}
