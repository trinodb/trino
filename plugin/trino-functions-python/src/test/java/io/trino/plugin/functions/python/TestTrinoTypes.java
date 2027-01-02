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
package io.trino.plugin.functions.python;

import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeOperators;
import io.trino.type.IntervalYearMonthType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Objects;
import java.util.stream.Stream;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createEmptyLongsBlock;
import static io.trino.block.BlockAssertions.createLongSequenceBlock;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRowBlock;
import static io.trino.plugin.functions.python.TrinoTypes.binaryToJava;
import static io.trino.plugin.functions.python.TrinoTypes.javaToBinary;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.block.MapHashTables.HashBuildMode.DUPLICATE_NOT_CHECKED;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static java.lang.Math.toIntExact;
import static org.assertj.core.api.Assertions.assertThat;

class TestTrinoTypes
{
    @Test
    void testArrayOfRowsResult()
    {
        RowType row = RowType.anonymousRow(BIGINT, VARCHAR, new ArrayType(BIGINT));
        ArrayType array = new ArrayType(row);
        Block rows = createRowBlock(
                row.getFieldTypes(),
                new Object[] {11L, "first", createLongsBlock(1L, null, 3L)},
                null,
                new Object[] {null, null, null},
                new Object[] {42L, null, createEmptyLongsBlock()},
                new Object[] {null, "last", null});

        RowType resultType = RowType.anonymousRow(array, BIGINT);
        SliceInput input = javaToBinary(resultType.getFieldTypes(), new Object[] {rows, 99L}).getInput();
        SqlRow result = (SqlRow) binaryToJava(resultType, input);
        assertBlockEquals(row, array.getObject(result.getRawFieldBlock(0), result.getRawIndex()), rows);
        assertThat(BIGINT.getLong(result.getRawFieldBlock(1), result.getRawIndex())).isEqualTo(99);
        assertThat(input.available()).isZero();
    }

    @Test
    void testNullRowsInCollections()
    {
        Object[][] mixed = new Object[70][];
        mixed[2] = new Object[] {null, "first"};
        mixed[3] = new Object[] {null, null};
        mixed[65] = new Object[] {42L, "last"};
        assertRowsInCollections(mixed);

        assertRowsInCollections(new Object[0][]);
        assertRowsInCollections(new Object[][] {{1L, "a"}, {2L, "b"}, {3L, "c"}});
        assertRowsInCollections(new Object[2][]);
    }

    private static void assertRowsInCollections(Object[][] values)
    {
        RowType row = RowType.anonymousRow(BIGINT, VARCHAR);
        ArrayType array = new ArrayType(row);
        MapType map = new MapType(BIGINT, row, new TypeOperators());
        Block rows = createRowBlock(row.getFieldTypes(), values);
        Block keys = createLongSequenceBlock(10, 10 + values.length);
        SqlMap expected = new SqlMap(map, DUPLICATE_NOT_CHECKED, keys, rows);

        RowType enclosing = RowType.anonymousRow(map, array, BIGINT);
        Slice encoded = javaToBinary(enclosing.getFieldTypes(), new Object[] {expected, rows, 99L});

        SliceInput input = encoded.getInput();
        assertThat(input.readBoolean()).isTrue(); // enclosing row
        SqlMap actualMap = (SqlMap) binaryToJava(map, input);
        Block actualArray = (Block) binaryToJava(array, input);
        assertMap(row, actualMap, keys, rows);
        assertBlockEquals(row, actualArray, rows);
        if (values.length > 0 && Stream.of(values).allMatch(Objects::isNull)) {
            assertThat(actualMap.getRawValueBlock()).isInstanceOf(RunLengthEncodedBlock.class);
            assertThat(actualArray).isInstanceOf(RunLengthEncodedBlock.class);
        }
        assertThat(binaryToJava(BIGINT, input)).isEqualTo(99L);
        assertThat(input.available()).isZero();

        // Inside the row, the collections are appended to their parent's builders
        input = encoded.getInput();
        SqlRow result = (SqlRow) binaryToJava(enclosing, input);
        int index = result.getRawIndex();
        assertMap(row, map.getObject(result.getRawFieldBlock(0), index), keys, rows);
        assertBlockEquals(row, array.getObject(result.getRawFieldBlock(1), index), rows);
        assertThat(BIGINT.getLong(result.getRawFieldBlock(2), index)).isEqualTo(99);
        assertThat(input.available()).isZero();
    }

    private static void assertMap(RowType valueType, SqlMap actual, Block keys, Block values)
    {
        int offset = actual.getRawOffset();
        assertBlockEquals(BIGINT, actual.getRawKeyBlock().getRegion(offset, actual.getSize()), keys);
        assertBlockEquals(valueType, actual.getRawValueBlock().getRegion(offset, actual.getSize()), values);
    }

    @Test
    void testNullKeyInRowMap()
    {
        MapType mapType = new MapType(BIGINT, RowType.anonymousRow(BIGINT), new TypeOperators());
        DynamicSliceOutput output = new DynamicSliceOutput(8);
        output.appendByte(1).appendInt(1);
        output.appendByte(0).appendByte(0);
        assertTrinoExceptionThrownBy(() -> binaryToJava(mapType, output.slice().getInput()))
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("map key cannot be null");
    }

    @Test
    void testInvalidMapValueBeforeNullKey()
    {
        SliceInput input = mapWithNullKey(Long.MAX_VALUE / 1000 + 1, 0);
        assertTrinoExceptionThrownBy(() -> binaryToJava(arrayOfRowsWithMap(), input))
                .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                .hasMessage("Python function returned an interval outside the supported range");
        assertThat(input.available()).isEqualTo(1 + Long.BYTES);
    }

    @Test
    void testNullMapKeyBeforeInvalidFollowingField()
    {
        SliceInput input = mapWithNullKey(0, Long.MAX_VALUE / 1000 + 1);
        assertTrinoExceptionThrownBy(() -> binaryToJava(arrayOfRowsWithMap(), input))
                .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                .hasMessage("map key cannot be null");
        assertThat(input.available()).isEqualTo(1 + Long.BYTES);
    }

    @Test
    void testIntervalResultRange()
    {
        for (long millis : new long[] {86_400_000, -86_400_000, Long.MAX_VALUE / 1000, Long.MIN_VALUE / 1000}) {
            assertThat(binaryToJava(INTERVAL_DAY_TIME, intervalResult(INTERVAL_DAY_TIME, millis))).isEqualTo(millis * 1000);
        }
        for (Type type : nestedTypes(INTERVAL_DAY_TIME)) {
            for (long millis : new long[] {Long.MAX_VALUE / 1000 + 1, Long.MIN_VALUE / 1000 - 1, 9_223_372_108_800_000L, -9_223_372_108_800_000L}) {
                assertTrinoExceptionThrownBy(() -> binaryToJava(type, intervalResult(type, millis)))
                        .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                        .hasMessage("Python function returned an interval outside the supported range");
            }
        }
    }

    @Test
    void testIntervalResultNormalization()
    {
        for (Object[] example : new Object[][] {
                {"interval day(2)", 86_399_999L, 0L},
                {"interval day(2)", -86_399_999L, 0L},
                {"interval day(2)", 86_400_001L, 86_400_000_000L},
                {"interval day(2)", -86_400_001L, -86_400_000_000L},
                {"interval second(2,0)", 499L, 0L},
                {"interval second(2,0)", 500L, 1_000_000L},
                {"interval second(2,0)", -500L, 0L},
                {"interval second(2,0)", -501L, -1_000_000L},
                {"interval second(2,1)", 150L, 200_000L},
                {"interval second(2,1)", -150L, -100_000L},
                {"interval second(2,2)", 125L, 130_000L},
                {"interval second(2,2)", -125L, -120_000L},
                {"interval second(2,6)", 500L, 500_000L},
                {"interval year(2)", 13L, 12L},
                {"interval year(2)", -13L, -12L},
                {"interval month(2)", 99L, 99L},
        }) {
            Type intervalType = TESTING_TYPE_MANAGER.fromSqlType((String) example[0]);
            for (Type type : nestedTypes(intervalType)) {
                Object result = binaryToJava(type, intervalResult(type, (long) example[1]));
                assertThat(intervalValue(type, result)).isEqualTo(example[2]);
            }
        }
    }

    @Test
    void testIntervalResultLeadingPrecision()
    {
        for (Object[] example : new Object[][] {
                {"interval second(2,6)", 100_000L},
                {"interval second(2,6)", -100_000L},
                {"interval second(2,0)", 99_500L},
                {"interval second(2,0)", -99_501L},
                {"interval second(13,0)", Long.MAX_VALUE / 1000},
                {"interval second(13,0)", Long.MIN_VALUE / 1000},
                {"interval day(2)", 8_640_000_000L},
                {"interval year(2)", 1200L},
                {"interval year(2)", -1200L},
                {"interval month(2)", 100L},
                {"interval month(2)", -100L},
        }) {
            Type intervalType = TESTING_TYPE_MANAGER.fromSqlType((String) example[0]);
            for (Type type : nestedTypes(intervalType)) {
                assertTrinoExceptionThrownBy(() -> binaryToJava(type, intervalResult(type, (long) example[1])))
                        .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                        .hasMessage("Function result cannot be converted to " + intervalType.getDisplayName());
            }
        }
    }

    private static List<Type> nestedTypes(Type type)
    {
        return List.of(
                type,
                new ArrayType(type),
                RowType.anonymous(List.of(type)),
                new MapType(BIGINT, type, new TypeOperators()),
                new MapType(type, BIGINT, new TypeOperators()));
    }

    private static Object intervalValue(Type type, Object value)
    {
        return switch (type) {
            case ArrayType array -> readNativeValue(array.getElementType(), (Block) value, 0);
            case RowType row -> {
                SqlRow sqlRow = (SqlRow) value;
                yield readNativeValue(row.getFields().getFirst().getType(), sqlRow.getRawFieldBlock(0), sqlRow.getRawIndex());
            }
            case MapType map -> {
                SqlMap sqlMap = (SqlMap) value;
                yield map.getKeyType().equals(BIGINT)
                        ? readNativeValue(map.getValueType(), sqlMap.getUnderlyingValueBlock(), sqlMap.getUnderlyingValuePosition(0))
                        : readNativeValue(map.getKeyType(), sqlMap.getUnderlyingKeyBlock(), sqlMap.getUnderlyingKeyPosition(0));
            }
            default -> value;
        };
    }

    private static SliceInput intervalResult(Type type, long value)
    {
        DynamicSliceOutput output = new DynamicSliceOutput(32);
        writeIntervalResult(type, value, output);
        return output.slice().getInput();
    }

    private static void writeIntervalResult(Type type, long value, DynamicSliceOutput output)
    {
        output.writeBoolean(true);
        switch (type) {
            case ArrayType array -> {
                output.writeInt(1);
                writeIntervalResult(array.getElementType(), value, output);
            }
            case RowType row -> writeIntervalResult(row.getFields().getFirst().getType(), value, output);
            case MapType map -> {
                output.writeInt(1);
                writeIntervalResult(map.getKeyType(), value, output);
                writeIntervalResult(map.getValueType(), value, output);
            }
            case IntervalYearMonthType _ -> output.writeInt(toIntExact(value));
            default -> output.writeLong(type.equals(BIGINT) ? 1 : value);
        }
    }

    private static ArrayType arrayOfRowsWithMap()
    {
        MapType attributes = new MapType(BIGINT, RowType.anonymousRow(INTERVAL_DAY_TIME), new TypeOperators());
        return new ArrayType(RowType.anonymousRow(attributes, INTERVAL_DAY_TIME));
    }

    // [({None: (0,), 1: (lastValueMillis,)}, followingFieldMillis)]
    private static SliceInput mapWithNullKey(long lastValueMillis, long followingFieldMillis)
    {
        DynamicSliceOutput output = new DynamicSliceOutput(64);
        output.writeBoolean(true);
        output.writeInt(1);
        output.writeBoolean(true);
        output.writeBoolean(true);
        output.writeInt(2);
        output.writeBoolean(false);
        output.writeBoolean(true);
        writeIntervalResult(INTERVAL_DAY_TIME, 0, output);
        writeIntervalResult(BIGINT, 1, output);
        output.writeBoolean(true);
        writeIntervalResult(INTERVAL_DAY_TIME, lastValueMillis, output);
        writeIntervalResult(INTERVAL_DAY_TIME, followingFieldMillis, output);
        return output.slice().getInput();
    }
}
