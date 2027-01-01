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
import io.airlift.slice.SliceInput;
import io.trino.spi.block.Block;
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
import java.util.Map;

import static io.trino.block.BlockAssertions.assertBlockEquals;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createRowBlock;
import static io.trino.plugin.functions.python.TrinoTypes.binaryToJava;
import static io.trino.plugin.functions.python.TrinoTypes.javaToBinary;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.testing.assertions.TrinoExceptionAssert.assertTrinoExceptionThrownBy;
import static io.trino.type.InternalTypeManager.TESTING_TYPE_MANAGER;
import static io.trino.type.IntervalDayTimeType.INTERVAL_DAY_TIME;
import static java.lang.Math.toIntExact;
import static java.util.Arrays.asList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
                new Object[] {42L, null, createLongsBlock(List.of())},
                new Object[] {null, "last", null});

        RowType resultType = RowType.anonymousRow(array, BIGINT);
        SliceInput input = javaToBinary(resultType.getFieldTypes(), new Object[] {rows, 99L}).getInput();
        SqlRow result = (SqlRow) binaryToJava(resultType, input);
        assertBlockEquals(row, array.getObject(result.getRawFieldBlock(0), result.getRawIndex()), rows);
        assertThat(BIGINT.getLong(result.getRawFieldBlock(1), result.getRawIndex())).isEqualTo(99);
        assertThat(input.available()).isZero();
    }

    @Test
    void testMapFieldsInArrayOfRows()
    {
        MapType attributes = new MapType(BIGINT, RowType.anonymousRow(BIGINT), new TypeOperators());
        RowType account = RowType.anonymousRow(BIGINT, attributes, BIGINT);
        DynamicSliceOutput output = new DynamicSliceOutput(128);
        output.appendByte(1).appendInt(5); // five rows of (id, attributes, tag)
        output.appendByte(1).appendByte(1).appendLong(7).appendByte(1).appendInt(0).appendByte(1).appendLong(11);
        output.appendByte(0); // null row
        output.appendByte(1).appendByte(0).appendByte(0).appendByte(1).appendLong(12);
        output.appendByte(1).appendByte(1).appendLong(8).appendByte(1).appendInt(1);
        output.appendByte(1).appendLong(5).appendByte(1).appendByte(1).appendLong(13);
        output.appendByte(1).appendLong(14);
        output.appendByte(1).appendByte(1).appendLong(-1).appendByte(1).appendInt(0).appendByte(0);

        SliceInput input = output.slice().getInput();
        Block result = (Block) binaryToJava(new ArrayType(account), input);
        assertThat(result.getPositionCount()).isEqualTo(5);
        assertThat(account.getObjectValue(result, 0)).isEqualTo(List.of(7L, Map.of(), 11L));
        assertThat(result.isNull(1)).isTrue();
        assertThat(account.getObjectValue(result, 2)).isEqualTo(asList(null, null, 12L));
        assertThat(account.getObjectValue(result, 3)).isEqualTo(List.of(8L, Map.of(5L, List.of(13L)), 14L));
        assertThat(account.getObjectValue(result, 4)).isEqualTo(asList(-1L, Map.of(), null));
        assertThat(input.available()).isZero();
    }

    @Test
    void testMapFieldErrorOrder()
    {
        MapType attributes = new MapType(BIGINT, RowType.anonymousRow(INTERVAL_DAY_TIME), new TypeOperators());
        ArrayType accounts = new ArrayType(RowType.anonymousRow(attributes, INTERVAL_DAY_TIME));
        for (boolean invalidValue : List.of(false, true)) {
            DynamicSliceOutput output = new DynamicSliceOutput(64);
            output.appendByte(1).appendInt(1); // one row
            output.appendByte(1).appendByte(1).appendInt(1); // one map entry
            output.appendByte(0); // null key
            output.appendByte(1).appendByte(1).appendLong(invalidValue ? Long.MAX_VALUE : 0);
            output.appendByte(1).appendLong(Long.MAX_VALUE); // invalid field after the map

            SliceInput input = output.slice().getInput();
            if (invalidValue) {
                assertTrinoExceptionThrownBy(() -> binaryToJava(accounts, input))
                        .hasErrorCode(FUNCTION_IMPLEMENTATION_ERROR)
                        .hasMessage("Python function returned an interval outside the supported range");
            }
            else {
                assertTrinoExceptionThrownBy(() -> binaryToJava(accounts, input))
                        .hasErrorCode(INVALID_FUNCTION_ARGUMENT)
                        .hasMessage("map key cannot be null");
            }
            assertThat(input.available()).isEqualTo(1 + Long.BYTES);
        }
    }

    @Test
    void testNestedCollectionsInArrayRows()
    {
        RowType event = RowType.anonymousRow(BIGINT);
        for (Type items : List.of(new ArrayType(event), new MapType(BIGINT, event, new TypeOperators()))) {
            boolean map = items instanceof MapType;
            RowType account = RowType.anonymousRow(BIGINT, RowType.anonymousRow(BIGINT, items));
            try (PythonEngine engine = new PythonEngine(
                    """
                    def accounts():
                        return [(1, (100, %s)), None, (2, None), (3, (300, None)), (4, (400, %s))]
                    """.formatted(map ? "{}" : "[]", map ? "{5: (6,)}" : "[(6,)]"))) {
                engine.setup(new ArrayType(account), List.of(), "accounts");
                Block rows = (Block) engine.execute(new Object[0]);
                assertThat(rows.getPositionCount()).isEqualTo(5);
                assertThat(account.getObjectValue(rows, 0)).isEqualTo(List.of(1L, List.of(100L, map ? Map.of() : List.of())));
                assertThat(rows.isNull(1)).isTrue();
                assertThat(account.getObjectValue(rows, 2)).isEqualTo(asList(2L, null));
                assertThat(account.getObjectValue(rows, 3)).isEqualTo(List.of(3L, asList(300L, null)));
                Object expected = map ? Map.of(5L, List.of(6L)) : List.of(List.of(6L));
                assertThat(account.getObjectValue(rows, 4)).isEqualTo(List.of(4L, List.of(400L, expected)));
            }
        }
    }

    @Test
    void testTruncatedNestedCollectionAfterEmptyEntry()
    {
        RowType event = RowType.anonymousRow(BIGINT);
        for (Type items : List.of(new ArrayType(event), new MapType(BIGINT, event, new TypeOperators()))) {
            ArrayType accounts = new ArrayType(RowType.anonymousRow(BIGINT, RowType.anonymousRow(BIGINT, items)));
            DynamicSliceOutput output = new DynamicSliceOutput(96);
            output.appendByte(1).appendInt(2);
            for (int i = 0; i < 2; i++) {
                output.appendByte(1).appendByte(1).appendLong(i);
                output.appendByte(1).appendByte(1).appendLong(100).appendByte(1).appendInt(i);
            }
            if (items instanceof MapType) {
                output.appendByte(1).appendLong(5);
            }
            // Only four bytes of the event's BIGINT are available.
            output.appendByte(1).appendByte(1).appendInt(6);

            SliceInput input = output.slice().getInput();
            assertThatThrownBy(() -> binaryToJava(accounts, input)).isInstanceOf(IndexOutOfBoundsException.class);
            assertThat(input.available()).isEqualTo(Integer.BYTES);
        }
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
}
