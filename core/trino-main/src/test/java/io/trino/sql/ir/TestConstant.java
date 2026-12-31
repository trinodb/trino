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
package io.trino.sql.ir;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.airlift.stats.cardinality.HyperLogLog;
import io.trino.geospatial.serde.JtsGeometrySerde;
import io.trino.json.Json;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.MapBlockBuilder;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.block.VariableWidthBlockBuilder;
import io.trino.spi.type.AbstractVariableWidthType;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.TrinoNumber;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.variant.Variant;
import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.CoordinateXY;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.Point;

import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.block.BlockAssertions.createLongsBlock;
import static io.trino.block.BlockAssertions.createStringsBlock;
import static io.trino.json.JsonItemBuilder.JSON_ERROR;
import static io.trino.json.JsonItems.fromText;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.HyperLogLogType.HYPER_LOG_LOG;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.TimeZoneKey.UTC_KEY;
import static io.trino.spi.type.TimeZoneKey.getTimeZoneKeyForOffset;
import static io.trino.spi.type.TimestampWithTimeZoneType.TIMESTAMP_TZ_NANOS;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VariantType.VARIANT;
import static io.trino.type.JsonType.JSON;
import static io.trino.util.StructuralTestUtil.arrayBlockOf;
import static io.trino.util.StructuralTestUtil.mapType;
import static io.trino.util.StructuralTestUtil.sqlMapOf;
import static io.trino.util.StructuralTestUtil.sqlRowOf;
import static org.assertj.core.api.Assertions.assertThat;

class TestConstant
{
    @Test
    void testExactJsonIdentity()
    {
        List<Constant> constants = ImmutableList.of(
                new Constant(JSON, fromText(utf8Slice("1"))),
                new Constant(JSON, fromText(utf8Slice("1.0"))),
                new Constant(JSON, fromText(utf8Slice("1e0"))),
                new Constant(JSON, Json.unchecked(utf8Slice("1"))),
                new Constant(JSON, Json.unchecked(utf8Slice(" 1"))));
        assertThat(new HashSet<>(constants)).hasSize(constants.size());
        Constant copy = new Constant(JSON, fromText(utf8Slice("1")));
        assertThat(copy).isEqualTo(constants.getFirst());
        assertThat(copy.hashCode()).isEqualTo(constants.getFirst().hashCode());
    }

    @Test
    void testErrorDiagnostic()
    {
        Constant error = new Constant(JSON, JSON_ERROR);
        assertThat(error.toString()).contains("Json[ERROR]");
        assertThat(ExpressionFormatter.formatExpression(error)).contains("Json[ERROR]");
        assertThat(new Constant(new ArrayType(JSON), error.getValueAsBlock()).toString()).contains("Json[ERROR]");
    }

    @Test
    void testArrayEqualityAndHashCode()
    {
        ArrayType varcharArrayType = new ArrayType(VARCHAR);

        // Distinct flat blocks, DictionaryBlock, getRegion slice, and RunLengthEncodedBlock
        Constant flatFirst = new Constant(varcharArrayType, arrayBlockOf(VARCHAR, "a", "b", "a"));
        Constant flatSecond = new Constant(varcharArrayType, arrayBlockOf(VARCHAR, "a", "b", "a"));
        assertEqualConstants(flatFirst, flatSecond);

        Block dictionaryBlock = DictionaryBlock.create(3, arrayBlockOf(VARCHAR, "b", "a"), new int[] {1, 0, 1});
        assertEqualConstants(flatFirst, new Constant(varcharArrayType, dictionaryBlock));

        Block regionBlock = arrayBlockOf(VARCHAR, "pad0", "a", "b", "a", "pad4").getRegion(1, 3);
        assertEqualConstants(flatFirst, new Constant(varcharArrayType, regionBlock));

        Constant flatRepeated = new Constant(varcharArrayType, arrayBlockOf(VARCHAR, "x", "x", "x"));
        Block rleBlock = RunLengthEncodedBlock.create(arrayBlockOf(VARCHAR, "x"), 3);
        assertEqualConstants(flatRepeated, new Constant(varcharArrayType, rleBlock));

        // Empty arrays
        Constant emptyFlat = new Constant(varcharArrayType, arrayBlockOf(VARCHAR));
        Constant emptyRegion = new Constant(varcharArrayType, arrayBlockOf(VARCHAR, "a", "b").getRegion(1, 0));
        assertEqualConstants(emptyFlat, emptyRegion);

        // Arrays containing NULL elements
        Constant nullsFlat = new Constant(varcharArrayType, arrayBlockOf(VARCHAR, "a", null, "b"));
        Constant nullsDictionary = new Constant(varcharArrayType, DictionaryBlock.create(3, arrayBlockOf(VARCHAR, "b", null, "a"), new int[] {2, 1, 0}));
        assertEqualConstants(nullsFlat, nullsDictionary);

        // Unequal arrays
        Constant differentElement = new Constant(varcharArrayType, arrayBlockOf(VARCHAR, "a", "c", "a"));
        Constant shorterArray = new Constant(varcharArrayType, arrayBlockOf(VARCHAR, "a", "b"));
        Constant differentNullPosition = new Constant(varcharArrayType, arrayBlockOf(VARCHAR, null, "a", "b"));
        Constant nullArray = new Constant(varcharArrayType, null);
        Constant emptyBigintArray = new Constant(new ArrayType(BIGINT), arrayBlockOf(BIGINT));

        assertNotEqualConstants(flatFirst, differentElement);
        assertNotEqualConstants(flatFirst, shorterArray);
        assertNotEqualConstants(nullsFlat, differentNullPosition);
        assertNotEqualConstants(emptyFlat, nullArray);
        assertNotEqualConstants(emptyFlat, emptyBigintArray);
        assertEqualConstants(nullArray, new Constant(varcharArrayType, null));
    }

    @Test
    void testRowEqualityAndHashCode()
    {
        RowType rowType = RowType.from(ImmutableList.of(
                RowType.field("a", BIGINT),
                RowType.field("b", VARCHAR)));
        RowType renamedRowType = RowType.from(ImmutableList.of(
                RowType.field("x", BIGINT),
                RowType.field("y", VARCHAR)));
        RowType anonymousRowType = RowType.anonymous(ImmutableList.of(BIGINT, VARCHAR));

        // SqlRow at rawIndex 0 vs non-zero rawIndex
        Constant firstRow = new Constant(rowType, sqlRowOf(rowType, 10L, "hello"));
        RowBlock multiRowBlock = RowBlock.fromFieldBlocks(
                3,
                new Block[] {
                        createLongsBlock(1L, 10L, 20L),
                        createStringsBlock("pad0", "hello", "pad2"),
                });
        SqlRow offsetSqlRow = rowType.getObject(multiRowBlock, 1);
        assertThat(offsetSqlRow.getRawIndex()).isEqualTo(1);
        Constant offsetRow = new Constant(rowType, offsetSqlRow);
        assertEqualConstants(firstRow, offsetRow);

        // Null fields
        Constant firstNullFieldRow = new Constant(rowType, sqlRowOf(rowType, null, "x"));
        Constant secondNullFieldRow = new Constant(rowType, sqlRowOf(rowType, null, "x"));
        Constant differentNullFieldRow = new Constant(rowType, sqlRowOf(rowType, 1L, null));
        assertEqualConstants(firstNullFieldRow, secondNullFieldRow);
        assertNotEqualConstants(firstNullFieldRow, differentNullFieldRow);

        // Unequal field values and different field names via RowType
        assertNotEqualConstants(firstRow, new Constant(rowType, sqlRowOf(rowType, 10L, "world")));
        assertNotEqualConstants(firstRow, new Constant(renamedRowType, sqlRowOf(renamedRowType, 10L, "hello")));
        assertNotEqualConstants(firstRow, new Constant(anonymousRowType, sqlRowOf(anonymousRowType, 10L, "hello")));

        // Null Constant vs Row with all null fields
        Constant allNullFieldsRow = new Constant(rowType, sqlRowOf(rowType, null, null));
        Constant nullRow = new Constant(rowType, null);
        assertNotEqualConstants(allNullFieldsRow, nullRow);
    }

    @Test
    void testMapEqualityAndHashCode()
    {
        MapType bigintVarcharMapType = mapType(BIGINT, VARCHAR);

        // SqlMap at rawOffset 0 vs non-zero rawOffset
        Constant firstMap = new Constant(bigintVarcharMapType, sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of(1L, "a", 2L, "b")));

        MapBlockBuilder multiMapBuilder = bigintVarcharMapType.createBlockBuilder(null, 2);
        multiMapBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            BIGINT.writeLong(keyBuilder, 99L);
            VARCHAR.writeSlice(valueBuilder, utf8Slice("pad"));
        });
        multiMapBuilder.buildEntry((keyBuilder, valueBuilder) -> {
            BIGINT.writeLong(keyBuilder, 1L);
            VARCHAR.writeSlice(valueBuilder, utf8Slice("a"));
            BIGINT.writeLong(keyBuilder, 2L);
            VARCHAR.writeSlice(valueBuilder, utf8Slice("b"));
        });
        MapBlock multiMapBlock = (MapBlock) multiMapBuilder.build();
        SqlMap offsetSqlMap = bigintVarcharMapType.getObject(multiMapBlock, 1);
        assertThat(offsetSqlMap.getRawOffset()).isEqualTo(1);
        Constant offsetMap = new Constant(bigintVarcharMapType, offsetSqlMap);
        assertEqualConstants(firstMap, offsetMap);

        // Null values
        Map<Long, String> mapWithNullValue = new LinkedHashMap<>();
        mapWithNullValue.put(1L, null);
        mapWithNullValue.put(2L, "b");
        Constant firstNullValueMap = new Constant(bigintVarcharMapType, sqlMapOf(BIGINT, VARCHAR, mapWithNullValue));
        Constant secondNullValueMap = new Constant(bigintVarcharMapType, sqlMapOf(BIGINT, VARCHAR, mapWithNullValue));
        assertEqualConstants(firstNullValueMap, secondNullValueMap);
        assertNotEqualConstants(firstNullValueMap, firstMap);

        // Empty maps and null Constant
        Constant firstEmptyMap = new Constant(bigintVarcharMapType, sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of()));
        Constant secondEmptyMap = new Constant(bigintVarcharMapType, sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of()));
        assertEqualConstants(firstEmptyMap, secondEmptyMap);
        assertNotEqualConstants(firstEmptyMap, firstMap);
        assertNotEqualConstants(firstEmptyMap, new Constant(bigintVarcharMapType, null));

        // Different entry orders must remain unequal
        Constant reversedOrderMap = new Constant(bigintVarcharMapType, sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of(2L, "b", 1L, "a")));
        assertNotEqualConstants(firstMap, reversedOrderMap);

        // Equal values with one different key (1L and 4294967296L share the same Long.hashCode)
        Constant differentKeySameHashMap = new Constant(bigintVarcharMapType, sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of(4294967296L, "a", 2L, "b")));
        assertNotEqualConstants(firstMap, differentKeySameHashMap);

        // Unequal sizes and values
        Constant shorterMap = new Constant(bigintVarcharMapType, sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of(1L, "a")));
        Constant differentValueMap = new Constant(bigintVarcharMapType, sqlMapOf(BIGINT, VARCHAR, ImmutableMap.of(1L, "a", 2L, "c")));
        assertNotEqualConstants(firstMap, shorterMap);
        assertNotEqualConstants(firstMap, differentValueMap);
    }

    @Test
    void testDeeplyNestedAndNestedJsonEquality()
    {
        // ARRAY<ROW<MAP<VARCHAR, ARRAY<BIGINT>>>>
        ArrayType bigintArrayType = new ArrayType(BIGINT);
        MapType mapType = mapType(VARCHAR, bigintArrayType);
        RowType rowType = RowType.from(ImmutableList.of(RowType.field("m", mapType)));
        ArrayType outerArrayType = new ArrayType(rowType);

        Constant nestedFirst = new Constant(outerArrayType, arrayBlockOf(rowType, ImmutableList.of(ImmutableMap.of("k1", Arrays.asList(1L, null, 3L))), null));
        Constant nestedSecond = new Constant(outerArrayType, arrayBlockOf(rowType, ImmutableList.of(ImmutableMap.of("k1", Arrays.asList(1L, null, 3L))), null));
        Constant nestedDifferent = new Constant(outerArrayType, arrayBlockOf(rowType, ImmutableList.of(ImmutableMap.of("k1", Arrays.asList(1L, null, 99L))), null));

        assertEqualConstants(nestedFirst, nestedSecond);
        assertNotEqualConstants(nestedFirst, nestedDifferent);

        // ARRAY<JSON> preserves exact JSON representation
        ArrayType jsonArrayType = new ArrayType(JSON);
        Constant jsonArrayFirst = new Constant(jsonArrayType, arrayBlockOf(JSON, fromText(utf8Slice("1")), Json.unchecked(utf8Slice(" 2")), null));
        Constant jsonArrayCopy = new Constant(jsonArrayType, arrayBlockOf(JSON, fromText(utf8Slice("1")), Json.unchecked(utf8Slice(" 2")), null));
        Constant jsonArrayDifferentNumber = new Constant(jsonArrayType, arrayBlockOf(JSON, fromText(utf8Slice("1.0")), Json.unchecked(utf8Slice(" 2")), null));
        Constant jsonArrayDifferentRawText = new Constant(jsonArrayType, arrayBlockOf(JSON, fromText(utf8Slice("1")), Json.unchecked(utf8Slice("2")), null));
        Constant jsonArrayEncodedVsRaw = new Constant(jsonArrayType, arrayBlockOf(JSON, Json.unchecked(utf8Slice("1")), Json.unchecked(utf8Slice(" 2")), null));

        assertEqualConstants(jsonArrayFirst, jsonArrayCopy);
        assertNotEqualConstants(jsonArrayFirst, jsonArrayDifferentNumber);
        assertNotEqualConstants(jsonArrayFirst, jsonArrayDifferentRawText);
        assertNotEqualConstants(jsonArrayFirst, jsonArrayEncodedVsRaw);

        // ROW(x JSON) preserves exact JSON representation
        RowType jsonRowType = RowType.from(ImmutableList.of(RowType.field("x", JSON)));
        Constant jsonRowFirst = new Constant(jsonRowType, sqlRowOf(jsonRowType, fromText(utf8Slice("1"))));
        Constant jsonRowCopy = new Constant(jsonRowType, sqlRowOf(jsonRowType, fromText(utf8Slice("1"))));
        Constant jsonRowDifferent = new Constant(jsonRowType, sqlRowOf(jsonRowType, fromText(utf8Slice("1.0"))));
        Constant jsonRowRaw = new Constant(jsonRowType, sqlRowOf(jsonRowType, Json.unchecked(utf8Slice("1"))));

        assertEqualConstants(jsonRowFirst, jsonRowCopy);
        assertNotEqualConstants(jsonRowFirst, jsonRowDifferent);
        assertNotEqualConstants(jsonRowFirst, jsonRowRaw);
    }

    @Test
    void testRepresentationEdgeCases()
    {
        // ARRAY[-0.0e0] != ARRAY[+0.0e0]
        ArrayType doubleArrayType = new ArrayType(DOUBLE);
        Constant negZeroDouble = new Constant(doubleArrayType, arrayBlockOf(DOUBLE, -0.0));
        Constant posZeroDouble = new Constant(doubleArrayType, arrayBlockOf(DOUBLE, 0.0));
        assertNotEqualConstants(negZeroDouble, posZeroDouble);
        assertEqualConstants(negZeroDouble, new Constant(doubleArrayType, arrayBlockOf(DOUBLE, -0.0)));

        // Long TIMESTAMP WITH TIME ZONE at same instant with different timezones must not be equal
        long epochMillis = 1_577_836_800_000L; // 2020-01-01T00:00:00Z
        ArrayType longTstzArrayType = new ArrayType(TIMESTAMP_TZ_NANOS);
        Constant utcTimestampArray = new Constant(longTstzArrayType, arrayBlockOf(TIMESTAMP_TZ_NANOS, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 123_000, UTC_KEY)));
        Constant plusOneTimestampArray = new Constant(longTstzArrayType, arrayBlockOf(TIMESTAMP_TZ_NANOS, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 123_000, getTimeZoneKeyForOffset(60))));
        assertNotEqualConstants(utcTimestampArray, plusOneTimestampArray);
        assertEqualConstants(utcTimestampArray, new Constant(longTstzArrayType, arrayBlockOf(TIMESTAMP_TZ_NANOS, LongTimestampWithTimeZone.fromEpochMillisAndFraction(epochMillis, 123_000, UTC_KEY))));

        // Non-comparable exact leaf type: ARRAY<HYPERLOGLOG>
        HyperLogLog hllA = HyperLogLog.newInstance(2048);
        hllA.add(1L);
        HyperLogLog hllACopy = HyperLogLog.newInstance(2048);
        hllACopy.add(1L);
        HyperLogLog hllB = HyperLogLog.newInstance(2048);
        hllB.add(2L);

        ArrayType hllArrayType = new ArrayType(HYPER_LOG_LOG);
        Constant hllArrayFirst = new Constant(hllArrayType, arrayBlockOf(HYPER_LOG_LOG, hllA.serialize(), null));
        Constant hllArrayCopy = new Constant(hllArrayType, arrayBlockOf(HYPER_LOG_LOG, hllACopy.serialize(), null));
        Constant hllArrayDifferent = new Constant(hllArrayType, arrayBlockOf(HYPER_LOG_LOG, hllB.serialize(), null));
        assertEqualConstants(hllArrayFirst, hllArrayCopy);
        assertNotEqualConstants(hllArrayFirst, hllArrayDifferent);
    }

    @Test
    void testVariantAndGeometryByteEquality()
    {
        // VARIANT compares exact metadata and data bytes (INT32 1 != DOUBLE 1.0, -0.0 != +0.0)
        Constant firstIntVariant = new Constant(VARIANT, Variant.ofInt(1));
        Constant secondIntVariant = new Constant(VARIANT, Variant.ofInt(1));
        Constant doubleVariant = new Constant(VARIANT, Variant.ofDouble(1.0));
        assertEqualConstants(firstIntVariant, secondIntVariant);
        assertNotEqualConstants(firstIntVariant, doubleVariant);
        assertNotEqualConstants(new Constant(VARIANT, Variant.ofDouble(-0.0)), new Constant(VARIANT, Variant.ofDouble(0.0)));

        ArrayType variantArrayType = new ArrayType(VARIANT);
        Constant firstIntVariantArray = new Constant(variantArrayType, arrayBlockOf(VARIANT, Variant.ofInt(1)));
        Constant secondIntVariantArray = new Constant(variantArrayType, arrayBlockOf(VARIANT, Variant.ofInt(1)));
        Constant doubleVariantArray = new Constant(variantArrayType, arrayBlockOf(VARIANT, Variant.ofDouble(1.0)));
        assertEqualConstants(firstIntVariantArray, secondIntVariantArray);
        assertNotEqualConstants(firstIntVariantArray, doubleVariantArray);

        // Geometry compares canonical EWKB bytes, preserving SRID and Z coordinates
        GeometryFactory geometryFactory = new GeometryFactory();
        Point point4326First = createPoint(geometryFactory, 1, 2, Double.NaN, 4326);
        Point point4326Second = createPoint(geometryFactory, 1, 2, Double.NaN, 4326);
        Point point3857 = createPoint(geometryFactory, 1, 2, Double.NaN, 3857);
        Point pointNoSrid = createPoint(geometryFactory, 1, 2, Double.NaN, 0);
        Point pointZZero = createPoint(geometryFactory, 1, 2, 0, 4326);
        Point pointZThree = createPoint(geometryFactory, 1, 2, 3, 4326);

        TestGeometryType geometryType = new TestGeometryType();
        Constant firstGeometry = new Constant(geometryType, point4326First);
        assertEqualConstants(firstGeometry, new Constant(geometryType, point4326Second));
        assertNotEqualConstants(firstGeometry, new Constant(geometryType, point3857));
        assertNotEqualConstants(firstGeometry, new Constant(geometryType, pointNoSrid));
        assertNotEqualConstants(firstGeometry, new Constant(geometryType, pointZZero));
        assertNotEqualConstants(new Constant(geometryType, pointZZero), new Constant(geometryType, pointZThree));

        ArrayType geometryArrayType = new ArrayType(geometryType);
        Constant firstGeometryArray = new Constant(geometryArrayType, arrayBlockOf(geometryType, point4326First));
        assertEqualConstants(firstGeometryArray, new Constant(geometryArrayType, arrayBlockOf(geometryType, point4326Second)));
        assertNotEqualConstants(firstGeometryArray, new Constant(geometryArrayType, arrayBlockOf(geometryType, point3857)));
        assertNotEqualConstants(firstGeometryArray, new Constant(geometryArrayType, arrayBlockOf(geometryType, pointZThree)));
    }

    @Test
    void testIdentityFallbackForNonExactLeafTypes()
    {
        // NUMBER allocates a new identity-hashed TrinoNumber on every block read, so containers
        // with NUMBER leaves must fall back to identity to keep hashCode stable across calls
        ArrayType numberArrayType = new ArrayType(NUMBER);
        Block numberArrayBlock = arrayBlockOf(NUMBER, TrinoNumber.from(BigDecimal.ONE), TrinoNumber.from(BigDecimal.TWO));
        Constant numberArray = new Constant(numberArrayType, numberArrayBlock);
        assertThat(numberArray.hashCode()).isEqualTo(numberArray.hashCode());
        Set<Constant> set = new HashSet<>();
        set.add(numberArray);
        assertThat(set.contains(new Constant(numberArrayType, numberArrayBlock))).isTrue();

        Constant distinctNumberArray = new Constant(numberArrayType, arrayBlockOf(NUMBER, TrinoNumber.from(BigDecimal.ONE), TrinoNumber.from(BigDecimal.TWO)));
        assertNotEqualConstants(numberArray, distinctNumberArray);
        assertEqualConstants(new Constant(numberArrayType, null), new Constant(numberArrayType, null));

        RowType numberRowType = RowType.anonymous(ImmutableList.of(BIGINT, NUMBER));
        SqlRow numberSqlRow = sqlRowOf(numberRowType, 1L, TrinoNumber.from(BigDecimal.ONE));
        Constant numberRow = new Constant(numberRowType, numberSqlRow);
        Constant sameNumberRow = new Constant(numberRowType, numberSqlRow);
        Constant distinctNumberRow = new Constant(numberRowType, sqlRowOf(numberRowType, 1L, TrinoNumber.from(BigDecimal.ONE)));
        assertEqualConstants(numberRow, sameNumberRow);
        assertNotEqualConstants(numberRow, distinctNumberRow);

        MapType numberMapType = mapType(BIGINT, NUMBER);
        SqlMap numberSqlMap = sqlMapOf(BIGINT, NUMBER, ImmutableMap.of(1L, TrinoNumber.from(BigDecimal.ONE)));
        Constant numberMap = new Constant(numberMapType, numberSqlMap);
        Constant sameNumberMap = new Constant(numberMapType, numberSqlMap);
        Constant distinctNumberMap = new Constant(numberMapType, sqlMapOf(BIGINT, NUMBER, ImmutableMap.of(1L, TrinoNumber.from(BigDecimal.ONE))));
        assertEqualConstants(numberMap, sameNumberMap);
        assertNotEqualConstants(numberMap, distinctNumberMap);
    }

    @Test
    void testPluginTypeEqualityAndHashCode()
    {
        TestPluginType pluginType = new TestPluginType();

        // Top-level plugin constants delegate to the value's equals/hashCode
        TestPluginValue firstValue = new TestPluginValue("alpha");
        TestPluginValue secondValue = new TestPluginValue("alpha");
        assertThat(firstValue).isNotSameAs(secondValue);

        Constant firstConstant = new Constant(pluginType, firstValue);
        Constant secondConstant = new Constant(pluginType, secondValue);
        Constant differentConstant = new Constant(pluginType, new TestPluginValue("beta"));
        assertEqualConstants(firstConstant, secondConstant);
        assertNotEqualConstants(firstConstant, differentConstant);
        assertNotEqualConstants(firstConstant, new Constant(pluginType, null));
        assertEqualConstants(new Constant(pluginType, null), new Constant(pluginType, null));

        // By contrast, top-level NUMBER compares by identity because TrinoNumber inherits Object.equals/hashCode
        TrinoNumber numberOne = TrinoNumber.from(BigDecimal.ONE);
        Constant topLevelNumber = new Constant(NUMBER, numberOne);
        assertEqualConstants(topLevelNumber, new Constant(NUMBER, numberOne));
        assertNotEqualConstants(topLevelNumber, new Constant(NUMBER, TrinoNumber.from(BigDecimal.ONE)));

        // Containers of unknown plugin types still fall back to identity equality
        ArrayType pluginArrayType = new ArrayType(pluginType);
        Block sharedBlock = arrayBlockOf(pluginType, firstValue);
        Constant pluginArray = new Constant(pluginArrayType, sharedBlock);
        Constant distinctPluginArray = new Constant(pluginArrayType, arrayBlockOf(pluginType, secondValue));
        assertEqualConstants(pluginArray, new Constant(pluginArrayType, sharedBlock));
        assertNotEqualConstants(pluginArray, distinctPluginArray);
    }

    private record TestPluginValue(String value) {}

    private static final class TestPluginType
            extends AbstractVariableWidthType
    {
        private TestPluginType()
        {
            super(new TypeDescriptor("test_plugin"), TestPluginValue.class);
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            if (block.isNull(position)) {
                return null;
            }
            return getObject(block, position).toString();
        }

        @Override
        public Object getObject(Block block, int position)
        {
            VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
            return new TestPluginValue(valueBlock.getSlice(block.getUnderlyingValuePosition(position)).toStringUtf8());
        }

        @Override
        public void writeObject(BlockBuilder blockBuilder, Object value)
        {
            ((VariableWidthBlockBuilder) blockBuilder).writeEntry(utf8Slice(((TestPluginValue) value).value()));
        }
    }

    private static Point createPoint(GeometryFactory geometryFactory, double x, double y, double z, int srid)
    {
        Point point = Double.isNaN(z)
                ? geometryFactory.createPoint(new CoordinateXY(x, y))
                : geometryFactory.createPoint(new Coordinate(x, y, z));
        point.setSRID(srid);
        return point;
    }

    private static final class TestGeometryType
            extends AbstractVariableWidthType
    {
        private TestGeometryType()
        {
            super(new TypeDescriptor("Geometry"), Geometry.class);
        }

        @Override
        public Object getObjectValue(Block block, int position)
        {
            if (block.isNull(position)) {
                return null;
            }
            return getObject(block, position).toString();
        }

        @Override
        public Object getObject(Block block, int position)
        {
            VariableWidthBlock valueBlock = (VariableWidthBlock) block.getUnderlyingValueBlock();
            return JtsGeometrySerde.deserialize(valueBlock.getSlice(block.getUnderlyingValuePosition(position)));
        }

        @Override
        public void writeObject(BlockBuilder blockBuilder, Object value)
        {
            ((VariableWidthBlockBuilder) blockBuilder).writeEntry(JtsGeometrySerde.serialize((Geometry) value));
        }
    }

    private static void assertEqualConstants(Constant first, Constant second)
    {
        assertThat(first).isEqualTo(second);
        assertThat(second).isEqualTo(first);
        assertThat(first.hashCode()).isEqualTo(second.hashCode());
    }

    private static void assertNotEqualConstants(Constant first, Constant second)
    {
        assertThat(first).isNotEqualTo(second);
        assertThat(second).isNotEqualTo(first);
    }
}
