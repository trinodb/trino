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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Primitives;
import com.google.errorprone.annotations.DoNotCall;
import io.airlift.slice.Slice;
import io.trino.geospatial.serde.JtsGeometrySerde;
import io.trino.json.Json;
import io.trino.jsonpath.ir.IrJsonPath;
import io.trino.operator.scalar.JsonPath;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.SqlMap;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.Int128;
import io.trino.spi.type.LongTimeWithTimeZone;
import io.trino.spi.type.LongTimestamp;
import io.trino.spi.type.LongTimestampWithTimeZone;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;
import io.trino.spi.type.VariantType;
import io.trino.spi.variant.Variant;
import io.trino.type.CodePoints;
import io.trino.type.JoniRegexp;
import io.trino.type.JsonType;
import io.trino.type.LikePattern;
import io.trino.type.LongInterval;
import org.locationtech.jts.geom.Geometry;

import java.util.List;

import static io.trino.spi.type.TypeUtils.isStructural;
import static io.trino.spi.type.TypeUtils.readNativeValue;
import static io.trino.spi.type.TypeUtils.writeNativeValue;

public record Constant(Type type, @JsonIgnore Object value)
        implements Expression
{
    @JsonCreator
    @DoNotCall // For JSON deserialization only
    public static Constant fromJson(
            @JsonProperty("type") Type type,
            @JsonProperty("valueAsBlock") Block valueAsBlock)
    {
        return new Constant(type, readNativeValue(type, valueAsBlock, 0));
    }

    public Constant
    {
        if (value != null && !Primitives.wrap(type.getJavaType()).isAssignableFrom(value.getClass())) {
            throw new IllegalArgumentException("Improper Java type (%s) for type '%s'".formatted(value.getClass().getName(), type));
        }
    }

    @JsonProperty("valueAsBlock")
    public Block getValueAsBlock()
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
        writeNativeValue(type, blockBuilder, value);
        return blockBuilder.build();
    }

    @Override
    public List<? extends Expression> children()
    {
        return ImmutableList.of();
    }

    @Override
    public boolean equals(Object other)
    {
        if (this == other) {
            return true;
        }
        if (!(other instanceof Constant that) || !type.equals(that.type)) {
            return false;
        }
        if (comparesByIdentity(type)) {
            return value == that.value;
        }
        return valuesEqual(type, value, that.value);
    }

    @Override
    public int hashCode()
    {
        int valueHash = comparesByIdentity(type) ? System.identityHashCode(value) : valueHashCode(type, value);
        return 31 * type.hashCode() + valueHash;
    }

    // Only structural containers fall back to identity: a top-level value is held directly
    // on the record, so its own equals and hashCode are stable even when identity-hashed
    // (and plugin value classes with equals/hashCode work at the top level), whereas
    // container leaves are rebuilt by readNativeValue on every read.
    private static boolean comparesByIdentity(Type type)
    {
        return isStructural(type) && !hasExactValueEquality(type);
    }

    // Guards recursive container traversal: only traverse containers when every leaf type has
    // stable, representation-exact equality. Types that allocate identity-hashed objects on
    // block read (such as NUMBER, TDIGEST, or RE2J_REGEXP) or unknown plugin types fall back
    // to container identity so hashes stay stable and caches never merge distinct literals.
    private static boolean hasExactValueEquality(Type type)
    {
        return switch (type) {
            case ArrayType arrayType -> hasExactValueEquality(arrayType.getElementType());
            case RowType rowType -> {
                for (Type fieldType : rowType.getFieldTypes()) {
                    if (!hasExactValueEquality(fieldType)) {
                        yield false;
                    }
                }
                yield true;
            }
            case MapType mapType -> hasExactValueEquality(mapType.getKeyType()) && hasExactValueEquality(mapType.getValueType());
            case JsonType _, VariantType _ -> true;
            default -> {
                Class<?> javaType = type.getJavaType();
                yield javaType.isPrimitive() ||
                        javaType == Slice.class ||
                        javaType == Int128.class ||
                        javaType == LongTimestamp.class ||
                        javaType == LongTimeWithTimeZone.class ||
                        javaType == LongTimestampWithTimeZone.class ||
                        javaType == LongInterval.class ||
                        javaType == Geometry.class ||
                        javaType == CodePoints.class ||
                        javaType == JoniRegexp.class ||
                        javaType == JsonPath.class ||
                        javaType == LikePattern.class ||
                        javaType == IrJsonPath.class ||
                        StandardTypes.KDB_TREE.equals(type.getBaseName());
            }
        };
    }

    // Expression substitution and compiler caches must preserve observable representation, unlike SQL equality.
    private static boolean valuesEqual(Type type, Object left, Object right)
    {
        if (left == right) {
            return true;
        }
        if (left == null || right == null) {
            return false;
        }
        return switch (type) {
            case JsonType _ -> jsonValuesEqual((Json) left, (Json) right);
            case VariantType _ -> variantValuesEqual((Variant) left, (Variant) right);
            case ArrayType arrayType -> arrayValuesEqual(arrayType.getElementType(), (Block) left, (Block) right);
            case RowType rowType -> rowValuesEqual(rowType, (SqlRow) left, (SqlRow) right);
            case MapType mapType -> mapValuesEqual(mapType, (SqlMap) left, (SqlMap) right);
            case Type _ when type.getJavaType() == Geometry.class -> JtsGeometrySerde.serialize((Geometry) left).equals(JtsGeometrySerde.serialize((Geometry) right));
            default -> left.equals(right);
        };
    }

    private static boolean variantValuesEqual(Variant left, Variant right)
    {
        return left.metadata().equals(right.metadata()) && left.data().equals(right.data());
    }

    private static boolean jsonValuesEqual(Json left, Json right)
    {
        if (left.isRawText() != right.isRawText()) {
            return false;
        }
        Slice leftBytes = jsonBytes(left);
        Slice rightBytes = jsonBytes(right);
        return leftBytes.equals(jsonOffset(left), jsonLength(left), rightBytes, jsonOffset(right), jsonLength(right));
    }

    private static boolean arrayValuesEqual(Type elementType, Block left, Block right)
    {
        int positionCount = left.getPositionCount();
        if (positionCount != right.getPositionCount()) {
            return false;
        }
        return blockRangeEqual(elementType, left, 0, right, 0, positionCount);
    }

    private static boolean rowValuesEqual(RowType rowType, SqlRow left, SqlRow right)
    {
        List<Type> fieldTypes = rowType.getFieldTypes();
        int leftIndex = left.getRawIndex();
        int rightIndex = right.getRawIndex();
        for (int i = 0; i < fieldTypes.size(); i++) {
            Type fieldType = fieldTypes.get(i);
            if (!valuesEqual(fieldType, readNativeValue(fieldType, left.getRawFieldBlock(i), leftIndex), readNativeValue(fieldType, right.getRawFieldBlock(i), rightIndex))) {
                return false;
            }
        }
        return true;
    }

    private static boolean mapValuesEqual(MapType mapType, SqlMap left, SqlMap right)
    {
        int size = left.getSize();
        if (size != right.getSize()) {
            return false;
        }
        // Compare in stored entry order because map_keys and map_entries expose it.
        return blockRangeEqual(mapType.getKeyType(), left.getRawKeyBlock(), left.getRawOffset(), right.getRawKeyBlock(), right.getRawOffset(), size) &&
                blockRangeEqual(mapType.getValueType(), left.getRawValueBlock(), left.getRawOffset(), right.getRawValueBlock(), right.getRawOffset(), size);
    }

    private static boolean blockRangeEqual(Type elementType, Block left, int leftOffset, Block right, int rightOffset, int length)
    {
        for (int i = 0; i < length; i++) {
            if (!valuesEqual(elementType, readNativeValue(elementType, left, leftOffset + i), readNativeValue(elementType, right, rightOffset + i))) {
                return false;
            }
        }
        return true;
    }

    private static int valueHashCode(Type type, Object value)
    {
        if (value == null) {
            return 0;
        }
        return switch (type) {
            case JsonType _ -> {
                Json json = (Json) value;
                yield jsonBytes(json).hashCode(jsonOffset(json), jsonLength(json));
            }
            case VariantType _ -> variantValueHashCode((Variant) value);
            case ArrayType arrayType -> blockRangeHashCode(arrayType.getElementType(), (Block) value, 0, ((Block) value).getPositionCount());
            case RowType rowType -> rowValueHashCode(rowType, (SqlRow) value);
            case MapType mapType -> mapValueHashCode(mapType, (SqlMap) value);
            case Type _ when type.getJavaType() == Geometry.class -> JtsGeometrySerde.serialize((Geometry) value).hashCode();
            default -> value.hashCode();
        };
    }

    private static int variantValueHashCode(Variant value)
    {
        return 31 * value.metadata().hashCode() + value.data().hashCode();
    }

    private static int rowValueHashCode(RowType rowType, SqlRow row)
    {
        List<Type> fieldTypes = rowType.getFieldTypes();
        int rawIndex = row.getRawIndex();
        int hash = 1;
        for (int i = 0; i < fieldTypes.size(); i++) {
            Type fieldType = fieldTypes.get(i);
            hash = 31 * hash + valueHashCode(fieldType, readNativeValue(fieldType, row.getRawFieldBlock(i), rawIndex));
        }
        return hash;
    }

    private static int mapValueHashCode(MapType mapType, SqlMap map)
    {
        int offset = map.getRawOffset();
        int size = map.getSize();
        int keysHash = blockRangeHashCode(mapType.getKeyType(), map.getRawKeyBlock(), offset, size);
        int valuesHash = blockRangeHashCode(mapType.getValueType(), map.getRawValueBlock(), offset, size);
        return 31 * keysHash + valuesHash;
    }

    private static int blockRangeHashCode(Type elementType, Block block, int offset, int length)
    {
        int hash = 1;
        for (int i = 0; i < length; i++) {
            hash = 31 * hash + valueHashCode(elementType, readNativeValue(elementType, block, offset + i));
        }
        return hash;
    }

    private static Slice jsonBytes(Json value)
    {
        return value.isRawText() ? value.rawText() : value.backingSlice();
    }

    private static int jsonOffset(Json value)
    {
        return value.isRawText() ? 0 : value.viewOffset();
    }

    private static int jsonLength(Json value)
    {
        return value.isRawText() ? value.rawText().length() : value.viewEnd() - value.viewOffset();
    }

    @Override
    public String toString()
    {
        return "[%s]::%s".formatted(
                value == null ? "<null>" : type.getObjectValue(getValueAsBlock(), 0),
                type);
    }
}
