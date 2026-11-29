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
package io.trino.spi.type;

import io.airlift.slice.Slice;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import jakarta.annotation.Nullable;

import java.util.Collection;
import java.util.function.Predicate;

import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.NumberType.NUMBER;
import static io.trino.spi.type.RealType.REAL;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public final class TypeUtils
{
    public static final int NULL_HASH_CODE = 0;

    private TypeUtils() {}

    public static Object blockToNativeValue(Type type, Block block)
    {
        if (block.getPositionCount() != 1) {
            throw new IllegalArgumentException("Block should have exactly one position, but has: " + block.getPositionCount());
        }
        return readNativeValue(type, block, 0);
    }

    /**
     * Get the native value as an object in the value at {@code position} of {@code block}.
     */
    public static Object readNativeValue(Type type, Block block, int position)
    {
        Class<?> javaType = type.getJavaType();

        if (block.isNull(position)) {
            return null;
        }
        if (javaType == long.class) {
            return type.getLong(block, position);
        }
        if (javaType == double.class) {
            return type.getDouble(block, position);
        }
        if (javaType == boolean.class) {
            return type.getBoolean(block, position);
        }
        if (javaType == Slice.class) {
            return type.getSlice(block, position);
        }
        return type.getObject(block, position);
    }

    public static ValueBlock writeNativeValue(Type type, @Nullable Object value)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, 1);
        writeNativeValue(type, blockBuilder, value);
        return blockBuilder.buildValueBlock();
    }

    public static ValueBlock writeNativeValues(Type type, Collection<?> values)
    {
        BlockBuilder blockBuilder = type.createBlockBuilder(null, values.size());
        for (Object value : values) {
            writeNativeValue(type, blockBuilder, value);
        }
        return blockBuilder.buildValueBlock();
    }

    /**
     * Write a native value object to the current entry of {@code blockBuilder}.
     */
    public static void writeNativeValue(Type type, BlockBuilder blockBuilder, @Nullable Object value)
    {
        if (value == null) {
            blockBuilder.appendNull();
        }
        else if (type.getJavaType() == boolean.class) {
            type.writeBoolean(blockBuilder, (Boolean) value);
        }
        else if (type.getJavaType() == double.class) {
            type.writeDouble(blockBuilder, ((double) value));
        }
        else if (type.getJavaType() == long.class) {
            type.writeLong(blockBuilder, ((long) value));
        }
        else if (type.getJavaType() == Slice.class) {
            Slice slice = (Slice) value;
            type.writeSlice(blockBuilder, slice, 0, slice.length());
        }
        else {
            type.writeObject(blockBuilder, value);
        }
    }

    public static boolean typeHasNaN(Type type)
    {
        return type == REAL || type == DOUBLE || type == NUMBER;
    }

    /**
     * Returns whether {@code type} has NaN values, or is a ROW, ARRAY or MAP with such a type nested in it.
     */
    public static boolean containsTypeWithNaN(Type type)
    {
        return switch (type) {
            case ArrayType arrayType -> containsTypeWithNaN(arrayType.getElementType());
            case MapType mapType -> containsTypeWithNaN(mapType.getKeyType()) || containsTypeWithNaN(mapType.getValueType());
            case RowType rowType -> rowType.getTypeParameters().stream().anyMatch(TypeUtils::containsTypeWithNaN);
            default -> typeHasNaN(type);
        };
    }

    /**
     * Returns whether {@code type} is an array, map or row, whose values are composed of
     * values of other types. Types whose values are opaque to the type system, such as JSON
     * and VARIANT, are not structural.
     */
    public static boolean isStructural(Type type)
    {
        return type instanceof ArrayType || type instanceof MapType || type instanceof RowType;
    }

    /**
     * Returns whether values of {@code type} are equal exactly when their {@code long} representations
     * are equal, and are ordered like their {@code long} representations. Such values can be compared,
     * hashed and sorted directly as {@code long}, instead of going through the type specific operators.
     */
    public static boolean isDirectLongComparisonValidType(Type type)
    {
        return type instanceof TinyintType ||
                type instanceof SmallintType ||
                type instanceof IntegerType ||
                type instanceof BigintType ||
                type instanceof TimeType ||
                type instanceof DateType ||
                (type instanceof TimestampType timestampType && timestampType.isShort()) ||
                (type instanceof DecimalType decimalType && decimalType.isShort());
    }

    public static boolean isFloatingPointNaN(Type type, Object value)
    {
        requireNonNull(type, "type is null");
        requireNonNull(value, "value is null");

        if (type == REAL) {
            return Float.isNaN(intBitsToFloat(toIntExact((long) value)));
        }
        if (type == DOUBLE) {
            return Double.isNaN((double) value);
        }
        if (type == NUMBER) {
            return ((TrinoNumber) value).isNaN();
        }
        return false;
    }

    public static boolean isFloatingPointNaN(Type type, Block block, int position)
    {
        requireNonNull(type, "type is null");
        requireNonNull(block, "block is null");

        if (block.isNull(position)) {
            return false;
        }
        if (type == REAL) {
            return Float.isNaN(REAL.getFloat(block, position));
        }
        if (type == DOUBLE) {
            return Double.isNaN(DOUBLE.getDouble(block, position));
        }
        if (type == NUMBER) {
            return ((TrinoNumber) NUMBER.getObject(block, position)).isNaN();
        }
        return false;
    }

    /**
     * Returns whether {@code type}, or any type nested in it through arrays, maps and rows, matches {@code predicate}.
     */
    public static boolean containsType(Type type, Predicate<Type> predicate)
    {
        requireNonNull(type, "type is null");
        if (predicate.test(type)) {
            return true;
        }
        return switch (type) {
            case ArrayType arrayType -> containsType(arrayType.getElementType(), predicate);
            case MapType mapType -> containsType(mapType.getKeyType(), predicate) || containsType(mapType.getValueType(), predicate);
            case RowType rowType -> rowType.getFields().stream().anyMatch(field -> containsType(field.getType(), predicate));
            default -> false;
        };
    }

    public static boolean containsTimestampWithTimeZone(Type type)
    {
        if (type instanceof ArrayType arrayType) {
            return containsTimestampWithTimeZone(arrayType.getElementType());
        }
        if (type instanceof MapType mapType) {
            return containsTimestampWithTimeZone(mapType.getKeyType()) || containsTimestampWithTimeZone(mapType.getValueType());
        }
        if (type instanceof RowType rowType) {
            return rowType.getFields().stream().anyMatch(field -> containsTimestampWithTimeZone(field.getType()));
        }
        return type instanceof TimestampWithTimeZoneType;
    }
}
