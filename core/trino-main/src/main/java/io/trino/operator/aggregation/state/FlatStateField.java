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
package io.trino.operator.aggregation.state;

import com.google.common.collect.ImmutableList;

import java.util.Comparator;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.operator.aggregation.state.FlatStateRows.setBoolean;
import static io.trino.operator.aggregation.state.FlatStateRows.setByte;
import static io.trino.operator.aggregation.state.FlatStateRows.setDouble;
import static io.trino.operator.aggregation.state.FlatStateRows.setInt;
import static io.trino.operator.aggregation.state.FlatStateRows.setLong;
import static java.util.Objects.requireNonNull;

/**
 * A fixed-width field of an accumulator state stored in a {@link FlatStateRows} row.
 * A state keeps its 8-byte fields in its wide part and its narrower fields in its narrow part,
 * so a row can pack the narrow parts of all states together instead of padding each state to
 * 8 bytes; {@code offset} is the field's position within its part.
 *
 * @param getterName the state interface method reading the field, or empty for a field the
 *         generated class reads internally
 * @param setterName the state interface method writing the field, or empty for a field the
 *         generated class writes internally
 * @param initialValue the value of the field in a new row, or null for the default value of the type
 */
record FlatStateField(Optional<String> getterName, Optional<String> setterName, Class<?> type, int offset, Object initialValue)
{
    FlatStateField
    {
        requireNonNull(getterName, "getterName is null");
        requireNonNull(setterName, "setterName is null");
        requireNonNull(type, "type is null");
        checkArgument(isFixedWidthType(type), "type is not fixed-width: %s", type);
        checkArgument(offset >= 0, "offset is negative: %s", offset);
    }

    static boolean isFixedWidthType(Class<?> type)
    {
        return type == long.class || type == double.class || type == int.class || type == byte.class || type == boolean.class;
    }

    private static int size(Class<?> type)
    {
        if (type == long.class || type == double.class) {
            return Long.BYTES;
        }
        if (type == int.class) {
            return Integer.BYTES;
        }
        if (type == byte.class || type == boolean.class) {
            return Byte.BYTES;
        }
        throw new IllegalArgumentException("type is not fixed-width: " + type);
    }

    /**
     * Returns whether the field is in the state's wide part, which holds the 8-byte fields.
     */
    boolean wide()
    {
        return size(type) == Long.BYTES;
    }

    int end()
    {
        return offset + size(type);
    }

    void writeInitialValue(byte[] row, int wideOffset, int narrowOffset)
    {
        int position = (wide() ? wideOffset : narrowOffset) + offset;
        if (type == long.class) {
            setLong(row, position, initialValue == null ? 0 : (long) initialValue);
        }
        else if (type == double.class) {
            setDouble(row, position, initialValue == null ? 0 : (double) initialValue);
        }
        else if (type == int.class) {
            setInt(row, position, initialValue == null ? 0 : (int) initialValue);
        }
        else if (type == byte.class) {
            setByte(row, position, initialValue == null ? 0 : (byte) initialValue);
        }
        else if (type == boolean.class) {
            setBoolean(row, position, initialValue != null && (boolean) initialValue);
        }
    }

    /**
     * Places the 8-byte fields in the wide part and the rest in the narrow part, widest first,
     * packed without padding. The sort is stable, so fields of one size keep their given order.
     */
    static List<FlatStateField> layOut(List<UnplacedField> fields)
    {
        List<UnplacedField> ordered = fields.stream()
                .sorted(Comparator.comparingInt((UnplacedField field) -> size(field.type())).reversed())
                .collect(toImmutableList());
        ImmutableList.Builder<FlatStateField> placed = ImmutableList.builder();
        int wideOffset = 0;
        int narrowOffset = 0;
        for (UnplacedField field : ordered) {
            int size = size(field.type());
            if (size == Long.BYTES) {
                placed.add(new FlatStateField(field.getterName(), field.setterName(), field.type(), wideOffset, field.initialValue()));
                wideOffset += size;
            }
            else {
                placed.add(new FlatStateField(field.getterName(), field.setterName(), field.type(), narrowOffset, field.initialValue()));
                narrowOffset += size;
            }
        }
        return placed.build();
    }

    record UnplacedField(Optional<String> getterName, Optional<String> setterName, Class<?> type, Object initialValue)
    {
        UnplacedField
        {
            requireNonNull(getterName, "getterName is null");
            requireNonNull(setterName, "setterName is null");
            requireNonNull(type, "type is null");
        }
    }
}
