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
package io.trino.server.protocol.arrow;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSortedMap;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;

import java.util.List;
import java.util.Map;

import static io.airlift.slice.Slices.utf8Slice;
import static java.util.Objects.requireNonNull;

/// Writes the metadata of Arrow messages, which are [FlatBuffers](https://flatbuffers.dev/internals/).
///
/// A table is a list of values at fixed offsets, and a `vtable` in front of it that has the offset of each field. Values
/// without a fixed size follow the table, which refers to them with the distance to their position. All positions are
/// aligned for their type, relative to the start of the buffer.
final class FlatBufferWriter
{
    private static final int REFERENCE_SIZE = Integer.BYTES;
    private static final int TABLE_ALIGNMENT = Long.BYTES;

    private final DynamicSliceOutput output = new DynamicSliceOutput(1024);

    private FlatBufferWriter() {}

    /// Returns a buffer whose size is a multiple of eight bytes.
    public static Slice writeFlatBuffer(Table root)
    {
        FlatBufferWriter writer = new FlatBufferWriter();
        writer.output.writeInt(0);
        writer.writeReferenced(0, root);
        writer.pad(0, Long.BYTES);
        return writer.output.slice();
    }

    private void writeReferenced(int referencePosition, Value value)
    {
        int position = switch (value) {
            case Table table -> writeTable(table);
            case Tables tables -> writeTables(tables);
            case Text text -> writeText(text);
            case LongPairs pairs -> writeLongPairs(pairs);
            case Scalar _ -> throw new IllegalArgumentException("A scalar is not referenced");
        };
        output.getUnderlyingSlice().setInt(referencePosition, position - referencePosition);
    }

    private int writeTable(Table table)
    {
        int fieldCount = 0;
        if (!table.fields().isEmpty()) {
            fieldCount = table.fields().lastKey() + 1;
        }
        int[] fieldOffsets = new int[fieldCount];
        int tableSize = Integer.BYTES;
        for (Map.Entry<Integer, Value> field : table.fields().entrySet()) {
            int fieldSize = field.getValue() instanceof Scalar scalar ? scalar.size() : REFERENCE_SIZE;
            tableSize = align(tableSize, fieldSize);
            fieldOffsets[field.getKey()] = tableSize;
            tableSize += fieldSize;
        }

        int vtableSize = (2 + fieldCount) * Short.BYTES;
        pad(vtableSize, TABLE_ALIGNMENT);
        output.writeShort(vtableSize);
        output.writeShort(tableSize);
        for (int fieldOffset : fieldOffsets) {
            output.writeShort(fieldOffset);
        }

        int start = output.size();
        output.writeInt(vtableSize);
        output.writeZero(tableSize - Integer.BYTES);
        table.fields().forEach((id, value) -> {
            int position = start + fieldOffsets[id];
            if (value instanceof Scalar scalar) {
                writeScalar(position, scalar);
            }
            else {
                writeReferenced(position, value);
            }
        });
        return start;
    }

    private void writeScalar(int position, Scalar scalar)
    {
        Slice slice = output.getUnderlyingSlice();
        switch (scalar.size()) {
            case Byte.BYTES -> slice.setByte(position, (int) scalar.value());
            case Short.BYTES -> slice.setShort(position, (int) scalar.value());
            case Integer.BYTES -> slice.setInt(position, (int) scalar.value());
            case Long.BYTES -> slice.setLong(position, scalar.value());
            default -> throw new IllegalArgumentException("Unsupported size: " + scalar.size());
        }
    }

    private int writeTables(Tables tables)
    {
        pad(0, Integer.BYTES);
        int start = output.size();
        output.writeInt(tables.tables().size());
        output.writeZero(tables.tables().size() * REFERENCE_SIZE);
        int referencePosition = start + Integer.BYTES;
        for (Table table : tables.tables()) {
            writeReferenced(referencePosition, table);
            referencePosition += REFERENCE_SIZE;
        }
        return start;
    }

    private int writeText(Text text)
    {
        Slice bytes = utf8Slice(text.text());
        pad(0, Integer.BYTES);
        int start = output.size();
        output.writeInt(bytes.length());
        output.writeBytes(bytes);
        output.writeByte(0);
        return start;
    }

    private int writeLongPairs(LongPairs pairs)
    {
        // the first pair is aligned, and not the count before it
        pad(Integer.BYTES, Long.BYTES);
        int start = output.size();
        output.writeInt(pairs.values().length / 2);
        for (long value : pairs.values()) {
            output.writeLong(value);
        }
        return start;
    }

    /// Fills up the output, so that the position after the next bytes is aligned.
    private void pad(int nextBytes, int alignment)
    {
        int end = output.size() + nextBytes;
        output.writeZero(align(end, alignment) - end);
    }

    private static int align(int position, int alignment)
    {
        return (position + alignment - 1) & -alignment;
    }

    sealed interface Value {}

    record Scalar(int size, long value)
            implements Value
    {
        public static Scalar int8(int value)
        {
            return new Scalar(Byte.BYTES, value);
        }

        public static Scalar int16(int value)
        {
            return new Scalar(Short.BYTES, value);
        }

        public static Scalar int32(int value)
        {
            return new Scalar(Integer.BYTES, value);
        }

        public static Scalar int64(long value)
        {
            return new Scalar(Long.BYTES, value);
        }
    }

    record Text(String text)
            implements Value
    {
        Text
        {
            requireNonNull(text, "text is null");
        }
    }

    /// Values by the ID of their field. A field without a value has its default.
    record Table(ImmutableSortedMap<Integer, Value> fields)
            implements Value
    {
        Table
        {
            requireNonNull(fields, "fields is null");
        }

        Table(Map<Integer, Value> fields)
        {
            this(ImmutableSortedMap.copyOf(fields));
        }
    }

    record Tables(List<Table> tables)
            implements Value
    {
        Tables
        {
            tables = ImmutableList.copyOf(tables);
        }
    }

    /// A vector of structs with two longs.
    record LongPairs(long[] values)
            implements Value
    {
        LongPairs
        {
            requireNonNull(values, "values is null");
        }
    }
}
