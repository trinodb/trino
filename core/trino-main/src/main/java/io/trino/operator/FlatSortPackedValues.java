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
package io.trino.operator;

import io.airlift.slice.Slice;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Optional;

import static io.trino.operator.FlatSortRowLayout.VARIABLE_WIDTH_OUTPUT_BYTES;
import static io.trino.operator.FlatSortRowLayout.isByteString;
import static io.trino.operator.FlatSortRowLayout.isNull;
import static java.lang.Math.addExact;
import static java.nio.ByteOrder.LITTLE_ENDIAN;

/**
 * The packed values of the ARRAY, ARRAY of ROW and MAP columns of a {@link FlatSortRowLayout}: a value of
 * {@code n > 0} elements (or entries) occupies its column's bytes in the row's variable-width region, holding, when
 * any element is null, null bitmaps of {@code ceil(n / 8)} bytes each (the elements of an array; the rows of an array
 * of rows, then each of their fields; the values of a map), then its sections of {@code n} values: an array's
 * elements, each field of an array's rows, or a map's keys and then its values. A fixed-width section holds the raw
 * little-endian values of its value block class; a string section holds the {@code n} lengths, then the bytes. The
 * generated codec copies each section with the helpers here, so a section of {@code n} values costs one call.
 * <p>
 * The element positions of the write helpers are positions in an element block ({@code elements}, possibly a
 * dictionary over the value block {@code values}); for the fields of an array's rows they are positions in the row
 * block ({@code rows}, possibly a dictionary over a row block whose fields start at {@code rowsBase}), and
 * {@code elements} is the field block. Without rows, {@code rows} is null, {@code rowsDirect} is true and
 * {@code rowsBase} is 0.
 */
final class FlatSortPackedValues
{
    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);
    private static final VarHandle INT_HANDLE = MethodHandles.byteArrayViewVarHandle(int[].class, LITTLE_ENDIAN);
    private static final VarHandle SHORT_HANDLE = MethodHandles.byteArrayViewVarHandle(short[].class, LITTLE_ENDIAN);

    private FlatSortPackedValues() {}

    /**
     * The kind of a section of packed values: the raw values of a fixed-width value block class, or strings.
     */
    enum ElementKind
    {
        BYTE(Byte.BYTES, ByteArrayBlock.class, ByteArrayBlock.SIZE_IN_BYTES_PER_POSITION),
        SHORT(Short.BYTES, ShortArrayBlock.class, ShortArrayBlock.SIZE_IN_BYTES_PER_POSITION),
        INT(Integer.BYTES, IntArrayBlock.class, IntArrayBlock.SIZE_IN_BYTES_PER_POSITION),
        LONG(Long.BYTES, LongArrayBlock.class, LongArrayBlock.SIZE_IN_BYTES_PER_POSITION),
        INT128(Int128.SIZE, Int128ArrayBlock.class, Int128ArrayBlock.SIZE_IN_BYTES_PER_POSITION),
        // a string's own bytes are counted apart from its offset and null flag
        STRING(Integer.BYTES, VariableWidthBlock.class, VARIABLE_WIDTH_OUTPUT_BYTES);

        private final int width;
        private final Class<? extends ValueBlock> valueBlockType;
        private final int outputBytesPerElement;

        ElementKind(int width, Class<? extends ValueBlock> valueBlockType, int outputBytesPerElement)
        {
            this.width = width;
            this.valueBlockType = valueBlockType;
            this.outputBytesPerElement = outputBytesPerElement;
        }

        /**
         * Bytes per element in the section: the value, or the length of a string.
         */
        public int width()
        {
            return width;
        }

        public Class<? extends ValueBlock> valueBlockType()
        {
            return valueBlockType;
        }

        /**
         * Bytes a page builder accounts per output element, without the bytes of a string.
         */
        public int outputBytesPerElement()
        {
            return outputBytesPerElement;
        }

        /**
         * The kind of the values of {@code type} in a packed section, if its value block class has one.
         */
        static Optional<ElementKind> of(Type type)
        {
            if (isByteString(type)) {
                return Optional.of(STRING);
            }
            // other types with variable-width values are not packed
            Class<? extends ValueBlock> valueBlockType = type.getValueBlockType();
            for (ElementKind kind : values()) {
                if (kind != STRING && kind.valueBlockType == valueBlockType) {
                    return Optional.of(kind);
                }
            }
            return Optional.empty();
        }
    }

    /**
     * Bytes of one null bitmap of a packed value of {@code length} elements.
     */
    @UsedByGeneratedCode
    static int nullBitmapBytes(int length)
    {
        return (length + 7) >>> 3;
    }

    /**
     * The position in the value block of element {@code element}.
     */
    private static int valuePosition(Block elements, boolean elementsDirect, Block rows, boolean rowsDirect, int rowsBase, int element)
    {
        int position = rowsDirect ? element : rows.getUnderlyingValuePosition(element);
        position += rowsBase;
        return elementsDirect ? position : elements.getUnderlyingValuePosition(position);
    }

    // ingest

    /**
     * Whether one of the {@code length} elements from {@code start} is null in the validity bitmap {@code valid} at raw
     * bit offset {@code validBase}.
     */
    @UsedByGeneratedCode
    static boolean hasNull(long[] valid, int validBase, Block elements, boolean elementsDirect, Block rows, boolean rowsDirect, int rowsBase, int start, int length)
    {
        if (valid == null) {
            return false;
        }
        for (int i = 0; i < length; i++) {
            if (!Bitmap.isSet(valid, validBase, valuePosition(elements, elementsDirect, rows, rowsDirect, rowsBase, start + i))) {
                return true;
            }
        }
        return false;
    }

    /**
     * Sets the bits of the null elements in the null bitmap at {@code nullOffset} of {@code chunk}.
     */
    @UsedByGeneratedCode
    static void writeNulls(long[] valid, int validBase, Block elements, boolean elementsDirect, int start, int length, byte[] chunk, int nullOffset)
    {
        if (valid == null) {
            return;
        }
        for (int i = 0; i < length; i++) {
            if (!Bitmap.isSet(valid, validBase, valuePosition(elements, elementsDirect, null, true, 0, start + i))) {
                setNullBit(chunk, nullOffset, i);
            }
        }
    }

    /**
     * Bytes of the non-null strings among the {@code length} elements from {@code start}.
     */
    @UsedByGeneratedCode
    static int stringBytes(VariableWidthBlock values, Block elements, boolean elementsDirect, Block rows, boolean rowsDirect, int rowsBase, int start, int length)
    {
        int[] offsets = values.getRawOffsets();
        int base = values.getRawArrayBase();
        long[] valid = values.getRawValueIsValid();
        if (valid == null && elementsDirect && rowsDirect) {
            // the strings of adjacent positions are adjacent
            int first = base + rowsBase + start;
            return offsets[first + length] - offsets[first];
        }
        int bytes = 0;
        for (int i = 0; i < length; i++) {
            int position = valuePosition(elements, elementsDirect, rows, rowsDirect, rowsBase, start + i);
            if (valid == null || Bitmap.isSet(valid, base, position)) {
                bytes = addExact(bytes, offsets[base + position + 1] - offsets[base + position]);
            }
        }
        return bytes;
    }

    /**
     * Writes the section of the {@code length} elements from {@code start} at {@code offset} of {@code chunk}, and with
     * {@code nullOffset >= 0}, sets the bits of the null elements in the null bitmap there. Returns the offset after the
     * section.
     */
    @UsedByGeneratedCode
    static int writeBytes(
            ByteArrayBlock values,
            Block elements,
            boolean elementsDirect,
            Block rows,
            boolean rowsDirect,
            int rowsBase,
            int start,
            int length,
            byte[] chunk,
            int offset,
            int nullOffset)
    {
        byte[] raw = values.getRawValues();
        int base = values.getRawValuesOffset();
        long[] valid = nullOffset < 0 ? null : values.getRawValueIsValid();
        if (valid == null && elementsDirect && rowsDirect) {
            System.arraycopy(raw, base + rowsBase + start, chunk, offset, length);
            return offset + length;
        }
        for (int i = 0; i < length; i++) {
            int position = valuePosition(elements, elementsDirect, rows, rowsDirect, rowsBase, start + i);
            if (valid != null && !Bitmap.isSet(valid, base, position)) {
                setNullBit(chunk, nullOffset, i);
            }
            else {
                chunk[offset + i] = raw[base + position];
            }
        }
        return offset + length;
    }

    /**
     * {@link #writeBytes} for {@link ShortArrayBlock} values.
     */
    @UsedByGeneratedCode
    static int writeShorts(
            ShortArrayBlock values,
            Block elements,
            boolean elementsDirect,
            Block rows,
            boolean rowsDirect,
            int rowsBase,
            int start,
            int length,
            byte[] chunk,
            int offset,
            int nullOffset)
    {
        short[] raw = values.getRawValues();
        int base = values.getRawValuesOffset();
        long[] valid = nullOffset < 0 ? null : values.getRawValueIsValid();
        for (int i = 0; i < length; i++) {
            int position = valuePosition(elements, elementsDirect, rows, rowsDirect, rowsBase, start + i);
            if (valid != null && !Bitmap.isSet(valid, base, position)) {
                setNullBit(chunk, nullOffset, i);
            }
            else {
                SHORT_HANDLE.set(chunk, offset + i * Short.BYTES, raw[base + position]);
            }
        }
        return offset + length * Short.BYTES;
    }

    /**
     * {@link #writeBytes} for {@link IntArrayBlock} values.
     */
    @UsedByGeneratedCode
    static int writeInts(
            IntArrayBlock values,
            Block elements,
            boolean elementsDirect,
            Block rows,
            boolean rowsDirect,
            int rowsBase,
            int start,
            int length,
            byte[] chunk,
            int offset,
            int nullOffset)
    {
        int[] raw = values.getRawValues();
        int base = values.getRawValuesOffset();
        long[] valid = nullOffset < 0 ? null : values.getRawValueIsValid();
        for (int i = 0; i < length; i++) {
            int position = valuePosition(elements, elementsDirect, rows, rowsDirect, rowsBase, start + i);
            if (valid != null && !Bitmap.isSet(valid, base, position)) {
                setNullBit(chunk, nullOffset, i);
            }
            else {
                INT_HANDLE.set(chunk, offset + i * Integer.BYTES, raw[base + position]);
            }
        }
        return offset + length * Integer.BYTES;
    }

    /**
     * {@link #writeBytes} for {@link LongArrayBlock} values.
     */
    @UsedByGeneratedCode
    static int writeLongs(
            LongArrayBlock values,
            Block elements,
            boolean elementsDirect,
            Block rows,
            boolean rowsDirect,
            int rowsBase,
            int start,
            int length,
            byte[] chunk,
            int offset,
            int nullOffset)
    {
        long[] raw = values.getRawValues();
        int base = values.getRawValuesOffset();
        long[] valid = nullOffset < 0 ? null : values.getRawValueIsValid();
        for (int i = 0; i < length; i++) {
            int position = valuePosition(elements, elementsDirect, rows, rowsDirect, rowsBase, start + i);
            if (valid != null && !Bitmap.isSet(valid, base, position)) {
                setNullBit(chunk, nullOffset, i);
            }
            else {
                LONG_HANDLE.set(chunk, offset + i * Long.BYTES, raw[base + position]);
            }
        }
        return offset + length * Long.BYTES;
    }

    /**
     * {@link #writeBytes} for {@link Int128ArrayBlock} values: the high then the low half of each.
     */
    @UsedByGeneratedCode
    static int writeInt128s(
            Int128ArrayBlock values,
            Block elements,
            boolean elementsDirect,
            Block rows,
            boolean rowsDirect,
            int rowsBase,
            int start,
            int length,
            byte[] chunk,
            int offset,
            int nullOffset)
    {
        long[] raw = values.getRawValues();
        int base = values.getRawOffset();
        long[] valid = nullOffset < 0 ? null : values.getRawValueIsValid();
        for (int i = 0; i < length; i++) {
            int position = valuePosition(elements, elementsDirect, rows, rowsDirect, rowsBase, start + i);
            if (valid != null && !Bitmap.isSet(valid, base, position)) {
                setNullBit(chunk, nullOffset, i);
            }
            else {
                int index = (base + position) * 2;
                LONG_HANDLE.set(chunk, offset + i * Int128.SIZE, raw[index]);
                LONG_HANDLE.set(chunk, offset + i * Int128.SIZE + Long.BYTES, raw[index + 1]);
            }
        }
        return offset + length * Int128.SIZE;
    }

    /**
     * {@link #writeBytes} for {@link VariableWidthBlock} values: the length of each string, 0 for a null one, then the
     * bytes of all of them.
     */
    @UsedByGeneratedCode
    static int writeStrings(
            VariableWidthBlock values,
            Block elements,
            boolean elementsDirect,
            Block rows,
            boolean rowsDirect,
            int rowsBase,
            int start,
            int length,
            byte[] chunk,
            int offset,
            int nullOffset)
    {
        Slice rawSlice = values.getRawSlice();
        byte[] rawBytes = rawSlice.byteArray();
        int rawBytesOffset = rawSlice.byteArrayOffset();
        int[] offsets = values.getRawOffsets();
        int base = values.getRawArrayBase();
        long[] valid = nullOffset < 0 ? null : values.getRawValueIsValid();
        int dataOffset = offset + length * Integer.BYTES;
        if (valid == null && elementsDirect && rowsDirect) {
            // the strings of adjacent positions are adjacent
            int first = base + rowsBase + start;
            for (int i = 0; i < length; i++) {
                INT_HANDLE.set(chunk, offset + i * Integer.BYTES, offsets[first + i + 1] - offsets[first + i]);
            }
            int bytes = offsets[first + length] - offsets[first];
            System.arraycopy(rawBytes, rawBytesOffset + offsets[first], chunk, dataOffset, bytes);
            return dataOffset + bytes;
        }
        for (int i = 0; i < length; i++) {
            int position = valuePosition(elements, elementsDirect, rows, rowsDirect, rowsBase, start + i);
            if (valid != null && !Bitmap.isSet(valid, base, position)) {
                setNullBit(chunk, nullOffset, i);
                continue;
            }
            int stringStart = offsets[base + position];
            int stringLength = offsets[base + position + 1] - stringStart;
            INT_HANDLE.set(chunk, offset + i * Integer.BYTES, stringLength);
            System.arraycopy(rawBytes, rawBytesOffset + stringStart, chunk, dataOffset, stringLength);
            dataOffset += stringLength;
        }
        return dataOffset;
    }

    private static void setNullBit(byte[] chunk, int nullOffset, int index)
    {
        chunk[nullOffset + (index >>> 3)] |= (byte) (1 << (index & 7));
    }

    // output

    /**
     * Clears the bits of {@code valid} from {@code start} on for the elements set in the null bitmap at
     * {@code nullOffset} of {@code chunk}.
     */
    @UsedByGeneratedCode
    static void readNulls(byte[] chunk, int nullOffset, int length, long[] valid, int start)
    {
        for (int i = 0; i < length; i++) {
            if (isNull(chunk, nullOffset + (i >>> 3), 1 << (i & 7))) {
                Bitmap.clear(valid, 0, start + i);
            }
        }
    }

    /**
     * Copies the section of {@code length} values at {@code offset} of {@code chunk} to {@code values} from
     * {@code start} on, and returns the offset after the section.
     */
    @UsedByGeneratedCode
    static int readBytes(byte[] chunk, int offset, int length, byte[] values, int start)
    {
        System.arraycopy(chunk, offset, values, start, length);
        return offset + length;
    }

    @UsedByGeneratedCode
    static int readShorts(byte[] chunk, int offset, int length, short[] values, int start)
    {
        for (int i = 0; i < length; i++) {
            values[start + i] = (short) SHORT_HANDLE.get(chunk, offset + i * Short.BYTES);
        }
        return offset + length * Short.BYTES;
    }

    @UsedByGeneratedCode
    static int readInts(byte[] chunk, int offset, int length, int[] values, int start)
    {
        for (int i = 0; i < length; i++) {
            values[start + i] = (int) INT_HANDLE.get(chunk, offset + i * Integer.BYTES);
        }
        return offset + length * Integer.BYTES;
    }

    @UsedByGeneratedCode
    static int readLongs(byte[] chunk, int offset, int length, long[] values, int start)
    {
        for (int i = 0; i < length; i++) {
            values[start + i] = (long) LONG_HANDLE.get(chunk, offset + i * Long.BYTES);
        }
        return offset + length * Long.BYTES;
    }

    /**
     * {@link #readLongs} for {@link Int128ArrayBlock} values, two longs each.
     */
    @UsedByGeneratedCode
    static int readInt128s(byte[] chunk, int offset, int length, long[] values, int start)
    {
        return readLongs(chunk, offset, length * 2, values, start * 2);
    }

    /**
     * Copies the section of {@code length} strings at {@code offset} of {@code chunk} to the string output from element
     * {@code start} on, whose offset is already in {@code offsets[start]}, and returns the offset after the section.
     */
    @UsedByGeneratedCode
    static int readStrings(byte[] chunk, int offset, int length, int[] offsets, byte[] bytes, int start)
    {
        int first = offsets[start];
        int end = first;
        for (int i = 0; i < length; i++) {
            end += (int) INT_HANDLE.get(chunk, offset + i * Integer.BYTES);
            offsets[start + i + 1] = end;
        }
        int dataOffset = offset + length * Integer.BYTES;
        System.arraycopy(chunk, dataOffset, bytes, first, end - first);
        return dataOffset + end - first;
    }
}
