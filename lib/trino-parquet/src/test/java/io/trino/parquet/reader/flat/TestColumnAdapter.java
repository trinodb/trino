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
package io.trino.parquet.reader.flat;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static io.trino.parquet.reader.flat.BinaryColumnAdapter.BINARY_ADAPTER;
import static io.trino.parquet.reader.flat.BitColumnAdapter.BIT_ADAPTER;
import static io.trino.parquet.reader.flat.ByteColumnAdapter.BYTE_ADAPTER;
import static io.trino.parquet.reader.flat.Fixed12ColumnAdapter.FIXED12_ADAPTER;
import static io.trino.parquet.reader.flat.Int128ColumnAdapter.INT128_ADAPTER;
import static io.trino.parquet.reader.flat.IntColumnAdapter.INT_ADAPTER;
import static io.trino.parquet.reader.flat.LongColumnAdapter.LONG_ADAPTER;
import static io.trino.parquet.reader.flat.ShortColumnAdapter.SHORT_ADAPTER;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.orPackedBits;
import static io.trino.spi.block.Bitmap.set;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestColumnAdapter
{
    // The adapters that share the default unpackNullValues
    private static final List<ColumnAdapter<?>> FIXED_WIDTH_ADAPTERS = List.of(BYTE_ADAPTER, SHORT_ADAPTER, INT_ADAPTER, LONG_ADAPTER, INT128_ADAPTER, FIXED12_ADAPTER);
    private static final long[] VALIDITY_WORDS = {
            // Zero, one, two, and three transitions, each starting once with nulls and once with values
            0L,
            ~0L,
            0xFFFF_FFFF_FFF0_0000L,
            0x0000_0000_000F_FFFFL,
            0x0000_0FFF_FFC0_0000L,
            0xFFFF_F000_003F_FFFFL,
            0xFFFF_0000_FFFF_0000L,
            0x0000_FFFF_0000_FFFFL,
            // Scattered nulls with all combinations of four validity bits. Exactly half of the positions are valid, and
            // the word ends once with values and once with nulls.
            0xFEDC_BA98_7654_3210L,
            ~0xFEDC_BA98_7654_3210L,
            // Scattered nulls with a quarter of the positions valid, ending with a value
            0x8421_8421_8421_8421L,
            // Scattered nulls with three quarters of the positions valid, ending with a null
            0x7BDE_7BDE_7BDE_7BDEL,
    };
    // Positions after the batch, which must not be written
    private static final int DESTINATION_PADDING = 5;

    @Test
    void testUnpackNullValues()
    {
        for (ColumnAdapter<?> adapter : FIXED_WIDTH_ADAPTERS) {
            assertUnpackNullValues(adapter, 0);
            assertUnpackNullValues(adapter, 3);
        }
    }

    private static <T> void assertUnpackNullValues(ColumnAdapter<T> adapter, int destinationOffset)
    {
        int maxPositionCount = VALIDITY_WORDS.length * Long.SIZE;
        long[] valueIsValid = allocateWords(destinationOffset + maxPositionCount, false);
        for (int word = 0; word < VALIDITY_WORDS.length; word++) {
            orPackedBits(valueIsValid, destinationOffset, word * Long.SIZE, VALIDITY_WORDS[word], Long.SIZE);
        }

        // Every length, so the packed values end at every place in every kind of word
        for (int positionCount = 0; positionCount <= maxPositionCount; positionCount++) {
            int nonNullCount = countNonNull(valueIsValid, destinationOffset, positionCount);
            T destination = createUnwrittenBuffer(adapter, destinationOffset + positionCount);
            T source = adapter.createTemporaryBuffer(0, nonNullCount, destination);
            fillWithDistinctValues(source);

            adapter.unpackNullValues(source, destination, valueIsValid, destinationOffset, nonNullCount, positionCount);

            assertExpanded(adapter, source, 0, destination, valueIsValid, destinationOffset, positionCount);
        }
    }

    @Test
    void testCopyScatteredValues()
    {
        for (ColumnAdapter<?> adapter : FIXED_WIDTH_ADAPTERS) {
            for (int sourceIndex : new int[] {0, 7}) {
                assertCopyScatteredValues(adapter, sourceIndex, 0, 0);
                for (long validBits : VALIDITY_WORDS) {
                    assertCopyScatteredValues(adapter, sourceIndex, validBits, Long.SIZE);
                }
            }
            assertCopyScatteredValuesRejected(adapter, 0, -1);
            assertCopyScatteredValuesRejected(adapter, 0, Long.SIZE + 1);
            assertCopyScatteredValuesRejected(adapter, 1, 0);
            assertCopyScatteredValuesRejected(adapter, 1L << 10, 10);
        }

        assertThatThrownBy(() -> BINARY_ADAPTER.copyScatteredValues(new BinaryBuffer(1), 0, new BinaryBuffer(1), 0, 1, 1))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> BIT_ADAPTER.copyScatteredValues(new BitBuffer(1), 0, new BitBuffer(1), 0, 1, 1))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    private static <T> void assertCopyScatteredValues(ColumnAdapter<T> adapter, int sourceIndex, long validBits, int length)
    {
        T destination = createUnwrittenBuffer(adapter, length);
        T source = adapter.createTemporaryBuffer(0, sourceIndex + Long.bitCount(validBits), destination);
        fillWithDistinctValues(source);

        adapter.copyScatteredValues(source, sourceIndex, destination, 0, validBits, length);

        assertExpanded(adapter, source, sourceIndex, destination, new long[] {validBits}, 0, length);
    }

    private static <T> void assertCopyScatteredValuesRejected(ColumnAdapter<T> adapter, long validBits, int length)
    {
        // Large enough that only the validity word is wrong
        T buffer = adapter.createBuffer(2 * Long.SIZE);
        assertThatThrownBy(() -> adapter.copyScatteredValues(buffer, 0, buffer, 0, validBits, length))
                .as("%s with validity %s and length %s", adapter.getClass().getSimpleName(), validBits, length)
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static <T> void assertExpanded(ColumnAdapter<T> adapter, T source, int sourceIndex, T destination, long[] valueIsValid, int destinationOffset, int positionCount)
    {
        T expected = createUnwrittenBuffer(adapter, destinationOffset + positionCount);
        for (int position = destinationOffset; position < destinationOffset + positionCount; position++) {
            if (isSet(valueIsValid, 0, position)) {
                adapter.copyValue(source, sourceIndex, expected, position);
                sourceIndex++;
            }
            else {
                // The value at a null position is undefined
                adapter.copyValue(destination, position, expected, position);
            }
        }
        assertThat(destination)
                .as("%s with %s positions at offset %s", adapter.getClass().getSimpleName(), positionCount, destinationOffset)
                .isEqualTo(expected);
    }

    // Every byte changes from one value to the next, so a single wrong byte is visible
    private static void fillWithDistinctValues(Object array)
    {
        switch (array) {
            case byte[] values -> {
                for (int i = 0; i < values.length; i++) {
                    values[i] = (byte) (i * 0x05 + 0x44);
                }
            }
            case short[] values -> {
                for (int i = 0; i < values.length; i++) {
                    values[i] = (short) (i * 0x0305 + 0x3344);
                }
            }
            case int[] values -> {
                for (int i = 0; i < values.length; i++) {
                    values[i] = i * 0x0102_0305 + 0x1122_3344;
                }
            }
            case long[] values -> {
                for (int i = 0; i < values.length; i++) {
                    values[i] = i * 0x0102_0305_0709_0B0DL + 0x1122_3344_5566_7788L;
                }
            }
            default -> throw new IllegalArgumentException("Unsupported array type: " + array.getClass());
        }
    }

    private static <T> T createUnwrittenBuffer(ColumnAdapter<T> adapter, int positionCount)
    {
        T buffer = adapter.createBuffer(positionCount + DESTINATION_PADDING);
        switch (buffer) {
            case byte[] values -> Arrays.fill(values, (byte) -1);
            case short[] values -> Arrays.fill(values, (short) -1);
            case int[] values -> Arrays.fill(values, -1);
            case long[] values -> Arrays.fill(values, -1);
            default -> throw new IllegalArgumentException("Unsupported array type: " + buffer.getClass());
        }
        return buffer;
    }

    @Test
    void testUnpackBinaryNullValuesWithTrailingNullInFragmentedWord()
    {
        int positionCount = Long.SIZE;
        int nonNullCount = positionCount / 2;
        long[] valueIsValid = alternatingValidity(positionCount);
        BinaryBuffer source = new BinaryBuffer(nonNullCount);
        BinaryBuffer destination = new BinaryBuffer(positionCount);
        for (int index = 0; index <= nonNullCount; index++) {
            source.getOffsets()[index] = index * 10;
        }

        BINARY_ADAPTER.unpackNullValues(source, destination, valueIsValid, 0, nonNullCount, positionCount);

        for (int position = 0; position <= positionCount; position++) {
            assertThat(destination.getOffsets()[position]).isEqualTo((position + 1) / 2 * 10);
        }
    }

    @Test
    void testUnpackBitNullValues()
    {
        int positionCount = 129;
        long[] valueIsValid = alternatingValidity(positionCount);
        int nonNullCount = (positionCount + 1) / 2;
        BitBuffer source = new BitBuffer(nonNullCount);
        BitBuffer destination = new BitBuffer(positionCount);
        for (int position = 0; position < nonNullCount; position += 3) {
            set(source.getValues(), 0, position);
        }

        BIT_ADAPTER.unpackNullValues(source, destination, valueIsValid, 0, nonNullCount, positionCount);

        int sourcePosition = 0;
        for (int position = 0; position < positionCount; position++) {
            boolean expected = false;
            if (isSet(valueIsValid, 0, position)) {
                expected = sourcePosition % 3 == 0;
                sourcePosition++;
            }
            assertThat(isSet(destination.getValues(), 0, position)).isEqualTo(expected);
        }
    }

    private static long[] alternatingValidity(int positionCount)
    {
        long[] valueIsValid = allocateWords(positionCount, false);
        for (int position = 0; position < positionCount; position += 2) {
            set(valueIsValid, 0, position);
        }
        return valueIsValid;
    }

    private static int countNonNull(long[] valueIsValid, int destinationOffset, int positionCount)
    {
        return (int) IntStream.range(destinationOffset, destinationOffset + positionCount)
                .filter(position -> isSet(valueIsValid, 0, position))
                .count();
    }
}
