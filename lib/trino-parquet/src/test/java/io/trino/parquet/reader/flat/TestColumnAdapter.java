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

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Bytes;
import com.google.common.primitives.Ints;
import com.google.common.primitives.Longs;
import com.google.common.primitives.Shorts;
import io.airlift.slice.Slice;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;
import java.util.function.Function;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.Slices.EMPTY_SLICE;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.parquet.reader.flat.BinaryColumnAdapter.BINARY_ADAPTER;
import static io.trino.parquet.reader.flat.BitColumnAdapter.BIT_ADAPTER;
import static io.trino.parquet.reader.flat.ByteColumnAdapter.BYTE_ADAPTER;
import static io.trino.parquet.reader.flat.Fixed12ColumnAdapter.FIXED12_ADAPTER;
import static io.trino.parquet.reader.flat.Int128ColumnAdapter.INT128_ADAPTER;
import static io.trino.parquet.reader.flat.IntColumnAdapter.INT_ADAPTER;
import static io.trino.parquet.reader.flat.LongColumnAdapter.LONG_ADAPTER;
import static io.trino.parquet.reader.flat.ShortColumnAdapter.SHORT_ADAPTER;
import static io.trino.spi.block.Bitmap.allocateWords;
import static io.trino.spi.block.Bitmap.copyBits;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.orPackedBits;
import static io.trino.spi.block.Bitmap.set;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestColumnAdapter
{
    private static final List<FixedWidthColumnAdapter<?>> FIXED_WIDTH_ADAPTERS = List.of(BYTE_ADAPTER, SHORT_ADAPTER, INT_ADAPTER, LONG_ADAPTER, INT128_ADAPTER, FIXED12_ADAPTER);
    private static final long[] VALIDITY_WORDS = {
            // Zero, one, two, and three transitions, each starting once with nulls and once with values
            0L,
            ~0L,
            // A second word without nulls, because adjacent ones are copied in one call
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
            // Adjacent words without nulls that follow other values, so their copy does not start at the first value
            ~0L,
            ~0L,
            ~0L,
    };
    // Positions after the batch, which must not be written
    private static final int DESTINATION_PADDING = 5;

    static final int DICTIONARY_SIZE = 97;

    static final List<ValidityPattern> VALIDITY_PATTERNS = ImmutableList.of(
            new ValidityPattern("63 valid", 63, -1L),
            new ValidityPattern("64 valid", 64, -1L),
            new ValidityPattern("65 valid", 65, -1L, -1L),
            new ValidityPattern("63 null", 63, 0),
            new ValidityPattern("64 null", 64, 0),
            new ValidityPattern("65 null", 65, 0, 0),
            new ValidityPattern("valid words and a partial word", 200, -1L, -1L, -1L, -1L),
            new ValidityPattern("valid words between null words", 384, 0, 0, -1L, -1L, 0, -1L),
            new ValidityPattern("valid words next to runs", 320, 0x0000_FFFF_0000_FFFFL, -1L, -1L, 0x7FFF_FFFF_FFFF_FFFFL, -1L),
            new ValidityPattern("valid words next to scattered values", 320, 0xAAAA_AAAA_AAAA_AAAAL, -1L, -1L, 0x5555_5555_5555_5555L, -1L),
            new ValidityPattern("only bit 63 valid", 192, 1L << 63, -1L, 1L << 63),
            new ValidityPattern("trailing nulls", 192, 0x00FFL, 0x00FFL, 0),
            new ValidityPattern("7 transitions", 128, 0xFF00_FF00_FF00_FF00L, 0x00FF_00FF_00FF_00FFL),
            new ValidityPattern("8 transitions", 128, 0x7F00_FF00_FF00_FF00L, 0x80FF_00FF_00FF_00FFL),
            new ValidityPattern("scattered values in a partial word", 126, -1L, 0x5555_5555_5555_5555L),
            new ValidityPattern("scattered nulls at the end", 64, 0x7BDE_7BDE_7BDE_7BDEL));

    @Test
    void testUnpackNullValues()
    {
        for (FixedWidthColumnAdapter<?> adapter : FIXED_WIDTH_ADAPTERS) {
            assertUnpackNullValues(adapter, 0);
            assertUnpackNullValues(adapter, 3);
        }
    }

    private static <T> void assertUnpackNullValues(FixedWidthColumnAdapter<T> adapter, int destinationOffset)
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
        for (FixedWidthColumnAdapter<?> adapter : FIXED_WIDTH_ADAPTERS) {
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
    }

    private static <T> void assertCopyScatteredValues(FixedWidthColumnAdapter<T> adapter, int sourceIndex, long validBits, int length)
    {
        T destination = createUnwrittenBuffer(adapter, length);
        T source = adapter.createTemporaryBuffer(0, sourceIndex + Long.bitCount(validBits), destination);
        fillWithDistinctValues(source);

        adapter.copyScatteredValues(source, sourceIndex, destination, 0, validBits, length);

        assertExpanded(adapter, source, sourceIndex, destination, new long[] {validBits}, 0, length);
    }

    private static <T> void assertCopyScatteredValuesRejected(FixedWidthColumnAdapter<T> adapter, long validBits, int length)
    {
        // Large enough that only the validity word is wrong
        T buffer = adapter.createBuffer(2 * Long.SIZE);
        assertThatThrownBy(() -> adapter.copyScatteredValues(buffer, 0, buffer, 0, validBits, length))
                .as("%s with validity %s and length %s", adapter.getClass().getSimpleName(), validBits, length)
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static <T> void assertExpanded(FixedWidthColumnAdapter<T> adapter, T source, int sourceIndex, T destination, long[] valueIsValid, int destinationOffset, int positionCount)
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

    @Test
    void testDecodeNullableDictionaryIds()
    {
        for (ValidityPattern pattern : VALIDITY_PATTERNS) {
            for (int offset : new int[] {0, 37}) {
                assertDecodeNullableDictionaryIds(BIT_ADAPTER, TestColumnAdapter::createBitBuffer, pattern, offset);
                assertDecodeNullableDictionaryIds(BYTE_ADAPTER, values -> Bytes.toArray(Ints.asList(values)), pattern, offset);
                assertDecodeNullableDictionaryIds(SHORT_ADAPTER, values -> Shorts.toArray(Ints.asList(values)), pattern, offset);
                assertDecodeNullableDictionaryIds(INT_ADAPTER, int[]::clone, pattern, offset);
                assertDecodeNullableDictionaryIds(LONG_ADAPTER, values -> Longs.toArray(Ints.asList(values)), pattern, offset);
                assertDecodeNullableDictionaryIds(FIXED12_ADAPTER, values -> IntStream.of(values).flatMap(value -> IntStream.of(value, value + 1000, value + 2000)).toArray(), pattern, offset);
                assertDecodeNullableDictionaryIds(INT128_ADAPTER, values -> IntStream.of(values).flatMap(value -> IntStream.of(value, value + 1000)).asLongStream().toArray(), pattern, offset);
                assertDecodeNullableBinaryDictionaryIds(pattern, offset);
            }
        }
    }

    private static <T> void assertDecodeNullableDictionaryIds(ColumnAdapter<T> adapter, Function<int[], T> bufferFactory, ValidityPattern pattern, int offset)
    {
        T dictionary = bufferFactory.apply(IntStream.range(0, DICTIONARY_SIZE).toArray());
        int nonNullCount = pattern.nonNullCount();
        int[] ids = createIds(nonNullCount);
        // A boolean is the lowest bit of the value, so both a set and a clear bit are tested as the initial value
        for (int initialValue : new int[] {-1, -2}) {
            // Null positions are not written, except that booleans clear them when the batch has a non-null value
            int nullValue = initialValue;
            if (adapter instanceof BitColumnAdapter && nonNullCount > 0) {
                nullValue = 0;
            }
            T values = bufferFactory.apply(pattern.createInitialValues(offset, initialValue));
            adapter.decodeNullableDictionaryIds(values, pattern.valueIsValid(offset), offset, nonNullCount, pattern.length(), ids, dictionary);
            assertThat(values)
                    .as("%s, %s, offset %s, initial value %s", adapter.getClass().getSimpleName(), pattern.name(), offset, initialValue)
                    .usingRecursiveComparison()
                    .isEqualTo(bufferFactory.apply(pattern.createExpectedValues(offset, initialValue, ids, nullValue)));
        }
    }

    /// Reads the pattern after `offset` strings that are already in the buffer. Null positions are empty.
    private static void assertDecodeNullableBinaryDictionaryIds(ValidityPattern pattern, int offset)
    {
        // The lengths repeat from 0 to 4, and adjacent values have different characters
        List<Slice> dictionaryValues = IntStream.range(0, DICTIONARY_SIZE)
                .mapToObj(id -> utf8Slice(Character.toString('!' + id % 90).repeat(id % 5)))
                .collect(toImmutableList());
        BinaryBuffer dictionary = new BinaryBuffer(DICTIONARY_SIZE);
        for (int id = 0; id < DICTIONARY_SIZE; id++) {
            dictionary.add(dictionaryValues.get(id), id);
        }

        int bufferLength = offset + pattern.length() + ValidityPattern.TRAILING_POSITIONS;
        BinaryBuffer values = new BinaryBuffer(bufferLength);
        BinaryBuffer expected = new BinaryBuffer(bufferLength);
        Arrays.fill(values.getOffsets(), 1, bufferLength + 1, -1);
        Arrays.fill(expected.getOffsets(), 1, bufferLength + 1, -1);
        for (int position = 0; position < offset; position++) {
            values.add(dictionaryValues.get(position % DICTIONARY_SIZE), position);
            expected.add(dictionaryValues.get(position % DICTIONARY_SIZE), position);
        }

        int[] ids = createIds(pattern.nonNullCount());
        BINARY_ADAPTER.decodeNullableDictionaryIds(values, pattern.valueIsValid(offset), offset, ids.length, pattern.length(), ids, dictionary);

        int idsIndex = 0;
        for (int position = 0; position < pattern.length(); position++) {
            boolean valid = isSet(pattern.words(), 0, position);
            expected.add(valid ? dictionaryValues.get(ids[idsIndex++]) : EMPTY_SLICE, offset + position);
        }
        assertThat(values.getOffsets())
                .as("%s, offset %s", pattern.name(), offset)
                .isEqualTo(expected.getOffsets());
        assertThat(values.asSlice())
                .as("%s, offset %s", pattern.name(), offset)
                .isEqualTo(expected.asSlice());
    }

    @Test
    void testDecodeNullableDictionaryIdsWithWrongNonNullCount()
    {
        assertWrongNonNullCountRejected(LONG_ADAPTER);
        assertWrongNonNullCountRejected(BIT_ADAPTER);
        assertWrongNonNullCountRejected(BINARY_ADAPTER);
    }

    private static <T> void assertWrongNonNullCountRejected(ColumnAdapter<T> adapter)
    {
        long[] valueIsValid = allocateWords(128, true);
        for (int nonNullCount : new int[] {64, 127, 129}) {
            assertThatThrownBy(() -> adapter.decodeNullableDictionaryIds(adapter.createBuffer(128), valueIsValid, 0, nonNullCount, 128, new int[200], adapter.createBuffer(1)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Validity bitmap has 128 non-null values, but nonNullCount is %s", nonNullCount);
        }
    }

    /// Returns ids in an irregular order, so that values from wrong ids are detected
    static int[] createIds(int count)
    {
        return IntStream.range(0, count)
                .map(index -> index * 31 % DICTIONARY_SIZE)
                .toArray();
    }

    private static BitBuffer createBitBuffer(int[] values)
    {
        BitBuffer buffer = new BitBuffer(values.length);
        for (int position = 0; position < values.length; position++) {
            if ((values[position] & 1) != 0) {
                set(buffer.getValues(), 0, position);
            }
        }
        return buffer;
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

    /// Validity of `length` positions, 64 in every word. In the created arrays, more positions come before and after them.
    record ValidityPattern(String name, int length, long... words)
    {
        private static final int TRAILING_POSITIONS = 70;

        int nonNullCount()
        {
            return (int) IntStream.range(0, length)
                    .filter(position -> isSet(words, 0, position))
                    .count();
        }

        /// The positions before and after the pattern are valid, so that reading them is detected
        long[] valueIsValid(int offset)
        {
            long[] valueIsValid = allocateWords(offset + length + TRAILING_POSITIONS, true);
            copyBits(words, 0, valueIsValid, offset, length);
            return valueIsValid;
        }

        int[] createInitialValues(int offset, int initialValue)
        {
            int[] values = new int[offset + length + TRAILING_POSITIONS];
            Arrays.fill(values, initialValue);
            return values;
        }

        int[] createExpectedValues(int offset, int initialValue, int[] nonNullValues, int nullValue)
        {
            int[] values = createInitialValues(offset, initialValue);
            int nonNullIndex = 0;
            for (int position = 0; position < length; position++) {
                values[offset + position] = isSet(words, 0, position) ? nonNullValues[nonNullIndex++] : nullValue;
            }
            return values;
        }
    }
}
