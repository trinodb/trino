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

import io.airlift.slice.Slices;
import io.trino.parquet.reader.SimpleSliceInputStream;
import io.trino.parquet.reader.flat.TestColumnAdapter.ValidityPattern;
import org.apache.parquet.bytes.BytesInput;
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.stream.IntStream;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.parquet.reader.flat.LongColumnAdapter.LONG_ADAPTER;
import static io.trino.parquet.reader.flat.TestColumnAdapter.DICTIONARY_SIZE;
import static io.trino.parquet.reader.flat.TestColumnAdapter.VALIDITY_PATTERNS;
import static io.trino.parquet.reader.flat.TestColumnAdapter.createIds;
import static io.trino.spi.block.Bitmap.allocateWords;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class TestDictionaryDecoder
{
    @Test
    void testReadNullableDictionaryIds()
            throws IOException
    {
        DictionaryDecoder<long[]> decoder = new DictionaryDecoder<>(new long[DICTIONARY_SIZE], LONG_ADAPTER, DICTIONARY_SIZE, true, false);
        for (ValidityPattern pattern : VALIDITY_PATTERNS) {
            for (int offset : new int[] {0, 37}) {
                int[] nonNullIds = createIds(pattern.nonNullCount());
                decoder.init(createPage(7, nonNullIds));

                int[] ids = pattern.createInitialValues(offset, -1);
                decoder.readNullableDictionaryIds(ids, pattern.valueIsValid(offset), offset, nonNullIds.length, pattern.length());
                assertThat(ids)
                        .as("%s, offset %s", pattern.name(), offset)
                        .isEqualTo(pattern.createExpectedValues(offset, -1, nonNullIds, DICTIONARY_SIZE));
            }
        }
    }

    @Test
    void testReadNullableDictionaryIdsWithWrongNonNullCount()
            throws IOException
    {
        long[] valueIsValid = allocateWords(128, true);
        for (int nonNullCount : new int[] {64, 127, 129}) {
            DictionaryDecoder<long[]> decoder = new DictionaryDecoder<>(new long[1], LONG_ADAPTER, 1, true, false);
            decoder.init(createPage(1, new int[200]));
            assertThatThrownBy(() -> decoder.readNullableDictionaryIds(new int[128], valueIsValid, 0, nonNullCount, 128))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Validity bitmap has 128 non-null values, but nonNullCount is %s", nonNullCount);
        }
    }

    @Test
    void testZeroWidthIdsAfterOtherIds()
            throws IOException
    {
        DictionaryDecoder<long[]> decoder = new DictionaryDecoder<>(new long[] {5, 6}, LONG_ADAPTER, 2, true, false);
        decoder.init(createPage(1, IntStream.generate(() -> 1).limit(60).toArray()));
        long[] values = new long[60];
        decoder.read(values, 0, 60);
        assertThat(values).containsOnly(6);

        // Bit width 0, then 8 bit-packed groups of 8 ids
        decoder.init(new SimpleSliceInputStream(Slices.wrappedBuffer(new byte[] {0, (8 << 1) | 1})));
        decoder.read(values, 0, 60);
        assertThat(values).containsOnly(5);
    }

    @Test
    void testRetainedSizeIncludesReusedIds()
    {
        DictionaryDecoder<long[]> decoder = new DictionaryDecoder<>(new long[] {5, 6}, LONG_ADAPTER, 2, true, false);
        // Bit width 1, then one run of 30000 ids with value 1
        decoder.init(new SimpleSliceInputStream(Slices.wrappedBuffer(new byte[] {1, (byte) 0xE0, (byte) 0xD4, 3, 1})));
        long initialSize = decoder.getRetainedSizeInBytes();

        long[] values = new long[2000];
        decoder.read(values, 0, 2000);
        assertThat(values).containsOnly(6);
        long sizeWithIds = initialSize - sizeOfIntArray(0) + sizeOfIntArray(2000);
        assertThat(decoder.getRetainedSizeInBytes()).isEqualTo(sizeWithIds);

        decoder.read(new long[100], 0, 100);
        assertThat(decoder.getRetainedSizeInBytes()).isEqualTo(sizeWithIds);

        // The array of a read this large is not retained
        values = new long[20_000];
        decoder.read(values, 0, 20_000);
        assertThat(values).containsOnly(6);
        assertThat(decoder.getRetainedSizeInBytes()).isEqualTo(sizeWithIds);
    }

    /// Creates the data of a dictionary-encoded page, which is the bit width followed by the encoded ids
    private static SimpleSliceInputStream createPage(int bitWidth, int[] ids)
            throws IOException
    {
        RunLengthBitPackingHybridEncoder encoder = new RunLengthBitPackingHybridEncoder(bitWidth, 1024, 1024, HeapByteBufferAllocator.getInstance());
        for (int id : ids) {
            encoder.writeInt(id);
        }
        byte[] page = BytesInput.concat(BytesInput.from(new byte[] {(byte) bitWidth}), encoder.toBytes()).toByteArray();
        return new SimpleSliceInputStream(Slices.wrappedBuffer(page));
    }
}
