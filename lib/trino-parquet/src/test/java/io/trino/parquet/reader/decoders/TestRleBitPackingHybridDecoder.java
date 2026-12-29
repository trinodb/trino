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
package io.trino.parquet.reader.decoders;

import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.parquet.reader.SimpleSliceInputStream;
import org.apache.parquet.column.values.bitpacking.BytePacker;
import org.apache.parquet.io.ParquetDecodingException;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Random;

import static io.trino.parquet.ParquetReaderUtils.ceilDiv;
import static io.trino.parquet.reader.decoders.IntBitUnpackers.getIntBitUnpacker;
import static io.trino.parquet.reader.decoders.RleBitPackingHybridDecoder.createUnpacker;
import static io.trino.parquet.reader.decoders.Vector128IntBitUnpackers.getVector128IntBitUnpacker;
import static io.trino.parquet.reader.decoders.VectorIntBitUnpackers.getVectorIntBitUnpacker;
import static java.lang.Math.min;
import static org.apache.parquet.column.values.bitpacking.Packer.LITTLE_ENDIAN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestRleBitPackingHybridDecoder
{
    @Test
    public void testUnpackerSelection()
    {
        // Vectorized decoding disabled or unsupported
        assertThat(createUnpacker(5, false, 256)).isSameAs(getIntBitUnpacker(5));
        // Graviton 4 and 5
        assertThat(createUnpacker(5, true, 128)).isSameAs(getVector128IntBitUnpacker(5));
        // x86 with AVX2, Graviton 3
        assertThat(createUnpacker(5, true, 256)).isSameAs(getVectorIntBitUnpacker(5));
        // x86 with AVX-512
        assertThat(createUnpacker(5, true, 512)).isSameAs(getVectorIntBitUnpacker(5));
    }

    @Test
    public void testBitPackedRunLengthLimit()
    {
        // The most groups of 8 values that fit in the limit of 2^31 - 1 values per run
        int[] values = new int[8];
        createDecoder(new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x01, (byte) 0b1010_0101}).read(values, 0, 8);
        assertThat(values).containsExactly(1, 0, 1, 0, 0, 1, 0, 1);

        // One more group
        assertRunTooLong(new byte[] {(byte) 0x81, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x02, (byte) 0b1010_0101}, 268_435_456);
        // The number of values overflows to 8
        assertRunTooLong(new byte[] {(byte) 0x83, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x04, (byte) 0b1010_0101}, 536_870_913);
    }

    private static void assertRunTooLong(byte[] encoded, int groupCount)
    {
        RleBitPackingHybridDecoder decoder = createDecoder(encoded);
        assertThatThrownBy(() -> decoder.read(new int[8], 0, 8))
                .isInstanceOf(ParquetDecodingException.class)
                .hasMessage("Corrupted Parquet file: bit-packed run of %s groups of 8 values is too long", groupCount);
    }

    @Test
    public void testSkipLongTruncatedRun()
    {
        // A bit-packed run of 2^24 groups, but the page holds only 2 of them. With 32 bits per value, the sizes of these skips
        // do not fit in an int.
        byte[] page = new byte[4 + 64];
        page[0] = (byte) 0x81;
        page[1] = (byte) 0x80;
        page[2] = (byte) 0x80;
        page[3] = 0x10;
        for (int skipCount : new int[] {1 << 26, 1 << 27}) {
            assertThatThrownBy(() -> createDecoder(Slices.wrappedBuffer(page), 32, false).skip(skipCount))
                    .isInstanceOf(ParquetDecodingException.class)
                    .hasMessage("Corrupted Parquet file: page ends before its last value");
        }
    }

    @Test
    public void testTruncatedPage()
    {
        for (int bitWidth : new int[] {0, 1, 2, 4, 5, 8, 12, 16, 20, 21, 32}) {
            // A run of 8 repeated values, then a bit-packed run of 3 groups
            int[] values = new Random(bitWidth).ints(32).map(value -> (int) (Integer.toUnsignedLong(value) >>> (Integer.SIZE - bitWidth))).toArray();
            Arrays.fill(values, 0, 8, values[0]);
            int repeatedRunLength = 1 + ceilDiv(bitWidth, Byte.SIZE);
            byte[] page = new byte[repeatedRunLength + 1 + 3 * bitWidth];
            page[0] = 8 << 1;
            for (int i = 1; i < repeatedRunLength; i++) {
                page[i] = (byte) (values[0] >>> ((i - 1) * Byte.SIZE));
            }
            page[repeatedRunLength] = (3 << 1) | 1;
            BytePacker packer = LITTLE_ENDIAN.newBytePacker(bitWidth);
            for (int group = 0; group < 3; group++) {
                packer.pack8Values(values, 8 + group * 8, page, repeatedRunLength + 1 + group * bitWidth);
            }

            // With -1, the header of the bit-packed run is missing too
            for (int packedLength = -1; packedLength < 3 * bitWidth; packedLength++) {
                int pageLength = repeatedRunLength + 1 + packedLength;
                int presentValues = 8 + (packedLength > 0 ? packedLength * Byte.SIZE / bitWidth : 0);
                // With 0, the page ends at the end of the buffer
                for (int followingBytes : new int[] {64, 0}) {
                    // The page starts inside the column chunk, and the missing bytes follow it, so reading them would give valid values
                    byte[] columnChunk = new byte[5 + pageLength + followingBytes];
                    Arrays.fill(columnChunk, (byte) 0xFF);
                    System.arraycopy(page, 0, columnChunk, 5, min(page.length, pageLength + followingBytes));
                    Slice truncatedPage = Slices.wrappedBuffer(columnChunk, 5, pageLength);
                    for (boolean vectorized : new boolean[] {false, true}) {
                        // These unpackers do not check for the end of the page, others may fail with an index error
                        boolean unpackerReadsPastPage = followingBytes > 0 && (bitWidth <= 2 || bitWidth == 4 || bitWidth == 8);
                        assertTruncatedPage(truncatedPage, bitWidth, vectorized, presentValues, unpackerReadsPastPage);
                        // The padding of the last group may be missing
                        if (unpackerReadsPastPage) {
                            assertThat(readValues(truncatedPage, bitWidth, vectorized, 0, presentValues, 3))
                                    .containsExactly(Arrays.copyOf(values, presentValues));
                        }
                    }
                }
            }
        }
    }

    private static void assertTruncatedPage(Slice page, int bitWidth, boolean vectorized, int presentValues, boolean unpackerReadsPastPage)
    {
        for (int start : new int[] {0, presentValues / 2, presentValues}) {
            for (int batchSize : new int[] {3, presentValues + 1}) {
                assertPageEndException(() -> readValues(page, bitWidth, vectorized, start, presentValues + 1, batchSize), unpackerReadsPastPage);
            }
        }
        assertPageEndException(() -> createDecoder(page, bitWidth, vectorized).skip(presentValues + 1), unpackerReadsPastPage);
    }

    private static void assertPageEndException(ThrowingCallable callable, boolean unpackerReadsPastPage)
    {
        if (unpackerReadsPastPage) {
            assertThatThrownBy(callable)
                    .isInstanceOf(ParquetDecodingException.class)
                    .hasMessage("Corrupted Parquet file: page ends before its last value");
        }
        else {
            assertThatThrownBy(callable)
                    .isInstanceOfAny(ParquetDecodingException.class, IndexOutOfBoundsException.class);
        }
    }

    private static int[] readValues(Slice page, int bitWidth, boolean vectorized, int start, int end, int batchSize)
    {
        RleBitPackingHybridDecoder decoder = createDecoder(page, bitWidth, vectorized);
        decoder.skip(start);
        int[] values = new int[end - start];
        for (int offset = 0; offset < values.length; offset += batchSize) {
            decoder.read(values, offset, min(batchSize, values.length - offset));
        }
        return values;
    }

    private static RleBitPackingHybridDecoder createDecoder(byte[] encoded)
    {
        return createDecoder(Slices.wrappedBuffer(encoded), 1, false);
    }

    private static RleBitPackingHybridDecoder createDecoder(Slice page, int bitWidth, boolean vectorized)
    {
        RleBitPackingHybridDecoder decoder = new RleBitPackingHybridDecoder(bitWidth, vectorized);
        decoder.init(new SimpleSliceInputStream(page));
        return decoder;
    }
}
