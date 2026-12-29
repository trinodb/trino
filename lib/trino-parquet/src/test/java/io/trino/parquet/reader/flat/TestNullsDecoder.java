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
import org.apache.parquet.bytes.HeapByteBufferAllocator;
import org.apache.parquet.column.values.rle.RunLengthBitPackingHybridEncoder;
import org.apache.parquet.io.ParquetDecodingException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Random;

import static io.trino.parquet.reader.TestData.generateMixedData;
import static io.trino.parquet.reader.flat.NullsDecoders.createNullsDecoder;
import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.setBits;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestNullsDecoder
{
    private static final int N = 1000;
    private static final int MAX_MIXED_GROUP_SIZE = 23;
    private static final boolean[] ALL_NON_NULLS_ARRAY = new boolean[N];
    private static final boolean[] SINGLE_NULL_ARRAY = new boolean[N];
    private static final boolean[] RANDOM_ARRAY = new boolean[N];
    private static final boolean[] MIXED_RANDOM_AND_GROUPED_ARRAY;

    static {
        Arrays.fill(ALL_NON_NULLS_ARRAY, true);
        Arrays.fill(SINGLE_NULL_ARRAY, true);
        SINGLE_NULL_ARRAY[N / 2] = false;
        Random r = new Random(0);
        for (int i = 0; i < N; i++) {
            RANDOM_ARRAY[i] = r.nextBoolean();
        }

        MIXED_RANDOM_AND_GROUPED_ARRAY = generateMixedData(r, N, MAX_MIXED_GROUP_SIZE);
    }

    @Test
    public void testDecoding()
            throws IOException
    {
        for (NullValuesProvider nullValuesProvider : NullValuesProvider.values()) {
            for (int batchSize : Arrays.asList(1, 3, 16, 100, 1000)) {
                boolean[] values = nullValuesProvider.getPositions();
                byte[] encoded = encode(values);
                FlatDefinitionLevelDecoder decoder = createNullsDecoder();
                decoder.init(Slices.wrappedBuffer(encoded));
                long[] result = new long[wordsForBits(N)];
                int nonNullCount = 0;
                for (int i = 0; i < N; i += batchSize) {
                    int chunkSize = min(batchSize, N - i);
                    int chunkNonNullCount = decoder.readNext(result, i, chunkSize);
                    if (chunkNonNullCount == chunkSize) {
                        setBits(result, 0, i, chunkSize);
                    }
                    nonNullCount += chunkNonNullCount;
                }
                assertThat(toBooleanArray(result, N)).containsExactly(values);
                int expectedNonNull = nonNullCount(values);
                assertThat(nonNullCount).isEqualTo(expectedNonNull);
            }
        }
    }

    @Test
    public void testSkippedDecoding()
            throws IOException
    {
        for (NullValuesProvider nullValuesProvider : NullValuesProvider.values()) {
            for (int batchSize : Arrays.asList(1, 3, 16, 100, 1000)) {
                boolean[] values = nullValuesProvider.getPositions();
                byte[] encoded = encode(values);
                FlatDefinitionLevelDecoder decoder = createNullsDecoder();
                decoder.init(Slices.wrappedBuffer(encoded));
                int nonNullCount = 0;
                int numberOfBatches = (N + batchSize - 1) / batchSize;
                Random random = new Random(batchSize * 0xFFFFFFFFL * N);
                int skippedBatches = random.nextInt(numberOfBatches);
                int alreadyRead = 0;
                for (int i = 0; i < skippedBatches; i++) {
                    int chunkSize = min(batchSize, N - alreadyRead);
                    nonNullCount += decoder.skip(chunkSize);
                    alreadyRead += chunkSize;
                }
                assertThat(nonNullCount).isEqualTo(nonNullCount(values, alreadyRead));

                long[] result = new long[wordsForBits(N - alreadyRead)];
                boolean[] expected = Arrays.copyOfRange(values, alreadyRead, values.length);
                int offset = 0;
                while (alreadyRead < N) {
                    int chunkSize = min(batchSize, N - alreadyRead);
                    int chunkNonNullCount = decoder.readNext(result, offset, chunkSize);
                    if (chunkNonNullCount == chunkSize) {
                        setBits(result, 0, offset, chunkSize);
                    }
                    nonNullCount += chunkNonNullCount;
                    alreadyRead += chunkSize;
                    offset += chunkSize;
                }
                assertThat(toBooleanArray(result, expected.length)).containsExactly(expected);

                assertThat(nonNullCount).isEqualTo(nonNullCount(values));
            }
        }
    }

    @Test
    public void testDeferredValidity()
            throws IOException
    {
        for (NullValuesProvider nullValuesProvider : NullValuesProvider.values()) {
            for (int batchSize : Arrays.asList(1, 3, 16, 100, 1000)) {
                boolean[] values = nullValuesProvider.getPositions();
                FlatDefinitionLevelDecoder decoder = createNullsDecoder();
                decoder.init(Slices.wrappedBuffer(encode(values)));
                long[] result = new long[wordsForBits(N)];
                int nonNullCount = 0;
                boolean validityMaterialized = false;
                for (int offset = 0; offset < N; offset += batchSize) {
                    int chunkSize = min(batchSize, N - offset);
                    int chunkNonNullCount = decoder.readNext(result, offset, chunkSize);
                    if (chunkNonNullCount == chunkSize && validityMaterialized) {
                        setBits(result, 0, offset, chunkSize);
                    }
                    else if (chunkNonNullCount < chunkSize && !validityMaterialized) {
                        setBits(result, 0, 0, offset);
                        validityMaterialized = true;
                    }
                    nonNullCount += chunkNonNullCount;
                }

                assertThat(nonNullCount).isEqualTo(nonNullCount(values));
                assertThat(validityMaterialized).isEqualTo(nonNullCount < N);
                if (validityMaterialized) {
                    assertThat(toBooleanArray(result, N)).containsExactly(values);
                }
                else {
                    assertThat(result).containsOnly(0);
                }
            }
        }
    }

    @Test
    public void testTruncatedDefinitionLevels()
            throws IOException
    {
        // Definition levels are a slice of the page, so the bytes after a truncated level slice are the page's values
        byte[] encoded = encode(RANDOM_ARRAY);
        FlatDefinitionLevelDecoder decoder = createNullsDecoder();
        decoder.init(Slices.wrappedBuffer(encoded, 0, encoded.length - 1));
        assertThatThrownBy(() -> decoder.readNext(new long[wordsForBits(N)], 0, N))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Corrupted Parquet file");
    }

    @Test
    public void testBitPackedRunLengthLimit()
    {
        // The most groups of 8 values that fit in the limit of 2^31 - 1 values per run
        FlatDefinitionLevelDecoder longestRunDecoder = createNullsDecoder();
        longestRunDecoder.init(Slices.wrappedBuffer(new byte[] {(byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, 0x01, (byte) 0xFF}));
        assertThat(longestRunDecoder.readNext(new long[1], 0, 8)).isEqualTo(8);

        // One more group
        assertRunTooLong(new byte[] {(byte) 0x81, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x02, (byte) 0xFF}, 268_435_456);
        // The number of values overflows to 8
        assertRunTooLong(new byte[] {(byte) 0x83, (byte) 0x80, (byte) 0x80, (byte) 0x80, 0x04, (byte) 0xFF}, 536_870_913);
    }

    private static void assertRunTooLong(byte[] encoded, int groupCount)
    {
        FlatDefinitionLevelDecoder decoder = createNullsDecoder();
        decoder.init(Slices.wrappedBuffer(encoded));
        assertThatThrownBy(() -> decoder.readNext(new long[1], 0, 8))
                .isInstanceOf(ParquetDecodingException.class)
                .hasMessage("Corrupted Parquet file: bit-packed run of %s groups of 8 values is too long", groupCount);
    }

    private enum NullValuesProvider
    {
        ALL_NULLS {
            @Override
            boolean[] getPositions()
            {
                return new boolean[N];
            }
        },
        ALL_NON_NULLS {
            @Override
            boolean[] getPositions()
            {
                return ALL_NON_NULLS_ARRAY;
            }
        },
        SINGLE_NULL {
            @Override
            boolean[] getPositions()
            {
                return SINGLE_NULL_ARRAY;
            }
        },
        RANDOM {
            @Override
            boolean[] getPositions()
            {
                return RANDOM_ARRAY;
            }
        },
        MIXED_RANDOM_AND_GROUPED {
            @Override
            boolean[] getPositions()
            {
                return MIXED_RANDOM_AND_GROUPED_ARRAY;
            }
        };

        abstract boolean[] getPositions();
    }

    private static byte[] encode(boolean[] values)
            throws IOException
    {
        RunLengthBitPackingHybridEncoder encoder = new RunLengthBitPackingHybridEncoder(1, N, N, HeapByteBufferAllocator.getInstance());
        for (int i = 0; i < N; i++) {
            encoder.writeInt(values[i] ? 1 : 0);
        }
        return encoder.toBytes().toByteArray();
    }

    private static boolean[] toBooleanArray(long[] values, int length)
    {
        boolean[] result = new boolean[length];
        for (int i = 0; i < length; i++) {
            result[i] = isSet(values, 0, i);
        }
        return result;
    }

    private static int nonNullCount(boolean[] values)
    {
        return nonNullCount(values, values.length);
    }

    private static int nonNullCount(boolean[] values, int length)
    {
        int nonNullCount = 0;
        for (int i = 0; i < length; i++) {
            nonNullCount += values[i] ? 1 : 0;
        }
        return nonNullCount;
    }
}
