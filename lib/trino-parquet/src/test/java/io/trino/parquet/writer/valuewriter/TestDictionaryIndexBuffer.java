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
package io.trino.parquet.writer.valuewriter;

import org.apache.parquet.bytes.BytesUtils;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Random;
import java.util.stream.IntStream;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static java.lang.Math.min;
import static org.assertj.core.api.Assertions.assertThat;

class TestDictionaryIndexBuffer
{
    @Test
    void testEmpty()
    {
        int[] emitted = {0};
        DictionaryIndexBuffer buffer = new DictionaryIndexBuffer();
        buffer.forEachSegment((_, _, length) -> emitted[0] += length);
        assertThat(emitted[0]).isZero();
        assertThat(buffer.estimatedSerializedSize(4)).isEqualTo(1);
    }

    @Test
    void testSingleSlab()
    {
        // stays within the first slab
        assertRoundTrip(500);
    }

    @Test
    void testSpansInitialSlab()
    {
        // crosses out of the initial slab into a larger one
        assertRoundTrip(2000);
    }

    @Test
    void testSpansManyMaxSlabs()
    {
        // exceeds the slab-size cap so several equally sized slabs are allocated
        assertRoundTrip(16 * 1024 * 4 + 100);
    }

    @Test
    void testEstimatedSerializedSizeMatchesEncoder()
            throws IOException
    {
        // mixed runs crossing 8-value group, 504-value bit-packed run, and 1024-value slab boundaries
        assertEstimateMatchesEncoder(buildPatternWithRuns(4096), new int[] {7, 8, 17, 1024, 4096});
        assertEstimateMatchesEncoder(buildAlternatingRuns(2500), new int[] {3, 8, 1024, 2500});
        assertEstimateMatchesEncoder(buildRandomMixedRuns(5000, new Random(42)), new int[] {5, 13, 64, 1024, 5000});
        // long non-repeating sequence that rolls over 63-group (504-value) bit-packed runs multiple times
        int[] cyclic = IntStream.range(0, 3000).map(i -> i % 16).toArray();
        assertEstimateMatchesEncoder(cyclic, new int[] {7, 63, 504, 1024, 3000});
        // per-value intermediate queries on a shorter sequence that still crosses a 504-value run and 1024-value slab boundary
        assertEstimateMatchesEncoder(buildPatternWithRuns(1200), new int[] {1});
    }

    private static int[] buildPatternWithRuns(int size)
    {
        int[] values = new int[size];
        int position = 0;
        int value = 0;
        while (position < size) {
            // cycle run lengths 1..15 so runs start at every offset mod 8 and straddle slab boundaries
            int runLength = min((value % 15) + 1, size - position);
            for (int i = 0; i < runLength; i++) {
                values[position++] = value % 64;
            }
            value++;
        }
        return values;
    }

    private static int[] buildAlternatingRuns(int size)
    {
        int[] values = new int[size];
        for (int i = 0; i < size; i++) {
            // 7 repeated values, then a different value, then 8 repeated values, then 20 repeated values
            int block = i % 36;
            if (block < 7) {
                values[i] = 1;
            }
            else if (block == 7) {
                values[i] = 2;
            }
            else if (block < 16) {
                values[i] = 3;
            }
            else {
                values[i] = 4;
            }
        }
        return values;
    }

    private static int[] buildRandomMixedRuns(int size, Random random)
    {
        int[] values = new int[size];
        int position = 0;
        while (position < size) {
            int value = random.nextInt(32);
            int runLength = random.nextInt(4) == 0 ? 1 + random.nextInt(25) : 1;
            int end = min(position + runLength, size);
            while (position < end) {
                values[position++] = value;
            }
        }
        return values;
    }

    private static void assertEstimateMatchesEncoder(int[] values, int[] queryIntervals)
            throws IOException
    {
        int maxValue = Arrays.stream(values).max().orElseThrow();
        int bitWidth = BytesUtils.getWidthFromMaxInt(maxValue);

        for (int interval : queryIntervals) {
            DictionaryIndexBuffer buffer = new DictionaryIndexBuffer();
            RunLengthBitPackingHybridEncoder encoder = new RunLengthBitPackingHybridEncoder(bitWidth, 1024 * 1024);
            for (int i = 0; i < values.length; i++) {
                buffer.add(values[i]);
                encoder.writeInt(values[i]);
                if ((i + 1) % interval == 0) {
                    // compare incremental estimate against a fresh buffer fed the same prefix and queried once
                    DictionaryIndexBuffer freshBuffer = new DictionaryIndexBuffer();
                    for (int prefix = 0; prefix <= i; prefix++) {
                        freshBuffer.add(values[prefix]);
                    }
                    assertThat(buffer.estimatedSerializedSize(bitWidth))
                            .as("prefix=%s, interval=%s, bitWidth=%s", i + 1, interval, bitWidth)
                            .isEqualTo(freshBuffer.estimatedSerializedSize(bitWidth));
                }
            }
            // +1 for the leading bit-width byte written by DictionaryValuesWriter
            long expectedSize = 1 + encoder.toBytes().size();
            assertThat(buffer.estimatedSerializedSize(bitWidth))
                    .as("interval=%s, bitWidth=%s", interval, bitWidth)
                    .isEqualTo(expectedSize);
            // calling twice without new writes must return the exact same value
            assertThat(buffer.estimatedSerializedSize(bitWidth)).isEqualTo(expectedSize);
        }
    }

    private static void assertRoundTrip(int size)
    {
        DictionaryIndexBuffer buffer = new DictionaryIndexBuffer();
        for (int value = 0; value < size; value++) {
            buffer.add(value);
        }

        assertThat(buffer.sizeOf()).isGreaterThanOrEqualTo(sizeOfIntArray(size));

        int[] collected = new int[size];
        int[] position = {0};
        buffer.forEachSegment((segment, offset, length) -> {
            assertThat(offset).isZero();
            assertThat(length).isPositive();
            System.arraycopy(segment, offset, collected, position[0], length);
            position[0] += length;
        });

        assertThat(position[0]).isEqualTo(size);
        int[] expected = new int[size];
        for (int value = 0; value < size; value++) {
            expected[value] = value;
        }
        assertThat(collected).isEqualTo(expected);
    }
}
