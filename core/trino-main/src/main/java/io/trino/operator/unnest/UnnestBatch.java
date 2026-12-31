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
package io.trino.operator.unnest;

import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;

import java.util.Optional;

import static io.trino.spi.block.Bitmap.set;
import static io.trino.spi.block.Bitmap.wordsForBits;

/**
 * A batch of whole input positions and the output rows they produce. A batch holds fewer than
 * {@code MAX_ROWS_PER_BLOCK} rows unless a single position has at least that many, and a position
 * is never split across batches.
 */
public record UnnestBatch(int inputCount, int outputCount)
{
    private static final int MAX_ROWS_PER_BLOCK = 1000;

    // Called with at least one remaining input position
    public static UnnestBatch next(int[] outputEntriesPerPosition, int offset, int positionCount)
    {
        int outputCount = 0;
        int position = offset;
        while (position < positionCount) {
            int length = outputEntriesPerPosition[position];
            if (outputCount + length >= MAX_ROWS_PER_BLOCK) {
                break;
            }
            outputCount += length;
            position++;
        }

        // grab at least a single position
        if (position == offset) {
            return new UnnestBatch(1, outputEntriesPerPosition[offset]);
        }
        return new UnnestBatch(position - offset, outputCount);
    }

    public Block buildOrdinalityBlock(int[] outputEntriesPerPosition, int offset)
    {
        long[] values = new long[outputCount];
        int outputPosition = 0;
        for (int i = 0; i < inputCount; i++) {
            int currentOutputEntries = outputEntriesPerPosition[offset + i];
            for (int j = 1; j <= currentOutputEntries; j++) {
                values[outputPosition++] = j;
            }
        }

        return new LongArrayBlock(outputCount, Optional.empty(), values);
    }

    public Block buildOrdinalityBlockWithNulls(int[] outputEntriesPerPosition, boolean[] ordinalityNull, int offset)
    {
        long[] values = new long[outputCount];
        long[] validity = new long[wordsForBits(outputCount)];

        int outputPosition = 0;
        for (int i = 0; i < inputCount; i++) {
            if (ordinalityNull[offset + i]) {
                outputPosition++;
            }
            else {
                int currentOutputEntries = outputEntriesPerPosition[offset + i];
                for (int j = 1; j <= currentOutputEntries; j++) {
                    values[outputPosition] = j;
                    set(validity, 0, outputPosition);
                    outputPosition++;
                }
            }
        }

        return new LongArrayBlock(outputCount, Optional.of(validity), values);
    }
}
