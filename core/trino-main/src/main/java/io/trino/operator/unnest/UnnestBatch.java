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

/**
 * A batch of whole input positions and the output rows they produce. A batch holds fewer than
 * {@code MAX_ROWS_PER_BLOCK} rows unless a single position has at least that many, and a position
 * is never split across batches.
 */
record UnnestBatch(int inputCount, int outputCount)
{
    private static final int MAX_ROWS_PER_BLOCK = 1000;

    // Called with at least one remaining input position
    static UnnestBatch next(int[] outputEntriesPerPosition, int offset, int positionCount)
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
}
