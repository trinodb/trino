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
package io.trino.sql.gen.tile;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Random;

import static io.trino.spi.block.Bitmap.isSet;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.sql.gen.tile.TileLoader.gatherValidity;
import static org.assertj.core.api.Assertions.assertThat;

final class TestTileLoader
{
    /// The CPU and the number of rows decide whether one or eight rows are read at a time. This tests both on every CPU.
    @Test
    void testGatherValidity()
    {
        Random random = new Random(42);
        long[] validity = random.longs(20).toArray();
        int validityOffset = 13;
        int positionsOffset = 5;
        for (int length : new int[] {1, 7, 8, 9, 63, 64, 65, 127, 1023, 1024}) {
            // The array ends with the list, so reading too many positions fails
            int[] positions = random.ints(positionsOffset + length, 0, 1000).toArray();
            long[] expected = new long[wordsForBits(length)];
            for (int row = 0; row < length; row++) {
                if (isSet(validity, validityOffset, positions[positionsOffset + row])) {
                    expected[row / Long.SIZE] |= 1L << row;
                }
            }

            for (int minUnrolledRows : new int[] {0, Integer.MAX_VALUE}) {
                // The bits of the last tile are still in the output
                long[] output = new long[wordsForBits(length)];
                Arrays.fill(output, -1);
                gatherValidity(validity, validityOffset, positions, positionsOffset, output, length, minUnrolledRows);
                assertThat(output).isEqualTo(expected);
            }
        }
    }
}
