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

import static io.trino.sql.gen.tile.TileProgram.TILE_SIZE;

/// Turns the validity bits of a group of rows into one mask per row, which is all ones for a null and zero for a valid row.
///
/// C2, the optimizing JIT compiler, only turns simple loops into vector instructions, which leads to this form:
/// - It cannot shift by another count for each row, so a row looks up its bit in a table.
/// - It needs an index that counts up with the row, and not one that starts over for each group. A table therefore repeats the
///   bits of a group over a whole tile. A group must start at a row that is a multiple of its size.
/// - It gives up if a loop writes to an array and reads another array of the same type at another index, because these could be
///   the same array. A loop that writes ints at `offset + row` therefore needs the masks from the table of longs, and one that
///   writes longs those from the table of ints.
final class NullMasks
{
    private static final int[] INT_BITS = new int[TILE_SIZE];
    private static final long[] LONG_BITS = new long[TILE_SIZE];

    static {
        for (int row = 0; row < TILE_SIZE; row++) {
            INT_BITS[row] = 1 << (row % Integer.SIZE);
            LONG_BITS[row] = 1L << (row % Long.SIZE);
        }
    }

    private NullMasks() {}

    /// Returns the mask of a row of the tile from the validity of its group of 32 rows.
    static int intNullMask(int validity, int row)
    {
        // The subtraction is only negative for zero. The sign bit alone is the smallest int, which wraps to the largest one.
        return ((validity & INT_BITS[row]) - 1) >> 31;
    }

    /// Returns the mask of a row of the tile from the validity of its group of 64 rows.
    static long longNullMask(long validity, int row)
    {
        return ((validity & LONG_BITS[row]) - 1) >> 63;
    }
}
