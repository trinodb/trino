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

import io.trino.sql.gen.tile.TileProgram.GuardStep;
import jakarta.annotation.Nullable;

import static io.trino.spi.block.Bitmap.hasSetBit;
import static io.trino.spi.block.Bitmap.hasUnsetBit;

/// The rows of one tile for which a program needs its steps, by guard.
final class TileGuards
{
    private static final int[] NO_ROWS = new int[0];

    private final int capacity;
    /// A mask has -1 for each row that is needed and 0 for the others. It is null if every row is needed,
    /// and [#NO_ROWS] if none is.
    private final int[][] masks;
    /// The arrays for masks, which are created on the first use, because many guards only ever have every row or no row.
    private final int[][] scratch;

    public TileGuards(int guardCount, int capacity)
    {
        this.capacity = capacity;
        masks = new int[guardCount][];
        scratch = new int[guardCount][];
    }

    /// Returns true if no row needs the steps with this guard. They are skipped, so their results must not be read.
    public boolean isEmpty(int guard)
    {
        return masks[guard] == NO_ROWS;
    }

    /// Returns a bit for each of up to 64 rows, which is set if the row is needed. The guard must not be empty.
    public long neededBits(int guard, int position, int count)
    {
        int[] mask = masks[guard];
        if (mask == null) {
            return -1L >>> (Long.SIZE - count);
        }
        long bits = 0;
        for (int bit = 0; bit < count; bit++) {
            bits |= (mask[position + bit] & 1L) << bit;
        }
        return bits;
    }

    /// A guard inside of an empty guard is empty as well.
    public void setEmpty(int guard)
    {
        masks[guard] = NO_ROWS;
    }

    public void evaluate(GuardStep step, TileRegister operand, int length)
    {
        int[] parent = masks[step.parent()];
        boolean hasNull = hasUnsetBit(operand.validity(), operand.validityOffset(), length);
        boolean hasValue = hasSetBit(operand.validity(), operand.validityOffset(), length);
        masks[step.guard()] = switch (step.condition()) {
            case IS_NULL -> {
                if (!hasNull) {
                    yield NO_ROWS;
                }
                yield hasValue ? selectByValidity(step.guard(), parent, operand, -1, length) : parent;
            }
            case IS_NOT_NULL -> {
                if (!hasValue) {
                    yield NO_ROWS;
                }
                yield hasNull ? selectByValidity(step.guard(), parent, operand, 0, length) : parent;
            }
        };
    }

    /// Selects the rows of the parent that are not null, or those that are null if `flip` is -1. The operand has rows of both kinds.
    private int[] selectByValidity(int guard, @Nullable int[] parent, TileRegister operand, int flip, int length)
    {
        int[] mask = scratch(guard);
        long[] validity = operand.validity();
        int validityOffset = operand.validityOffset();
        if (parent == null) {
            for (int row = 0; row < length; row++) {
                int index = validityOffset + row;
                mask[row] = -(int) ((validity[index >>> 6] >>> index) & 1) ^ flip;
            }
            return mask;
        }

        int any = 0;
        for (int row = 0; row < length; row++) {
            int index = validityOffset + row;
            int needed = (-(int) ((validity[index >>> 6] >>> index) & 1) ^ flip) & parent[row];
            mask[row] = needed;
            any |= needed;
        }
        return any == 0 ? NO_ROWS : mask;
    }

    private int[] scratch(int guard)
    {
        if (scratch[guard] == null) {
            scratch[guard] = new int[capacity];
        }
        return scratch[guard];
    }
}
