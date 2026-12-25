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
import io.trino.sql.gen.tile.TileProgram.RemainingRowsStep;

import static io.trino.spi.block.Bitmap.hasSetBit;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static java.util.Objects.requireNonNull;

/// The rows of one tile for which a program needs its steps, by guard. All tiles of a page use the same object.
final class TileGuards
{
    private static final long[] NO_ROWS = new long[0];

    private final int capacity;
    /// A bit for each row, which is set if the row is needed. It is always [#NO_ROWS] if no row is needed, and can be null if every
    /// row is.
    private final long[][] rows;
    /// The arrays for rows, which are created on the first use, because many guards only ever have every row or no row.
    private final long[][] scratch;
    private final TileHistory history;

    public TileGuards(int guardCount, int capacity, TileHistory history)
    {
        this.capacity = capacity;
        this.history = requireNonNull(history, "history is null");
        rows = new long[guardCount][];
        scratch = new long[guardCount][];
    }

    /// Returns true if no row needs the steps with this guard. They are skipped, so their results must not be read.
    public boolean isEmpty(int guard)
    {
        return rows[guard] == NO_ROWS;
    }

    /// Returns a bit for each of `count` rows from the first row of a word. The guard must not be empty.
    private long neededBits(int guard, int word, int count)
    {
        if (rows[guard] == null) {
            return -1L >>> (Long.SIZE - count);
        }
        return rows[guard][word];
    }

    /// Returns a bit for each row, which is set if the row is needed and no operand is null.
    public long[] neededValidRows(int guard, TileRegister left, TileRegister right, int length)
    {
        long[] neededValidRows = new long[wordsForBits(length)];
        for (int word = 0; word < neededValidRows.length; word++) {
            int position = word * Long.SIZE;
            int count = Math.min(Long.SIZE, length - position);
            neededValidRows[word] = neededBits(guard, word, count) & left.validityBits(position, count) & right.validityBits(position, count);
        }
        return neededValidRows;
    }

    public TileHistory history()
    {
        return history;
    }

    /// A guard inside of an empty guard is empty as well.
    public void setEmpty(int guard)
    {
        rows[guard] = NO_ROWS;
    }

    public void evaluate(GuardStep step, TileRegister operand, int length)
    {
        rows[step.guard()] = switch (step.condition()) {
            case IS_NULL -> {
                if (!hasUnsetBit(operand.validity(), operand.validityOffset(), length)) {
                    yield NO_ROWS;
                }
                boolean hasValue = hasSetBit(operand.validity(), operand.validityOffset(), length);
                yield hasValue ? selectRows(step, operand, length) : rows[step.parent()];
            }
            case IS_NOT_NULL -> {
                if (!hasSetBit(operand.validity(), operand.validityOffset(), length)) {
                    yield NO_ROWS;
                }
                boolean hasNull = hasUnsetBit(operand.validity(), operand.validityOffset(), length);
                yield hasNull ? selectRows(step, operand, length) : rows[step.parent()];
            }
            case IS_TRUE, IS_NOT_TRUE, IS_NOT_FALSE -> selectRows(step, operand, length);
        };
    }

    public void evaluate(RemainingRowsStep step, int length)
    {
        if (isEmpty(step.excludedGuard())) {
            rows[step.guard()] = rows[step.parent()];
            return;
        }
        long[] remaining = scratch(step.guard());
        long any = 0;
        for (int position = 0; position < length; position += Long.SIZE) {
            int word = position / Long.SIZE;
            int count = Math.min(Long.SIZE, length - position);
            remaining[word] = neededBits(step.parent(), word, count) & ~neededBits(step.excludedGuard(), word, count);
            any |= remaining[word];
        }
        rows[step.guard()] = any == 0 ? NO_ROWS : remaining;
    }

    /// Selects the rows of the parent where the operand meets the condition.
    private long[] selectRows(GuardStep step, TileRegister operand, int length)
    {
        long[] selected = scratch(step.guard());
        long any = 0;
        for (int position = 0; position < length; position += Long.SIZE) {
            int word = position / Long.SIZE;
            int count = Math.min(Long.SIZE, length - position);
            // The bits after the last row are cleared below
            long bits = switch (step.condition()) {
                case IS_NULL -> ~operand.validityBits(position, count);
                case IS_NOT_NULL -> operand.validityBits(position, count);
                // A null is stored as false
                case IS_TRUE -> operand.booleanBits(position, count);
                case IS_NOT_TRUE -> ~operand.booleanBits(position, count);
                case IS_NOT_FALSE -> operand.booleanBits(position, count) | ~operand.validityBits(position, count);
            };
            selected[word] = bits & neededBits(step.parent(), word, count);
            any |= selected[word];
        }
        return any == 0 ? NO_ROWS : selected;
    }

    private long[] scratch(int guard)
    {
        if (scratch[guard] == null) {
            scratch[guard] = new long[wordsForBits(capacity)];
        }
        return scratch[guard];
    }
}
