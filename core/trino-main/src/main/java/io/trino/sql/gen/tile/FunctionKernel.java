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

import static io.trino.spi.block.Bitmap.getBits;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static java.util.Objects.requireNonNull;

/// Evaluates a scalar function that returns null exactly when an argument is null.
///
/// The function is not called for rows with a null operand. Values under nulls are arbitrary, so the function could fail,
/// or take much longer than for any real value.
final class FunctionKernel
        implements TileKernel
{
    private final FunctionLoop loop;

    FunctionKernel(FunctionLoop loop)
    {
        this.loop = requireNonNull(loop, "loop is null");
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        try {
            if (left.validity() == null && right.validity() == null) {
                loop.evaluateAll(left.values(), left.offset(), right.values(), right.offset(), output.values(), output.offset(), length);
            }
            else {
                loop.evaluateSelected(left.values(), left.offset(), right.values(), right.offset(), output.values(), output.offset(), validRows(left, right, length));
            }
            return false;
        }
        catch (Throwable _) {
            // The row-wise code may fail for an earlier row, or not call the function for this row, so it decides what to raise
            return true;
        }
    }

    private static long[] validRows(TileRegister left, TileRegister right, int length)
    {
        long[] rows = new long[wordsForBits(length)];
        for (int word = 0; word < rows.length; word++) {
            int start = word * Long.SIZE;
            int count = Math.min(Long.SIZE, length - start);
            rows[word] = validRows(left, start, count) & validRows(right, start, count);
        }
        return rows;
    }

    private static long validRows(TileRegister register, int start, int count)
    {
        if (register.validity() == null) {
            return -1L >>> (Long.SIZE - count);
        }
        return getBits(register.validity(), register.validityOffset(), start, count);
    }
}
