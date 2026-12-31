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

import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static java.util.Objects.requireNonNull;

/// Evaluates a scalar function that returns null exactly when an argument is null.
///
/// The function is called for few rows that do not need the result, because it can be expensive. It is never called with a value that
/// is not part of the data, such as the value under a null, as it could fail or take very long.
final class FunctionKernel
        implements TileKernel
{
    private final FunctionLoop loop;
    private final boolean onlyNeededRows;

    /// @param onlyNeededRows whether an operand can have arbitrary values that are not null in rows that do not need the result
    FunctionKernel(FunctionLoop loop, boolean onlyNeededRows)
    {
        this.loop = requireNonNull(loop, "loop is null");
        this.onlyNeededRows = onlyNeededRows;
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        try {
            loop.evaluateAll(left.values(), left.offset(), right.values(), right.offset(), output.values(), output.offset(), length);
            return false;
        }
        catch (OutOfMemoryError e) {
            throw e;
        }
        catch (Throwable _) {
            // The row-wise code may fail for an earlier row, so it decides what to raise
            return true;
        }
    }

    @Override
    public boolean evaluateNeeded(TileRegister left, TileRegister right, TileRegister output, TileGuards guards, int guard, TileHistory history, int length)
    {
        long[] rows = guards.neededValidRows(guard, left, right, length);
        int count = 0;
        for (long word : rows) {
            count += Long.bitCount(word);
        }
        if (count == length) {
            return evaluate(left, right, output, length);
        }
        // Calling a cheap function for every row costs less than visiting only the needed ones. The others are at most a quarter of
        // the rows, so an expensive function is not called much more often.
        if (!onlyNeededRows && count >= length - length / 4 && !history.hasOtherRowFailed() && hasNoNull(left, length) && hasNoNull(right, length)) {
            try {
                loop.evaluateAll(left.values(), left.offset(), right.values(), right.offset(), output.values(), output.offset(), length);
                return false;
            }
            catch (Throwable _) {
                // Only the failure of a needed row counts, also if the function ran out of memory. The calls below decide that.
                history.setOtherRowFailed();
            }
        }
        try {
            loop.evaluateSelected(left.values(), left.offset(), right.values(), right.offset(), output.values(), output.offset(), rows);
            return false;
        }
        catch (OutOfMemoryError e) {
            throw e;
        }
        catch (Throwable _) {
            return true;
        }
    }

    private static boolean hasNoNull(TileRegister operand, int length)
    {
        return !hasUnsetBit(operand.validity(), operand.validityOffset(), length);
    }
}
