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

import static io.trino.sql.gen.tile.TileFailures.rerunNeededRows;

/// One operation of a [TileProgram]. Every kernel has a loop in a class of its own, so kernels do not share a JIT profile. For a
/// [FunctionKernel], this is the [FunctionLoop] class that is generated for its function.
interface TileKernel
{
    /// Computes the first `length` rows of the output, and returns true if a row may have failed.
    ///
    /// A kernel may ignore nulls and report a failure for a null row, but it must not miss a row that the row-wise operation
    /// rejects. Only division checks for nulls, because the value under a null divisor is usually zero.
    /// The operands of a unary kernel are the same register. The output never overlaps an operand, so a kernel can read its
    /// operands again after it has written results.
    ///
    /// If no row needs the right operand, a kernel with the null rule `BOTH_NULL`, `AND` or `OR` gets the left register as both
    /// operands. It must write a copy of it to the output, and return false.
    boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length);

    /// Computes at least the rows of the guard without a null operand, and returns true if one of those rows may have failed.
    ///
    /// Most kernels are cheapest when they compute every row, and check afterward whether a failure counts.
    default boolean evaluateNeeded(TileRegister left, TileRegister right, TileRegister output, TileGuards guards, int guard, TileHistory history, int length)
    {
        return evaluate(left, right, output, length) && rerunNeededRows(this, left, right, output, guards, guard, length);
    }

    /// Decides which rows of the output are null. The caller applies this, so kernels only write values.
    default NullRule nullRule()
    {
        return NullRule.ANY_NULL;
    }

    /// Returns true if the kernel ignores the offsets of its registers, so all of them must be 0. Columns and the results of other
    /// projections are then copied instead of read in place, and the last step copies the result, which must not be stored as INT128,
    /// to the output block.
    ///
    /// C2 does not vectorize a loop that writes an array and reads arrays of the same element type at other offsets, because the
    /// arrays could overlap. A kernel without offsets is vectorized in every tile, but that has to save more than the copies cost.
    /// JDK 26 checks for overlap at run time (JDK-8324751), so the copies can go when Trino requires it.
    default boolean needsZeroOffsets()
    {
        return false;
    }

    /// Returns true if a kernel can use one index for all of its arrays.
    ///
    /// Such a loop is vectorized without copies, see [#needsZeroOffsets]. A second loop can also slow down a kernel, so only
    /// kernels that are faster with it in a projection have one.
    static boolean haveSameOffset(TileRegister left, TileRegister right, TileRegister output)
    {
        return left.offset() == output.offset() && right.offset() == output.offset();
    }

    enum NullRule
    {
        /// The result is null if any operand is null.
        ANY_NULL,
        /// The result is null only if both operands are null.
        BOTH_NULL,
        /// The result is never null.
        NEVER_NULL,
        /// The result is null if an operand is null, unless the other operand is false.
        AND,
        /// The result is null if an operand is null, unless the other operand is true.
        OR,
    }
}
