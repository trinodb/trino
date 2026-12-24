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

/// One operation of a [TileProgram]. Every kernel is its own class with its own loop, so kernels do not share a JIT profile.
interface TileKernel
{
    /// Computes the first `length` rows of the output, and returns true if a row may have failed.
    ///
    /// A kernel checks rows without regard to nulls, so it may report a failure for a null row, but it must not miss a row
    /// that the row-wise operation rejects. The operands of a unary kernel are the same register.
    boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length);

    /// Decides which rows of the output are null. The caller applies this, so kernels only write values.
    default NullRule nullRule()
    {
        return NullRule.ANY_NULL;
    }

    /// Returns true if a kernel can use one index for all of its arrays.
    ///
    /// C2 does not vectorize a loop that writes an array and reads arrays of the same element type at other offsets, because the
    /// arrays could overlap. A second loop for equal offsets is vectorized, but it can also slow down a kernel, so only kernels
    /// that are faster with it in a projection have one. JDK 26 checks for overlap at run time (JDK-8324751), so the second
    /// loops can go when Trino requires it.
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
    }
}
