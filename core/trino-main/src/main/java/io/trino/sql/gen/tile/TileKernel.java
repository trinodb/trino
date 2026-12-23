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
    /// A kernel does not know which operands are null, so it may report a failure for a null row, but it must not miss a
    /// row that the row-wise operation rejects. The operands of a unary kernel are the same register.
    boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length);
}
