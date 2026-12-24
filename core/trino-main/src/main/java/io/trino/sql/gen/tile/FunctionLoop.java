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

/// A loop that calls one scalar function for the rows of a tile. Every function has its own class, so the call can be inlined.
///
/// The arrays have the layout of the [TileStorage] of their types. A function of one operand ignores the right operand.
///
/// This interface is public because the generated classes are in another package.
public interface FunctionLoop
{
    /// Calls the function for the first `length` rows.
    void evaluateAll(Object left, int leftOffset, Object right, int rightOffset, Object output, int outputOffset, int length)
            throws Throwable;

    /// Calls the function for the rows with a set bit in `rows`, and does not write the other rows.
    void evaluateSelected(Object left, int leftOffset, Object right, int rightOffset, Object output, int outputOffset, long[] rows)
            throws Throwable;
}
