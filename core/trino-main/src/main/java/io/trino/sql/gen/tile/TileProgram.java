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

import com.google.common.collect.ImmutableList;
import io.trino.sql.ir.Expression;

import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// An expression as a sequence of kernels over numbered registers. A program is immutable and shared by all drivers.
///
/// At most one part of the expression is evaluated outside the program, see [Part].
///
/// The last step writes the result, and its output register is neither read by another step nor backed by scratch space.
public record TileProgram(
        int registerCount,
        Optional<Part> part,
        List<Load> loads,
        List<Constant> constants,
        List<Scratch> scratch,
        List<Step> steps,
        TileStorage outputStorage)
{
    /// The number of rows evaluated at a time, so intermediate results stay in the cache. It is a multiple of the 64 rows
    /// in a validity word, so every tile starts at a new word.
    static final int TILE_SIZE = 1024;

    public TileProgram
    {
        requireNonNull(part, "part is null");
        loads = ImmutableList.copyOf(loads);
        constants = ImmutableList.copyOf(constants);
        scratch = ImmutableList.copyOf(scratch);
        steps = ImmutableList.copyOf(steps);
        requireNonNull(outputStorage, "outputStorage is null");
        checkArgument(!loads.isEmpty() || part.isPresent(), "program has no input");
        checkArgument(!steps.isEmpty(), "steps is empty");
    }

    /// The part of the expression that another projection evaluates for the selected rows, before the first tile. Row-wise code
    /// also evaluates it for each of these rows, unless an earlier row fails.
    public record Part(Expression expression, int register) {}

    /// Makes the rows of an input channel available in a register.
    public record Load(int channel, int register) {}

    /// A register whose array holds the same value for every row of a tile, so kernels need no separate form for constants.
    record Constant(int register, Object values) {}

    /// A register for intermediate results, which later steps reuse after the last read.
    record Scratch(int register, TileStorage storage) {}

    record Step(TileKernel kernel, int left, int right, int output) {}
}
