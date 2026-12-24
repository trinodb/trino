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
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;

/// One or more expressions as a sequence of kernels over numbered registers. A program is immutable and shared by all drivers.
///
/// The register of an output is backed by the array of the result instead of scratch space, except for booleans, which are
/// converted at the end of each tile. Later steps can read it.
///
/// The row-wise code evaluates some operands only for a part of the rows, for example the second operand of `COALESCE` where
/// the first one is null, or a branch of `CASE` where its condition is true. A guard is that part of the rows, and is named by
/// a number. A step is skipped in a tile where no row is in its guard. Otherwise its results are arbitrary outside of the
/// guard: most kernels evaluate the whole tile, but functions can skip the other rows.
///
/// A program is conditional if one of its expressions contains `CASE`, `COALESCE`, `AND` or `OR`. Tiles are likely to be slower
/// than the row-wise code of one of them for a page with fewer than the minimum number of rows, which is 0 if there are no such
/// pages.
public record TileProgram(
        int registerCount,
        int guardCount,
        List<Load> loads,
        List<Constant> constants,
        List<Scratch> scratch,
        List<Step> steps,
        List<Output> outputs,
        boolean conditional,
        int minRows)
{
    /// The number of rows evaluated at a time, so intermediate results stay in the cache. It is a multiple of the 64 rows
    /// in a validity word, so every tile starts at a new word.
    static final int TILE_SIZE = 1024;

    /// The guard of the steps that every row needs.
    static final int ALL_ROWS = 0;

    /// The number of small pages, see [#isSmallPage], that a projection of a driver evaluates in tiles before it asks for the
    /// generated code.
    ///
    /// Tiles lose about 0.5 microseconds on a small page, so this bounds the loss to about 50 microseconds for each driver and
    /// projection, which is far below the cost of generating a class. It is a chosen bound, not a measured break-even.
    static final int MAX_SMALL_PAGES = 100;

    public TileProgram
    {
        loads = ImmutableList.copyOf(loads);
        constants = ImmutableList.copyOf(constants);
        scratch = ImmutableList.copyOf(scratch);
        steps = ImmutableList.copyOf(steps);
        outputs = ImmutableList.copyOf(outputs);
        checkArgument(!loads.isEmpty(), "loads is empty");
        checkArgument(!steps.isEmpty(), "steps is empty");
        checkArgument(!outputs.isEmpty(), "outputs is empty");
    }

    /// Returns true if the generated code is likely to evaluate these rows enough faster than tiles to be worth generating.
    ///
    /// The generated code skips the operands of a conditional program that a row does not need, so tiles save less for it than for
    /// other programs. Gathering the rows of a list costs more than that.
    public boolean prefersGeneratedCode(SelectedPositions selectedPositions)
    {
        return conditional && selectedPositions.isList();
    }

    /// Returns true if there are so few rows that the generated code is likely to be faster than tiles, but by less than the cost
    /// of generating it. Only many small pages are worth that, see [#MAX_SMALL_PAGES].
    public boolean isSmallPage(SelectedPositions selectedPositions)
    {
        return selectedPositions.size() < minRows;
    }

    /// Makes the rows of an input channel available in a register, or those of a row field in it. The path of the field starts at
    /// the outermost row, and is empty for the channel itself. The register has offset 0 if a kernel needs that.
    record Load(int channel, List<Integer> fields, int register, boolean zeroOffset)
    {
        Load
        {
            fields = ImmutableList.copyOf(fields);
        }

        Load withZeroOffset()
        {
            return new Load(channel, fields, register, true);
        }
    }

    /// A register whose array holds the same value for every row of a tile, so kernels need no separate form for constants.
    /// The validity is null unless the constant is null.
    record Constant(int register, TileStorage storage, Object values, @Nullable long[] validity) {}

    /// A register for intermediate results, which later steps can reuse after the last read.
    record Scratch(int register, TileStorage storage) {}

    /// A register with the result of an expression for every row. Every output has its own register.
    record Output(int register, TileStorage storage, Type type) {}

    sealed interface Step
            permits GuardStep,
                    KernelStep,
                    RemainingRowsStep,
                    SelectStep {}

    /// Computes a guard: the rows of the parent guard where the operand meets the condition.
    record GuardStep(int parent, int operand, GuardCondition condition, int guard)
            implements Step {}

    /// Computes a guard: the rows of the parent guard that are not in another guard of the same parent. This costs less than the
    /// opposite condition, which reads the operand again.
    record RemainingRowsStep(int parent, int excludedGuard, int guard)
            implements Step {}

    /// Runs a kernel for the rows of a guard. The right guard has the rows that need the right operand, and is the same guard
    /// unless the row-wise code can skip that operand.
    record KernelStep(TileKernel kernel, int left, int right, int output, int guard, int rightGuard)
            implements Step {}

    /// Selects the left operand where the condition is true, and the right one elsewhere. Each operand has the guard of the rows
    /// that need it.
    record SelectStep(TileSelectKernel kernel, int condition, int left, int right, int output, int guard, int leftGuard, int rightGuard)
            implements Step {}

    enum GuardCondition
    {
        IS_NULL,
        IS_NOT_NULL,
        IS_TRUE,
        /// The operand is false or null.
        IS_NOT_TRUE,
        /// The operand is true or null.
        IS_NOT_FALSE,
    }
}
