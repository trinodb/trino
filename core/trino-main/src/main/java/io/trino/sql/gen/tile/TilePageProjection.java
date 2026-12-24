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

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.annotation.NotThreadSafe;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.tile.TileKernel.NullRule;
import io.trino.sql.gen.tile.TileProgram.GuardStep;
import io.trino.sql.gen.tile.TileProgram.KernelStep;
import io.trino.sql.gen.tile.TileProgram.Output;
import io.trino.sql.gen.tile.TileProgram.RemainingRowsStep;
import io.trino.sql.gen.tile.TileProgram.SelectStep;
import io.trino.sql.gen.tile.TileProgram.Step;
import io.trino.sql.ir.Expression;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.spi.block.Bitmap.copyBits;
import static io.trino.spi.block.Bitmap.hasSetBit;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.setBits;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.sql.gen.tile.TileKernel.NullRule.ANY_NULL;
import static io.trino.sql.gen.tile.TileProgram.MAX_SMALL_PAGES;
import static io.trino.sql.gen.tile.TileProgram.TILE_SIZE;
import static java.util.Objects.requireNonNull;

/// Evaluates an expression one operation at a time over tiles of rows, instead of one row at a time.
///
/// Kernels do not raise errors. When a row that needs the result of a kernel has failed, the output is discarded, and the
/// generated projection evaluates the same positions. It either raises the error of the first row that fails, or returns the
/// correct block, because it did not evaluate the failure: a call stops at a null argument, while tiles only skip a later
/// argument if it calls a function, or reads a column that may not have to be loaded. The second case can repeat for every
/// page. After [#MAX_SUCCESSFUL_REPLAYS] such cases, this instance only uses the generated projection.
///
/// A replay is also successful if only an intermediate result of the tiles was too large. For example, a long decimal division scales
/// the dividend first, and that value may not fit in 128 bits although the quotient does.
///
/// The generated projection also evaluates the pages that [TileProgram#prefersGeneratedCode] selects. For a small page, see
/// [TileProgram#isSmallPage], it is only used if this instance already has it, or after [TileProgram#MAX_SMALL_PAGES] small
/// pages in tiles, because a driver starts with small pages, which are not worth generating a class. None of these are replays.
///
/// Scratch space is not kept between calls, as a query can have many projections in every driver.
@NotThreadSafe
public final class TilePageProjection
        implements PageProjection
{
    private static final int MAX_SUCCESSFUL_REPLAYS = 3;

    private final Expression projection;
    private final TileProgram program;
    private final InputChannels inputChannels;
    private final Supplier<PageProjection> generatedProjectionSupplier;
    private final boolean alwaysTryTiles;
    private final TileHistory history = new TileHistory();

    @Nullable
    private PageProjection generatedProjection;
    private int successfulReplays;
    /// The small pages that were evaluated in tiles.
    private int smallPages;

    /// @param generatedProjectionSupplier called when a page first needs it, for a projection that reads the page that contains
    ///         only the columns of `inputChannels`, as channels `0..n-1`
    public TilePageProjection(Expression projection, TileProgram program, InputChannels inputChannels, Supplier<PageProjection> generatedProjectionSupplier)
    {
        this(projection, program, inputChannels, generatedProjectionSupplier, false);
    }

    private TilePageProjection(
            Expression projection,
            TileProgram program,
            InputChannels inputChannels,
            Supplier<PageProjection> generatedProjectionSupplier,
            boolean alwaysTryTiles)
    {
        this.projection = requireNonNull(projection, "projection is null");
        this.program = requireNonNull(program, "program is null");
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.generatedProjectionSupplier = requireNonNull(generatedProjectionSupplier, "generatedProjectionSupplier is null");
        this.alwaysTryTiles = alwaysTryTiles;
    }

    /// Returns a projection that also tries tiles for the pages that the generated code is likely to evaluate faster.
    @VisibleForTesting
    public TilePageProjection withAlwaysTryTiles()
    {
        return new TilePageProjection(projection, program, inputChannels, generatedProjectionSupplier, true);
    }

    @Override
    public boolean isDeterministic()
    {
        return true;
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
    {
        if (selectedPositions.isEmpty()) {
            return projection.type().createBlockBuilder(null, 0).build();
        }

        if (!alwaysTryTiles) {
            if (program.prefersGeneratedCode(selectedPositions)) {
                return generatedProjection().project(session, page, selectedPositions);
            }
            if (program.isSmallPage(selectedPositions)) {
                if (generatedProjection != null || smallPages >= MAX_SMALL_PAGES) {
                    return generatedProjection().project(session, page, selectedPositions);
                }
                smallPages++;
            }
        }

        if (successfulReplays < MAX_SUCCESSFUL_REPLAYS) {
            Optional<Block> result = evaluate(program, page, selectedPositions, history).map(List::getFirst);
            if (result.isPresent()) {
                return result.orElseThrow();
            }
        }

        Block result = generatedProjection().project(session, page, selectedPositions);
        if (successfulReplays < MAX_SUCCESSFUL_REPLAYS) {
            // TODO: record replays, the switch to the generated projection, and the pages that it evaluates because it is likely
            // to be faster, in PageProcessorMetrics before enabling tiles by default
            successfulReplays++;
        }
        return result;
    }

    private PageProjection generatedProjection()
    {
        if (generatedProjection == null) {
            generatedProjection = generatedProjectionSupplier.get();
        }
        return generatedProjection;
    }

    /// Returns a block for each output of the program, or empty if a row may have failed.
    static Optional<List<Block>> evaluate(TileProgram program, SourcePage page, SelectedPositions selectedPositions, TileHistory history)
    {
        int positionCount = selectedPositions.size();
        int capacity = Math.min(TILE_SIZE, positionCount);

        TileRegisters registers = new TileRegisters(program, page, selectedPositions, capacity);
        TileGuards guards = new TileGuards(program.guardCount(), capacity);
        List<Step> steps = program.steps();
        // A result can share the bitmap of its operand, which outlives the register of the operand. Bitmaps therefore belong
        // to the step that computes them, and are not reused by later steps.
        long[][] stepValidity = new long[steps.size()][];
        List<Output> outputs = program.outputs();
        Object[] outputValues = new Object[outputs.size()];
        for (int index = 0; index < outputValues.length; index++) {
            outputValues[index] = outputs.get(index).storage().allocateBlockValues(positionCount);
        }
        long[][] outputValidity = new long[outputs.size()][];

        for (int start = 0; start < positionCount; start += TILE_SIZE) {
            int length = Math.min(TILE_SIZE, positionCount - start);
            registers.startTile(start, length);
            for (int index = 0; index < outputValues.length; index++) {
                Output output = outputs.get(index);
                if (output.storage() != TileStorage.BOOLEAN) {
                    registers.output(output.register()).setValues(output.storage(), outputValues[index], start * output.storage().elementsPerValue());
                }
            }
            for (int index = 0; index < steps.size(); index++) {
                switch (steps.get(index)) {
                    case GuardStep step -> {
                        if (guards.isEmpty(step.parent())) {
                            guards.setEmpty(step.guard());
                        }
                        else {
                            guards.evaluate(step, registers.read(step.operand()), length);
                        }
                    }
                    case RemainingRowsStep step -> {
                        if (guards.isEmpty(step.parent())) {
                            guards.setEmpty(step.guard());
                        }
                        else {
                            guards.evaluate(step, length);
                        }
                    }
                    case KernelStep step -> {
                        if (!guards.isEmpty(step.guard()) && !evaluate(step, registers, guards, history, stepValidity, index, length)) {
                            return Optional.empty();
                        }
                    }
                    case SelectStep step -> {
                        if (!guards.isEmpty(step.guard())) {
                            select(step, registers, guards, stepValidity, index, length);
                        }
                    }
                }
            }
            for (int index = 0; index < outputValidity.length; index++) {
                TileRegister output = registers.output(outputs.get(index).register());
                if (output.storage() == TileStorage.BOOLEAN) {
                    packBooleans(output, (long[]) outputValues[index], start, length);
                }
                // A tile that skips a step can have no bitmap while others have one
                if (output.validity() != null) {
                    if (outputValidity[index] == null) {
                        outputValidity[index] = new long[wordsForBits(positionCount)];
                        setBits(outputValidity[index], 0, 0, start);
                    }
                    copyBits(output.validity(), output.validityOffset(), outputValidity[index], start, length);
                }
                else if (outputValidity[index] != null) {
                    setBits(outputValidity[index], 0, start, length);
                }
            }
        }

        ImmutableList.Builder<Block> blocks = ImmutableList.builderWithExpectedSize(outputs.size());
        for (int index = 0; index < outputValues.length; index++) {
            blocks.add(createBlock(outputs.get(index), positionCount, outputValues[index], outputValidity[index]));
        }
        return Optional.of(blocks.build());
    }

    private static Block createBlock(Output output, int positionCount, Object values, @Nullable long[] validity)
    {
        if (!hasUnsetBit(validity, 0, positionCount)) {
            return output.storage().createBlock(positionCount, Optional.empty(), values);
        }
        if (!hasSetBit(validity, 0, positionCount)) {
            return RunLengthEncodedBlock.create(output.type(), null, positionCount);
        }
        return output.storage().createBlock(positionCount, Optional.of(validity), values);
    }

    /// Returns false if a row that needs the result has failed.
    private static boolean evaluate(KernelStep step, TileRegisters registers, TileGuards guards, TileHistory history, long[][] stepValidity, int index, int length)
    {
        NullRule nullRule = step.kernel().nullRule();
        TileRegister result = registers.output(step.output());
        TileRegister left = registers.read(step.left());
        if (guards.isEmpty(step.rightGuard())) {
            // No row of the guard needs the right operand, so it has no values
            switch (nullRule) {
                // The left operand is null in every row of the guard, and so is the result
                case ANY_NULL -> {
                    result.setValidity(left.validity(), left.validityOffset());
                    if (result.storage() == TileStorage.BOOLEAN) {
                        result.clearNullBooleans(length);
                    }
                }
                // The left operand is valid and decides the result in every row of the guard. The
                // kernel copies an operand that it gets twice.
                case BOTH_NULL, AND, OR -> {
                    checkKernelOffsets(step.kernel(), left, left, result);
                    step.kernel().evaluate(left, left, result, length);
                    result.setValidity(null, 0);
                }
                case NEVER_NULL -> throw new IllegalArgumentException("The operand is always needed");
            }
            return true;
        }

        TileRegister right = registers.read(step.right());
        checkKernelOffsets(step.kernel(), left, right, result);
        if (step.kernel().evaluateNeeded(left, right, result, guards, step.guard(), history, length)) {
            return false;
        }

        boolean bothNullable = left.validity() != null && right.validity() != null;
        TileRegister nullable = left.validity() == null ? right : left;
        switch (nullRule) {
            case ANY_NULL -> {
                if (bothNullable && left != right) {
                    result.setValidity(combineValidity(nullRule, left, right, stepValidity, index, length), 0);
                }
                else {
                    result.setValidity(nullable.validity(), nullable.validityOffset());
                }
            }
            case BOTH_NULL -> result.setValidity(bothNullable ? combineValidity(nullRule, left, right, stepValidity, index, length) : null, 0);
            case AND, OR -> result.setValidity(nullable.validity() != null ? combineValidity(nullRule, left, right, stepValidity, index, length) : null, 0);
            case NEVER_NULL -> result.setValidity(null, 0);
        }
        // Only `ANY_NULL` can leave a true value under a null, so clear it here
        if (result.storage() == TileStorage.BOOLEAN && nullRule == ANY_NULL) {
            result.clearNullBooleans(length);
        }
        return true;
    }

    private static void checkKernelOffsets(TileKernel kernel, TileRegister left, TileRegister right, TileRegister output)
    {
        if (kernel.needsZeroOffsets()) {
            checkZeroOffsets(kernel, left, right, output);
        }
    }

    /// A kernel that ignores the offsets would use the rows of another tile, and return wrong results without a failure.
    private static void checkZeroOffsets(Object kernel, TileRegister left, TileRegister right, TileRegister output)
    {
        checkState(left.offset() == 0 && right.offset() == 0 && output.offset() == 0, "Kernel needs registers with offset 0: %s", kernel);
    }

    private static void select(SelectStep step, TileRegisters registers, TileGuards guards, long[][] stepValidity, int index, int length)
    {
        TileRegister result = registers.output(step.output());
        TileRegister condition = registers.read(step.condition());
        // If no row needs one of the operands, it has no values, and the result is the other one
        TileRegister left = registers.read(guards.isEmpty(step.leftGuard()) ? step.right() : step.left());
        TileRegister right = registers.read(guards.isEmpty(step.rightGuard()) ? step.left() : step.right());
        checkZeroOffsets(step.kernel(), left, right, result);
        step.kernel().evaluate(condition, left, right, result, length);

        if (left == right || (left.validity() == null && right.validity() == null)) {
            result.setValidity(left.validity(), left.validityOffset());
            return;
        }
        long[] validity = stepValidity(stepValidity, index, length);
        for (int position = 0; position < length; position += Long.SIZE) {
            int count = Math.min(Long.SIZE, length - position);
            long conditionBits = condition.booleanBits(position, count);
            validity[position / Long.SIZE] = (left.validityBits(position, count) & conditionBits) | (right.validityBits(position, count) & ~conditionBits);
        }
        result.setValidity(validity, 0);
    }

    /// Every tile starts at a new word. A null is stored as false, so the bits of nulls are not set.
    private static void packBooleans(TileRegister booleans, long[] output, int start, int length)
    {
        for (int position = 0; position < length; position += Long.SIZE) {
            output[(start + position) / Long.SIZE] = booleans.booleanBits(position, Math.min(Long.SIZE, length - position));
        }
    }

    private static long[] stepValidity(long[][] stepValidity, int index, int length)
    {
        if (stepValidity[index] == null) {
            stepValidity[index] = new long[wordsForBits(length)];
        }
        return stepValidity[index];
    }

    private static long[] combineValidity(NullRule nullRule, TileRegister left, TileRegister right, long[][] stepValidity, int index, int length)
    {
        long[] output = stepValidity(stepValidity, index, length);
        for (int position = 0; position < length; position += Long.SIZE) {
            int count = Math.min(Long.SIZE, length - position);
            long leftBits = left.validityBits(position, count);
            long rightBits = right.validityBits(position, count);
            output[position / Long.SIZE] = switch (nullRule) {
                case ANY_NULL -> leftBits & rightBits;
                case BOTH_NULL -> leftBits | rightBits;
                case NEVER_NULL -> throw new IllegalArgumentException("The result is never null");
                // An operand that is false makes the result false
                case AND -> (leftBits & rightBits) | (leftBits & ~left.booleanBits(position, count)) | (rightBits & ~right.booleanBits(position, count));
                // An operand that is true makes the result true. A null is not true.
                case OR -> (leftBits & rightBits) | left.booleanBits(position, count) | right.booleanBits(position, count);
            };
        }
        return output;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("projection", projection)
                .toString();
    }
}
