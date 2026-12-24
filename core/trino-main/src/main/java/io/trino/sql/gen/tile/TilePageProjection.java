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

import io.trino.annotation.NotThreadSafe;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.tile.TileProgram.Load;
import io.trino.sql.gen.tile.TileProgram.Scratch;
import io.trino.sql.gen.tile.TileProgram.Step;
import io.trino.sql.ir.Expression;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.block.Bitmap.copyBits;
import static io.trino.spi.block.Bitmap.getBits;
import static io.trino.spi.block.Bitmap.hasSetBit;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.sql.gen.tile.TileLoader.createTileLoader;
import static io.trino.sql.gen.tile.TileProgram.TILE_SIZE;
import static java.util.Objects.requireNonNull;

/// Evaluates an expression one operation at a time over tiles of rows, instead of one row at a time.
///
/// If one [part][TileProgram.Part] of the expression has no kernel, another projection evaluates it for all selected rows first,
/// and the tiles read its result like a column. The result is only kept until the call returns.
///
/// Kernels do not raise errors. When one reports that a row may have failed, or when the part fails, the output is discarded,
/// and the generated projection evaluates the same positions. It either raises the error of the first row that fails, or
/// returns the correct block, because a null argument kept it from evaluating the reported failure. Values under a null are
/// arbitrary, so the second case can repeat for every page. After [#MAX_SUCCESSFUL_REPLAYS] such cases, this instance only
/// uses the generated projection.
///
/// Scratch space is not kept between calls, as a query can have many projections in every driver.
@NotThreadSafe
public final class TilePageProjection
        implements PageProjection
{
    private static final int MAX_SUCCESSFUL_REPLAYS = 3;

    private final Expression projection;
    private final TileProgram program;
    private final Optional<PageProjection> part;
    private final InputChannels inputChannels;
    private final Supplier<PageProjection> generatedProjectionSupplier;

    @Nullable
    private PageProjection generatedProjection;
    private int successfulReplays;

    /// @param part evaluates the part of the program, and its input channels are channels of the page passed to this projection
    /// @param generatedProjectionSupplier creates the projection for replays, which must have the same input channels
    public TilePageProjection(Expression projection, TileProgram program, Optional<PageProjection> part, InputChannels inputChannels, Supplier<PageProjection> generatedProjectionSupplier)
    {
        this.projection = requireNonNull(projection, "projection is null");
        this.program = requireNonNull(program, "program is null");
        this.part = requireNonNull(part, "part is null");
        checkArgument(part.isPresent() == program.part().isPresent(), "part does not match the program");
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.generatedProjectionSupplier = requireNonNull(generatedProjectionSupplier, "generatedProjectionSupplier is null");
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

        if (successfulReplays < MAX_SUCCESSFUL_REPLAYS) {
            Optional<Block> result = evaluate(session, page, selectedPositions);
            if (result.isPresent()) {
                return result.orElseThrow();
            }
        }

        if (generatedProjection == null) {
            generatedProjection = generatedProjectionSupplier.get();
        }
        Block result = generatedProjection.project(session, page, selectedPositions);
        if (successfulReplays < MAX_SUCCESSFUL_REPLAYS) {
            successfulReplays++;
        }
        return result;
    }

    /// Returns empty if a row may have failed.
    private Optional<Block> evaluate(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
    {
        Block partResult = null;
        if (part.isPresent()) {
            PageProjection partProjection = part.orElseThrow();
            try {
                partResult = partProjection.project(session, partProjection.getInputChannels().getInputChannels(page), selectedPositions);
            }
            catch (RuntimeException _) {
                // An earlier row may fail in a later operation, and its error comes first
                return Optional.empty();
            }
        }

        int positionCount = selectedPositions.size();
        int capacity = Math.min(TILE_SIZE, positionCount);

        TileRegister[] registers = new TileRegister[program.registerCount()];
        for (int register = 0; register < registers.length; register++) {
            registers[register] = new TileRegister();
        }
        for (TileProgram.Constant constant : program.constants()) {
            registers[constant.register()].setValues(constant.values(), 0);
        }
        for (Scratch scratch : program.scratch()) {
            registers[scratch.register()].setValues(scratch.storage().allocate(capacity), 0);
        }

        List<TileLoader> loaders = new ArrayList<>(program.loads().size() + 1);
        if (partResult != null) {
            // The result has only the selected rows
            TileRegister register = registers[program.part().orElseThrow().register()];
            loaders.add(createTileLoader(register, partResult, SelectedPositions.positionsRange(0, positionCount), capacity));
        }
        for (Load load : program.loads()) {
            loaders.add(createTileLoader(registers[load.register()], page.getBlock(load.channel()), selectedPositions, capacity));
        }

        List<Step> steps = program.steps();
        // A result can share the bitmap of its operand, which outlives the register of the operand. Bitmaps therefore belong
        // to the step that computes them, and are not reused by later steps.
        long[][] stepValidity = new long[steps.size()][];
        TileRegister output = registers[steps.getLast().output()];
        Object outputValues = program.outputStorage().allocate(positionCount);
        long[] outputValidity = null;

        for (int start = 0; start < positionCount; start += TILE_SIZE) {
            int length = Math.min(TILE_SIZE, positionCount - start);
            for (TileLoader loader : loaders) {
                loader.load(start, length);
            }
            output.setValues(outputValues, start * program.outputStorage().elementsPerValue());
            for (int index = 0; index < steps.size(); index++) {
                Step step = steps.get(index);
                TileRegister left = registers[step.left()];
                TileRegister right = registers[step.right()];
                TileRegister result = registers[step.output()];
                if (step.kernel().evaluate(left, right, result, length)) {
                    return Optional.empty();
                }

                if (left.validity() == null) {
                    result.setValidity(right.validity(), right.validityOffset());
                }
                else if (right.validity() == null || left == right) {
                    result.setValidity(left.validity(), left.validityOffset());
                }
                else {
                    if (stepValidity[index] == null) {
                        stepValidity[index] = new long[wordsForBits(capacity)];
                    }
                    intersectValidity(left, right, stepValidity[index], length);
                    result.setValidity(stepValidity[index], 0);
                }
            }
            // A block has a bitmap for all of its rows or for none, so this is the same for every tile
            if (output.validity() != null) {
                if (outputValidity == null) {
                    outputValidity = new long[wordsForBits(positionCount)];
                }
                copyBits(output.validity(), output.validityOffset(), outputValidity, start, length);
            }
        }

        if (!hasUnsetBit(outputValidity, 0, positionCount)) {
            return Optional.of(program.outputStorage().createBlock(positionCount, Optional.empty(), outputValues));
        }
        if (!hasSetBit(outputValidity, 0, positionCount)) {
            return Optional.of(RunLengthEncodedBlock.create(projection.type(), null, positionCount));
        }
        return Optional.of(program.outputStorage().createBlock(positionCount, Optional.of(outputValidity), outputValues));
    }

    private static void intersectValidity(TileRegister left, TileRegister right, long[] output, int length)
    {
        for (int position = 0; position < length; position += Long.SIZE) {
            int count = Math.min(Long.SIZE, length - position);
            output[position / Long.SIZE] = getBits(left.validity(), left.validityOffset(), position, count) &
                    getBits(right.validity(), right.validityOffset(), position, count);
        }
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("projection", projection)
                .toString();
    }
}
