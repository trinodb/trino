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
import io.trino.sql.gen.tile.TileKernel.NullRule;
import io.trino.sql.gen.tile.TileProgram.Load;
import io.trino.sql.gen.tile.TileProgram.Scratch;
import io.trino.sql.gen.tile.TileProgram.Step;
import io.trino.sql.ir.Expression;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static io.trino.spi.block.Bitmap.copyBits;
import static io.trino.spi.block.Bitmap.hasSetBit;
import static io.trino.spi.block.Bitmap.hasUnsetBit;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static io.trino.sql.gen.tile.TileLoader.createTileLoader;
import static io.trino.sql.gen.tile.TileProgram.TILE_SIZE;
import static java.util.Objects.requireNonNull;

/// Evaluates an expression one operation at a time over tiles of rows, instead of one row at a time.
///
/// Kernels do not raise errors. When one reports that a row may have failed, the output is discarded, and the generated
/// projection evaluates the same positions. It either raises the error of the first row that fails, or returns the correct
/// block, because it did not evaluate the reported failure: a call stops at a null argument, and `COALESCE` stops at the
/// first argument that is not null. The second case can repeat for every page, for example because values under a null are
/// arbitrary. After [#MAX_SUCCESSFUL_REPLAYS] such cases, this instance only uses the generated projection.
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

    @Nullable
    private PageProjection generatedProjection;
    private int successfulReplays;

    /// @param generatedProjectionSupplier creates the projection for replays, which reads the page that contains only the columns
    ///         of `inputChannels`, as channels `0..n-1`
    public TilePageProjection(Expression projection, TileProgram program, InputChannels inputChannels, Supplier<PageProjection> generatedProjectionSupplier)
    {
        this.projection = requireNonNull(projection, "projection is null");
        this.program = requireNonNull(program, "program is null");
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
            Optional<Block> result = evaluate(page, selectedPositions);
            if (result.isPresent()) {
                return result.orElseThrow();
            }
        }

        if (generatedProjection == null) {
            generatedProjection = generatedProjectionSupplier.get();
        }
        Block result = generatedProjection.project(session, page, selectedPositions);
        if (successfulReplays < MAX_SUCCESSFUL_REPLAYS) {
            // TODO: record replays, and the switch to the generated projection, in PageProcessorMetrics before enabling tiles by default
            successfulReplays++;
        }
        return result;
    }

    /// Returns empty if a row may have failed.
    private Optional<Block> evaluate(SourcePage page, SelectedPositions selectedPositions)
    {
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

        List<Load> loads = program.loads();
        TileLoader[] loaders = new TileLoader[loads.size()];
        for (int index = 0; index < loaders.length; index++) {
            Load load = loads.get(index);
            loaders[index] = createTileLoader(registers[load.register()], load.zeroOffset(), page.getBlock(load.channel()), selectedPositions, capacity);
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

                NullRule nullRule = step.kernel().nullRule();
                if (left == right) {
                    result.setValidity(left.validity(), left.validityOffset());
                }
                else if (left.validity() == null || right.validity() == null) {
                    switch (nullRule) {
                        case ANY_NULL -> {
                            TileRegister nullable = left.validity() == null ? right : left;
                            result.setValidity(nullable.validity(), nullable.validityOffset());
                        }
                        case BOTH_NULL -> result.setValidity(null, 0);
                    }
                }
                else {
                    if (stepValidity[index] == null) {
                        stepValidity[index] = new long[wordsForBits(capacity)];
                    }
                    combineValidity(nullRule, left, right, stepValidity[index], length);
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

    private static void combineValidity(NullRule nullRule, TileRegister left, TileRegister right, long[] output, int length)
    {
        for (int position = 0; position < length; position += Long.SIZE) {
            int count = Math.min(Long.SIZE, length - position);
            long leftBits = left.validityBits(position, count);
            long rightBits = right.validityBits(position, count);
            output[position / Long.SIZE] = switch (nullRule) {
                case ANY_NULL -> leftBits & rightBits;
                case BOTH_NULL -> leftBits | rightBits;
            };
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
