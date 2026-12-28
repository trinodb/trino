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
import io.trino.annotation.NotThreadSafe;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.ir.Expression;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.MoreObjects.toStringHelper;
import static io.trino.sql.gen.tile.TileEvaluator.evaluate;
import static io.trino.sql.gen.tile.TileProgram.MAX_SMALL_PAGES;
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

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("projection", projection)
                .toString();
    }
}
