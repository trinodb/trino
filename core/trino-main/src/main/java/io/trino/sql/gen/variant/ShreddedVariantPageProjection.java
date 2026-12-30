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
package io.trino.sql.gen.variant;

import io.trino.annotation.NotThreadSafe;
import io.trino.operator.project.InputChannels;
import io.trino.operator.project.PageProjection;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.variant.ShreddedVariantReader.ShreddedInput;
import io.trino.sql.gen.variant.ShreddedVariantReader.SplitPositions;
import io.trino.sql.ir.Expression;

import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/// Evaluates an expression on the shredded columns of its `VARIANT` inputs, where they have the fields that the expression reads.
///
/// Rows with a value that is not in a shredded column, or that does not fit the integer type it is cast to, are evaluated by the
/// projection of the original expression, as is every row of a page that is not shredded.
@NotThreadSafe
public final class ShreddedVariantPageProjection
        implements PageProjection
{
    // Evaluating two sets of positions and merging the results only pays off if most rows are shredded
    private static final int MIN_ROWS_PER_UNSHREDDED_ROW = 4;

    private final Expression projection;
    private final InputChannels inputChannels;
    private final PageProjection originalProjection;
    private final ShreddedVariantReader<PageProjection> reader;

    /// @param originalProjection evaluates the expression as written. It reads the page that contains only the input channels of
    ///         the paths, as channels `0..n-1`.
    public ShreddedVariantPageProjection(Expression projection, PageProjection originalProjection, ShreddedVariantPlans<PageProjection> plans)
    {
        this.projection = requireNonNull(projection, "projection is null");
        this.originalProjection = requireNonNull(originalProjection, "originalProjection is null");
        checkArgument(originalProjection.isDeterministic(), "originalProjection must be deterministic");
        this.inputChannels = plans.paths().inputChannels();
        this.reader = new ShreddedVariantReader<>(plans);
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
        Optional<ShreddedInput<PageProjection>> shreddedInput = reader.read(page, selectedPositions);
        if (shreddedInput.isEmpty()) {
            return originalProjection.project(session, page, selectedPositions);
        }

        ShreddedInput<PageProjection> input = shreddedInput.orElseThrow();
        int unshreddedCount = input.unshreddedCount();
        if ((long) unshreddedCount * MIN_ROWS_PER_UNSHREDDED_ROW > selectedPositions.size()) {
            return originalProjection.project(session, page, selectedPositions);
        }

        try {
            if (unshreddedCount == 0) {
                return projectShredded(session, input, selectedPositions);
            }
            return projectMixed(session, input);
        }
        catch (RuntimeException _) {
            input.throwIfLoadFailed();
            // The rows were not evaluated in order, so another row may have to fail first. The original projection reports the
            // error of the first row that fails.
            return originalProjection.project(session, page, selectedPositions);
        }
    }

    private static Block projectShredded(ConnectorSession session, ShreddedInput<PageProjection> input, SelectedPositions selectedPositions)
    {
        PageProjection shreddedProjection = input.plan();
        return shreddedProjection.project(session, shreddedProjection.getInputChannels().getInputChannels(input.page()), selectedPositions);
    }

    private Block projectMixed(ConnectorSession session, ShreddedInput<PageProjection> input)
    {
        SplitPositions positions = input.splitPositions();
        Block shreddedResult = projectShredded(session, input, positions.shredded());
        Block unshreddedResult = originalProjection.project(session, input.page(), positions.unshredded());

        int positionCount = input.selectedPositions().size();
        BlockBuilder output = projection.type().createBlockBuilder(null, positionCount);
        int shreddedIndex = 0;
        int unshreddedIndex = 0;
        long[] unshreddedBitmap = input.unshreddedBitmap();
        for (int wordIndex = 0; wordIndex < unshreddedBitmap.length; wordIndex++) {
            long unshredded = unshreddedBitmap[wordIndex];
            while (unshredded != 0) {
                int index = wordIndex * Long.SIZE + Long.numberOfTrailingZeros(unshredded);
                // The shredded rows since the last unshredded row
                int length = index - output.getPositionCount();
                if (length > 0) {
                    output.appendBlockRange(shreddedResult, shreddedIndex, length);
                    shreddedIndex += length;
                }
                output.appendBlockRange(unshreddedResult, unshreddedIndex, 1);
                unshreddedIndex++;
                unshredded &= unshredded - 1;
            }
        }
        if (shreddedIndex < shreddedResult.getPositionCount()) {
            output.appendBlockRange(shreddedResult, shreddedIndex, shreddedResult.getPositionCount() - shreddedIndex);
        }
        return output.build();
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("projection", projection)
                .toString();
    }
}
