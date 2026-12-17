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
package io.trino.operator.project;

import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.sql.gen.PageProjectionWork;
import io.trino.sql.ir.Expression;
import jakarta.annotation.Nullable;

import java.lang.invoke.MethodHandle;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Throwables.throwIfUnchecked;
import static java.util.Objects.requireNonNull;

public class GeneratedPageProjection
        implements PageProjection
{
    private final Expression projection;
    private final boolean isDeterministic;
    private final InputChannels inputChannels;
    private final MethodHandle pageProjectionWorkFactory;
    @Nullable
    private final Object[] cachedInstances;

    @Nullable
    private BlockBuilder blockBuilder;

    public GeneratedPageProjection(
            Expression projection,
            boolean isDeterministic,
            InputChannels inputChannels,
            MethodHandle pageProjectionWorkFactory,
            MethodHandle cachedInstancesFactory)
    {
        this.projection = requireNonNull(projection, "projection is null");
        this.isDeterministic = isDeterministic;
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.pageProjectionWorkFactory = requireNonNull(pageProjectionWorkFactory, "pageProjectionWorkFactory is null");
        requireNonNull(cachedInstancesFactory, "cachedInstancesFactory is null");
        try {
            this.cachedInstances = (Object[]) cachedInstancesFactory.invokeExact();
        }
        catch (Throwable throwable) {
            throw propagate(throwable);
        }
    }

    @Override
    public boolean isDeterministic()
    {
        return isDeterministic;
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public Block project(ConnectorSession session, SourcePage page, SelectedPositions selectedPositions)
    {
        if (blockBuilder == null) {
            blockBuilder = projection.type().createBlockBuilder(null, selectedPositions.size());
        }
        else {
            blockBuilder = blockBuilder.newBlockBuilderLike(selectedPositions.size(), null);
        }
        try {
            return ((PageProjectionWork) pageProjectionWorkFactory.invoke(cachedInstances, blockBuilder, session, page, selectedPositions)).process();
        }
        catch (Throwable throwable) {
            throw propagate(throwable);
        }
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("projection", projection)
                .toString();
    }

    private static RuntimeException propagate(Throwable throwable)
    {
        if (throwable instanceof InterruptedException) {
            Thread.currentThread().interrupt();
        }
        throwIfUnchecked(throwable);
        throw new RuntimeException(throwable);
    }
}
