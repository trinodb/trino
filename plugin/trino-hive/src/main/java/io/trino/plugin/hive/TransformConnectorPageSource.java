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
package io.trino.plugin.hive;

import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.CanIgnoreReturnValue;
import com.google.errorprone.annotations.CheckReturnValue;
import io.trino.plugin.hive.orc.OrcPageSource;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.connector.ConnectorPageSource;
import io.trino.spi.connector.MemoryContext;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.metrics.Metrics;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.ObjLongConsumer;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Sets.newIdentityHashSet;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.plugin.base.util.Closables.closeAllSuppress;
import static io.trino.spi.block.RowBlock.getRowFieldsFromBlock;
import static java.util.Objects.requireNonNull;

public final class TransformConnectorPageSource
        implements ChannelPageMemory
{
    private final ConnectorPageSource connectorPageSource;
    private final Function<SourcePage, SourcePage> transform;

    // The last page read from the source, and the view of it returned to the caller
    private SourcePage currentSourcePage;
    private SourcePage currentPage;

    @CheckReturnValue
    public static TransformConnectorPageSource create(ConnectorPageSource connectorPageSource, Function<SourcePage, SourcePage> transform)
    {
        return new TransformConnectorPageSource(connectorPageSource, transform);
    }

    private TransformConnectorPageSource(ConnectorPageSource connectorPageSource, Function<SourcePage, SourcePage> transform)
    {
        this.connectorPageSource = requireNonNull(connectorPageSource, "connectorPageSource is null");
        this.transform = requireNonNull(transform, "transform is null");
    }

    @Override
    public long getCompletedBytes()
    {
        return connectorPageSource.getCompletedBytes();
    }

    @Override
    public OptionalLong getCompletedPositions()
    {
        return connectorPageSource.getCompletedPositions();
    }

    @Override
    public long getReadTimeNanos()
    {
        return connectorPageSource.getReadTimeNanos();
    }

    @Override
    public boolean isFinished()
    {
        return connectorPageSource.isFinished();
    }

    @Override
    public long coveredBytes(MemoryContext memoryContext, SourcePage page)
    {
        if (page == null || page != currentPage || !(connectorPageSource instanceof ChannelPageMemory source)) {
            return 0;
        }
        if (page == currentSourcePage) {
            return source.coveredBytes(memoryContext, page);
        }
        long coveredBytes = 0;
        for (int channel = 0; channel < page.getChannelCount(); channel++) {
            coveredBytes += coveredBytes(memoryContext, page, channel);
        }
        return coveredBytes;
    }

    @Override
    public long coveredBytes(MemoryContext memoryContext, SourcePage page, int channel)
    {
        if (page == null || page != currentPage || !(connectorPageSource instanceof ChannelPageMemory source)) {
            return 0;
        }
        if (page == currentSourcePage) {
            return source.coveredBytes(memoryContext, page, channel);
        }
        // Only a channel that passes a source block through still holds the storage the source covers
        if (page instanceof ChannelView view && view.sourcePage() == currentSourcePage) {
            int sourceChannel = view.sourceChannel(channel);
            if (sourceChannel >= 0) {
                return source.coveredBytes(memoryContext, currentSourcePage, sourceChannel);
            }
        }
        return 0;
    }

    @Override
    public SourcePage getNextSourcePage()
    {
        currentSourcePage = null;
        currentPage = null;
        try {
            SourcePage page = connectorPageSource.getNextSourcePage();
            if (page == null) {
                return null;
            }
            SourcePage result = transform.apply(page);
            if (result == null) {
                // Only a discarded page is safe to invalidate here. A returned
                // page can still load lazy blocks even if it has no positions.
                finishDiscardedOrcPage();
                return null;
            }
            currentSourcePage = page;
            currentPage = result;
            return result;
        }
        catch (Throwable e) {
            closeAllSuppress(e, connectorPageSource);
            throw e;
        }
    }

    private void finishDiscardedOrcPage()
    {
        // These transforms delegate readiness and finish, and skip null inputs.
        ConnectorPageSource source = connectorPageSource;
        while (source instanceof TransformConnectorPageSource transformSource) {
            source = transformSource.connectorPageSource;
        }
        if (source.getClass() == OrcPageSource.class) {
            ((OrcPageSource) source).finishIfLastPageDiscarded();
        }
    }

    @Override
    public long getMemoryUsage()
    {
        return connectorPageSource.getMemoryUsage();
    }

    @Override
    public void close()
            throws IOException
    {
        currentSourcePage = null;
        currentPage = null;
        connectorPageSource.close();
    }

    @Override
    public CompletableFuture<?> isBlocked()
    {
        return connectorPageSource.isBlocked();
    }

    @Override
    public Metrics getMetrics()
    {
        return connectorPageSource.getMetrics();
    }

    @CheckReturnValue
    public static Builder builder()
    {
        return new Builder();
    }

    public static final class Builder
    {
        private final List<Function<SourcePage, Block>> transforms = new ArrayList<>();
        private boolean requiresTransform;

        private Builder() {}

        @CanIgnoreReturnValue
        public Builder constantValue(Block constantValue)
        {
            requiresTransform = true;
            transforms.add(new ConstantValue(constantValue));
            return this;
        }

        @CanIgnoreReturnValue
        public Builder column(int inputField)
        {
            return column(inputField, Optional.empty());
        }

        @CanIgnoreReturnValue
        public Builder column(int inputField, Optional<Function<Block, Block>> transform)
        {
            if (transform.isPresent()) {
                return transform(inputField, transform.get());
            }

            if (inputField != transforms.size()) {
                requiresTransform = true;
            }
            transforms.add(new InputColumn(inputField));
            return this;
        }

        @CanIgnoreReturnValue
        public Builder dereferenceField(List<Integer> path)
        {
            return dereferenceField(path, Optional.empty());
        }

        @CanIgnoreReturnValue
        public Builder dereferenceField(List<Integer> path, Optional<Function<Block, Block>> transform)
        {
            requireNonNull(path, "path is null");
            if (path.size() == 1) {
                return column(path.getFirst(), transform);
            }

            requiresTransform = true;
            transforms.add(new DereferenceFieldTransform(path, transform));
            return this;
        }

        @CanIgnoreReturnValue
        public Builder transform(int inputColumn, Function<Block, Block> transform)
        {
            requireNonNull(transform, "transform is null");
            requiresTransform = true;
            transforms.add(new TransformBlock(transform, inputColumn));
            return this;
        }

        @CanIgnoreReturnValue
        public Builder transform(Function<SourcePage, Block> transform)
        {
            requiresTransform = true;
            transforms.add(transform);
            return this;
        }

        @CanIgnoreReturnValue
        public Builder forceTransforms()
        {
            requiresTransform = true;
            return this;
        }

        @CheckReturnValue
        public ConnectorPageSource build(ConnectorPageSource pageSource)
        {
            if (!requiresTransform) {
                return pageSource;
            }

            List<Function<SourcePage, Block>> functions = List.copyOf(transforms);
            return new TransformConnectorPageSource(pageSource, new TransformPages(functions));
        }
    }

    private record ConstantValue(Block constantValue)
            implements Function<SourcePage, Block>
    {
        @Override
        public Block apply(SourcePage page)
        {
            return RunLengthEncodedBlock.create(constantValue, page.getPositionCount());
        }
    }

    private record InputColumn(int inputField)
            implements Function<SourcePage, Block>
    {
        @Override
        public Block apply(SourcePage page)
        {
            return page.getBlock(inputField);
        }
    }

    private record DereferenceFieldTransform(List<Integer> path, Optional<Function<Block, Block>> transform)
            implements Function<SourcePage, Block>
    {
        private DereferenceFieldTransform
        {
            path = ImmutableList.copyOf(requireNonNull(path, "path is null"));
            checkArgument(!path.isEmpty(), "path is empty");
            checkArgument(path.stream().allMatch(element -> element >= 0), "path element is negative");
            requireNonNull(transform, "transform is null");
        }

        @Override
        public Block apply(SourcePage sourcePage)
        {
            Block block = sourcePage.getBlock(path.getFirst());
            for (int dereferenceIndex : path.subList(1, path.size())) {
                block = getRowFieldsFromBlock(block).get(dereferenceIndex);
            }
            if (transform.isPresent()) {
                block = transform.get().apply(block);
            }
            return block;
        }
    }

    private record TransformBlock(Function<Block, Block> transform, int inputColumn)
            implements Function<SourcePage, Block>
    {
        @Override
        public Block apply(SourcePage page)
        {
            return transform.apply(page.getBlock(inputColumn));
        }
    }

    private record TransformPages(List<Function<SourcePage, Block>> functions, int[] sourceChannels)
            implements Function<SourcePage, SourcePage>
    {
        private TransformPages(List<Function<SourcePage, Block>> functions)
        {
            this(functions, sourceChannels(functions));
        }

        private TransformPages
        {
            functions = List.copyOf(requireNonNull(functions, "functions is null"));
            requireNonNull(sourceChannels, "sourceChannels is null");
            checkArgument(functions.size() == sourceChannels.length, "functions and sourceChannels size mismatch");
        }

        // The first input column of each source channel passes it through. Every other channel builds its own block.
        private static int[] sourceChannels(List<Function<SourcePage, Block>> functions)
        {
            int[] sourceChannels = new int[functions.size()];
            BitSet passed = new BitSet();
            for (int channel = 0; channel < sourceChannels.length; channel++) {
                sourceChannels[channel] = -1;
                if (functions.get(channel) instanceof InputColumn(int inputField) && !passed.get(inputField)) {
                    passed.set(inputField);
                    sourceChannels[channel] = inputField;
                }
            }
            return sourceChannels;
        }

        @Override
        public SourcePage apply(SourcePage page)
        {
            return new TransformSourcePage(page, this);
        }
    }

    private record TransformSourcePage(
            SourcePage sourcePage,
            TransformPages layout, // not considered "retained" since the same layout is shared between instances
            Block[] blocks)
            implements ChannelView
    {
        private static final long INSTANCE_SIZE = instanceSize(TransformSourcePage.class);

        private TransformSourcePage(SourcePage sourcePage, TransformPages layout)
        {
            this(sourcePage, layout, new Block[layout.functions().size()]);
        }

        private TransformSourcePage
        {
            requireNonNull(sourcePage, "sourcePage is null");
            requireNonNull(layout, "layout is null");
            requireNonNull(blocks, "blocks is null");
            checkArgument(layout.functions().size() == blocks.length, "transforms and blocks size mismatch");
        }

        @Override
        public int sourceChannel(int channel)
        {
            // A loaded input column stays the source block or a selection of it
            return layout.sourceChannels()[channel];
        }

        @Override
        public int getPositionCount()
        {
            return sourcePage.getPositionCount();
        }

        @Override
        public long getSizeInBytes()
        {
            return sourcePage.getSizeInBytes();
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            // A block reports its nested blocks as whole parts, but the same nested block can also be
            // walked part by part as a channel, so expand every block and count each part once
            RetainedBytesByPartVisitor visitor = new RetainedBytesByPartVisitor();
            retainedBytesForEachPart(visitor);
            return visitor.getRetainedSizeInBytes();
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            consumer.accept(this, INSTANCE_SIZE);
            consumer.accept(blocks, sizeOf(blocks));
            for (Block block : blocks) {
                if (block != null) {
                    block.retainedBytesForEachPart(consumer);
                }
            }
            sourcePage.retainedBytesForEachPart(consumer);
        }

        @Override
        public int getChannelCount()
        {
            return blocks.length;
        }

        @Override
        public Block getBlock(int channel)
        {
            Block block = blocks[channel];
            if (block == null) {
                block = layout.functions().get(channel).apply(sourcePage);
                blocks[channel] = block;
            }
            return block;
        }

        @Override
        public Page getPage()
        {
            for (int i = 0; i < blocks.length; i++) {
                getBlock(i);
            }
            return new Page(getPositionCount(), blocks);
        }

        @Override
        public boolean trySelectPositions(int[] positions, int offset, int size)
        {
            if (!sourcePage.trySelectPositions(positions, offset, size)) {
                return false;
            }
            selectLoadedBlocks(positions, offset, size);
            return true;
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            sourcePage.selectPositions(positions, offset, size);
            selectLoadedBlocks(positions, offset, size);
        }

        private void selectLoadedBlocks(int[] positions, int offset, int size)
        {
            int[] retainedPositions = null;
            for (int i = 0; i < blocks.length; i++) {
                Block block = blocks[i];
                if (block != null) {
                    if (retainedPositions == null) {
                        retainedPositions = Arrays.copyOfRange(positions, offset, offset + size);
                    }
                    blocks[i] = block.getPositions(retainedPositions, 0, size);
                }
            }
        }

        private static final class RetainedBytesByPartVisitor
                implements ObjLongConsumer<Object>
        {
            private final Set<Object> countedParts = newIdentityHashSet();
            private final Set<Block> expandedBlocks = newIdentityHashSet();
            private long retainedSizeInBytes;

            public long getRetainedSizeInBytes()
            {
                return retainedSizeInBytes;
            }

            @Override
            public void accept(Object part, long retainedBytes)
            {
                // walk each block the first time it is reported, whether whole or as itself;
                // the walk reports the block again with its instance size, which is counted
                if (part instanceof Block block && expandedBlocks.add(block)) {
                    block.retainedBytesForEachPart(this);
                    return;
                }
                if (countedParts.add(part)) {
                    retainedSizeInBytes += retainedBytes;
                }
            }
        }
    }
}
