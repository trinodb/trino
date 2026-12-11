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
package io.trino.operator.join;

import io.trino.spi.PageBuilder;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.Fixed12Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.SyntheticAddress.decodePosition;
import static io.trino.operator.SyntheticAddress.decodeSliceIndex;
import static io.trino.operator.SyntheticAddress.encodeSyntheticAddress;
import static java.util.Objects.requireNonNull;

public final class JoinOutputGatherer
{
    private static final int INSTANCE_SIZE = instanceSize(JoinOutputGatherer.class);

    public record FlattenedGatherer(JoinOutputGatherer gatherer, int[] partitionBlockOffsets) {}

    private final Block[][] channelBlocks;
    private final ValueBlock[][] channelValueBlocks;
    private final long fixedRowSizeInBytes;
    private final long retainedSizeInBytes;

    private JoinOutputGatherer(Block[][] channelBlocks, ValueBlock[][] channelValueBlocks, long fixedRowSizeInBytes, long retainedSizeInBytes)
    {
        this.channelBlocks = channelBlocks;
        this.channelValueBlocks = channelValueBlocks;
        this.fixedRowSizeInBytes = fixedRowSizeInBytes;
        this.retainedSizeInBytes = retainedSizeInBytes;
    }

    @Nullable
    public static JoinOutputGatherer create(@Nullable List<Block>[] outputChannelBlocks)
    {
        if (outputChannelBlocks == null) {
            return null;
        }
        return createGatherer(outputChannelBlocks);
    }

    private static JoinOutputGatherer createGatherer(List<Block>[] outputChannelBlocks)
    {
        int channelCount = outputChannelBlocks.length;
        Block[][] channelBlocks = new Block[channelCount][];
        ValueBlock[][] channelValueBlocks = new ValueBlock[channelCount][];
        long fixedRowSizeInBytes = 0;
        boolean allFixedWidth = true;
        long retainedSizeInBytes = INSTANCE_SIZE + sizeOf(channelBlocks) + sizeOf(channelValueBlocks);
        for (int channel = 0; channel < channelCount; channel++) {
            List<Block> blocks = outputChannelBlocks[channel];
            int blockCount = blocks.size();
            Block[] blockArray = blocks.toArray(Block[]::new);
            channelBlocks[channel] = blockArray;
            retainedSizeInBytes += sizeOf(blockArray);
            boolean allValueBlocks = true;
            int channelFixedSize = -1;
            if (blockCount == 0) {
                allFixedWidth = false;
            }
            for (int index = 0; index < blockCount; index++) {
                Block block = blockArray[index];
                if (!(block instanceof ValueBlock)) {
                    allValueBlocks = false;
                }
                if (allFixedWidth) {
                    int blockFixedSize = fixedSizePerPosition(block);
                    if (blockFixedSize < 0 || (channelFixedSize >= 0 && blockFixedSize != channelFixedSize)) {
                        allFixedWidth = false;
                    }
                    else {
                        channelFixedSize = blockFixedSize;
                    }
                }
            }
            if (allFixedWidth) {
                fixedRowSizeInBytes += channelFixedSize;
            }
            if (allValueBlocks) {
                ValueBlock[] valueBlocks = new ValueBlock[blockCount];
                for (int index = 0; index < blockCount; index++) {
                    valueBlocks[index] = (ValueBlock) blockArray[index];
                }
                channelValueBlocks[channel] = valueBlocks;
                retainedSizeInBytes += sizeOf(valueBlocks);
            }
        }
        return new JoinOutputGatherer(channelBlocks, channelValueBlocks, allFixedWidth ? fixedRowSizeInBytes : -1, retainedSizeInBytes);
    }

    private static int fixedSizePerPosition(Block block)
    {
        return switch (block.getUnderlyingValueBlock()) {
            case BitArrayBlock _ -> BitArrayBlock.SIZE_IN_BYTES_PER_POSITION;
            case ByteArrayBlock _ -> ByteArrayBlock.SIZE_IN_BYTES_PER_POSITION;
            case ShortArrayBlock _ -> ShortArrayBlock.SIZE_IN_BYTES_PER_POSITION;
            case IntArrayBlock _ -> IntArrayBlock.SIZE_IN_BYTES_PER_POSITION;
            case LongArrayBlock _ -> LongArrayBlock.SIZE_IN_BYTES_PER_POSITION;
            case Fixed12Block _ -> Fixed12Block.SIZE_IN_BYTES_PER_POSITION;
            case Int128ArrayBlock _ -> Int128ArrayBlock.SIZE_IN_BYTES_PER_POSITION;
            default -> -1;
        };
    }

    /**
     * Creates a lazy, thread-safe {@link LookupSource.BatchedOutput} backed by a packed
     * {@link io.trino.operator.SyntheticAddress} array, or {@code null} when
     * {@code outputChannelBlocks} is {@code null}.
     */
    @Nullable
    public static LookupSource.BatchedOutput forAddresses(@Nullable List<Block>[] outputChannelBlocks, long[] rawAddresses)
    {
        if (outputChannelBlocks == null) {
            return null;
        }
        return new AddressesBatchedOutput(outputChannelBlocks, rawAddresses);
    }

    /**
     * Creates a lazy, thread-safe {@link LookupSource.BatchedOutput} backed by a
     * {@link BlockPositionIndex}, or {@code null} when {@code outputChannelBlocks} is {@code null}.
     */
    @Nullable
    public static LookupSource.BatchedOutput forBlockPositionIndex(@Nullable List<Block>[] outputChannelBlocks, BlockPositionIndex blockPositionIndex)
    {
        if (outputChannelBlocks == null) {
            return null;
        }
        return new BlockPositionIndexBatchedOutput(outputChannelBlocks, blockPositionIndex);
    }

    /**
     * Flattens per-partition build blocks into a single gatherer and returns the cumulative block
     * index offset for each partition in the flattened order, or {@code null} if any partition does
     * not expose its output channel blocks. A partition without build rows has no channels.
     */
    @Nullable
    public static FlattenedGatherer createFlattened(List<Block>[][] partitionOutputChannels)
    {
        checkArgument(partitionOutputChannels.length > 0, "partitionOutputChannels is empty");
        for (List<Block>[] channels : partitionOutputChannels) {
            if (channels == null) {
                return null;
            }
        }
        int channelCount = 0;
        for (List<Block>[] channels : partitionOutputChannels) {
            channelCount = Math.max(channelCount, channels.length);
        }
        @SuppressWarnings("unchecked")
        List<Block>[] flatChannels = new List[channelCount];
        for (int channel = 0; channel < channelCount; channel++) {
            List<Block> merged = new ArrayList<>();
            for (List<Block>[] channels : partitionOutputChannels) {
                if (channels.length > 0) {
                    merged.addAll(channels[channel]);
                }
            }
            flatChannels[channel] = merged;
        }
        int[] partitionBlockOffsets = new int[partitionOutputChannels.length];
        int cumulativeBlocks = 0;
        for (int partition = 0; partition < partitionOutputChannels.length; partition++) {
            partitionBlockOffsets[partition] = cumulativeBlocks;
            if (partitionOutputChannels[partition].length > 0) {
                cumulativeBlocks += partitionOutputChannels[partition][0].size();
            }
        }
        return new FlattenedGatherer(createGatherer(flatChannels), partitionBlockOffsets);
    }

    public int getChannelCount()
    {
        return channelBlocks.length;
    }

    public long getRetainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }

    /**
     * Appends up to {@code positionCount} gathered rows into {@code pageBuilder} (one block builder
     * per output channel), stopping once the size of {@code pageBuilder} plus {@code probeRowSizeInBytes}
     * for every appended row reaches {@code maxSizeInBytes}, or {@code pageBuilder.isFull()}
     * (always appending at least one row when {@code positionCount > 0}). Returns the number of rows appended.
     * <p>
     * When {@code hasNulls} is true, a negative entry in {@code blockIndices} appends a null on
     * every channel.
     */
    public int appendTo(
            int[] blockIndices,
            int[] blockPositions,
            int positionCount,
            boolean hasNulls,
            PageBuilder pageBuilder,
            long probeRowSizeInBytes,
            long maxSizeInBytes)
    {
        if (positionCount == 0) {
            return 0;
        }
        if (channelBlocks.length == 0) {
            pageBuilder.declarePositions(positionCount);
            return positionCount;
        }
        if (maxSizeInBytes == Long.MAX_VALUE) {
            pageBuilder.declarePositions(positionCount);
            for (int channel = 0; channel < channelBlocks.length; channel++) {
                appendChannel(channel, blockIndices, blockPositions, positionCount, hasNulls, pageBuilder.getBlockBuilder(channel));
            }
            return positionCount;
        }
        if (fixedRowSizeInBytes > 0) {
            long remainingBytes = maxSizeInBytes - pageBuilder.getSizeInBytes();
            int count = remainingBytes <= 0 ? 1 : (int) Math.min(positionCount, Math.ceilDiv(remainingBytes, fixedRowSizeInBytes + probeRowSizeInBytes));
            pageBuilder.declarePositions(count);
            for (int channel = 0; channel < channelBlocks.length; channel++) {
                appendChannel(channel, blockIndices, blockPositions, count, hasNulls, pageBuilder.getBlockBuilder(channel));
            }
            return count;
        }
        if (channelBlocks.length == 1) {
            return appendSingleChannelBounded(blockIndices, blockPositions, positionCount, hasNulls, pageBuilder, probeRowSizeInBytes, maxSizeInBytes);
        }
        return appendMultiChannelBounded(blockIndices, blockPositions, positionCount, hasNulls, pageBuilder, probeRowSizeInBytes, maxSizeInBytes);
    }

    private int appendSingleChannelBounded(
            int[] blockIndices,
            int[] blockPositions,
            int positionCount,
            boolean hasNulls,
            PageBuilder pageBuilder,
            long probeRowSizeInBytes,
            long maxSizeInBytes)
    {
        BlockBuilder builder = pageBuilder.getBlockBuilder(0);
        ValueBlock[] valueBlocks = channelValueBlocks[0];
        if (valueBlocks != null) {
            for (int index = 0; index < positionCount; index++) {
                int blockIndex = blockIndices[index];
                if (hasNulls && blockIndex < 0) {
                    builder.appendNull();
                }
                else {
                    builder.append(valueBlocks[blockIndex], blockPositions[index]);
                }
                pageBuilder.declarePosition();
                if (pageBuilder.getSizeInBytes() + (index + 1) * probeRowSizeInBytes >= maxSizeInBytes || pageBuilder.isFull()) {
                    return index + 1;
                }
            }
            return positionCount;
        }

        Block[] blocks = channelBlocks[0];
        for (int index = 0; index < positionCount; index++) {
            int blockIndex = blockIndices[index];
            if (hasNulls && blockIndex < 0) {
                builder.appendNull();
            }
            else {
                Block block = blocks[blockIndex];
                builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(blockPositions[index]));
            }
            pageBuilder.declarePosition();
            if (pageBuilder.getSizeInBytes() + (index + 1) * probeRowSizeInBytes >= maxSizeInBytes || pageBuilder.isFull()) {
                return index + 1;
            }
        }
        return positionCount;
    }

    private int appendMultiChannelBounded(
            int[] blockIndices,
            int[] blockPositions,
            int positionCount,
            boolean hasNulls,
            PageBuilder pageBuilder,
            long probeRowSizeInBytes,
            long maxSizeInBytes)
    {
        int channelCount = channelBlocks.length;
        for (int index = 0; index < positionCount; index++) {
            int blockIndex = blockIndices[index];
            if (hasNulls && blockIndex < 0) {
                for (int channel = 0; channel < channelCount; channel++) {
                    pageBuilder.getBlockBuilder(channel).appendNull();
                }
            }
            else {
                int blockPosition = blockPositions[index];
                for (int channel = 0; channel < channelCount; channel++) {
                    ValueBlock[] valueBlocks = channelValueBlocks[channel];
                    if (valueBlocks != null) {
                        pageBuilder.getBlockBuilder(channel).append(valueBlocks[blockIndex], blockPosition);
                    }
                    else {
                        Block block = channelBlocks[channel][blockIndex];
                        pageBuilder.getBlockBuilder(channel).append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(blockPosition));
                    }
                }
            }
            pageBuilder.declarePosition();
            if (pageBuilder.getSizeInBytes() + (index + 1) * probeRowSizeInBytes >= maxSizeInBytes || pageBuilder.isFull()) {
                return index + 1;
            }
        }
        return positionCount;
    }

    private void appendChannel(
            int channel,
            int[] blockIndices,
            int[] blockPositions,
            int positionCount,
            boolean hasNulls,
            BlockBuilder builder)
    {
        ValueBlock[] valueBlocks = channelValueBlocks[channel];
        if (valueBlocks != null) {
            if (!hasNulls) {
                for (int index = 0; index < positionCount; index++) {
                    builder.append(valueBlocks[blockIndices[index]], blockPositions[index]);
                }
            }
            else {
                for (int index = 0; index < positionCount; index++) {
                    int blockIndex = blockIndices[index];
                    if (blockIndex < 0) {
                        builder.appendNull();
                    }
                    else {
                        builder.append(valueBlocks[blockIndex], blockPositions[index]);
                    }
                }
            }
            return;
        }

        Block[] blocks = channelBlocks[channel];
        if (!hasNulls) {
            for (int index = 0; index < positionCount; index++) {
                Block block = blocks[blockIndices[index]];
                int blockPosition = blockPositions[index];
                builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(blockPosition));
            }
        }
        else {
            for (int index = 0; index < positionCount; index++) {
                int blockIndex = blockIndices[index];
                if (blockIndex < 0) {
                    builder.appendNull();
                }
                else {
                    Block block = blocks[blockIndex];
                    int blockPosition = blockPositions[index];
                    builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(blockPosition));
                }
            }
        }
    }

    private abstract static class LazyBatchedOutput
            implements LookupSource.BatchedOutput
    {
        private final List<Block>[] outputChannelBlocks;
        @Nullable
        private volatile JoinOutputGatherer gatherer;

        protected LazyBatchedOutput(List<Block>[] outputChannelBlocks)
        {
            this.outputChannelBlocks = requireNonNull(outputChannelBlocks, "outputChannelBlocks is null");
        }

        @Override
        public List<Block>[] outputChannelBlocks()
        {
            return outputChannelBlocks;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            JoinOutputGatherer current = this.gatherer;
            return current == null ? 0 : current.getRetainedSizeInBytes();
        }

        protected JoinOutputGatherer getOrCreateGatherer()
        {
            JoinOutputGatherer current = this.gatherer;
            if (current == null) {
                synchronized (this) {
                    current = this.gatherer;
                    if (current == null) {
                        current = JoinOutputGatherer.create(outputChannelBlocks);
                        this.gatherer = current;
                    }
                }
            }
            return current;
        }
    }

    private static final class AddressesBatchedOutput
            extends LazyBatchedOutput
    {
        private final long[] rawAddresses;

        private AddressesBatchedOutput(List<Block>[] outputChannelBlocks, long[] rawAddresses)
        {
            super(outputChannelBlocks);
            this.rawAddresses = requireNonNull(rawAddresses, "rawAddresses is null");
        }

        @Override
        public long[] blockAddresses()
        {
            return rawAddresses;
        }

        @Override
        public long decodeBlockAddress(long joinPosition)
        {
            return rawAddresses[(int) joinPosition];
        }

        @Override
        public int appendTo(
                long[] joinPositions,
                int offset,
                int positionCount,
                boolean hasNulls,
                int[] scratchBlockIndices,
                int[] scratchBlockPositions,
                PageBuilder pageBuilder,
                long probeRowSizeInBytes,
                long maxSizeInBytes)
        {
            JoinOutputGatherer gatherer = getOrCreateGatherer();
            if (gatherer.getChannelCount() == 0) {
                pageBuilder.declarePositions(positionCount);
                return positionCount;
            }
            if (!hasNulls) {
                for (int index = 0; index < positionCount; index++) {
                    long pageAddress = rawAddresses[(int) joinPositions[offset + index]];
                    scratchBlockIndices[index] = decodeSliceIndex(pageAddress);
                    scratchBlockPositions[index] = decodePosition(pageAddress);
                }
            }
            else {
                for (int index = 0; index < positionCount; index++) {
                    long joinPosition = joinPositions[offset + index];
                    if (joinPosition < 0) {
                        scratchBlockIndices[index] = -1;
                        scratchBlockPositions[index] = 0;
                    }
                    else {
                        long pageAddress = rawAddresses[(int) joinPosition];
                        scratchBlockIndices[index] = decodeSliceIndex(pageAddress);
                        scratchBlockPositions[index] = decodePosition(pageAddress);
                    }
                }
            }
            return gatherer.appendTo(scratchBlockIndices, scratchBlockPositions, positionCount, hasNulls, pageBuilder, probeRowSizeInBytes, maxSizeInBytes);
        }
    }

    private static final class BlockPositionIndexBatchedOutput
            extends LazyBatchedOutput
    {
        private final BlockPositionIndex blockPositionIndex;

        private BlockPositionIndexBatchedOutput(List<Block>[] outputChannelBlocks, BlockPositionIndex blockPositionIndex)
        {
            super(outputChannelBlocks);
            this.blockPositionIndex = requireNonNull(blockPositionIndex, "blockPositionIndex is null");
        }

        @Override
        public long decodeBlockAddress(long joinPosition)
        {
            int rowNumber = (int) joinPosition;
            int blockIndex = blockPositionIndex.decodeBlockIndex(rowNumber);
            return encodeSyntheticAddress(blockIndex, blockPositionIndex.decodePosition(rowNumber, blockIndex));
        }

        @Override
        public int appendTo(
                long[] joinPositions,
                int offset,
                int positionCount,
                boolean hasNulls,
                int[] scratchBlockIndices,
                int[] scratchBlockPositions,
                PageBuilder pageBuilder,
                long probeRowSizeInBytes,
                long maxSizeInBytes)
        {
            JoinOutputGatherer gatherer = getOrCreateGatherer();
            if (gatherer.getChannelCount() == 0) {
                pageBuilder.declarePositions(positionCount);
                return positionCount;
            }
            if (!hasNulls) {
                for (int index = 0; index < positionCount; index++) {
                    int rowNumber = (int) joinPositions[offset + index];
                    int blockIndex = blockPositionIndex.decodeBlockIndex(rowNumber);
                    scratchBlockIndices[index] = blockIndex;
                    scratchBlockPositions[index] = blockPositionIndex.decodePosition(rowNumber, blockIndex);
                }
            }
            else {
                for (int index = 0; index < positionCount; index++) {
                    long joinPosition = joinPositions[offset + index];
                    if (joinPosition < 0) {
                        scratchBlockIndices[index] = -1;
                        scratchBlockPositions[index] = 0;
                    }
                    else {
                        int rowNumber = (int) joinPosition;
                        int blockIndex = blockPositionIndex.decodeBlockIndex(rowNumber);
                        scratchBlockIndices[index] = blockIndex;
                        scratchBlockPositions[index] = blockPositionIndex.decodePosition(rowNumber, blockIndex);
                    }
                }
            }
            return gatherer.appendTo(scratchBlockIndices, scratchBlockPositions, positionCount, hasNulls, pageBuilder, probeRowSizeInBytes, maxSizeInBytes);
        }
    }
}
