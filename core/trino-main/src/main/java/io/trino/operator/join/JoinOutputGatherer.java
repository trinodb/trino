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
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.ValueBlock;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;

public final class JoinOutputGatherer
{
    private final Block[][] channelBlocks;
    private final ValueBlock[][] channelValueBlocks;

    private JoinOutputGatherer(Block[][] channelBlocks, ValueBlock[][] channelValueBlocks)
    {
        this.channelBlocks = channelBlocks;
        this.channelValueBlocks = channelValueBlocks;
    }

    @Nullable
    public static JoinOutputGatherer create(@Nullable List<Block>[] outputChannels)
    {
        if (outputChannels == null) {
            return null;
        }
        int channelCount = outputChannels.length;
        Block[][] channelBlocks = new Block[channelCount][];
        ValueBlock[][] channelValueBlocks = new ValueBlock[channelCount][];
        for (int c = 0; c < channelCount; c++) {
            List<Block> blocks = outputChannels[c];
            int blockCount = blocks.size();
            Block[] blockArray = blocks.toArray(Block[]::new);
            channelBlocks[c] = blockArray;
            boolean allValueBlocks = true;
            for (int i = 0; i < blockCount; i++) {
                if (!(blockArray[i] instanceof ValueBlock)) {
                    allValueBlocks = false;
                    break;
                }
            }
            if (allValueBlocks) {
                ValueBlock[] valueBlocks = new ValueBlock[blockCount];
                for (int i = 0; i < blockCount; i++) {
                    valueBlocks[i] = (ValueBlock) blockArray[i];
                }
                channelValueBlocks[c] = valueBlocks;
            }
        }
        return new JoinOutputGatherer(channelBlocks, channelValueBlocks);
    }

    @Nullable
    public static JoinOutputGatherer createFlattened(List<Block>[][] partitionOutputChannels)
    {
        if (partitionOutputChannels.length == 0) {
            return null;
        }
        for (List<Block>[] channels : partitionOutputChannels) {
            if (channels == null) {
                return null;
            }
        }
        int channelCount = partitionOutputChannels[0].length;
        @SuppressWarnings("unchecked")
        List<Block>[] flatChannels = new List[channelCount];
        for (int c = 0; c < channelCount; c++) {
            List<Block> merged = new ArrayList<>();
            for (List<Block>[] channels : partitionOutputChannels) {
                merged.addAll(channels[c]);
            }
            flatChannels[c] = merged;
        }
        return create(flatChannels);
    }

    public int getChannelCount()
    {
        return channelBlocks.length;
    }

    public void gather(
            int[] blockIndices,
            int[] blockPositions,
            int positionCount,
            boolean hasNulls,
            PageBuilder pageBuilder,
            Block[] outputBlocks,
            int outputOffset)
    {
        for (int c = 0; c < channelBlocks.length; c++) {
            outputBlocks[outputOffset + c] = gatherChannel(c, blockIndices, blockPositions, positionCount, hasNulls, pageBuilder);
        }
    }

    private Block gatherChannel(
            int channel,
            int[] blockIndices,
            int[] blockPositions,
            int positionCount,
            boolean hasNulls,
            PageBuilder pageBuilder)
    {
        BlockBuilder builder = pageBuilder.getBlockBuilder(channel).newBlockBuilderLike(positionCount, null);
        ValueBlock[] valueBlocks = channelValueBlocks[channel];
        if (valueBlocks != null) {
            if (!hasNulls) {
                for (int i = 0; i < positionCount; i++) {
                    builder.append(valueBlocks[blockIndices[i]], blockPositions[i]);
                }
            }
            else {
                for (int i = 0; i < positionCount; i++) {
                    int bi = blockIndices[i];
                    if (bi < 0) {
                        builder.appendNull();
                    }
                    else {
                        builder.append(valueBlocks[bi], blockPositions[i]);
                    }
                }
            }
            return builder.build();
        }

        Block[] blocks = channelBlocks[channel];
        if (!hasNulls) {
            for (int i = 0; i < positionCount; i++) {
                Block block = blocks[blockIndices[i]];
                int pos = blockPositions[i];
                builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(pos));
            }
        }
        else {
            for (int i = 0; i < positionCount; i++) {
                int bi = blockIndices[i];
                if (bi < 0) {
                    builder.appendNull();
                }
                else {
                    Block block = blocks[bi];
                    int pos = blockPositions[i];
                    builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(pos));
                }
            }
        }
        return builder.build();
    }
}
