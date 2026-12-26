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
package io.trino.operator.output;

import com.google.common.collect.ImmutableList;
import io.airlift.slice.DynamicSliceOutput;
import io.airlift.slice.Slice;
import io.airlift.slice.SliceInput;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.BlockEncodingSerde;
import io.trino.spi.type.Type;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.block.BlockSerdeUtil.readBlock;
import static io.trino.block.BlockSerdeUtil.writeBlock;
import static java.util.Objects.requireNonNull;

/**
 * Encodes the partitioning arguments of one row, in argument order. The same values give the same bytes on every task,
 * so keys can be compared and added up without decoding them.
 */
public final class PartitioningKeySerde
{
    /**
     * A larger key is never reported as hot.
     */
    public static final int MAX_KEY_SIZE_IN_BYTES = 1024;

    private final List<Type> types;
    private final BlockEncodingSerde blockEncodingSerde;

    public PartitioningKeySerde(List<Type> types, BlockEncodingSerde blockEncodingSerde)
    {
        this.types = ImmutableList.copyOf(types);
        this.blockEncodingSerde = requireNonNull(blockEncodingSerde, "blockEncodingSerde is null");
    }

    public Slice encode(Page arguments, int position)
    {
        checkArgument(arguments.getChannelCount() == types.size(), "Expected %s partitioning arguments, but got %s", types.size(), arguments.getChannelCount());
        DynamicSliceOutput output = new DynamicSliceOutput(64);
        for (int channel = 0; channel < types.size(); channel++) {
            // Rebuild the value, so the bytes do not depend on the layout of the block it comes from
            Block block = arguments.getBlock(channel);
            BlockBuilder builder = types.get(channel).createBlockBuilder(null, 1);
            builder.append(block.getUnderlyingValueBlock(), block.getUnderlyingValuePosition(position));
            writeBlock(blockEncodingSerde, output, builder.buildValueBlock());
        }
        return output.slice().copy();
    }

    /**
     * Returns one row with a channel for each partitioning argument.
     */
    public Page decode(Slice key)
    {
        SliceInput input = key.getInput();
        Block[] blocks = new Block[types.size()];
        for (int channel = 0; channel < blocks.length; channel++) {
            blocks[channel] = readBlock(blockEncodingSerde, input);
        }
        checkArgument(input.available() == 0, "Key has more than %s values", blocks.length);
        return new Page(1, blocks);
    }
}
