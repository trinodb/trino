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
package io.trino.execution.v2;

import io.trino.operator.project.InputChannels;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.connector.SourcePage;

import java.util.List;
import java.util.function.ObjLongConsumer;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;

/// A read-only view for the expression compiler. InputChannels maps the compact
/// parameter layout and caches each argument on first access. In particular an
/// untaken branch need not load its columns.
record ExpressionInput(Batch batch)
        implements SourcePage
{
    private static final int INSTANCE_SIZE = instanceSize(ExpressionInput.class);

    static SourcePage arguments(InputChannels channels, Batch input)
    {
        return channels.getInputChannels(new ExpressionInput(input));
    }

    @Override
    public int getPositionCount()
    {
        return batch.positionCount();
    }

    @Override
    public int getChannelCount()
    {
        return batch.channelCount();
    }

    @Override
    public Block getBlock(int channel)
    {
        return batch.block(channel);
    }

    @Override
    public Page getPage()
    {
        Block[] blocks = new Block[batch.channelCount()];
        for (int i = 0; i < blocks.length; i++) {
            blocks[i] = batch.block(i);
        }
        return new Page(batch.positionCount(), blocks);
    }

    @Override
    public void selectPositions(int[] positions, int offset, int size)
    {
        throw new UnsupportedOperationException("Expression inputs are read-only");
    }

    // The view borrows all data from the batch and stores no blocks.
    @Override
    public long getSizeInBytes()
    {
        return 0;
    }

    @Override
    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE;
    }

    @Override
    public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
    {
        consumer.accept(this, INSTANCE_SIZE);
    }

    /// The arguments of a columnar function, mapped and cached as arguments()
    /// does. The function can return one of them as is, which the caller finds
    /// among the arguments read, without loading those the function skipped.
    static final class Arguments
            implements SourcePage
    {
        private static final int INSTANCE_SIZE = instanceSize(Arguments.class);

        private final Batch batch;
        private final List<Integer> channels;
        private final boolean unselected;
        private final Block[] blocks;

        Arguments(InputChannels channels, Batch batch)
        {
            this(channels, batch, false);
        }

        private Arguments(InputChannels channels, Batch batch, boolean unselected)
        {
            this.batch = batch;
            this.channels = channels.getInputChannels();
            this.unselected = unselected;
            blocks = new Block[this.channels.size()];
        }

        /// The reader's own blocks of reader columns, each loaded on first use,
        /// to read at Batch.unselectedPositions(). A generated projection then
        /// reads the selected rows in place, as a stock page processor does,
        /// rather than through views that each copy the positions.
        static Arguments unselected(InputChannels channels, Batch batch)
        {
            return new Arguments(channels, batch, true);
        }

        boolean isArgument(Block block)
        {
            for (Block argument : blocks) {
                if (argument == block) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public int getPositionCount()
        {
            return unselected ? batch.unselectedPositionCount() : batch.positionCount();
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
                int source = channels.get(channel);
                block = unselected ? batch.unselectedBlock(source) : batch.block(source);
                blocks[channel] = block;
            }
            return block;
        }

        @Override
        public Page getPage()
        {
            for (int channel = 0; channel < blocks.length; channel++) {
                getBlock(channel);
            }
            return new Page(getPositionCount(), blocks.clone());
        }

        @Override
        public void selectPositions(int[] positions, int offset, int size)
        {
            throw new UnsupportedOperationException("Expression inputs are read-only");
        }

        // The view borrows all data from the batch
        @Override
        public long getSizeInBytes()
        {
            return 0;
        }

        @Override
        public long getRetainedSizeInBytes()
        {
            return INSTANCE_SIZE + sizeOf(blocks);
        }

        @Override
        public void retainedBytesForEachPart(ObjLongConsumer<Object> consumer)
        {
            consumer.accept(this, INSTANCE_SIZE);
            consumer.accept(blocks, sizeOf(blocks));
        }
    }
}
