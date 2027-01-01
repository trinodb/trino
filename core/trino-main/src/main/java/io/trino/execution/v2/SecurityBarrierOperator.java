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

import io.trino.execution.v2.Batch.Column;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariantBlock;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.Map;

/// Passes the rows of its input on as computed columns whose blocks hold no value of any other row.
///
/// The batch of a filter is a selection of the rows of a reader. The operators after it can reach the
/// rows it has dropped, in the blocks of the reader or in a dictionary, and some of them evaluate an
/// expression for these rows too. A computed column hides the blocks of the reader, so nothing after
/// this operator can reach them.
public final class SecurityBarrierOperator
        implements Operator
{
    static OperatorFactory createOperatorFactory(int operatorId, PlanNodeId planNodeId)
    {
        return new OperatorFactory(operatorId, planNodeId, SecurityBarrierOperator.class.getSimpleName(), SecurityBarrierOperator::new);
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final OperatorMemory.Allocation copies;
    // The charge of each copy that the output may still read
    private final Map<Block, Long> charged = new IdentityHashMap<>();

    private SecurityBarrierOperator(ExecutionContext context)
    {
        this.context = context;
        memory = OperatorMemory.create(context);
        copies = memory.allocate("Visible rows");
    }

    @Override
    public boolean isPassThrough()
    {
        return true;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }
        int width = input.channelCount();
        int[] layout = new int[width];
        Arrays.setAll(layout, channel -> width + channel);
        Column[] columns = new Column[width];
        Arrays.setAll(columns, channel -> new VisibleColumn(input, channel));
        try {
            return output.emitFinal(input.project(width, layout, columns));
        }
        finally {
            charged.clear();
            copies.release();
        }
    }

    // Copies a column only when the output reads it, for the rows that the output still needs
    private final class VisibleColumn
            implements Column
    {
        private final Batch input;
        private final int channel;

        private VisibleColumn(Batch input, int channel)
        {
            this.input = input;
            this.channel = channel;
        }

        @Override
        public Block load(SelectedPositions positions)
        {
            // The reader can have dropped the other rows since the last load
            Block block = input.select(positions).block(channel);
            Block copy = withoutOtherValues(block);
            // A block without other values stays charged to its owner
            if (copy != block) {
                long bytes = copy.getRetainedSizeInBytes();
                charged.put(copy, bytes);
                copies.set(copies.bytes() + bytes);
                context.waitForMemory();
            }
            return copy;
        }

        @Override
        public void release(Block block)
        {
            Long bytes = charged.remove(block);
            if (bytes != null) {
                copies.set(copies.bytes() - bytes);
            }
        }
    }

    @Override
    public void close()
    {
        charged.clear();
        memory.close();
    }

    /// Returns a block with the same values that holds no others. This is the block itself if it is known to hold no others.
    static Block withoutOtherValues(Block block)
    {
        return switch (block) {
            case DictionaryBlock dictionary when isNested(dictionary.getDictionary()) -> copyPositions(dictionary);
            case DictionaryBlock dictionary -> dictionary.compact();
            case RunLengthEncodedBlock run -> RunLengthEncodedBlock.create(withoutOtherValues(run.getValue()), run.getPositionCount());
            case ValueBlock values when isNested(values) -> copyPositions(values);
            case ValueBlock values -> values.copyRegion(0, values.getPositionCount());
        };
    }

    // The blocks that a block consists of can be views as well, and only a copy of its positions copies them
    private static boolean isNested(ValueBlock block)
    {
        return switch (block) {
            case ArrayBlock _, MapBlock _, RowBlock _, VariantBlock _ -> true;
            default -> false;
        };
    }

    private static Block copyPositions(Block block)
    {
        int[] positions = new int[block.getPositionCount()];
        Arrays.setAll(positions, position -> position);
        return block.copyPositions(positions, 0, positions.length);
    }
}
