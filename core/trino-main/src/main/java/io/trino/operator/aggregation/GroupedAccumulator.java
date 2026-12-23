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
package io.trino.operator.aggregation;

import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.UpdateMemory;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;

public interface GroupedAccumulator
{
    long getEstimatedSize();

    /**
     * Compact state between input pages. Release any temporary reservation before returning.
     */
    void compactIfNecessary(LocalMemoryContext memoryContext);

    void setGroupCount(int groupCount);

    /**
     * Adds the input at the positions the mask selects. The default adds the range of all positions.
     */
    default void addInput(int[] groupIds, Page page, AggregationMask mask)
    {
        addInput(groupIds, page, mask, 0, mask.getPositionCount());
    }

    /**
     * Adds the input at the positions the mask selects from {@code fromPosition}, inclusive, to
     * {@code toPosition}, exclusive. Only compiled accumulators support this; the default throws.
     */
    default void addInput(int[] groupIds, Page page, AggregationMask mask, int fromPosition, int toPosition)
    {
        throw new UnsupportedOperationException("Accumulator does not add a range of positions");
    }

    /**
     * Adds the intermediate values at every position. The default adds the range of all positions.
     */
    default void addIntermediate(int[] groupIds, Block block)
    {
        addIntermediate(groupIds, block, 0, block.getPositionCount());
    }

    /**
     * Adds the intermediate values at the positions from {@code fromPosition}, inclusive, to
     * {@code toPosition}, exclusive. Only compiled accumulators support this; the default throws.
     */
    default void addIntermediate(int[] groupIds, Block block, int fromPosition, int toPosition)
    {
        throw new UnsupportedOperationException("Accumulator does not add a range of positions");
    }

    void evaluateIntermediate(int groupId, BlockBuilder output);

    /**
     * Ordered aggregations require ascending group id order, which holds since they are not spillable.
     */
    void evaluateFinal(int groupId, BlockBuilder output);

    void prepareFinal(UpdateMemory updateMemory);
}
