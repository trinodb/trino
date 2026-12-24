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

import com.google.common.primitives.Ints;
import io.trino.operator.MergeRowChangeProcessor;
import io.trino.spi.Page;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.List;

import static java.util.Objects.requireNonNull;

/// Turns the rows a MERGE, UPDATE or DELETE selects into the changes the connector's merge
/// sink stores, with stock's processor for the table's row change paradigm. A processor
/// may return views of its input, so the changes to borrowed rows stay borrowed.
public final class MergeProcessorOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(int operatorId, PlanNodeId planNodeId, MergeRowChangeProcessor processor, List<Integer> inputChannels)
    {
        requireNonNull(processor, "processor is null");
        int[] channels = Ints.toArray(inputChannels);
        return new OperatorFactory(operatorId, planNodeId, MergeProcessorOperator.class.getSimpleName(), context -> new MergeProcessorOperator(context, processor, channels));
    }

    private final ExecutionContext context;
    private final MergeRowChangeProcessor processor;
    private final int[] inputChannels;
    private final OperatorMemory memory;

    private MergeProcessorOperator(ExecutionContext context, MergeRowChangeProcessor processor, int[] inputChannels)
    {
        this.context = requireNonNull(context, "context is null");
        this.processor = processor;
        this.inputChannels = inputChannels;
        this.memory = OperatorMemory.create(context);
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int positions = input.positionCount();
        // Stock's processors reject an empty page
        if (positions == 0) {
            return true;
        }
        Page stable = input.stablePage();
        if (stable != null) {
            // New rows or views of blocks that are never reused, so a consumer may keep them
            Page changes = processor.transformPage(stable.getColumns(inputChannels));
            return changes.getPositionCount() == 0 || context.emitOwned(output, changes);
        }
        Page changes = processor.transformPage(new Page(positions, input.blocks(inputChannels)));
        if (changes.getPositionCount() == 0) {
            return true;
        }
        // A reader that refuses every selection, so no consumer keeps or narrows views of the
        // borrowed rows. The changes are charged whole while they are delivered.
        try (var _ = memory.charge(changes.getRetainedSizeInBytes())) {
            return output.emit(Batch.source(changes.getPositionCount(), changes.getChannelCount(), _ -> false, changes::getBlock));
        }
    }

    @Override
    public void close()
    {
        memory.close();
    }
}
