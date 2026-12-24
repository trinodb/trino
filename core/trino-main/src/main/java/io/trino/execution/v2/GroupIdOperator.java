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

import com.google.common.collect.ImmutableList;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.BigintType.BIGINT;

public final class GroupIdOperator
        implements Operator
{
    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<? extends Type> outputTypes,
            List<Map<Integer, Integer>> groupingSetMappings)
    {
        checkArgument(!groupingSetMappings.isEmpty(), "grouping sets are empty");
        checkArgument(!outputTypes.isEmpty() && outputTypes.getLast().equals(BIGINT), "last channel must be a BIGINT group id");
        List<Type> types = ImmutableList.copyOf(outputTypes);
        int[][] inputs = new int[groupingSetMappings.size()][types.size() - 1];
        for (int set = 0; set < inputs.length; set++) {
            int[] channels = inputs[set];
            Arrays.fill(channels, -1);
            groupingSetMappings.get(set).forEach((output, input) -> {
                checkArgument(input >= 0, "input channel is negative");
                channels[output] = input;
            });
        }
        return new OperatorFactory(operatorId, planNodeId, GroupIdOperator.class.getSimpleName(), context -> new GroupIdOperator(context, types, inputs));
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final List<Type> types;
    private final int[][] inputs;

    private GroupIdOperator(ExecutionContext context, List<Type> types, int[][] inputs)
    {
        this.context = context;
        this.memory = OperatorMemory.create(context);
        this.types = types;
        this.inputs = inputs;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (input.positionCount() == 0) {
            return true;
        }

        Page stable = input.stablePage();
        for (int set = 0; set < inputs.length; set++) {
            context.checkpoint();
            boolean more;
            if (stable != null) {
                more = emitPage(stable, set, output);
            }
            else {
                more = emitBatch(input, set, output);
            }
            if (!more) {
                return false;
            }
        }
        return true;
    }

    // Preserve the stable-page handoff without copying or charging input
    // blocks. Its consumer may keep the generated blocks after return.
    private boolean emitPage(Page page, int set, OperatorOutput output)
    {
        int positions = page.getPositionCount();
        int[] channels = inputs[set];
        Block[] blocks = new Block[types.size()];
        // The producer keeps even repeated input blocks charged throughout delivery.
        long ownedBytes = Page.getInstanceSizeInBytes(blocks.length);
        for (int channel = 0; channel < channels.length; channel++) {
            if (channels[channel] == -1) {
                blocks[channel] = RunLengthEncodedBlock.create(types.get(channel).createNullBlock(), positions);
                ownedBytes += blocks[channel].getRetainedSizeInBytes();
            }
            else {
                blocks[channel] = page.getBlock(channels[channel]);
            }
        }
        Block groupId = RunLengthEncodedBlock.create(BIGINT, (long) set, positions);
        blocks[channels.length] = groupId;
        return context.emitOwned(output, new Page(positions, blocks), ownedBytes + groupId.getRetainedSizeInBytes());
    }

    // Every set reads the same borrowed rows, so only the last delivery may
    // let a consumer narrow the reader. The input columns stay borrowed and
    // unloaded, and only the generated columns belong to this operator.
    private boolean emitBatch(Batch input, int set, OperatorOutput output)
    {
        int positions = input.positionCount();
        int[] channels = inputs[set];
        int[] layout = new int[types.size()];
        int appended = input.channelCount();
        Batch result = input;
        long generatedBytes = 0;
        for (int channel = 0; channel < channels.length; channel++) {
            if (channels[channel] == -1) {
                Block nulls = RunLengthEncodedBlock.create(types.get(channel).createNullBlock(), positions);
                generatedBytes += nulls.getRetainedSizeInBytes();
                result = result.append(Batch.Column.fixed(nulls));
                layout[channel] = appended++;
            }
            else {
                layout[channel] = channels[channel];
            }
        }
        Block groupId = RunLengthEncodedBlock.create(BIGINT, (long) set, positions);
        generatedBytes += groupId.getRetainedSizeInBytes();
        layout[channels.length] = appended;
        result = result.append(Batch.Column.fixed(groupId)).project(layout);
        try (var _ = memory.charge(generatedBytes)) {
            return set == inputs.length - 1 ? output.emitFinal(result) : output.emit(result);
        }
    }

    @Override
    public void close()
    {
        memory.close();
    }
}
