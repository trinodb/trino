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

import io.trino.operator.unnest.UnnestBatch;
import io.trino.spi.Page;
import io.trino.spi.block.ArrayBlock;
import io.trino.spi.block.Block;
import io.trino.spi.block.LongArrayBlock;
import jakarta.annotation.Nullable;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.execution.v2.UnnestOperator.contiguousColumn;
import static io.trino.execution.v2.UnnestOperator.indexedColumn;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static java.util.Arrays.fill;

/**
 * Unnests one array of scalars without padding, emitting views of its element block.
 */
final class ScalarArrayUnnestOperator
        implements Operator
{
    private static final int LONG_ARRAY_BLOCK_INSTANCE_SIZE = instanceSize(LongArrayBlock.class);

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final int[] replicateChannels;
    private final int arrayChannel;
    private final boolean withOrdinality;

    ScalarArrayUnnestOperator(ExecutionContext context, int[] replicateChannels, int arrayChannel, boolean withOrdinality)
    {
        this.context = context;
        this.memory = OperatorMemory.create(context);
        this.replicateChannels = replicateChannels;
        this.arrayChannel = arrayChannel;
        this.withOrdinality = withOrdinality;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        int positionCount = input.positionCount();
        if (positionCount == 0) {
            return true;
        }

        Block arrays = input.block(arrayChannel);
        ArrayBlock base = (ArrayBlock) arrays.getUnderlyingValueBlock();
        int[] rawOffsets = base.getRawOffsets();
        int offsetBase = base.getOffsetBase();
        Block rawElements = base.getRawElementBlock();

        try (var _ = memory.charge(sizeOfIntArray(positionCount))) {
            int[] lengths = new int[positionCount];
            long totalElements = 0;
            for (int i = 0; i < positionCount; i++) {
                int id = arrays.getUnderlyingValuePosition(i);
                int length = rawOffsets[offsetBase + id + 1] - rawOffsets[offsetBase + id];
                lengths[i] = length;
                totalElements += length;
            }
            if (totalElements == 0) {
                return true;
            }
            return emitBatches(input, arrays, rawOffsets, offsetBase, rawElements, lengths, output);
        }
    }

    private boolean emitBatches(
            Batch input,
            Block arrays,
            int[] rawOffsets,
            int offsetBase,
            Block rawElements,
            int[] lengths,
            OperatorOutput output)
    {
        boolean flatArrays = arrays instanceof ArrayBlock;
        Batch projected = replicateChannels.length == 0 ? null : input.project(replicateChannels);
        int position = 0;
        while (position < lengths.length) {
            context.checkpoint();
            UnnestBatch batch = UnnestBatch.next(lengths, position, lengths.length);
            if (batch.outputCount() > 0) {
                if (!emitBatch(projected, arrays, rawOffsets, offsetBase, rawElements, lengths, position, batch, flatArrays, output)) {
                    return false;
                }
            }
            position += batch.inputCount();
        }
        return true;
    }

    private boolean emitBatch(
            @Nullable Batch projected,
            Block arrays,
            int[] rawOffsets,
            int offsetBase,
            Block rawElements,
            int[] lengths,
            int position,
            UnnestBatch batch,
            boolean flatArrays,
            OperatorOutput output)
    {
        int inputCount = batch.inputCount();
        int outputCount = batch.outputCount();
        boolean contiguousElements = flatArrays || inputCount == 1;

        long batchBytes = 0;
        if (projected != null) {
            batchBytes += sizeOfIntArray(outputCount);
        }
        if (!contiguousElements) {
            batchBytes += sizeOfIntArray(outputCount);
        }
        if (withOrdinality) {
            batchBytes += LONG_ARRAY_BLOCK_INSTANCE_SIZE + sizeOfLongArray(outputCount);
        }

        try (var _ = memory.charge(batchBytes)) {
            Batch out;
            if (projected == null) {
                // Without replicated columns, start from a page of only the row count
                out = Batch.stable(new Page(outputCount));
            }
            else {
                int[] replicatedIds = new int[outputCount];
                int outIndex = 0;
                for (int i = 0; i < inputCount; i++) {
                    int length = lengths[position + i];
                    if (length > 0) {
                        fill(replicatedIds, outIndex, outIndex + length, position + i);
                        outIndex += length;
                    }
                }
                out = projected.select(positionsList(replicatedIds, 0, outputCount));
            }

            Batch.Column elementsColumn;
            if (contiguousElements) {
                int elemStart = rawOffsets[offsetBase + arrays.getUnderlyingValuePosition(position)];
                elementsColumn = contiguousColumn(rawElements, elemStart, outputCount);
            }
            else {
                int[] elementPositions = new int[outputCount];
                int outIndex = 0;
                for (int i = 0; i < inputCount; i++) {
                    int id = arrays.getUnderlyingValuePosition(position + i);
                    int start = rawOffsets[offsetBase + id];
                    int end = rawOffsets[offsetBase + id + 1];
                    for (int elem = start; elem < end; elem++) {
                        elementPositions[outIndex++] = elem;
                    }
                }
                elementsColumn = indexedColumn(rawElements, elementPositions);
            }

            out = out.append(elementsColumn);
            if (withOrdinality) {
                out = out.append(Batch.Column.fixed(batch.buildOrdinalityBlock(lengths, position)));
            }

            // elementsColumn borrows rawElements from input's array channel.
            // Never use emitFinal, which would let a downstream consumer narrow
            // input's reader while rawElements is still live.
            return output.emit(out);
        }
    }

    @Override
    public void finish(OperatorOutput output)
    {
        memory.verifyReleased();
    }

    @Override
    public void close()
    {
        memory.close();
    }
}
