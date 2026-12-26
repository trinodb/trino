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
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.MapBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.ArrayType;
import io.trino.spi.type.MapType;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.planner.plan.PlanNodeId;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfBooleanArray;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.operator.project.SelectedPositions.positionsList;
import static io.trino.spi.block.Bitmap.wordsForBits;
import static java.util.Arrays.fill;
import static java.util.Objects.requireNonNull;

public final class UnnestOperator
        implements Operator
{
    private static final int LONG_ARRAY_BLOCK_INSTANCE_SIZE = instanceSize(LongArrayBlock.class);
    private static final int DICTIONARY_BLOCK_INSTANCE_SIZE = instanceSize(DictionaryBlock.class);

    public static OperatorFactory createOperatorFactory(int operatorId, PlanNodeId planNodeId, List<Integer> replicateChannels, int arrayChannel, boolean withOrdinality)
    {
        checkArgument(arrayChannel >= 0, "array channel is negative");
        int[] channels = toChannels(replicateChannels, "replicate channel is negative");
        return new OperatorFactory(operatorId, planNodeId, UnnestOperator.class.getSimpleName(), context -> new UnnestOperator(context, channels, arrayChannel, withOrdinality));
    }

    public static OperatorFactory createOperatorFactory(
            int operatorId,
            PlanNodeId planNodeId,
            List<Integer> replicateChannels,
            List<Integer> unnestChannels,
            List<Type> unnestTypes,
            boolean withOrdinality,
            boolean outer)
    {
        requireNonNull(planNodeId, "planNodeId is null");
        requireNonNull(replicateChannels, "replicateChannels is null");
        requireNonNull(unnestChannels, "unnestChannels is null");
        requireNonNull(unnestTypes, "unnestTypes is null");
        checkArgument(!unnestChannels.isEmpty(), "unnest channels is empty");
        checkArgument(unnestChannels.size() == unnestTypes.size(), "unnest channels and types do not match");

        // An inner unnest of one array of scalars emits views of its element block, unpadded
        if (!outer && unnestChannels.size() == 1 && isScalarArray(unnestTypes.getFirst())) {
            return createOperatorFactory(operatorId, planNodeId, replicateChannels, unnestChannels.getFirst(), withOrdinality);
        }

        int[] replicated = toChannels(replicateChannels, "replicate channel is negative");
        int[] unnested = toChannels(unnestChannels, "unnest channel is negative");
        Type[] types = new Type[unnestTypes.size()];
        Type[][] outputTypes = new Type[unnestTypes.size()][];
        for (int i = 0; i < types.length; i++) {
            Type type = requireNonNull(unnestTypes.get(i), "unnest type is null");
            types[i] = type;
            outputTypes[i] = unnestOutputTypes(type);
        }
        return new OperatorFactory(
                operatorId,
                planNodeId,
                UnnestOperator.class.getSimpleName(),
                context -> new UnnestOperator(context, replicated, unnested, types, outputTypes, withOrdinality, outer));
    }

    private static int[] toChannels(List<Integer> channelList, String negativeMessage)
    {
        int[] channels = new int[channelList.size()];
        for (int i = 0; i < channels.length; i++) {
            int channel = channelList.get(i);
            checkArgument(channel >= 0, negativeMessage);
            channels[i] = channel;
        }
        return channels;
    }

    private static boolean isScalarArray(Type type)
    {
        if (!(type instanceof ArrayType array)) {
            return false;
        }
        Type element = array.getElementType();
        return !(element instanceof RowType || element instanceof ArrayType || element instanceof MapType);
    }

    private static Type[] unnestOutputTypes(Type type)
    {
        if (type instanceof ArrayType array) {
            Type element = array.getElementType();
            if (element instanceof RowType row) {
                List<RowType.Field> fields = row.getFields();
                checkArgument(!fields.isEmpty(), "row type has no fields");
                Type[] fieldTypes = new Type[fields.size()];
                for (int i = 0; i < fields.size(); i++) {
                    fieldTypes[i] = fields.get(i).getType();
                }
                return fieldTypes;
            }
            return new Type[] {element};
        }
        if (type instanceof MapType map) {
            return new Type[] {map.getKeyType(), map.getValueType()};
        }
        throw new IllegalArgumentException("Cannot unnest type: " + type);
    }

    private final ExecutionContext context;
    private final OperatorMemory memory;
    private final int[] replicateChannels;
    private final int arrayChannel;
    @Nullable
    private final int[] unnestChannels;
    @Nullable
    private final Type[] unnestTypes;
    @Nullable
    private final Type[][] outputTypes;
    @Nullable
    private final Batch.Column[][] nullColumns;
    @Nullable
    private final OperatorMemory.Allocation batchMemory;
    private final boolean withOrdinality;
    private final boolean outer;

    private UnnestOperator(ExecutionContext context, int[] replicateChannels, int arrayChannel, boolean withOrdinality)
    {
        this.context = context;
        this.memory = OperatorMemory.create(context);
        this.replicateChannels = replicateChannels;
        this.arrayChannel = arrayChannel;
        this.unnestChannels = null;
        this.unnestTypes = null;
        this.outputTypes = null;
        this.nullColumns = null;
        this.batchMemory = null;
        this.withOrdinality = withOrdinality;
        this.outer = false;
    }

    private UnnestOperator(
            ExecutionContext context,
            int[] replicateChannels,
            int[] unnestChannels,
            Type[] unnestTypes,
            Type[][] outputTypes,
            boolean withOrdinality,
            boolean outer)
    {
        this.context = context;
        this.memory = OperatorMemory.create(context);
        this.replicateChannels = replicateChannels;
        this.arrayChannel = -1;
        this.unnestChannels = unnestChannels;
        this.unnestTypes = unnestTypes;
        this.outputTypes = outputTypes;
        this.nullColumns = new Batch.Column[outputTypes.length][];
        for (int u = 0; u < outputTypes.length; u++) {
            this.nullColumns[u] = new Batch.Column[outputTypes[u].length];
            for (int c = 0; c < outputTypes[u].length; c++) {
                this.nullColumns[u][c] = Batch.Column.nullRun(outputTypes[u][c]);
            }
        }
        this.batchMemory = memory.allocate("unnest batch");
        this.withOrdinality = withOrdinality;
        this.outer = outer;
    }

    @Override
    public boolean process(Batch input, OperatorOutput output)
    {
        if (unnestChannels != null) {
            return processGeneral(input, output);
        }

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

    private boolean processGeneral(Batch input, OperatorOutput output)
    {
        int positionCount = input.positionCount();
        if (positionCount == 0) {
            return true;
        }

        int unnestCount = unnestChannels.length;
        Block[] unnestBlocks = input.blocks(unnestChannels);
        boolean[] flat = new boolean[unnestCount];
        int[][] rawOffsets = new int[unnestCount][];
        int[] offsetBases = new int[unnestCount];
        Block[][] elementBlocks = new Block[unnestCount][];
        for (int u = 0; u < unnestCount; u++) {
            Block block = unnestBlocks[u];
            flat[u] = block instanceof ArrayBlock || block instanceof MapBlock;
            if (unnestTypes[u] instanceof ArrayType array) {
                ArrayBlock base = (ArrayBlock) block.getUnderlyingValueBlock();
                rawOffsets[u] = base.getRawOffsets();
                offsetBases[u] = base.getOffsetBase();
                if (array.getElementType() instanceof RowType) {
                    elementBlocks[u] = RowBlock.getRowFieldsFromBlock(base.getRawElementBlock()).toArray(Block[]::new);
                }
                else {
                    elementBlocks[u] = new Block[] {base.getRawElementBlock()};
                }
            }
            else {
                MapBlock base = (MapBlock) block.getUnderlyingValueBlock();
                rawOffsets[u] = base.getRawOffsets();
                offsetBases[u] = base.getOffsetBase();
                elementBlocks[u] = new Block[] {base.getRawKeyBlock(), base.getRawValueBlock()};
            }
        }

        long pageBytes = sizeOfIntArray(positionCount) + (outer && withOrdinality ? sizeOfBooleanArray(positionCount) : 0);
        try (var _ = memory.charge(pageBytes)) {
            int[] lengths = new int[positionCount];
            for (int u = 0; u < unnestCount; u++) {
                Block block = unnestBlocks[u];
                int[] offsets = rawOffsets[u];
                int offsetBase = offsetBases[u];
                for (int i = 0; i < positionCount; i++) {
                    int id = block.getUnderlyingValuePosition(i);
                    int length = offsets[offsetBase + id + 1] - offsets[offsetBase + id];
                    if (length > lengths[i]) {
                        lengths[i] = length;
                    }
                }
            }

            boolean[] ordinalityNull = null;
            if (outer) {
                if (withOrdinality) {
                    ordinalityNull = new boolean[positionCount];
                }
                for (int i = 0; i < positionCount; i++) {
                    if (lengths[i] == 0) {
                        lengths[i] = 1;
                        if (ordinalityNull != null) {
                            ordinalityNull[i] = true;
                        }
                    }
                }
            }
            else {
                long totalOutputs = 0;
                for (int i = 0; i < positionCount; i++) {
                    totalOutputs += lengths[i];
                }
                if (totalOutputs == 0) {
                    return true;
                }
            }

            Batch projected = replicateChannels.length == 0 ? null : input.project(replicateChannels);
            int position = 0;
            while (position < positionCount) {
                context.checkpoint();
                UnnestBatch batch = UnnestBatch.next(lengths, position, positionCount);
                if (batch.outputCount() > 0) {
                    if (!emitGeneralBatch(projected, unnestBlocks, flat, rawOffsets, offsetBases, elementBlocks, lengths, ordinalityNull, position, batch, output)) {
                        return false;
                    }
                }
                position += batch.inputCount();
            }
            return true;
        }
    }

    private boolean emitGeneralBatch(
            @Nullable Batch projected,
            Block[] unnestBlocks,
            boolean[] flat,
            int[][] rawOffsets,
            int[] offsetBases,
            Block[][] elementBlocks,
            int[] lengths,
            @Nullable boolean[] ordinalityNull,
            int position,
            UnnestBatch batch,
            OperatorOutput output)
    {
        int inputCount = batch.inputCount();
        int outputCount = batch.outputCount();
        long batchBytes = 0;
        try {
            Batch out;
            if (projected == null) {
                // Without replicated columns, start from a page of only the row count
                out = Batch.stable(new Page(outputCount));
            }
            else {
                batchBytes += sizeOfIntArray(outputCount);
                batchMemory.reserve(batchBytes);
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

            for (int u = 0; u < unnestChannels.length; u++) {
                Block block = unnestBlocks[u];
                int[] offsets = rawOffsets[u];
                int offsetBase = offsetBases[u];
                Block[] elements = elementBlocks[u];
                int actualCount = 0;
                for (int i = 0; i < inputCount; i++) {
                    int id = block.getUnderlyingValuePosition(position + i);
                    actualCount += offsets[offsetBase + id + 1] - offsets[offsetBase + id];
                }

                if (actualCount == 0) {
                    for (Batch.Column nullColumn : nullColumns[u]) {
                        out = out.append(nullColumn);
                    }
                }
                else if (actualCount == outputCount) {
                    boolean contiguous = flat[u] || inputCount == 1;
                    if (contiguous) {
                        int elemStart = offsets[offsetBase + block.getUnderlyingValuePosition(position)];
                        for (Block rawElements : elements) {
                            out = out.append(contiguousColumn(rawElements, elemStart, outputCount));
                        }
                    }
                    else {
                        batchBytes += sizeOfIntArray(outputCount);
                        batchMemory.reserve(batchBytes);
                        int[] elementPositions = new int[outputCount];
                        int outIndex = 0;
                        for (int i = 0; i < inputCount; i++) {
                            int id = block.getUnderlyingValuePosition(position + i);
                            int start = offsets[offsetBase + id];
                            int end = offsets[offsetBase + id + 1];
                            for (int elem = start; elem < end; elem++) {
                                elementPositions[outIndex++] = elem;
                            }
                        }
                        for (Block rawElements : elements) {
                            out = out.append(indexedColumn(rawElements, elementPositions));
                        }
                    }
                }
                else {
                    // Pad shorter rows with NULL using a detached per-batch dictionary over only
                    // this batch's actual elements plus one trailing NULL.
                    batchBytes += sizeOfIntArray(outputCount);
                    batchMemory.reserve(batchBytes);
                    int[] outputIds = new int[outputCount];
                    int nextElem = 0;
                    int outIndex = 0;
                    for (int i = 0; i < inputCount; i++) {
                        int id = block.getUnderlyingValuePosition(position + i);
                        int len = offsets[offsetBase + id + 1] - offsets[offsetBase + id];
                        for (int j = 0; j < len; j++) {
                            outputIds[outIndex++] = nextElem++;
                        }
                        int required = lengths[position + i];
                        if (len < required) {
                            fill(outputIds, outIndex, outIndex + (required - len), actualCount);
                            outIndex += required - len;
                        }
                    }

                    boolean contiguous = flat[u] || inputCount == 1;
                    int elemStart = contiguous ? offsets[offsetBase + block.getUnderlyingValuePosition(position)] : 0;
                    // TODO: Estimates the BlockBuilder's bytes before building, since the V1 builder
                    //  cannot charge OperatorMemory itself. Drop once a V2 copy reserves as it grows.
                    long validityEstimate = sizeOfLongArray(wordsForBits(actualCount + 1));
                    for (int c = 0; c < elements.length; c++) {
                        Block rawElements = elements[c];
                        long copyEstimate = estimateRegionBytes(block, offsets, offsetBase, rawElements, position, inputCount, contiguous, elemStart, actualCount);
                        batchMemory.reserve(batchBytes + copyEstimate + validityEstimate + DICTIONARY_BLOCK_INSTANCE_SIZE);
                        BlockBuilder builder = outputTypes[u][c].createBlockBuilder(null, actualCount + 1);
                        if (contiguous) {
                            builder.appendBlockRange(rawElements, elemStart, actualCount);
                        }
                        else {
                            for (int i = 0; i < inputCount; i++) {
                                int id = block.getUnderlyingValuePosition(position + i);
                                int start = offsets[offsetBase + id];
                                int len = offsets[offsetBase + id + 1] - start;
                                if (len > 0) {
                                    builder.appendBlockRange(rawElements, start, len);
                                }
                            }
                        }
                        builder.appendNull();
                        ValueBlock dictionary = builder.buildValueBlock();
                        Block padded = DictionaryBlock.create(outputCount, dictionary, outputIds);
                        batchBytes += dictionary.getRetainedSizeInBytes() + (padded instanceof DictionaryBlock ? DICTIONARY_BLOCK_INSTANCE_SIZE : 0);
                        if (batchBytes > batchMemory.bytes()) {
                            batchMemory.setAndWait(batchBytes);
                        }
                        else {
                            batchMemory.set(batchBytes);
                        }
                        out = out.append(Batch.Column.fixed(padded));
                    }
                }
            }

            if (withOrdinality) {
                boolean hasNull = false;
                if (ordinalityNull != null) {
                    for (int i = 0; i < inputCount; i++) {
                        if (ordinalityNull[position + i]) {
                            hasNull = true;
                            break;
                        }
                    }
                }
                batchBytes += LONG_ARRAY_BLOCK_INSTANCE_SIZE + sizeOfLongArray(outputCount) +
                        (hasNull ? sizeOfLongArray(wordsForBits(outputCount)) : 0);
                batchMemory.reserve(batchBytes);
                Block ordinality = hasNull
                        ? batch.buildOrdinalityBlockWithNulls(lengths, ordinalityNull, position)
                        : batch.buildOrdinalityBlock(lengths, position);
                out = out.append(Batch.Column.fixed(ordinality));
            }

            // Replicated columns and non-null-padded unnest columns borrow from input.
            // Never use emitFinal, which would let a downstream consumer narrow
            // input's reader while borrowed elements are still live.
            return output.emit(out);
        }
        finally {
            batchMemory.release();
        }
    }

    private static Batch.Column contiguousColumn(Block rawElements, int elemStart, int outputCount)
    {
        return selected -> {
            if (selected.isList()) {
                return selected.select(rawElements.getRegion(elemStart, outputCount));
            }
            return rawElements.getRegion(elemStart + selected.getOffset(), selected.size());
        };
    }

    private static Batch.Column indexedColumn(Block rawElements, int[] elementPositions)
    {
        return selected -> {
            if (selected.isList()) {
                int size = selected.size();
                int[] positions = selected.getPositions();
                int offset = selected.getOffset();
                int[] filtered = new int[size];
                for (int i = 0; i < size; i++) {
                    filtered[i] = elementPositions[positions[offset + i]];
                }
                return rawElements.getPositions(filtered, 0, size);
            }
            return rawElements.getPositions(elementPositions, selected.getOffset(), selected.size());
        };
    }

    private static long estimateRegionBytes(
            Block block,
            int[] offsets,
            int offsetBase,
            Block rawElements,
            int position,
            int inputCount,
            boolean contiguous,
            int elemStart,
            int actualCount)
    {
        if (contiguous) {
            return rawElements.getRegionSizeInBytes(elemStart, actualCount);
        }
        long bytes = 0;
        for (int i = 0; i < inputCount; i++) {
            int id = block.getUnderlyingValuePosition(position + i);
            int start = offsets[offsetBase + id];
            int len = offsets[offsetBase + id + 1] - start;
            if (len > 0) {
                bytes += rawElements.getRegionSizeInBytes(start, len);
            }
        }
        return bytes;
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
