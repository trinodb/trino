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
package io.trino.operator.function;

import com.google.common.collect.ImmutableList;
import com.google.common.primitives.Ints;
import io.airlift.units.DataSize;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.WorkProcessor;
import io.trino.operator.WorkProcessor.TransformationState;
import io.trino.spi.Page;
import io.trino.spi.TrinoException;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.function.table.TableFunctionDataProcessor;
import io.trino.spi.function.table.TableFunctionProcessorState.Blocked;
import io.trino.spi.function.table.TableFunctionProcessorState.Finished;
import io.trino.spi.function.table.TableFunctionProcessorState.Processed;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.concurrent.MoreFutures.toListenableFuture;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.operator.function.TableFunctionInput.checkChannelCount;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.type.BigintType.BIGINT;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

/**
 * Processes the input of a table function having a single source with row semantics.
 * A single {@link TableFunctionDataProcessor} gets the input pages as they arrive, without buffering.
 */
public class StreamTableFunctionInput
        implements TableFunctionInput
{
    // a view retains all the rows under it, and rows can differ in size, so a view is kept only
    // when the result has at least this fraction of them
    private static final double MIN_VIEW_FRACTION = 0.75;
    // a remote exchange flattens a view when it reads the page, so a result is split when the
    // rows it passes through exceed this size
    private static final long MAX_PASS_THROUGH_SIZE_IN_BYTES = DataSize.of(16, MEGABYTE).toBytes();

    private final WorkProcessor<Page> inputPages;
    private final Supplier<TableFunctionDataProcessor> processorSupplier;
    private final int properChannelsCount;
    private final int passThroughSourcesCount;
    private final int[] requiredChannels;
    private final int[] passThroughChannels;
    // channel of the pass-through indexes in the page returned by the function
    private final int passThroughIndexChannel;
    private final List<Type> sourceTypes;
    private final LocalMemoryContext memoryContext;

    private TableFunctionDataProcessor processor;
    // index of the first row of the current input page, from the beginning of the input
    private long inputPageStart;
    // pass-through columns of the current input page with a null appended; null until a result
    // of that page has a null index
    private Block[] nullAppendedColumns;
    // sizes of the pass-through rows of the current input page, followed by 0 for the appended
    // null; null until a result of that page is returned
    private long[] passThroughRowSizes;
    // null when no result is being returned
    private PendingResult pendingResult;

    public StreamTableFunctionInput(
            WorkProcessor<Page> inputPages,
            Supplier<TableFunctionDataProcessor> processorSupplier,
            int properChannelsCount,
            int passThroughSourcesCount,
            List<Integer> requiredChannels,
            List<PassThroughColumnSpecification> passThroughSpecifications,
            List<Type> sourceTypes,
            AggregatedMemoryContext memoryContext)
    {
        this.inputPages = requireNonNull(inputPages, "inputPages is null");
        this.processorSupplier = requireNonNull(processorSupplier, "processorSupplier is null");
        this.properChannelsCount = properChannelsCount;
        this.passThroughSourcesCount = passThroughSourcesCount;
        this.requiredChannels = Ints.toArray(requireNonNull(requiredChannels, "requiredChannels is null"));
        requireNonNull(passThroughSpecifications, "passThroughSpecifications is null");
        checkArgument(
                passThroughSpecifications.stream().noneMatch(PassThroughColumnSpecification::isPartitioningColumn),
                "partitioning columns are not expected for a source with row semantics");
        checkArgument(
                passThroughSpecifications.stream().mapToInt(PassThroughColumnSpecification::indexChannel).distinct().count() <= 1,
                "pass-through columns of a single source must share the index channel");
        this.passThroughChannels = passThroughSpecifications.stream()
                .mapToInt(PassThroughColumnSpecification::inputChannel)
                .toArray();
        this.passThroughIndexChannel = passThroughSpecifications.isEmpty() ? -1 : passThroughSpecifications.getFirst().indexChannel();
        this.sourceTypes = ImmutableList.copyOf(requireNonNull(sourceTypes, "sourceTypes is null"));
        this.memoryContext = memoryContext.newLocalMemoryContext(StreamTableFunctionInput.class.getSimpleName());
    }

    @Override
    public WorkProcessor<Page> toOutputPages()
    {
        return inputPages.transform(this::process);
    }

    /**
     * @param inputPage the input page being processed, or null when the input is finished
     */
    private TransformationState<Page> process(@Nullable Page inputPage)
    {
        if (processor == null) {
            if (inputPage == null) {
                // a row-semantics source is pruned when empty, so there is nothing to process
                return finished();
            }
            processor = processorSupplier.get();
        }
        if (pendingResult != null) {
            return nextOutputPage(inputPage);
        }
        // the input page is retained until the function reports it as used
        updateMemoryUsage(inputPage);

        List<Optional<Page>> input = inputPage == null ? null : ImmutableList.of(Optional.of(inputPage.getColumns(requiredChannels)));
        return switch (processor.process(input)) {
            case Finished _ -> finished();
            case Blocked blocked -> blocked(blocked);
            case Processed processed -> processed(processed, inputPage);
        };
    }

    private TransformationState<Page> finished()
    {
        memoryContext.close();
        return TransformationState.finished();
    }

    private static TransformationState<Page> blocked(Blocked blocked)
    {
        return TransformationState.blocked(toListenableFuture(blocked.getFuture()));
    }

    private TransformationState<Page> processed(Processed processed, @Nullable Page inputPage)
    {
        if (processed.getResult() == null) {
            if (inputPage == null) {
                throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "When function got no input, it should either produce output or return Blocked state");
            }
            finishInputPage(inputPage);
            return TransformationState.needsMoreData();
        }

        Page result = processed.getResult();
        checkChannelCount(result, properChannelsCount, passThroughSourcesCount);
        if (inputPage == null || passThroughChannels.length == 0) {
            pendingResult = new PendingResult(result, processed.isUsedInput(), null, null);
        }
        else {
            int[] positions = toInputPositions(result.getBlock(passThroughIndexChannel), inputPage);
            pendingResult = new PendingResult(result, processed.isUsedInput(), positions, passThroughRowSizes(inputPage));
        }
        return nextOutputPage(inputPage);
    }

    private TransformationState<Page> nextOutputPage(@Nullable Page inputPage)
    {
        int resultPositionCount = pendingResult.result.getPositionCount();
        // pass-through indexes refer to the input page, so append before finishing it
        Page output = appendPassThroughColumns(pendingResult.nextChunk(), resultPositionCount, inputPage);
        if (!pendingResult.isDone()) {
            updateMemoryUsage(inputPage);
            return TransformationState.ofResult(output, false);
        }
        boolean usedInput = pendingResult.usedInput;
        pendingResult = null;
        // the input page is finished with the last chunk of a result that used it
        if (inputPage != null && usedInput) {
            finishInputPage(inputPage);
            return TransformationState.ofResult(output, true);
        }
        updateMemoryUsage(inputPage);
        return TransformationState.ofResult(output, false);
    }

    private long[] passThroughRowSizes(Page inputPage)
    {
        if (passThroughRowSizes == null) {
            passThroughRowSizes = new long[inputPage.getPositionCount() + 1];
            for (int channel : passThroughChannels) {
                Block block = inputPage.getBlock(channel);
                for (int position = 0; position < inputPage.getPositionCount(); position++) {
                    passThroughRowSizes[position] += block.getRegionSizeInBytes(position, 1);
                }
            }
        }
        return passThroughRowSizes;
    }

    private void finishInputPage(Page inputPage)
    {
        inputPageStart += inputPage.getPositionCount();
        nullAppendedColumns = null;
        passThroughRowSizes = null;
        memoryContext.setBytes(0);
    }

    private void updateMemoryUsage(@Nullable Page inputPage)
    {
        long bytes = inputPage == null ? 0 : inputPage.getRetainedSizeInBytes();
        if (pendingResult != null) {
            bytes += pendingResult.getRetainedSizeInBytes();
        }
        if (passThroughRowSizes != null) {
            bytes += sizeOf(passThroughRowSizes);
        }
        if (nullAppendedColumns != null) {
            for (Block column : nullAppendedColumns) {
                bytes += column.getRetainedSizeInBytes();
            }
        }
        memoryContext.setBytes(bytes);
    }

    private Page appendPassThroughColumns(Chunk chunk, int resultPositionCount, @Nullable Page inputPage)
    {
        Page result = chunk.result();
        Block[] resultBlocks = new Block[properChannelsCount + passThroughChannels.length];

        for (int channel = 0; channel < properChannelsCount; channel++) {
            resultBlocks[channel] = result.getBlock(channel);
        }

        if (passThroughChannels.length > 0) {
            Block indexes = result.getBlock(passThroughIndexChannel);
            Block[] passThroughColumns;
            if (inputPage == null) {
                passThroughColumns = nullPassThroughColumns(indexes);
            }
            else {
                passThroughColumns = passThroughColumns(chunk.positions(), indexes.hasNull(), resultPositionCount, inputPage);
            }
            System.arraycopy(passThroughColumns, 0, resultBlocks, properChannelsCount, passThroughColumns.length);
        }

        // pass the position count, as there may be no output channels
        return new Page(result.getPositionCount(), resultBlocks);
    }

    /**
     * Without an input page there are no rows to pass through, so all indexes must be null.
     */
    private Block[] nullPassThroughColumns(Block indexes)
    {
        for (int position = 0; position < indexes.getPositionCount(); position++) {
            if (!indexes.isNull(position)) {
                throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "Index of a pass-through row must be null when no input data is being processed. Actual: " + BIGINT.getLong(indexes, position));
            }
        }
        Block[] columns = new Block[passThroughChannels.length];
        for (int i = 0; i < columns.length; i++) {
            columns[i] = RunLengthEncodedBlock.create(sourceTypes.get(passThroughChannels[i]), null, indexes.getPositionCount());
        }
        return columns;
    }

    private Block[] passThroughColumns(int[] positions, boolean hasNull, int resultPositionCount, Page inputPage)
    {
        Block[] columns = new Block[passThroughChannels.length];
        for (int i = 0; i < columns.length; i++) {
            Block block = inputPage.getBlock(passThroughChannels[i]);
            Block source = hasNull ? nullAppendedColumns(inputPage)[i] : block;
            // decided for the whole result, as a chunk has only a part of its rows
            if (isViewEligible(block, resultPositionCount)) {
                columns[i] = source.getPositions(positions, 0, positions.length);
            }
            else {
                columns[i] = source.copyPositions(positions, 0, positions.length);
            }
        }
        return columns;
    }

    private Block[] nullAppendedColumns(Page inputPage)
    {
        if (nullAppendedColumns == null) {
            nullAppendedColumns = new Block[passThroughChannels.length];
            for (int i = 0; i < nullAppendedColumns.length; i++) {
                nullAppendedColumns[i] = inputPage.getBlock(passThroughChannels[i]).copyWithAppendedNull();
            }
        }
        return nullAppendedColumns;
    }

    /**
     * Returns the position in the input page of the row each index refers to. A null index gets
     * the position after the last row, where a null is appended to the pass-through columns.
     */
    private int[] toInputPositions(Block indexes, Page inputPage)
    {
        int[] positions = new int[indexes.getPositionCount()];
        for (int position = 0; position < positions.length; position++) {
            if (indexes.isNull(position)) {
                positions[position] = inputPage.getPositionCount();
            }
            else {
                positions[position] = toPositionInPage(BIGINT.getLong(indexes, position), inputPage);
            }
        }
        return positions;
    }

    private int toPositionInPage(long index, Page inputPage)
    {
        long positionInPage = index - inputPageStart;
        if (positionInPage < 0 || positionInPage >= inputPage.getPositionCount()) {
            throw new TrinoException(
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "Index of a pass-through row: %s out of the input page being processed [%s, %s]".formatted(
                            index,
                            inputPageStart,
                            inputPageStart + inputPage.getPositionCount() - 1));
        }
        return toIntExact(positionInPage);
    }

    private static boolean isViewEligible(Block block, int positionCount)
    {
        int retainedRows = switch (block) {
            case RunLengthEncodedBlock _ -> 1;
            // a dictionary larger than the block is usually shared between pages, so it counts
            // as the block and returning all rows is not a copy
            case DictionaryBlock dictionaryBlock -> min(block.getPositionCount(), dictionaryBlock.getDictionary().getPositionCount());
            case ValueBlock _ -> block.getPositionCount();
        };
        return positionCount >= retainedRows * MIN_VIEW_FRACTION;
    }

    private static class PendingResult
    {
        private final Page result;
        private final boolean usedInput;
        // position in the input page of the row that each row of the result passes through;
        // null when no input rows are passed through
        private final int[] positions;
        private final long[] rowSizes;
        private int offset;

        PendingResult(Page result, boolean usedInput, int[] positions, long[] rowSizes)
        {
            this.result = result;
            this.usedInput = usedInput;
            this.positions = positions;
            this.rowSizes = rowSizes;
        }

        boolean isDone()
        {
            return offset >= result.getPositionCount();
        }

        long getRetainedSizeInBytes()
        {
            return result.getRetainedSizeInBytes() + sizeOf(positions);
        }

        Chunk nextChunk()
        {
            int length = nextChunkLength();
            // a view keeps its positions, so a chunk gets its own unless it is the whole result
            int[] chunkPositions = positions;
            if (positions != null && length < positions.length) {
                chunkPositions = Arrays.copyOfRange(positions, offset, offset + length);
            }
            Chunk chunk = new Chunk(result.getRegion(offset, length), chunkPositions);
            offset += length;
            return chunk;
        }

        private int nextChunkLength()
        {
            int remaining = result.getPositionCount() - offset;
            if (positions == null) {
                return remaining;
            }
            // rows are added while they fit, and a chunk has at least one row
            long sizeInBytes = 0;
            int length = 0;
            while (length < remaining) {
                sizeInBytes += rowSizes[positions[offset + length]];
                if (sizeInBytes > MAX_PASS_THROUGH_SIZE_IN_BYTES && length > 0) {
                    break;
                }
                length++;
            }
            return length;
        }
    }

    private record Chunk(Page result, int[] positions) {}
}
