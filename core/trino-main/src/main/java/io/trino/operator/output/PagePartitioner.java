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
import com.google.common.primitives.Ints;
import io.airlift.slice.Slice;
import io.airlift.units.DataSize;
import io.trino.execution.buffer.OutputBuffer;
import io.trino.execution.buffer.PageSerializer;
import io.trino.execution.buffer.PagesSerdeFactory;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.OperatorContext;
import io.trino.operator.PartitionFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.Type;
import io.trino.util.Ciphers;
import it.unimi.dsi.fastutil.ints.IntArrayList;
import it.unimi.dsi.fastutil.ints.IntList;
import jakarta.annotation.Nullable;

import java.io.Closeable;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.trino.execution.buffer.PageSplitterUtil.splitAndSerializePage;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.lang.Math.clamp;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public class PagePartitioner
        implements Closeable
{
    private static final int COLUMNAR_STRATEGY_COEFFICIENT = 2;
    private final OutputBuffer outputBuffer;
    private final PartitionFunction partitionFunction;
    private final int[] partitionChannels;
    private final LocalMemoryContext memoryContext;
    @Nullable
    private final Block[] partitionConstantBlocks; // when null, no constants are present. Only non-null elements are constants
    private final PageSerializer serializer;
    private final List<Type> sourceTypes;
    private final PositionsAppenderFactory positionsAppenderFactory;
    private final int maxPageSizeInBytes;
    // A partition has no page builder until it receives its first row.
    private final PositionsAppenderPageBuilder[] positionsAppenders;
    private final boolean replicatesAnyRow;
    private final boolean partitionProcessRleAndDictionaryBlocks;
    private final int nullChannel; // when >= 0, send the position to every partition if this channel is null

    private boolean hasAnyRowBeenReplicated;
    // outputSizeInBytes that has already been reported to the operator stats during release and should be subtracted
    // from future stats reporting to avoid double counting
    private long outputSizeReportedBeforeRelease;

    public PagePartitioner(
            PartitionFunction partitionFunction,
            List<Integer> partitionChannels,
            List<Optional<NullableValue>> partitionConstants,
            boolean replicatesAnyRow,
            OptionalInt nullChannel,
            OutputBuffer outputBuffer,
            PagesSerdeFactory serdeFactory,
            List<Type> sourceTypes,
            DataSize maxMemory,
            PositionsAppenderFactory positionsAppenderFactory,
            Optional<Slice> exchangeEncryptionKey,
            AggregatedMemoryContext aggregatedMemoryContext,
            boolean partitionProcessRleAndDictionaryBlocks)
    {
        this.partitionFunction = requireNonNull(partitionFunction, "partitionFunction is null");
        this.partitionChannels = Ints.toArray(requireNonNull(partitionChannels, "partitionChannels is null"));
        this.sourceTypes = ImmutableList.copyOf(requireNonNull(sourceTypes, "sourceTypes is null"));
        this.positionsAppenderFactory = requireNonNull(positionsAppenderFactory, "positionsAppenderFactory is null");
        Block[] partitionConstantBlocks = partitionConstants.stream()
                .map(constant -> constant.map(NullableValue::asBlock).orElse(null))
                .toArray(Block[]::new);
        if (Arrays.stream(partitionConstantBlocks).anyMatch(Objects::nonNull)) {
            this.partitionConstantBlocks = partitionConstantBlocks;
        }
        else {
            this.partitionConstantBlocks = null;
        }
        this.replicatesAnyRow = replicatesAnyRow;
        this.nullChannel = nullChannel.orElse(-1);
        this.outputBuffer = requireNonNull(outputBuffer, "outputBuffer is null");
        this.serializer = serdeFactory.createSerializer(exchangeEncryptionKey.map(Ciphers::deserializeAesEncryptionKey));
        this.partitionProcessRleAndDictionaryBlocks = partitionProcessRleAndDictionaryBlocks;

        //  Ensure partition channels align with constant arguments provided
        for (int i = 0; i < this.partitionChannels.length; i++) {
            if (this.partitionChannels[i] < 0) {
                checkArgument(this.partitionConstantBlocks != null && this.partitionConstantBlocks[i] != null,
                        "Expected constant for partitioning channel %s, but none was found",
                        i);
            }
        }

        int partitionCount = partitionFunction.partitionCount();
        this.maxPageSizeInBytes = clamp(maxMemory.toBytes() / partitionCount, 1, DEFAULT_MAX_PAGE_SIZE_IN_BYTES);
        this.positionsAppenders = new PositionsAppenderPageBuilder[partitionCount];
        this.memoryContext = aggregatedMemoryContext.newLocalMemoryContext(PagePartitioner.class.getSimpleName());
        updateMemoryUsage();
    }

    private PositionsAppenderPageBuilder getOrCreatePageBuilder(int partition)
    {
        PositionsAppenderPageBuilder pageBuilder = positionsAppenders[partition];
        if (pageBuilder == null) {
            pageBuilder = PositionsAppenderPageBuilder.withMaxPageSize(maxPageSizeInBytes, sourceTypes, positionsAppenderFactory);
            positionsAppenders[partition] = pageBuilder;
        }
        return pageBuilder;
    }

    public PartitionFunction getPartitionFunction()
    {
        return partitionFunction;
    }

    public void partitionPage(Page page, OperatorContext operatorContext)
    {
        if (page.getPositionCount() == 0) {
            return;
        }

        int outputPositionCount = replicatesAnyRow && !hasAnyRowBeenReplicated ? page.getPositionCount() + positionsAppenders.length - 1 : page.getPositionCount();
        long outputSizeInBytes = flushBeforeFlattening(page);
        if (positionsAppenders.length == 1) {
            // single output partition, skip partition calculation and append the entire page to the output partition
            checkState(partitionFunction.partitionCount() == 1, "partitionFunction must be single partition");
            // Any output rows are by definition "replicated" when only a single output partition exists
            if (replicatesAnyRow && !hasAnyRowBeenReplicated) {
                hasAnyRowBeenReplicated = true;
            }
            getOrCreatePageBuilder(0).appendToOutputPartition(page);
        }
        else if (page.getPositionCount() < partitionFunction.partitionCount() * COLUMNAR_STRATEGY_COEFFICIENT) {
            // Partition will have on average less than COLUMNAR_STRATEGY_COEFFICIENT rows.
            // Doing it column-wise would degrade performance, so we fall back to row-wise approach.
            // Performance degradation is the worst in case of skewed hash distribution when only small subset
            // of partitions is selected.
            partitionPageByRow(page);
        }
        else {
            partitionPageByColumn(page);
        }
        outputSizeInBytes += flushPositionsAppenders(false);
        updateMemoryUsage();
        operatorContext.recordOutput(outputSizeInBytes, outputPositionCount);
    }

    private long adjustFlushedOutputSizeWithEagerlyReportedBytes(long flushedOutputSize)
    {
        // Reduce the flushed output size by the previously eagerly reported amount to avoid double counting
        if (outputSizeReportedBeforeRelease > 0) {
            long adjustmentAmount = min(flushedOutputSize, outputSizeReportedBeforeRelease);
            outputSizeReportedBeforeRelease -= adjustmentAmount;
            flushedOutputSize -= adjustmentAmount;
        }
        return flushedOutputSize;
    }

    private long adjustEagerlyReportedBytesWithBufferedBytesOnRelease(long bufferedBytesOnRelease)
    {
        // adjust the amount to eagerly report as output by the amount already eagerly reported if the new value
        // is larger, since this indicates that no data was flushed and only the delta between the two values should
        // be reported eagerly
        if (bufferedBytesOnRelease > outputSizeReportedBeforeRelease) {
            long additionalBufferedBytes = bufferedBytesOnRelease - outputSizeReportedBeforeRelease;
            outputSizeReportedBeforeRelease = bufferedBytesOnRelease;
            return additionalBufferedBytes;
        }
        else {
            // buffered size is unchanged or reduced (as a result of flushing) since last release, so
            // do not report any additional bytes as output eagerly
            return 0;
        }
    }

    /**
     * Prepares this {@link PagePartitioner} for release to the pool by checking for dictionary mode appenders and either flattening
     * them into direct appenders or forcing their current pages to flush to preserve a valuable dictionary encoded representation. This
     * is done before release because we know that after reuse, the appenders will not observe any more inputs using the same dictionary.
     * <p>
     * When a {@link PagePartitioner} is released back to the {@link PagePartitionerPool} we don't know if it will ever be reused. If it is not
     * reused, then we have no {@link OperatorContext} we can use to report the output size of the final flushed page, so instead we report the
     * buffered bytes still in the partitioner after {@link PagePartitioner#prepareForRelease(OperatorContext)} as output bytes eagerly and record
     * that amount in {@link #outputSizeReportedBeforeRelease}. If the {@link PagePartitioner} is reused after having reported buffered bytes eagerly,
     * we then have to subtract that same amount from the subsequent output bytes to avoid double counting them.
     */
    Metrics prepareForRelease(OperatorContext operatorContext)
    {
        long bufferedSizeInBytes = 0;
        long outputSizeInBytes = 0;
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            PositionsAppenderPageBuilder positionsAppender = positionsAppenders[partition];
            if (positionsAppender == null) {
                continue;
            }
            Optional<Page> flushedPage = positionsAppender.flushOrFlattenBeforeRelease();
            if (flushedPage.isPresent()) {
                Page page = flushedPage.get();
                outputSizeInBytes += page.getSizeInBytes();
                enqueuePage(page, partition);
            }
            else {
                // Dictionaries have now been flattened, so the new reported size is trustworthy to report
                // eagerly
                bufferedSizeInBytes += positionsAppender.getSizeInBytes();
            }
        }
        updateMemoryUsage();
        // Adjust flushed and buffered values against the previously eagerly reported sizes
        outputSizeInBytes = adjustFlushedOutputSizeWithEagerlyReportedBytes(outputSizeInBytes);
        bufferedSizeInBytes = adjustEagerlyReportedBytesWithBufferedBytesOnRelease(bufferedSizeInBytes);
        operatorContext.recordOutput(outputSizeInBytes + bufferedSizeInBytes, 0 /* no new positions */);
        return serializer.getAndResetMetrics();
    }

    /**
     * Moves the rows buffered in {@code source} into this partitioner and enqueues the partitions that become full.
     * Both partitioners have been prepared for release, so their buffered bytes are already reported as output.
     */
    void mergeFrom(PagePartitioner source)
    {
        checkArgument(source != this && source.positionsAppenders.length == positionsAppenders.length, "source is not a sibling partitioner");
        outputSizeReportedBeforeRelease += source.outputSizeReportedBeforeRelease;
        source.outputSizeReportedBeforeRelease = 0;
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            PositionsAppenderPageBuilder sourcePageBuilder = source.positionsAppenders[partition];
            if (sourcePageBuilder == null || sourcePageBuilder.isEmpty()) {
                continue;
            }
            PositionsAppenderPageBuilder targetPageBuilder = positionsAppenders[partition];
            // the smaller builder is appended into the larger one to limit how often a row is copied
            if (targetPageBuilder == null || targetPageBuilder.getSizeInBytes() < sourcePageBuilder.getSizeInBytes()) {
                positionsAppenders[partition] = sourcePageBuilder;
                source.positionsAppenders[partition] = targetPageBuilder;
                if (targetPageBuilder != null && !targetPageBuilder.isEmpty()) {
                    sourcePageBuilder.appendToOutputPartition(targetPageBuilder.build());
                }
            }
            else {
                targetPageBuilder.appendToOutputPartition(sourcePageBuilder.build());
            }
        }
        // the source releases the moved rows before the target reserves them
        source.updateMemoryUsage();
        // output size of both partitioners was reported when they were prepared for release
        flushPositionsAppenders(false);
        updateMemoryUsage();
    }

    public void partitionPageByRow(Page page)
    {
        requireNonNull(page, "page is null");
        if (page.getPositionCount() == 0) {
            return;
        }

        int position;
        // Handle "any row" replication outside of the inner loop processing
        if (replicatesAnyRow && !hasAnyRowBeenReplicated) {
            appendToAllPartitions(page, 0);
            hasAnyRowBeenReplicated = true;
            position = 1;
        }
        else {
            position = 0;
        }

        Page partitionFunctionArgs = getPartitionFunctionArguments(page);
        // Skip null block checks if mayHaveNull reports that no positions will be null
        if (nullChannel >= 0 && page.getBlock(nullChannel).mayHaveNull()) {
            Block nullsBlock = page.getBlock(nullChannel);
            for (; position < page.getPositionCount(); position++) {
                if (nullsBlock.isNull(position)) {
                    appendToAllPartitions(page, position);
                }
                else {
                    int partition = partitionFunction.getPartition(partitionFunctionArgs, position);
                    getOrCreatePageBuilder(partition).appendToOutputPartition(page, position);
                }
            }
        }
        else {
            for (; position < page.getPositionCount(); position++) {
                int partition = partitionFunction.getPartition(partitionFunctionArgs, position);
                getOrCreatePageBuilder(partition).appendToOutputPartition(page, position);
            }
        }
    }

    private void appendToAllPartitions(Page page, int position)
    {
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            getOrCreatePageBuilder(partition).appendToOutputPartition(page, position);
        }
    }

    public void partitionPageByColumn(Page page)
    {
        IntArrayList[] partitionedPositions = partitionPositions(page);

        for (int i = 0; i < partitionFunction.partitionCount(); i++) {
            IntArrayList partitionPositions = partitionedPositions[i];
            if (!partitionPositions.isEmpty()) {
                getOrCreatePageBuilder(i).appendToOutputPartition(page, partitionPositions);
                partitionPositions.clear();
            }
        }
    }

    private IntArrayList[] partitionPositions(Page page)
    {
        verify(page.getPositionCount() > 0, "position count is 0");
        IntArrayList[] partitionPositions = initPositions(page);
        int startPosition;
        // Handle "any row" replication outside the inner loop processing
        if (replicatesAnyRow && !hasAnyRowBeenReplicated) {
            for (IntList partitionPosition : partitionPositions) {
                partitionPosition.add(0);
            }
            hasAnyRowBeenReplicated = true;
            startPosition = 1;
        }
        else {
            startPosition = 0;
        }

        Page partitionFunctionArgs = getPartitionFunctionArguments(page);

        if (partitionProcessRleAndDictionaryBlocks && partitionFunctionArgs.getChannelCount() > 0 && onlyRleBlocks(partitionFunctionArgs)) {
            // we need at least one Rle block since with no blocks partition function
            // can return a different value per invocation (e.g. RoundRobinBucketFunction)
            partitionBySingleRleValue(page, startPosition, partitionFunctionArgs, partitionPositions);
        }
        else {
            partitionGeneric(partitionFunctionArgs, startPosition, nullChannel != -1 ? Optional.of(page.getBlock(nullChannel)) : Optional.empty(), partitionPositions);
        }
        return partitionPositions;
    }

    private IntArrayList[] initPositions(Page page)
    {
        // We allocate new arrays for every page (instead of caching them) because we don't
        // want memory to explode in case there are input pages with many positions, where each page
        // is assigned to a single partition entirely.
        // For example this can happen for partition columns if they are represented by RLE blocks.
        IntArrayList[] partitionPositions = new IntArrayList[partitionFunction.partitionCount()];
        for (int i = 0; i < partitionPositions.length; i++) {
            partitionPositions[i] = new IntArrayList(initialPartitionSize(page.getPositionCount() / partitionFunction.partitionCount()));
        }
        return partitionPositions;
    }

    @SuppressWarnings("NumericCastThatLosesPrecision")
    private static int initialPartitionSize(int averagePositionsPerPartition)
    {
        // 1.1 coefficient compensates for the not perfect hash distribution.
        // 32 compensates for the case when averagePositionsPerPartition is small,
        // and we would see more variance in the hash distribution.
        return (int) (averagePositionsPerPartition * 1.1) + 32;
    }

    private static boolean onlyRleBlocks(Page page)
    {
        for (int i = 0; i < page.getChannelCount(); i++) {
            if (!(page.getBlock(i) instanceof RunLengthEncodedBlock)) {
                return false;
            }
        }
        return true;
    }

    private void partitionBySingleRleValue(Page page, int position, Page partitionFunctionArgs, IntArrayList[] partitionPositions)
    {
        // copy all positions because all hash function args are the same for every position
        if (nullChannel != -1 && page.getBlock(nullChannel).isNull(0)) {
            verify(page.getBlock(nullChannel) instanceof RunLengthEncodedBlock, "null channel is not RunLengthEncodedBlock, found instead: %s", page.getBlock(nullChannel));
            // all positions are null
            int[] allPositions = integersInRange(position, page.getPositionCount());
            for (IntList partitionPosition : partitionPositions) {
                partitionPosition.addElements(position, allPositions);
            }
        }
        else {
            // extract rle page to prevent JIT profile pollution
            Page rlePage = extractRlePage(partitionFunctionArgs);

            int partition = partitionFunction.getPartition(rlePage, 0);
            IntArrayList positions = partitionPositions[partition];
            for (int i = position; i < page.getPositionCount(); i++) {
                positions.add(i);
            }
        }
    }

    private static Page extractRlePage(Page page)
    {
        Block[] valueBlocks = new Block[page.getChannelCount()];
        for (int channel = 0; channel < valueBlocks.length; ++channel) {
            valueBlocks[channel] = ((RunLengthEncodedBlock) page.getBlock(channel)).getValue();
        }
        return new Page(valueBlocks);
    }

    private static int[] integersInRange(int start, int endExclusive)
    {
        int[] array = new int[endExclusive - start];
        int current = start;
        for (int i = 0; i < array.length; i++) {
            array[i] = current++;
        }
        return array;
    }

    private void partitionGeneric(Page partitionFunctionArgs, int startPosition, Optional<Block> nullsBlock, IntArrayList[] partitionPositions)
    {
        // Skip null block checks if mayHaveNull reports that no positions will be null
        if (nullsBlock.isPresent() && nullsBlock.get().mayHaveNull()) {
            partitionNullablePositions(partitionFunctionArgs, startPosition, nullsBlock.get(), partitionPositions);
        }
        else {
            partitionNotNullPositions(partitionFunctionArgs, startPosition, partitionPositions);
        }
    }

    private void partitionNullablePositions(Page partitionFunctionArgs, int startPosition, Block nullsBlock, IntArrayList[] partitionPositions)
    {
        int[] nullPositions = new int[partitionFunctionArgs.getPositionCount()];
        int[] nonNullPositions = new int[partitionFunctionArgs.getPositionCount()];
        int nullCount = 0;
        int nonNullCount = 0;
        for (int i = startPosition; i < partitionFunctionArgs.getPositionCount(); i++) {
            nullPositions[nullCount] = i;
            nonNullPositions[nonNullCount] = i;
            int isNull = nullsBlock.isNull(i) ? 1 : 0;
            nullCount += isNull;
            nonNullCount += isNull ^ 1;
        }
        for (IntArrayList positions : partitionPositions) {
            positions.addElements(startPosition, nullPositions, 0, nullCount);
        }
        for (int i = 0; i < nonNullCount; i++) {
            int nonNullPosition = nonNullPositions[i];
            int partition = partitionFunction.getPartition(partitionFunctionArgs, nonNullPosition);
            partitionPositions[partition].add(nonNullPosition);
        }
    }

    private void partitionNotNullPositions(Page partitionFunctionArgs, int startPosition, IntArrayList[] partitionPositions)
    {
        int length = partitionFunctionArgs.getPositionCount() - startPosition;
        int[] partitionPerPosition = new int[length];
        partitionFunction.getPartitions(partitionFunctionArgs, startPosition, length, partitionPerPosition);

        for (int i = 0; i < length; i++) {
            partitionPositions[partitionPerPosition[i]].add(i + startPosition);
        }
    }

    private Page getPartitionFunctionArguments(Page page)
    {
        // Fast path for no constants
        if (partitionConstantBlocks == null) {
            return page.getColumns(partitionChannels);
        }

        Block[] blocks = new Block[partitionChannels.length];
        for (int i = 0; i < blocks.length; i++) {
            int channel = partitionChannels[i];
            if (channel < 0) {
                blocks[i] = RunLengthEncodedBlock.create(partitionConstantBlocks[i], page.getPositionCount());
            }
            else {
                blocks[i] = page.getBlock(channel);
            }
        }
        return new Page(page.getPositionCount(), blocks);
    }

    @Override
    public void close()
    {
        try {
            flushPositionsAppenders(true);
            outputSizeReportedBeforeRelease = 0;
        }
        finally {
            // clear buffers before memory release
            Arrays.fill(positionsAppenders, null);
            memoryContext.close();
        }
    }

    /**
     * Enqueues output partitions which would flatten a buffered dictionary large enough to fill a page,
     * keeping the dictionary encoding and avoiding the allocation that flattening it requires.
     */
    private long flushBeforeFlattening(Page page)
    {
        long outputSizeInBytes = 0;
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            PositionsAppenderPageBuilder partitionPageBuilder = positionsAppenders[partition];
            if (partitionPageBuilder != null && partitionPageBuilder.requiresFlushBeforeFlattening(page)) {
                Page pagePartition = partitionPageBuilder.build();
                outputSizeInBytes += pagePartition.getSizeInBytes();
                enqueuePage(pagePartition, partition);
            }
        }
        return adjustFlushedOutputSizeWithEagerlyReportedBytes(outputSizeInBytes);
    }

    private long flushPositionsAppenders(boolean force)
    {
        long outputSizeInBytes = 0;
        // add all full pages to output buffer
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            PositionsAppenderPageBuilder partitionPageBuilder = positionsAppenders[partition];
            if (partitionPageBuilder != null && !partitionPageBuilder.isEmpty() && (force || partitionPageBuilder.isFull())) {
                Page pagePartition = partitionPageBuilder.build();
                outputSizeInBytes += pagePartition.getSizeInBytes();
                enqueuePage(pagePartition, partition);
            }
        }
        return adjustFlushedOutputSizeWithEagerlyReportedBytes(outputSizeInBytes);
    }

    private void enqueuePage(Page pagePartition, int partition)
    {
        outputBuffer.enqueue(partition, splitAndSerializePage(pagePartition, serializer));
    }

    private void updateMemoryUsage()
    {
        long retainedSizeInBytes = 0;
        for (PositionsAppenderPageBuilder pageBuilder : positionsAppenders) {
            if (pageBuilder != null) {
                retainedSizeInBytes += pageBuilder.getRetainedSizeInBytes();
            }
        }
        retainedSizeInBytes += serializer.getRetainedSizeInBytes();
        memoryContext.setBytes(retainedSizeInBytes);
    }

    public Metrics getMetrics()
    {
        return serializer.getMetrics();
    }
}
