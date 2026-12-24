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
import io.trino.operator.BucketPartitionFunction;
import io.trino.operator.OperatorContext;
import io.trino.operator.PartitionFunction;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.Type;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.util.Ciphers;
import it.unimi.dsi.fastutil.ints.IntArrayList;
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
import static io.trino.operator.output.PositionsAppenderPageBuilder.isFullPage;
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

    // The partitioner's part of the task's Bloom filter short-circuit, which outlives the operators that use the
    // partitioner: the filter, the partitions that still test as of the stopped count last read, and per partition the
    // rows tested and passed in the current page and since they were last added to the task's counts.
    @Nullable
    private AppliedBloomFilter bloomFilter;
    private boolean[] bloomTesting;
    private int bloomStoppedPartitions;
    private int[] bloomPageTested;
    private int[] bloomPagePassed;
    private int[] bloomPendingTested;
    private int[] bloomPendingPassed;
    // the page's partitions, raw hashes, and positions that pass, and rows that pass untested because a key is null
    private int[] bloomPartitions = new int[0];
    private long[] bloomHashes = new long[0];
    private int[] bloomPositions = new int[0];
    private boolean[] bloomNullKeys = new boolean[0];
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
        partition(page, null, operatorContext);
    }

    /// Partitions a page whose partitions the caller already computed with this partitioner's function, where
    /// `partitions[position]` is the partition of each position. Only a partitioner that never replicates a row takes
    /// precomputed partitions.
    void partitionPage(Page page, int[] partitions, OperatorContext operatorContext)
    {
        requireNonNull(partitions, "partitions is null");
        checkState(!replicatesAnyRow && nullChannel == -1, "a partitioner that replicates rows cannot take precomputed partitions");
        checkArgument(partitions.length >= page.getPositionCount(), "partitions do not cover the page: %s < %s", partitions.length, page.getPositionCount());
        partition(page, partitions, operatorContext);
    }

    /// Partitions the rows of the page that may match a build row of the join task their partition goes to, by the Bloom
    /// filter of that partition, and drops the rest before they are appended. A row with a null key always passes. The
    /// partitions and the hashes come from one batch, so each row is hashed and partitioned once when the filter hashes
    /// the partitioning's columns. The rows that pass are appended from the page itself, by position. The partitions of
    /// the filter stop testing by the task's short-circuit (see [AppliedBloomFilter]), and once no partition of the
    /// partitioner's view tests, the page is partitioned as if there were no filter.
    void partitionPage(Page page, PartitionedOutputBloomFilter.Binding binding, AppliedBloomFilter filter, BloomFilterStats stats, OperatorContext operatorContext)
    {
        int positionCount = page.getPositionCount();
        if (positionCount == 0) {
            return;
        }
        if (bloomFilter != filter) {
            startBloomFilter(filter);
        }
        if (bloomStoppedPartitions != filter.stoppedPartitions()) {
            bloomStoppedPartitions = filter.copyTesting(bloomTesting);
        }
        if (bloomStoppedPartitions == bloomTesting.length) {
            partition(page, null, operatorContext);
            return;
        }
        if (bloomPartitions.length < positionCount) {
            bloomPartitions = new int[positionCount];
            bloomHashes = new long[positionCount];
            bloomPositions = new int[positionCount];
            bloomNullKeys = new boolean[positionCount];
        }
        int[] partitions = bloomPartitions;
        long[] hashes = bloomHashes;
        Page partitionFunctionArgs = getPartitionFunctionArguments(page);
        if (binding.reusesPartitionHashes()) {
            ((BucketPartitionFunction) partitionFunction).getPartitions(partitionFunctionArgs, 0, positionCount, partitions, hashes);
        }
        else {
            partitionFunction.getPartitions(partitionFunctionArgs, 0, positionCount, partitions);
            binding.hashKeys(page, positionCount, hashes);
            stats.recordRehashed(positionCount);
        }

        PartitionedBloomPayload payload = filter.payload();
        boolean[] nullKeys = markNullKeys(page, binding, positionCount);
        int retained = 0;
        for (int position = 0; position < positionCount; position++) {
            int partition = partitions[position];
            boolean passed = true;
            if (bloomTesting[partition] && (nullKeys == null || !nullKeys[position])) {
                bloomPageTested[partition]++;
                passed = payload.mightContain(partition, hashes[position]);
                if (passed) {
                    bloomPagePassed[partition]++;
                }
            }
            if (passed) {
                // retained <= position, so the partitions of the retained rows compact in place
                bloomPositions[retained] = position;
                partitions[retained] = partition;
                retained++;
            }
        }
        long tested = 0;
        for (int partition = 0; partition < bloomTesting.length; partition++) {
            int partitionTested = bloomPageTested[partition];
            if (partitionTested == 0) {
                continue;
            }
            tested += partitionTested;
            bloomPendingTested[partition] += partitionTested;
            bloomPendingPassed[partition] += bloomPagePassed[partition];
            bloomPageTested[partition] = 0;
            bloomPagePassed[partition] = 0;
            if (bloomPendingTested[partition] >= AppliedBloomFilter.PUBLISH_ROWS) {
                publishBloomCounts(partition, stats);
            }
        }
        int dropped = positionCount - retained;
        // a page's rows are taken to hold equal shares of its bytes, split so the product cannot overflow
        long pageBytes = page.getSizeInBytes();
        long droppedBytes = (pageBytes / positionCount) * dropped + (pageBytes % positionCount) * dropped / positionCount;
        stats.recordTested(tested, dropped, droppedBytes);
        if (retained == positionCount) {
            partitionPage(page, partitions, operatorContext);
        }
        else if (retained > 0) {
            partitionPositions(page, bloomPositions, partitions, retained, operatorContext);
        }
    }

    /// Adds the rows the partitioner tested and passed since it last added them to the task's counts. An operator does this
    /// when it finishes, so the rows of a split count however few they are, whether the pool keeps or closes the
    /// partitioner next.
    void publishBloomCounts(BloomFilterStats stats)
    {
        if (bloomFilter == null) {
            return;
        }
        for (int partition = 0; partition < bloomPendingTested.length; partition++) {
            if (bloomPendingTested[partition] > 0) {
                publishBloomCounts(partition, stats);
            }
        }
    }

    private void publishBloomCounts(int partition, BloomFilterStats stats)
    {
        if (bloomFilter.addCounts(partition, bloomPendingTested[partition], bloomPendingPassed[partition])) {
            stats.recordShortCircuit();
        }
        bloomPendingTested[partition] = 0;
        bloomPendingPassed[partition] = 0;
    }

    private void startBloomFilter(AppliedBloomFilter filter)
    {
        int partitionCount = partitionFunction.partitionCount();
        checkArgument(filter.partitionCount() == partitionCount, "Bloom filter has %s partitions, not %s", filter.partitionCount(), partitionCount);
        bloomFilter = filter;
        bloomTesting = new boolean[partitionCount];
        bloomStoppedPartitions = filter.copyTesting(bloomTesting);
        bloomPageTested = new int[partitionCount];
        bloomPagePassed = new int[partitionCount];
        bloomPendingTested = new int[partitionCount];
        bloomPendingPassed = new int[partitionCount];
    }

    /// The rows with a null key, which pass untested, or null when the page has none.
    @Nullable
    private boolean[] markNullKeys(Page page, PartitionedOutputBloomFilter.Binding binding, int positionCount)
    {
        boolean mayHaveNullKey = false;
        for (int key = 0; key < binding.keyChannelCount(); key++) {
            mayHaveNullKey |= page.getBlock(binding.keyChannel(key)).mayHaveNull();
        }
        if (!mayHaveNullKey) {
            return null;
        }
        boolean[] nullKeys = bloomNullKeys;
        Arrays.fill(nullKeys, 0, positionCount, false);
        for (int key = 0; key < binding.keyChannelCount(); key++) {
            Block block = page.getBlock(binding.keyChannel(key));
            if (block.mayHaveNull()) {
                for (int position = 0; position < positionCount; position++) {
                    nullKeys[position] |= block.isNull(position);
                }
            }
        }
        return nullKeys;
    }

    /// Partitions `count` positions of the page, where `partitions[i]` is the partition of position `positions[i]`.
    private void partitionPositions(Page page, int[] positions, int[] partitions, int count, OperatorContext operatorContext)
    {
        long outputSizeInBytes = flushBeforeFlattening(page);
        if (count < partitionFunction.partitionCount() * COLUMNAR_STRATEGY_COEFFICIENT) {
            for (int i = 0; i < count; i++) {
                getOrCreatePageBuilder(partitions[i]).appendToOutputPartition(page, positions[i]);
            }
        }
        else {
            IntArrayList[] partitionedPositions = new IntArrayList[partitionFunction.partitionCount()];
            for (int partition = 0; partition < partitionedPositions.length; partition++) {
                partitionedPositions[partition] = new IntArrayList(initialPartitionSize(count / partitionedPositions.length));
            }
            for (int i = 0; i < count; i++) {
                partitionedPositions[partitions[i]].add(positions[i]);
            }
            // no partition holds every position of the page, so each appends its positions
            outputSizeInBytes += appendPartitionedPositions(page, partitionedPositions);
        }
        outputSizeInBytes += flushPositionsAppenders(false);
        updateMemoryUsage();
        operatorContext.recordOutput(outputSizeInBytes, count);
    }

    private void partition(Page page, @Nullable int[] partitions, OperatorContext operatorContext)
    {
        if (page.getPositionCount() == 0) {
            return;
        }

        int outputPositionCount = replicatesAnyRow && !hasAnyRowBeenReplicated ? page.getPositionCount() + positionsAppenders.length - 1 : page.getPositionCount();
        long outputSizeInBytes = flushBeforeFlattening(page);
        if (positionsAppenders.length == 1) {
            // single output partition, skip partition calculation
            checkState(partitionFunction.partitionCount() == 1, "partitionFunction must be single partition");
            // Any output rows are by definition "replicated" when only a single output partition exists
            if (replicatesAnyRow && !hasAnyRowBeenReplicated) {
                hasAnyRowBeenReplicated = true;
            }
            outputSizeInBytes += appendOrEnqueuePage(page, 0, isFullPage(page, maxPageSizeInBytes));
        }
        else if (page.getPositionCount() < partitionFunction.partitionCount() * COLUMNAR_STRATEGY_COEFFICIENT) {
            // Partition will have on average less than COLUMNAR_STRATEGY_COEFFICIENT rows.
            // Doing it column-wise would degrade performance, so we fall back to row-wise approach.
            // Performance degradation is the worst in case of skewed hash distribution when only small subset
            // of partitions is selected.
            if (partitions == null) {
                partitionPageByRow(page);
            }
            else {
                appendByRow(page, partitions);
            }
        }
        else if (partitions == null) {
            outputSizeInBytes += partitionPageByColumn(page);
        }
        else {
            outputSizeInBytes += appendPartitions(page, partitions, 0, page.getPositionCount(), false);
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

    private void appendByRow(Page page, int[] partitions)
    {
        for (int position = 0; position < page.getPositionCount(); position++) {
            getOrCreatePageBuilder(partitions[position]).appendToOutputPartition(page, position);
        }
    }

    private void appendToAllPartitions(Page page, int position)
    {
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            getOrCreatePageBuilder(partition).appendToOutputPartition(page, position);
        }
    }

    public long partitionPageByColumn(Page page)
    {
        verify(page.getPositionCount() > 0, "position count is 0");
        boolean replicateFirstRow = replicatesAnyRow && !hasAnyRowBeenReplicated;
        if (replicateFirstRow) {
            hasAnyRowBeenReplicated = true;
        }
        Page partitionFunctionArgs = getPartitionFunctionArguments(page);

        if (partitionProcessRleAndDictionaryBlocks && partitionFunctionArgs.getChannelCount() > 0 && onlyRleBlocks(partitionFunctionArgs)) {
            // we need at least one Rle block since with no blocks partition function
            // can return a different value per invocation (e.g. RoundRobinBucketFunction)
            if (nullChannel != -1 && page.getBlock(nullChannel).isNull(0)) {
                verify(page.getBlock(nullChannel) instanceof RunLengthEncodedBlock, "null channel is not RunLengthEncodedBlock, found instead: %s", page.getBlock(nullChannel));
                return appendOrEnqueuePageToAllPartitions(page);
            }
            // extract rle page to prevent JIT profile pollution
            Page rlePage = extractRlePage(partitionFunctionArgs);
            int targetPartition = partitionFunction.getPartition(rlePage, 0);
            return appendOrEnqueueSingleTargetPage(page, targetPartition, replicateFirstRow);
        }

        if (nullChannel == -1 || !page.getBlock(nullChannel).mayHaveNull()) {
            int startPosition = replicateFirstRow ? 1 : 0;
            int length = page.getPositionCount() - startPosition;
            if (length == 0) {
                return appendOrEnqueuePageToAllPartitions(page);
            }
            int[] partitionPerPosition = new int[length];
            partitionFunction.getPartitions(partitionFunctionArgs, startPosition, length, partitionPerPosition);
            return appendPartitions(page, partitionPerPosition, startPosition, length, replicateFirstRow);
        }

        IntArrayList[] partitionedPositions = initPositions(page, replicateFirstRow);
        partitionNullablePositions(partitionFunctionArgs, replicateFirstRow ? 1 : 0, page.getBlock(nullChannel), partitionedPositions);
        return appendPartitionedPositions(page, partitionedPositions);
    }

    /// Appends `length` positions of the page from `startPosition`, where `partitionPerPosition[i]` is the partition of
    /// position `startPosition + i`.
    private long appendPartitions(Page page, int[] partitionPerPosition, int startPosition, int length, boolean replicateFirstRow)
    {
        if (allEqual(partitionPerPosition, length)) {
            return appendOrEnqueueSingleTargetPage(page, partitionPerPosition[0], replicateFirstRow);
        }
        IntArrayList[] partitionedPositions = initPositions(page, replicateFirstRow);
        for (int i = 0; i < length; i++) {
            partitionedPositions[partitionPerPosition[i]].add(i + startPosition);
        }
        return appendPartitionedPositions(page, partitionedPositions);
    }

    private long appendOrEnqueueSingleTargetPage(Page page, int targetPartition, boolean replicateFirstRow)
    {
        if (replicateFirstRow) {
            for (int partition = 0; partition < positionsAppenders.length; partition++) {
                if (partition != targetPartition) {
                    getOrCreatePageBuilder(partition).appendToOutputPartition(page, 0);
                }
            }
        }
        return appendOrEnqueuePage(page, targetPartition, isFullPage(page, maxPageSizeInBytes));
    }

    private long appendOrEnqueuePageToAllPartitions(Page page)
    {
        boolean fullPage = isFullPage(page, maxPageSizeInBytes);
        long outputSizeInBytes = 0;
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            outputSizeInBytes += appendOrEnqueuePage(page, partition, fullPage);
        }
        return outputSizeInBytes;
    }

    private long appendPartitionedPositions(Page page, IntArrayList[] partitionedPositions)
    {
        int positionCount = page.getPositionCount();
        long outputSizeInBytes = 0;
        boolean fullPageComputed = false;
        boolean fullPage = false;

        for (int i = 0; i < partitionFunction.partitionCount(); i++) {
            IntArrayList partitionPositions = partitionedPositions[i];
            if (partitionPositions.size() == positionCount) {
                if (!fullPageComputed) {
                    fullPage = isFullPage(page, maxPageSizeInBytes);
                    fullPageComputed = true;
                }
                outputSizeInBytes += appendOrEnqueuePage(page, i, fullPage);
                partitionPositions.clear();
            }
            else if (!partitionPositions.isEmpty()) {
                getOrCreatePageBuilder(i).appendToOutputPartition(page, partitionPositions);
                partitionPositions.clear();
            }
        }
        return outputSizeInBytes;
    }

    private long appendOrEnqueuePage(Page page, int partition, boolean fullPage)
    {
        if (fullPage) {
            long outputSizeInBytes = flushPartition(partition);
            enqueuePage(page, partition);
            return outputSizeInBytes + page.getSizeInBytes();
        }
        getOrCreatePageBuilder(partition).appendToOutputPartition(page);
        return 0;
    }

    private long flushPartition(int partition)
    {
        PositionsAppenderPageBuilder partitionPageBuilder = positionsAppenders[partition];
        if (partitionPageBuilder == null || partitionPageBuilder.isEmpty()) {
            return 0;
        }
        Page pagePartition = partitionPageBuilder.build();
        enqueuePage(pagePartition, partition);
        return adjustFlushedOutputSizeWithEagerlyReportedBytes(pagePartition.getSizeInBytes());
    }

    private static boolean allEqual(int[] values, int length)
    {
        int first = values[0];
        for (int i = 1; i < length; i++) {
            if (values[i] != first) {
                return false;
            }
        }
        return true;
    }

    private IntArrayList[] initPositions(Page page, boolean replicateFirstRow)
    {
        // We allocate new arrays for every page (instead of caching them) because we don't
        // want memory to explode in case there are skewed input pages with many positions.
        IntArrayList[] partitionPositions = new IntArrayList[partitionFunction.partitionCount()];
        for (int i = 0; i < partitionPositions.length; i++) {
            IntArrayList positions = new IntArrayList(initialPartitionSize(page.getPositionCount() / partitionFunction.partitionCount()));
            if (replicateFirstRow) {
                positions.add(0);
            }
            partitionPositions[i] = positions;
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

    private static Page extractRlePage(Page page)
    {
        Block[] valueBlocks = new Block[page.getChannelCount()];
        for (int channel = 0; channel < valueBlocks.length; ++channel) {
            valueBlocks[channel] = ((RunLengthEncodedBlock) page.getBlock(channel)).getValue();
        }
        return new Page(valueBlocks);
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
                outputSizeInBytes += flushPartition(partition);
            }
        }
        return outputSizeInBytes;
    }

    private long flushPositionsAppenders(boolean force)
    {
        long outputSizeInBytes = 0;
        // add all full pages to output buffer
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            PositionsAppenderPageBuilder partitionPageBuilder = positionsAppenders[partition];
            if (partitionPageBuilder != null && !partitionPageBuilder.isEmpty() && (force || partitionPageBuilder.isFull())) {
                outputSizeInBytes += flushPartition(partition);
            }
        }
        return outputSizeInBytes;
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
