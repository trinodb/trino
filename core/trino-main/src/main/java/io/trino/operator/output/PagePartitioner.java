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

import com.google.common.annotations.VisibleForTesting;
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
import io.trino.spi.UncheckedCloseable;
import io.trino.spi.block.Block;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.metrics.Metrics;
import io.trino.spi.predicate.NullableValue;
import io.trino.spi.type.Type;
import io.trino.sql.planner.runtimeconstraint.PartitionedBloomPayload;
import io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter;
import io.trino.util.Ciphers;
import it.unimi.dsi.fastutil.ints.IntArrays;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.execution.buffer.PageSplitterUtil.splitAndSerializePage;
import static io.trino.operator.output.AppliedBloomFilter.PUBLISH_ROWS;
import static io.trino.operator.output.PositionsAppenderPageBuilder.isFullPage;
import static io.trino.spi.block.PageBuilderStatus.DEFAULT_MAX_PAGE_SIZE_IN_BYTES;
import static java.lang.Math.clamp;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public class PagePartitioner
        implements UncheckedCloseable
{
    private static final int COLUMNAR_STRATEGY_COEFFICIENT = 2;
    // partition of a position that goes to every partition because its null channel value is null
    private static final int NULL_PARTITION = -1;
    // With few partitions, each partition is counted in this many lanes, with consecutive positions counted in different
    // lanes, so a page whose positions go to a few partitions does not wait on each count to be stored before the next
    // position of its partition can load it. With many partitions, consecutive positions rarely share a partition, and the
    // extra lanes cost more than they save.
    private static final int COUNT_LANES = 4;
    private static final int MAX_LANED_PARTITION_COUNT = 16;
    private final OutputBuffer outputBuffer;
    private final PartitionFunction partitionFunction;
    private final int[] partitionChannels;
    private final LocalMemoryContext memoryContext;
    @Nullable
    private final Block[] partitionConstantBlocks; // when null, no constants are present. Only non-null elements are constants
    private final List<Type> sourceTypes;
    private final PositionsAppenderFactory positionsAppenderFactory;
    private final int maxPageSizeInBytes;
    // A partition has no page builder until it receives its first row.
    private final PositionsAppenderPageBuilder[] positionsAppenders;
    private final boolean replicatesAnyRow;
    private final boolean partitionProcessRleAndDictionaryBlocks;
    private final int nullChannel; // when >= 0, send the position to every partition if this channel is null
    private final int countLanes;
    // the count of partition p in lane l is at partitionCounts[(p + 1) * countLanes + l]
    private final int[] partitionCounts;
    // once the positions are sorted by partition, partitionOffsets[0] is where the null positions start in
    // partitionedPositions, and partition p owns partitionedPositions from partitionOffsets[p + 1] to partitionOffsets[p + 2]
    private final int[] partitionOffsets;

    // Scratch for partitioning a page by column, reused across pages and grown to the largest page seen.
    // The partitioned positions start with those sent to every partition, followed by those of each partition in turn.
    private int[] partitionPerPosition = IntArrays.EMPTY_ARRAY;
    private int[] partitionedPositions = IntArrays.EMPTY_ARRAY;
    // Scratch for sealing the dictionary runs of each partition into its local dictionaries, passed to the page builders
    // rather than kept by them, because merging pooled partitioners swaps page builders.
    @Nullable
    private DictionarySealScratch sealScratch = new DictionarySealScratch();

    @Nullable
    private PageSerializer serializer;
    private boolean hasAnyRowBeenReplicated;

    // The partitioner's part of the task's Bloom filter short-circuit, which outlives the operators that use the
    // partitioner: the filter; the slab of each partition's filter, resolved once, null where the partition tests no
    // key; the partitions that still test as of the stopped count last read; per partition, the rows tested and passed
    // since they were last added to the task's counts; and per partition, the rows tested and passed in the page being
    // tested, which are added to the pending counts after the page.
    @Nullable
    private AppliedBloomFilter bloomFilter;
    private long[][] bloomSlabs;
    private boolean[] bloomTesting;
    private int bloomStoppedPartitions;
    private int[] bloomPendingTested;
    private int[] bloomPendingPassed;
    private int[] bloomPageTested;
    private int[] bloomPagePassed;
    // the page's raw hashes, the positions that pass, and the rows that pass untested because a key is null; the page's
    // partitions go in partitionPerPosition; allocated by the first page a filter tests, and the null keys by the first
    // page whose keys may be null
    @Nullable
    private long[] bloomHashes;
    @Nullable
    private int[] bloomPositions;
    @Nullable
    private boolean[] bloomNullKeys;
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
        this.countLanes = partitionCount <= MAX_LANED_PARTITION_COUNT ? COUNT_LANES : 1;
        this.partitionCounts = new int[(partitionCount + 1) * countLanes];
        this.partitionOffsets = new int[partitionCount + 2];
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

    @FunctionalInterface
    public interface OutputRecorder
    {
        void recordOutput(long sizeInBytes, long positionCount);
    }

    public void partitionPage(Page page, OperatorContext operatorContext)
    {
        partitionPage(page, operatorContext::recordOutput);
    }

    public void partitionPage(Page page, OutputRecorder outputRecorder)
    {
        if (page.getPositionCount() == 0) {
            return;
        }
        int outputPositionCount = outputPositionCount(page);
        long outputSizeInBytes = partitionNonEmptyPage(page);
        outputRecorder.recordOutput(outputSizeInBytes, outputPositionCount);
    }

    private int outputPositionCount(Page page)
    {
        return replicatesAnyRow && !hasAnyRowBeenReplicated ? page.getPositionCount() + positionsAppenders.length - 1 : page.getPositionCount();
    }

    private long partitionNonEmptyPage(Page page)
    {
        long outputSizeInBytes = flushOrSealStaleDictionaries(page);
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
            partitionPageByRow(page);
        }
        else {
            outputSizeInBytes += partitionPageByColumn(page);
        }
        outputSizeInBytes += flushPositionsAppenders(false);
        updateMemoryUsage();
        return outputSizeInBytes;
    }

    /// Partitions `count` positions of the page, whose partitions the caller already computed with this partitioner's
    /// function: `partitions[i]` is the partition of position `positions[i]`. The positions are distinct and ascending, and
    /// may leave out positions the caller drops, even all of them. Only a partitioner that never replicates a row takes
    /// precomputed partitions.
    void partitionPositions(Page page, int[] positions, int[] partitions, int count, OperatorContext operatorContext)
    {
        checkState(!replicatesAnyRow && nullChannel == -1, "a partitioner that replicates rows cannot take precomputed partitions");
        checkArgument(count >= 0 && count <= page.getPositionCount(), "invalid count %s for %s positions", count, page.getPositionCount());
        checkArgument(count <= positions.length && count <= partitions.length, "positions or partitions do not cover %s positions", count);

        long outputSizeInBytes = flushOrSealStaleDictionaries(page);
        if (positionsAppenders.length == 1) {
            // single output partition, which takes the kept positions in order
            if (count == page.getPositionCount()) {
                outputSizeInBytes += appendOrEnqueuePage(page, 0, isFullPage(page, maxPageSizeInBytes));
            }
            else if (count > 0) {
                getOrCreatePageBuilder(0).appendToOutputPartition(page, positions, 0, count);
            }
        }
        else if (count < positionsAppenders.length * COLUMNAR_STRATEGY_COEFFICIENT) {
            for (int i = 0; i < count; i++) {
                getOrCreatePageBuilder(partitions[i]).appendToOutputPartition(page, positions[i]);
            }
        }
        else {
            sortPositionsByPartition(positions, partitions, count);
            outputSizeInBytes += appendSortedPositions(page);
        }
        outputSizeInBytes += flushPositionsAppenders(false);
        updateMemoryUsage();
        operatorContext.recordOutput(outputSizeInBytes, count);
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
            partitionPage(page, operatorContext);
            return;
        }
        int[] partitions = IntArrays.ensureCapacity(partitionPerPosition, positionCount, 0);
        partitionPerPosition = partitions;
        if (bloomHashes == null || bloomHashes.length < positionCount) {
            bloomHashes = new long[positionCount];
            bloomPositions = new int[positionCount];
        }
        long[] hashes = bloomHashes;
        int[] positions = bloomPositions;
        Page partitionFunctionArgs = getPartitionFunctionArguments(page);
        if (binding.reusesPartitionHashes()) {
            ((BucketPartitionFunction) partitionFunction).getPartitions(partitionFunctionArgs, 0, positionCount, partitions, hashes);
        }
        else {
            partitionFunction.getPartitions(partitionFunctionArgs, 0, positionCount, partitions);
            binding.hashKeys(page, positionCount, hashes);
            stats.recordRehashed(positionCount);
        }

        boolean[] nullKeys = markNullKeys(page, binding, positionCount);
        long[][] slabs = bloomSlabs;
        boolean[] testing = bloomTesting;
        int[] pageTested = bloomPageTested;
        int[] pagePassed = bloomPagePassed;
        int retained = 0;
        for (int position = 0; position < positionCount; position++) {
            int partition = partitions[position];
            boolean passed = true;
            if (testing[partition] && (nullKeys == null || !nullKeys[position])) {
                // a partition that tests has a slab, as one whose filter passes every key starts stopped
                passed = SplitBlockBloomFilter.mightContain(slabs[partition], hashes[position]);
                if (passed) {
                    pagePassed[partition]++;
                }
                pageTested[partition]++;
            }
            if (passed) {
                // retained <= position, so the partitions of the retained rows compact in place
                positions[retained] = position;
                partitions[retained] = partition;
                retained++;
            }
        }
        // the counts are added to the task's after the page, so a partition that stops testing stops from the next page
        long tested = 0;
        for (int partition = 0; partition < pageTested.length; partition++) {
            int partitionTested = pageTested[partition];
            if (partitionTested == 0) {
                continue;
            }
            tested += partitionTested;
            bloomPendingTested[partition] += partitionTested;
            bloomPendingPassed[partition] += pagePassed[partition];
            pageTested[partition] = 0;
            pagePassed[partition] = 0;
            if (bloomPendingTested[partition] >= PUBLISH_ROWS) {
                publishBloomCounts(partition, stats);
            }
        }
        int dropped = positionCount - retained;
        long droppedBytes = 0;
        if (dropped > 0) {
            // a page's rows are taken to hold equal shares of its bytes, split so the product cannot overflow
            long pageBytes = page.getSizeInBytes();
            droppedBytes = (pageBytes / positionCount) * dropped + (pageBytes % positionCount) * dropped / positionCount;
        }
        stats.recordTested(tested, dropped, droppedBytes);
        partitionPositions(page, positions, partitions, retained, operatorContext);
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
            // the filter's count of stopped partitions changed, so the next page passes the partition untested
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
        // a filter's payload never changes, and the partitioner starts again for a new filter
        PartitionedBloomPayload payload = filter.payload();
        bloomSlabs = new long[partitionCount][];
        for (int partition = 0; partition < partitionCount; partition++) {
            bloomSlabs[partition] = payload.slab(partition);
        }
        bloomTesting = new boolean[partitionCount];
        bloomStoppedPartitions = filter.copyTesting(bloomTesting);
        bloomPendingTested = new int[partitionCount];
        bloomPendingPassed = new int[partitionCount];
        bloomPageTested = new int[partitionCount];
        bloomPagePassed = new int[partitionCount];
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
        if (bloomNullKeys == null || bloomNullKeys.length < positionCount) {
            bloomNullKeys = new boolean[positionCount];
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
     * Prepares this {@link PagePartitioner} for release to the pool by finishing any local dictionaries and checking
     * unsealed dictionary mode appenders, either flattening them into direct appenders or forcing their current pages
     * to flush to preserve a valuable dictionary encoded representation. Fully sealed local dictionaries that save space
     * hold no open input dictionary and stay buffered across releases.
     * <p>
     * When a {@link PagePartitioner} is released back to the {@link PagePartitionerPool} we don't know if it will ever be reused. If it is not
     * reused, then we have no {@link OperatorContext} we can use to report the output size of the final flushed page, so instead we report the
     * buffered bytes still in the partitioner after {@link PagePartitioner#prepareForRelease(OperatorContext)} as output bytes eagerly and record
     * that amount in {@link #outputSizeReportedBeforeRelease}. If the {@link PagePartitioner} is reused after having reported buffered bytes eagerly,
     * we then have to subtract that same amount from the subsequent output bytes to avoid double counting them.
     */
    Metrics prepareForRelease(OperatorContext operatorContext)
    {
        return prepareForRelease(operatorContext::recordOutput);
    }

    Metrics prepareForRelease(OutputRecorder outputRecorder)
    {
        if (partitionFunction instanceof SaltingPartitionFunction saltingPartitionFunction) {
            saltingPartitionFunction.flush();
        }
        long bufferedSizeInBytes = 0;
        long outputSizeInBytes = 0;
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            PositionsAppenderPageBuilder positionsAppender = positionsAppenders[partition];
            if (positionsAppender == null) {
                continue;
            }
            Optional<Page> flushedPage = positionsAppender.flushOrFlattenBeforeRelease(sealScratch);
            if (flushedPage.isPresent()) {
                Page page = flushedPage.get();
                outputSizeInBytes += page.getSizeInBytes();
                enqueuePage(page, partition);
            }
            else {
                // Open dictionary runs have now been sealed or flattened, so the reported size is
                // trustworthy to report eagerly
                bufferedSizeInBytes += positionsAppender.getSizeInBytes();
            }
        }
        updateMemoryUsage();
        // Adjust flushed and buffered values against the previously eagerly reported sizes
        outputSizeInBytes = adjustFlushedOutputSizeWithEagerlyReportedBytes(outputSizeInBytes);
        bufferedSizeInBytes = adjustEagerlyReportedBytesWithBufferedBytesOnRelease(bufferedSizeInBytes);
        outputRecorder.recordOutput(outputSizeInBytes + bufferedSizeInBytes, 0 /* no new positions */);
        return serializer.getAndResetMetrics();
    }

    /**
     * Moves the rows buffered in {@code source} into this partitioner and enqueues the partitions that become full.
     * Both partitioners have been prepared for release, so their buffered bytes are already reported as output.
     * Returns the serializer metrics of the enqueued partitions, which no operator has reported yet.
     */
    Metrics mergeFrom(PagePartitioner source)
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
                    mergePartitionPage(sourcePageBuilder, targetPageBuilder, partition);
                }
            }
            else {
                mergePartitionPage(targetPageBuilder, sourcePageBuilder, partition);
            }
        }
        // the source releases the moved rows before the target reserves them
        source.updateMemoryUsage();
        // output size of both partitioners was reported when they were prepared for release
        flushPositionsAppenders(false);
        updateMemoryUsage();
        return serializer.getAndResetMetrics();
    }

    private void mergePartitionPage(PositionsAppenderPageBuilder target, PositionsAppenderPageBuilder source, int partition)
    {
        long sourceSizeInBytes = source.getSizeInBytes();
        Page page = source.build(sealScratch);
        if (target.appendExpandsPastPageLimit(page)) {
            enqueueMergedPage(page, partition, sourceSizeInBytes);
            return;
        }
        long targetSizeInBytes = target.getSizeInBytes();
        Optional<Page> flushedPage = target.flushOrSealStaleDictionaries(page, sealScratch);
        if (flushedPage.isPresent()) {
            enqueueMergedPage(flushedPage.get(), partition, targetSizeInBytes);
            enqueueMergedPage(page, partition, sourceSizeInBytes);
            return;
        }
        target.appendToOutputPartition(page);
        target.finishLocalDictionaries(sealScratch);
    }

    private void enqueueMergedPage(Page page, int partition, long reportedSizeInBytes)
    {
        enqueuePage(page, partition);
        adjustFlushedOutputSizeWithEagerlyReportedBytes(reportedSizeInBytes);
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
            int targetPartition = partitionFunction.getRunPartition(rlePage, 0, page.getPositionCount());
            return appendOrEnqueueSingleTargetPage(page, targetPartition, replicateFirstRow);
        }

        int startPosition = replicateFirstRow ? 1 : 0;
        int length = page.getPositionCount() - startPosition;
        if (length == 0) {
            return appendOrEnqueuePageToAllPartitions(page);
        }
        partitionPerPosition = IntArrays.ensureCapacity(partitionPerPosition, length, 0);
        if (nullChannel == -1 || !page.getBlock(nullChannel).mayHaveNull()) {
            partitionFunction.getPartitions(partitionFunctionArgs, startPosition, length, partitionPerPosition);
            if (allEqual(partitionPerPosition, length)) {
                return appendOrEnqueueSingleTargetPage(page, partitionPerPosition[0], replicateFirstRow);
            }
            return appendPartitionedPositions(page, startPosition);
        }

        partitionNullablePositions(partitionFunctionArgs, startPosition, length, page.getBlock(nullChannel));
        return appendPartitionedPositions(page, startPosition);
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

    /**
     * Appends each position at or after {@code startPosition} to the partition in {@link #partitionPerPosition}, and the
     * positions before {@code startPosition} and those of {@link #NULL_PARTITION} to every partition ahead of its own positions.
     */
    private long appendPartitionedPositions(Page page, int startPosition)
    {
        sortPositionsByPartition(page.getPositionCount(), startPosition);
        return appendSortedPositions(page);
    }

    /// Appends the positions that [#sortPositionsByPartition] grouped, the shared group to every partition ahead of each
    /// partition's own group. A partition whose groups hold every position of the page takes the page whole.
    private long appendSortedPositions(Page page)
    {
        int positionCount = page.getPositionCount();
        // the replicated first row and the null positions precede the positions of the first partition
        int sharedLength = partitionOffsets[1];
        long outputSizeInBytes = 0;
        boolean fullPageComputed = false;
        boolean fullPage = false;
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            int offset = partitionOffsets[partition + 1];
            int partitionLength = partitionOffsets[partition + 2] - offset;
            if (sharedLength + partitionLength == positionCount) {
                if (!fullPageComputed) {
                    fullPage = isFullPage(page, maxPageSizeInBytes);
                    fullPageComputed = true;
                }
                outputSizeInBytes += appendOrEnqueuePage(page, partition, fullPage);
            }
            else if (sharedLength + partitionLength > 0) {
                PositionsAppenderPageBuilder pageBuilder = getOrCreatePageBuilder(partition);
                if (sharedLength > 0) {
                    pageBuilder.appendToOutputPartition(page, partitionedPositions, 0, sharedLength);
                }
                if (partitionLength > 0) {
                    pageBuilder.appendToOutputPartition(page, partitionedPositions, offset, partitionLength);
                }
            }
        }
        return outputSizeInBytes;
    }

    /**
     * Fills {@link #partitionedPositions} with the positions before {@code startPosition}, followed by the positions at or
     * after it grouped by their partition in {@link #partitionPerPosition}, {@link #NULL_PARTITION} first, each group in
     * ascending order, and sets {@link #partitionOffsets} to where each group starts.
     */
    private void sortPositionsByPartition(int positionCount, int startPosition)
    {
        int length = positionCount - startPosition;
        int[] partitionPerPosition = this.partitionPerPosition;
        int[] partitionOffsets = this.partitionOffsets;
        int[] partitionedPositions = IntArrays.ensureCapacity(this.partitionedPositions, positionCount, 0);
        this.partitionedPositions = partitionedPositions;

        // counting sort by partition: count each partition, turn the counts into end offsets, then place the positions
        // in reverse so that the positions of each partition stay in ascending order
        countPartitions(partitionPerPosition, length, startPosition);
        for (int i = length - 1; i >= 0; i--) {
            partitionedPositions[--partitionOffsets[partitionPerPosition[i] + 1]] = startPosition + i;
        }
        for (int position = 0; position < startPosition; position++) {
            partitionedPositions[position] = position;
        }
    }

    /// Fills [#partitionedPositions] with `count` of the `positions` grouped by their partition in `partitions`, each group
    /// in the order of `positions`, and sets [#partitionOffsets] to where each group starts, with no shared group.
    private void sortPositionsByPartition(int[] positions, int[] partitions, int count)
    {
        int[] partitionOffsets = this.partitionOffsets;
        int[] partitionedPositions = IntArrays.ensureCapacity(this.partitionedPositions, count, 0);
        this.partitionedPositions = partitionedPositions;

        countPartitions(partitions, count, 0);
        for (int i = count - 1; i >= 0; i--) {
            partitionedPositions[--partitionOffsets[partitions[i] + 1]] = positions[i];
        }
    }

    /// Counts the first `length` partitions in `partitions`, [#NULL_PARTITION] included, and sets each slot of
    /// [#partitionOffsets] to the end of its partition's group, with the groups laid out from `startOffset`.
    private void countPartitions(int[] partitions, int length, int startOffset)
    {
        int partitionCount = positionsAppenders.length;
        int[] partitionOffsets = this.partitionOffsets;
        int[] partitionCounts = this.partitionCounts;
        Arrays.fill(partitionCounts, 0);
        int countLanes = this.countLanes;
        if (countLanes == COUNT_LANES) {
            int i = 0;
            for (; i + COUNT_LANES <= length; i += COUNT_LANES) {
                partitionCounts[(partitions[i] + 1) * COUNT_LANES]++;
                partitionCounts[(partitions[i + 1] + 1) * COUNT_LANES + 1]++;
                partitionCounts[(partitions[i + 2] + 1) * COUNT_LANES + 2]++;
                partitionCounts[(partitions[i + 3] + 1) * COUNT_LANES + 3]++;
            }
            for (; i < length; i++) {
                partitionCounts[(partitions[i] + 1) * COUNT_LANES]++;
            }
        }
        else {
            for (int i = 0; i < length; i++) {
                partitionCounts[partitions[i] + 1]++;
            }
        }
        int endOffset = startOffset;
        for (int slot = 0; slot <= partitionCount; slot++) {
            for (int lane = slot * countLanes; lane < (slot + 1) * countLanes; lane++) {
                endOffset += partitionCounts[lane];
            }
            partitionOffsets[slot] = endOffset;
        }
        partitionOffsets[partitionCount + 1] = endOffset;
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
        Page pagePartition = partitionPageBuilder.build(sealScratch);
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

    private void partitionNullablePositions(Page partitionFunctionArgs, int startPosition, int length, Block nullsBlock)
    {
        for (int i = 0; i < length; i++) {
            int position = startPosition + i;
            if (nullsBlock.isNull(position)) {
                partitionPerPosition[i] = NULL_PARTITION;
            }
            else {
                partitionPerPosition[i] = partitionFunction.getPartition(partitionFunctionArgs, position);
            }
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
        flushAndClose();
    }

    /**
     * Flushes the buffered rows and closes this partitioner. Returns the serializer metrics accumulated since they were
     * last reset, which include the flushed rows.
     */
    Metrics flushAndClose()
    {
        if (serializer == null) {
            // already closed
            return Metrics.EMPTY;
        }
        try {
            flushPositionsAppenders(true);
            outputSizeReportedBeforeRelease = 0;
            return serializer.getAndResetMetrics();
        }
        finally {
            // clear buffers before memory release
            Arrays.fill(positionsAppenders, null);
            serializer = null;
            partitionPerPosition = IntArrays.EMPTY_ARRAY;
            partitionedPositions = IntArrays.EMPTY_ARRAY;
            sealScratch = null;
            bloomFilter = null;
            bloomSlabs = null;
            bloomTesting = null;
            bloomPendingTested = null;
            bloomPendingPassed = null;
            bloomPageTested = null;
            bloomPagePassed = null;
            bloomHashes = null;
            bloomPositions = null;
            bloomNullKeys = null;
            memoryContext.close();
        }
    }

    /**
     * For each output partition, flushes it or seals or flattens its stale dictionaries before {@code page} is appended, so an
     * output partition that receives no rows from it does not keep an earlier dictionary alive outside its memory reservation.
     */
    private long flushOrSealStaleDictionaries(Page page)
    {
        long outputSizeInBytes = 0;
        for (int partition = 0; partition < positionsAppenders.length; partition++) {
            PositionsAppenderPageBuilder partitionPageBuilder = positionsAppenders[partition];
            if (partitionPageBuilder == null) {
                continue;
            }
            Optional<Page> flushedPage = partitionPageBuilder.flushOrSealStaleDictionaries(page, sealScratch);
            if (flushedPage.isPresent()) {
                Page pagePartition = flushedPage.get();
                enqueuePage(pagePartition, partition);
                outputSizeInBytes += adjustFlushedOutputSizeWithEagerlyReportedBytes(pagePartition.getSizeInBytes());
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
        splitAndSerializePage(pagePartition, serializer, serializedPage -> outputBuffer.enqueue(partition, ImmutableList.of(serializedPage)));
    }

    private void updateMemoryUsage()
    {
        long retainedSizeInBytes = getRetainedSizeInBytesWithoutPageBuilders();
        for (PositionsAppenderPageBuilder pageBuilder : positionsAppenders) {
            if (pageBuilder != null) {
                retainedSizeInBytes += pageBuilder.getRetainedSizeInBytes();
            }
        }
        memoryContext.setBytes(retainedSizeInBytes);
    }

    @VisibleForTesting
    long getRetainedSizeInBytesWithoutPageBuilders()
    {
        return sizeOf(partitionPerPosition) + sizeOf(partitionedPositions) + sizeOf(partitionCounts) + sizeOf(partitionOffsets) +
                sizeOf(bloomHashes) + sizeOf(bloomPositions) + sizeOf(bloomNullKeys) + sizeOf(bloomSlabs) + sizeOf(bloomTesting) +
                sizeOf(bloomPendingTested) + sizeOf(bloomPendingPassed) + sizeOf(bloomPageTested) + sizeOf(bloomPagePassed) +
                sealScratch.getRetainedSizeInBytes() + serializer.getRetainedSizeInBytes();
    }

    public Metrics getMetrics()
    {
        return serializer.getMetrics();
    }
}
