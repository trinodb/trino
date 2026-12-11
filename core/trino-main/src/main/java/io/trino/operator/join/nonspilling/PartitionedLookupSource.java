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
package io.trino.operator.join.nonspilling;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.trino.annotation.NotThreadSafe;
import io.trino.operator.NullSafeHashCompiler;
import io.trino.operator.exchange.LocalPartitionGenerator;
import io.trino.operator.join.JoinOutputGatherer;
import io.trino.operator.join.JoinOutputGatherer.FlattenedGatherer;
import io.trino.operator.join.LookupSource;
import io.trino.operator.join.OuterPositionIterator;
import io.trino.operator.join.TrackingLookupSourceSupplier;
import io.trino.plugin.base.util.UncheckedCloser;
import io.trino.spi.Page;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.Block;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Verify.verify;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.InterpretedHashGenerator.createPagePrefixHashGenerator;
import static io.trino.operator.SyntheticAddress.decodePosition;
import static io.trino.operator.SyntheticAddress.decodeSliceIndex;
import static java.lang.Integer.numberOfTrailingZeros;
import static java.lang.Math.toIntExact;

/**
 * Like {@link io.trino.operator.join.spilling.PartitionedLookupSource} but simplified,
 * without spill support.
 */
@NotThreadSafe
public class PartitionedLookupSource
        implements LookupSource
{
    private static final long[] EMPTY_ADDRESSES = new long[0];

    public static TrackingLookupSourceSupplier createPartitionedLookupSourceSupplier(List<Supplier<LookupSource>> partitions, List<Type> hashChannelTypes, boolean outer, NullSafeHashCompiler hashCompiler)
    {
        checkArgument(partitions.size() > 1, "PartitionedLookupSource requires multiple partitions");

        if (outer) {
            OuterPositionTracker.Factory outerPositionTrackerFactory = new OuterPositionTracker.Factory(partitions);
            SharedPartitionedState sharedState = createSharedState(outerPositionTrackerFactory.getLookupSources());

            return new TrackingLookupSourceSupplier()
            {
                @Override
                public LookupSource getLookupSource()
                {
                    return new PartitionedLookupSource(
                            partitions.stream()
                                    .map(Supplier::get)
                                    .collect(toImmutableList()),
                            hashChannelTypes,
                            Optional.of(outerPositionTrackerFactory.create()),
                            hashCompiler,
                            sharedState);
                }

                @Override
                public OuterPositionIterator getOuterPositionIterator()
                {
                    return outerPositionTrackerFactory.getOuterPositionIterator();
                }
            };
        }

        SharedPartitionedState sharedState;
        try (UncheckedCloser closer = UncheckedCloser.create()) {
            LookupSource[] sampleSources = partitions.stream()
                    .map(Supplier::get)
                    .map(closer::register)
                    .toArray(LookupSource[]::new);
            sharedState = createSharedState(sampleSources);
        }

        return TrackingLookupSourceSupplier.nonTracking(
                () -> new PartitionedLookupSource(
                        partitions.stream()
                                .map(Supplier::get)
                                .collect(toImmutableList()),
                        hashChannelTypes,
                        Optional.empty(),
                        hashCompiler,
                        sharedState));
    }

    private static SharedPartitionedState createSharedState(LookupSource[] sampleSources)
    {
        boolean hasFilter = false;
        boolean hasPositionLinks = false;
        int partitionCount = sampleSources.length;
        @SuppressWarnings("unchecked")
        List<Block>[][] partitionChannels = new List[partitionCount][];
        BatchedOutput[] partitionOutputs = new BatchedOutput[partitionCount];
        boolean allEmpty = true;
        for (int partition = 0; partition < partitionCount; partition++) {
            LookupSource source = sampleSources[partition];
            hasFilter |= source.hasFilter();
            hasPositionLinks |= source.hasPositionLinks();
            if (source.isEmpty()) {
                // no join position refers to this partition, so it must not disable batched output for the others
                partitionChannels[partition] = emptyPartitionChannels();
                continue;
            }
            allEmpty = false;
            BatchedOutput batchedOutput = source.batchedOutput();
            partitionOutputs[partition] = batchedOutput;
            partitionChannels[partition] = batchedOutput == null ? null : batchedOutput.outputChannelBlocks();
        }

        // the number of output channels is known only from a partition with build rows
        FlattenedGatherer flattenedGatherer = allEmpty ? null : JoinOutputGatherer.createFlattened(partitionChannels);
        if (flattenedGatherer == null) {
            return new SharedPartitionedState(hasFilter, hasPositionLinks, null, null, null, 0);
        }

        long[][] candidateAddresses = new long[partitionCount][];
        boolean allDirectAddresses = true;
        for (int partition = 0; partition < partitionCount; partition++) {
            long[] addresses = partitionOutputs[partition] == null ? EMPTY_ADDRESSES : partitionOutputs[partition].blockAddresses();
            if (addresses == null) {
                allDirectAddresses = false;
                break;
            }
            candidateAddresses[partition] = addresses;
        }
        long[][] partitionBlockAddresses = allDirectAddresses ? candidateAddresses : null;
        long retainedSizeInBytes = SharedPartitionedState.INSTANCE_SIZE
                + flattenedGatherer.gatherer().getRetainedSizeInBytes()
                + sizeOf(flattenedGatherer.partitionBlockOffsets())
                + (partitionBlockAddresses == null ? 0 : sizeOf(partitionBlockAddresses));
        return new SharedPartitionedState(
                hasFilter,
                hasPositionLinks,
                flattenedGatherer.gatherer(),
                flattenedGatherer.partitionBlockOffsets(),
                partitionBlockAddresses,
                retainedSizeInBytes);
    }

    @SuppressWarnings("unchecked")
    private static List<Block>[] emptyPartitionChannels()
    {
        return (List<Block>[]) new List<?>[0];
    }

    private record SharedPartitionedState(
            boolean hasFilter,
            boolean hasPositionLinks,
            @Nullable JoinOutputGatherer flattenedGatherer,
            @Nullable int[] partitionBlockOffsets,
            @Nullable long[][] partitionBlockAddresses,
            long retainedSizeInBytes)
    {
        private static final int INSTANCE_SIZE = instanceSize(SharedPartitionedState.class);
    }

    private final LookupSource[] lookupSources;
    private final LocalPartitionGenerator partitionGenerator;
    private final int partitionMask;
    private final int shiftSize;
    @Nullable
    private final OuterPositionTracker outerPositionTracker;
    private final SharedPartitionedState sharedState;
    @Nullable
    private final BatchedOutput batchedOutput;

    private boolean closed;

    private PartitionedLookupSource(
            List<? extends LookupSource> lookupSources,
            List<Type> hashChannelTypes,
            Optional<OuterPositionTracker> outerPositionTracker,
            NullSafeHashCompiler hashCompiler,
            SharedPartitionedState sharedState)
    {
        this.lookupSources = lookupSources.toArray(new LookupSource[lookupSources.size()]);

        // this generator is only used for getJoinPosition without a rawHash and in this case
        // the hash channels are always packed in a page without extra columns
        this.partitionGenerator = new LocalPartitionGenerator(createPagePrefixHashGenerator(hashChannelTypes, hashCompiler), lookupSources.size());

        this.partitionMask = lookupSources.size() - 1;
        this.shiftSize = numberOfTrailingZeros(lookupSources.size()) + 1;
        this.outerPositionTracker = outerPositionTracker.orElse(null);
        this.sharedState = sharedState;
        this.batchedOutput = sharedState.flattenedGatherer() == null ? null : new PartitionedBatchedOutput();
    }

    @Override
    public boolean isEmpty()
    {
        return Arrays.stream(lookupSources).allMatch(LookupSource::isEmpty);
    }

    @Override
    public long getJoinPositionCount()
    {
        return Arrays.stream(lookupSources)
                .mapToLong(LookupSource::getJoinPositionCount)
                .sum();
    }

    @Override
    public long getInMemorySizeInBytes()
    {
        return Arrays.stream(lookupSources).mapToLong(LookupSource::getInMemorySizeInBytes).sum() + sharedState.retainedSizeInBytes();
    }

    @Override
    public long getJoinPosition(int position, Page hashChannelsPage, Page allChannelsPage)
    {
        return getJoinPosition(position, hashChannelsPage, allChannelsPage, partitionGenerator.getRawHash(hashChannelsPage, position));
    }

    @Override
    public long getJoinPosition(int position, Page hashChannelsPage, Page allChannelsPage, long rawHash)
    {
        int partition = partitionGenerator.getPartition(rawHash);
        LookupSource lookupSource = lookupSources[partition];
        long joinPosition = lookupSource.getJoinPosition(position, hashChannelsPage, allChannelsPage, rawHash);
        if (joinPosition < 0) {
            return joinPosition;
        }
        return encodePartitionedJoinPosition(partition, toIntExact(joinPosition));
    }

    @Override
    public void getJoinPosition(int[] positions, Page hashChannelsPage, Page allChannelsPage, long[] rawHashes, long[] result)
    {
        int positionCount = positions.length;
        int partitionCount = partitionGenerator.partitionCount();

        int[] partitions = new int[positionCount];
        int[] partitionPositionsCount = new int[partitionCount];

        // Get the partitions for every position and calculate the size of every partition
        for (int index = 0; index < positionCount; index++) {
            int partition = partitionGenerator.getPartition(rawHashes[positions[index]]);
            partitions[index] = partition;
            partitionPositionsCount[partition]++;
        }

        int[][] positionsPerPartition = new int[partitionCount][];
        for (int partition = 0; partition < partitionCount; partition++) {
            positionsPerPartition[partition] = new int[partitionPositionsCount[partition]];
        }

        // Split input positions into partitions
        int[] positionsPerPartitionCount = new int[partitionCount];
        for (int index = 0; index < positionCount; index++) {
            int partition = partitions[index];
            positionsPerPartition[partition][positionsPerPartitionCount[partition]] = positions[index];
            positionsPerPartitionCount[partition]++;
        }

        // Delegate partitioned positions to designated lookup sources
        for (int partition = 0; partition < partitionCount; partition++) {
            lookupSources[partition].getJoinPosition(positionsPerPartition[partition], hashChannelsPage, allChannelsPage, rawHashes, result);
        }

        for (int index = 0; index < positionCount; index++) {
            int partition = partitions[index];
            result[positions[index]] = encodePartitionedJoinPosition(partition, (int) result[positions[index]]);
        }
    }

    @Override
    public void getJoinPositionRange(int positionCount, Page hashChannelsPage, Page allChannelsPage, long[] rawHashes, long[] result)
    {
        int partitionCount = partitionGenerator.partitionCount();
        int[] partitions = new int[positionCount];
        int[] partitionPositionsCount = new int[partitionCount];
        for (int index = 0; index < positionCount; index++) {
            int partition = partitionGenerator.getPartition(rawHashes[index]);
            partitions[index] = partition;
            partitionPositionsCount[partition]++;
        }

        int[][] positionsPerPartition = new int[partitionCount][];
        for (int partition = 0; partition < partitionCount; partition++) {
            positionsPerPartition[partition] = new int[partitionPositionsCount[partition]];
        }

        int[] positionsPerPartitionCount = new int[partitionCount];
        for (int index = 0; index < positionCount; index++) {
            int partition = partitions[index];
            positionsPerPartition[partition][positionsPerPartitionCount[partition]++] = index;
        }

        for (int partition = 0; partition < partitionCount; partition++) {
            if (positionsPerPartitionCount[partition] > 0) {
                lookupSources[partition].getJoinPosition(positionsPerPartition[partition], hashChannelsPage, allChannelsPage, rawHashes, result);
            }
        }

        for (int index = 0; index < positionCount; index++) {
            result[index] = encodePartitionedJoinPosition(partitions[index], (int) result[index]);
        }
    }

    @Override
    public boolean hasFilter()
    {
        return sharedState.hasFilter();
    }

    @Override
    public boolean hasPositionLinks()
    {
        return sharedState.hasPositionLinks();
    }

    @Override
    public boolean tracksVisitedPositions()
    {
        return outerPositionTracker != null;
    }

    @Override
    @Nullable
    public BatchedOutput batchedOutput()
    {
        return batchedOutput;
    }

    private final class PartitionedBatchedOutput
            implements BatchedOutput
    {
        @Override
        public int appendTo(
                long[] joinPositions,
                int offset,
                int positionCount,
                boolean hasNulls,
                int[] scratchBlockIndices,
                int[] scratchBlockPositions,
                PageBuilder pageBuilder,
                long probeRowSizeInBytes,
                long maxSizeInBytes)
        {
            JoinOutputGatherer gatherer = sharedState.flattenedGatherer();
            if (gatherer.getChannelCount() == 0) {
                pageBuilder.declarePositions(positionCount);
                if (outerPositionTracker != null) {
                    outerPositionTracker.positionsVisited(joinPositions, offset, positionCount, hasNulls, partitionMask, shiftSize);
                }
                return positionCount;
            }

            int[] partitionBlockOffsets = sharedState.partitionBlockOffsets();
            long[][] partitionBlockAddresses = sharedState.partitionBlockAddresses();
            for (int index = 0; index < positionCount; index++) {
                long joinPosition = joinPositions[offset + index];
                if (hasNulls && joinPosition < 0) {
                    scratchBlockIndices[index] = -1;
                    scratchBlockPositions[index] = 0;
                }
                else {
                    int partition = decodePartition(joinPosition);
                    int innerPosition = decodeJoinPosition(joinPosition);
                    long address;
                    if (partitionBlockAddresses != null) {
                        address = partitionBlockAddresses[partition][innerPosition];
                    }
                    else {
                        address = lookupSources[partition].batchedOutput().decodeBlockAddress(innerPosition);
                    }
                    scratchBlockIndices[index] = partitionBlockOffsets[partition] + decodeSliceIndex(address);
                    scratchBlockPositions[index] = decodePosition(address);
                }
            }
            int appended = gatherer.appendTo(scratchBlockIndices, scratchBlockPositions, positionCount, hasNulls, pageBuilder, probeRowSizeInBytes, maxSizeInBytes);
            if (outerPositionTracker != null) {
                outerPositionTracker.positionsVisited(joinPositions, offset, appended, hasNulls, partitionMask, shiftSize);
            }
            return appended;
        }
    }

    @Override
    public long getNextJoinPosition(long currentJoinPosition, int probePosition, Page allProbeChannelsPage)
    {
        int partition = decodePartition(currentJoinPosition);
        long joinPosition = decodeJoinPosition(currentJoinPosition);
        LookupSource lookupSource = lookupSources[partition];
        long nextJoinPosition = lookupSource.getNextJoinPosition(joinPosition, probePosition, allProbeChannelsPage);
        if (nextJoinPosition < 0) {
            return nextJoinPosition;
        }
        return encodePartitionedJoinPosition(partition, toIntExact(nextJoinPosition));
    }

    @Override
    public boolean isJoinPositionEligible(long currentJoinPosition, int probePosition, Page allProbeChannelsPage)
    {
        int partition = decodePartition(currentJoinPosition);
        long joinPosition = decodeJoinPosition(currentJoinPosition);
        LookupSource lookupSource = lookupSources[partition];
        return lookupSource.isJoinPositionEligible(joinPosition, probePosition, allProbeChannelsPage);
    }

    @Override
    public void appendTo(long partitionedJoinPosition, PageBuilder pageBuilder, int outputChannelOffset)
    {
        int partition = decodePartition(partitionedJoinPosition);
        int joinPosition = decodeJoinPosition(partitionedJoinPosition);
        lookupSources[partition].appendTo(joinPosition, pageBuilder, outputChannelOffset);
        if (outerPositionTracker != null) {
            outerPositionTracker.positionVisited(partition, joinPosition);
        }
    }

    @Override
    public long joinPositionWithinPartition(long joinPosition)
    {
        return decodeJoinPosition(joinPosition);
    }

    @Override
    public void close()
    {
        if (closed) {
            return;
        }

        try (UncheckedCloser closer = UncheckedCloser.create()) {
            if (outerPositionTracker != null) {
                closer.register(outerPositionTracker::commit);
            }
            Arrays.stream(lookupSources).forEach(closer::register);
        }

        closed = true;
    }

    private int decodePartition(long partitionedJoinPosition)
    {
        //noinspection NumericCastThatLosesPrecision - partitionMask is an int
        return (int) (partitionedJoinPosition & partitionMask);
    }

    private int decodeJoinPosition(long partitionedJoinPosition)
    {
        return toIntExact(partitionedJoinPosition >>> shiftSize);
    }

    private long encodePartitionedJoinPosition(int partition, int joinPosition)
    {
        return (((long) joinPosition) << shiftSize) | partition;
    }

    private static class PartitionedLookupOuterPositionIterator
            implements OuterPositionIterator
    {
        private final LookupSource[] lookupSources;
        private final boolean[][] visitedPositions;

        @GuardedBy("this")
        private int currentSource;

        @GuardedBy("this")
        private int currentPosition;

        public PartitionedLookupOuterPositionIterator(LookupSource[] lookupSources, boolean[][] visitedPositions)
        {
            this.lookupSources = lookupSources;
            this.visitedPositions = visitedPositions;
        }

        @Override
        public synchronized boolean appendToNext(PageBuilder pageBuilder, int outputChannelOffset)
        {
            while (currentSource < lookupSources.length) {
                while (currentPosition < visitedPositions[currentSource].length) {
                    if (!visitedPositions[currentSource][currentPosition]) {
                        lookupSources[currentSource].appendTo(currentPosition, pageBuilder, outputChannelOffset);
                        currentPosition++;
                        return true;
                    }
                    currentPosition++;
                }
                currentPosition = 0;
                currentSource++;
            }
            return false;
        }
    }

    /**
     * Each LookupSource has it's own copy of OuterPositionTracker instance.
     * Each of those OuterPositionTracker must be committed after last write
     * and before first read.
     * <p>
     * All instances share visitedPositions array, but it is safe because each thread
     * starts with visitedPositions filled with false values and marks only some positions
     * to true. Since we don't care what will be the order of those writes to
     * visitedPositions, writes can be without synchronization.
     * <p>
     * Memory visibility between last writes in commit() and first read in
     * getVisitedPositions() is guaranteed by accessing AtomicLong referenceCount
     * variables in those two methods.
     */
    private static class OuterPositionTracker
    {
        public static class Factory
        {
            private final LookupSource[] lookupSources;
            private final boolean[][] visitedPositions;
            private final AtomicBoolean finished = new AtomicBoolean();
            private final AtomicLong referenceCount = new AtomicLong();

            public Factory(List<Supplier<LookupSource>> partitions)
            {
                this.lookupSources = partitions.stream()
                        .map(Supplier::get)
                        .toArray(LookupSource[]::new);

                visitedPositions = Arrays.stream(this.lookupSources)
                        .map(LookupSource::getJoinPositionCount)
                        .map(Math::toIntExact)
                        .map(boolean[]::new)
                        .toArray(boolean[][]::new);
            }

            public LookupSource[] getLookupSources()
            {
                return lookupSources;
            }

            public OuterPositionTracker create()
            {
                return new OuterPositionTracker(visitedPositions, finished, referenceCount);
            }

            public OuterPositionIterator getOuterPositionIterator()
            {
                // touching atomic values ensures memory visibility between commit and getVisitedPositions
                verify(referenceCount.get() == 0);
                finished.set(true);
                return new PartitionedLookupOuterPositionIterator(lookupSources, visitedPositions);
            }
        }

        private final boolean[][] visitedPositions; // shared across multiple operators/drivers
        private final AtomicBoolean finished; // shared across multiple operators/drivers
        private final AtomicLong referenceCount; // shared across multiple operators/drivers
        private boolean written; // unique per each operator/driver

        private OuterPositionTracker(boolean[][] visitedPositions, AtomicBoolean finished, AtomicLong referenceCount)
        {
            this.visitedPositions = visitedPositions;
            this.finished = finished;
            this.referenceCount = referenceCount;
        }

        private void markWritten()
        {
            if (!written) {
                written = true;
                verify(!finished.get());
                referenceCount.incrementAndGet();
            }
        }

        /**
         * No synchronization here, because it would be very expensive. Check comment above.
         */
        public void positionVisited(int partition, int position)
        {
            markWritten();
            visitedPositions[partition][position] = true;
        }

        public void positionsVisited(long[] joinPositions, int offset, int positionCount, boolean hasNulls, int partitionMask, int shiftSize)
        {
            if (!hasNulls) {
                if (positionCount > 0) {
                    markWritten();
                }
                for (int index = 0; index < positionCount; index++) {
                    long joinPosition = joinPositions[offset + index];
                    int partition = (int) (joinPosition & partitionMask);
                    int innerPosition = toIntExact(joinPosition >>> shiftSize);
                    visitedPositions[partition][innerPosition] = true;
                }
            }
            else {
                boolean anyVisited = false;
                for (int index = 0; index < positionCount; index++) {
                    long joinPosition = joinPositions[offset + index];
                    if (joinPosition >= 0) {
                        if (!anyVisited) {
                            markWritten();
                            anyVisited = true;
                        }
                        int partition = (int) (joinPosition & partitionMask);
                        int innerPosition = toIntExact(joinPosition >>> shiftSize);
                        visitedPositions[partition][innerPosition] = true;
                    }
                }
            }
        }

        public void commit()
        {
            if (written) {
                // touching atomic values ensures memory visibility between commit and getVisitedPositions
                referenceCount.decrementAndGet();
            }
        }
    }
}
