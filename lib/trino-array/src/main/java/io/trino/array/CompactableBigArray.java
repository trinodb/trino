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
package io.trino.array;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static java.lang.Math.max;
import static java.lang.Math.min;

/**
 * Big array that periodically compacts views pinning much larger input buffers.
 * <p>
 * Compaction runs in bounded passes over the array capacity. Each pass scans one
 * bounded window of up to 1,048,576 positions at a time into an index grouped by
 * backing identity, and copies at most one bounded batch per call to {@link #compact()}.
 * The index keeps no references to input buffers, and each bucket is re-validated
 * against the live array before copying. A backing referenced across separate windows
 * is left in place.
 */
public abstract sealed class CompactableBigArray<T>
        permits BlockBigArray, SliceBigArray
{
    // Amortize scans over several input pages and at least 64 bytes of growth per slot.
    private static final long MIN_COMPACTION_GROWTH = 4 * 1024 * 1024;
    private static final long COMPACTION_GROWTH_PER_ELEMENT = 64;
    private static final int MAX_POSITIONS = 1 << 20;
    private static final int MAX_BUCKETS = 1 << 16;
    static final long MAX_COPY_SIZE = 4 * 1024 * 1024;

    final ObjectBigArray<T> array;
    final ReferenceCountMap trackedObjects = new ReferenceCountMap();
    long sizeOfValues;
    // Estimated compact copy bytes maintained by each subclass (all non-null values for
    // SliceBigArray; flat value blocks only for BlockBigArray).
    long sizeOfCopies;

    private long lowestCompactableSizeSincePass;
    private long lastUpdatedIndex;
    private long nextWindowStart;
    private long passEnd;
    private int passNumber;
    private BucketIndex windowIndex;

    CompactableBigArray(T initialValue)
    {
        array = new ObjectBigArray<>(initialValue);
    }

    final long retainedSize()
    {
        long indexSize = windowIndex == null ? 0 : windowIndex.sizeOf();
        return array.sizeOf() + sizeOfValues + trackedObjects.sizeOf() + indexSize;
    }

    final void recordUpdate(long index)
    {
        lowestCompactableSizeSincePass = min(lowestCompactableSizeSincePass, compactableSize());
        lastUpdatedIndex = index;
        if (!hasCompactableValues()) {
            windowIndex = null;
            nextWindowStart = 0;
            passEnd = 0;
        }
    }

    /**
     * Ensures this big array is at least the specified length. If the array is smaller, segments
     * are added until the array is larger than the specified length.
     */
    public final void ensureCapacity(long length)
    {
        array.ensureCapacity(length);
    }

    /**
     * Temporary memory in bytes needed for the next compaction batch, or 0 if no compaction
     * is needed. Callers should reserve this size before calling {@link #compact()} and skip
     * compaction when the reservation is unavailable.
     */
    public final long requiredCompactionMemory()
    {
        if (!needsCompaction()) {
            return 0;
        }
        long indexSize = windowIndex == null ? BucketIndex.sizeOf(nextWindowSize()) : 0;
        return copyBudget() + indexSize;
    }

    /**
     * Compacts at most one bounded batch between input pages, assuming
     * {@link #requiredCompactionMemory()} bytes have been reserved. Positions may change
     * between batches.
     */
    public final void compact()
    {
        if (!needsCompaction()) {
            return;
        }

        long sizeBefore = sizeOfValues;
        boolean newWindow = windowIndex == null;
        if (newWindow) {
            windowIndex = buildWindowIndex();
        }

        // Consecutive pages can share a dictionary or backing buffer; leave the latest backing in place.
        Object lastBacking = backing(array.get(lastUpdatedIndex));
        long remaining = copyBudget();
        while (windowIndex.hasNextBucket()) {
            long copySize = compactBucket(windowIndex, lastBacking, remaining);
            if (copySize > remaining) {
                // Keep a newly built index across pages only if the first batch already paid for it;
                // otherwise drop it and skip the remainder of this window for the current pass.
                if (!newWindow || sizeBefore - sizeOfValues >= windowIndex.sizeOf()) {
                    return;
                }
                break;
            }
            remaining -= copySize;
            windowIndex.advanceBucket();
        }

        nextWindowStart = windowIndex.windowEnd();
        windowIndex = null;
        if (nextWindowStart == passEnd || !hasCompactableValues()) {
            finishPass();
        }
    }

    private boolean needsCompaction()
    {
        return isPassInProgress() || shouldStartPass();
    }

    private boolean isPassInProgress()
    {
        return passEnd > 0;
    }

    private boolean shouldStartPass()
    {
        if (!hasCompactableValues()) {
            return false;
        }
        long retained = compactableSize();
        if (retained <= passThreshold()) {
            return false;
        }
        long minimumGrowth = max(MIN_COMPACTION_GROWTH, COMPACTION_GROWTH_PER_ELEMENT * array.getCapacity());
        return retained - lowestCompactableSizeSincePass > minimumGrowth;
    }

    private BucketIndex buildWindowIndex()
    {
        if (!isPassInProgress()) {
            passEnd = array.getCapacity();
            passNumber++;
        }
        int windowLength = nextWindowSize();
        BucketIndex index = new BucketIndex(nextWindowStart, windowLength, passNumber);
        for (int offset = 0; offset < windowLength; offset++) {
            Object backing = indexBacking(array.get(nextWindowStart + offset));
            if (backing != null) {
                index.add(offset, backing);
            }
        }
        return index;
    }

    private void finishPass()
    {
        lowestCompactableSizeSincePass = compactableSize();
        nextWindowStart = 0;
        passEnd = 0;
    }

    private int nextWindowSize()
    {
        long end = isPassInProgress() ? passEnd : array.getCapacity();
        return (int) min(MAX_POSITIONS, end - nextWindowStart);
    }

    // Whether the array currently holds any values that could qualify for compaction.
    abstract boolean hasCompactableValues();

    // Retained bytes that compaction can actually release.
    abstract long compactableSize();

    // Minimum compactableSize() before starting a pass.
    abstract long passThreshold();

    // Per-batch copy budget. Must be at least as large as any single eligible bucket's
    // copySize so a resumed batch always makes forward progress.
    abstract long copyBudget();

    // Returns the primary backing object for value, or null if value cannot be compacted.
    abstract Object backing(T value);

    // Returns the backing object to index for compaction, or null to skip indexing this value.
    abstract Object indexBacking(T value);

    // Compacts the current bucket of index if it fits within remaining budget.
    // Returns 0 if the bucket is ineligible, the copy size if compacted, or the
    // required copy size (> remaining) without modifying the bucket if over budget.
    abstract long compactBucket(BucketIndex index, Object lastBacking, long remaining);

    // Indexes positions in a bounded window by backing identity hash without retaining
    // references to the backing objects. A backing split across windows is left alone.
    static final class BucketIndex
    {
        private static final int INSTANCE_SIZE = instanceSize(BucketIndex.class);

        private final long windowStart;
        private final int[] bucketHeads;
        private final int[] nextPosition;
        private final int hashSalt;
        private int currentBucket;

        public BucketIndex(long windowStart, int windowLength, int passNumber)
        {
            this.windowStart = windowStart;
            this.bucketHeads = new int[bucketCount(windowLength)];
            this.nextPosition = new int[windowLength];
            this.hashSalt = passNumber * 0x9E3779B9;
        }

        private static int bucketCount(int windowLength)
        {
            return Integer.highestOneBit(min(MAX_BUCKETS, windowLength));
        }

        public void add(int positionOffset, Object backing)
        {
            // One-based offsets leave 0 as the end of a chain.
            int bucket = bucketFor(backing);
            nextPosition[positionOffset] = bucketHeads[bucket];
            bucketHeads[bucket] = positionOffset + 1;
        }

        public boolean hasNextBucket()
        {
            while (currentBucket < bucketHeads.length && bucketHeads[currentBucket] == 0) {
                currentBucket++;
            }
            return currentBucket < bucketHeads.length;
        }

        public void advanceBucket()
        {
            currentBucket++;
        }

        public long firstPosition()
        {
            int head = bucketHeads[currentBucket];
            return head == 0 ? -1 : windowStart + head - 1;
        }

        public long nextPosition(long position)
        {
            int link = nextPosition[(int) (position - windowStart)];
            return link == 0 ? -1 : windowStart + link - 1;
        }

        public boolean hashesToCurrentBucket(Object backing)
        {
            return bucketFor(backing) == currentBucket;
        }

        public long windowEnd()
        {
            return windowStart + nextPosition.length;
        }

        public long sizeOf()
        {
            return sizeOf(nextPosition.length);
        }

        public static long sizeOf(int windowLength)
        {
            return INSTANCE_SIZE + sizeOfIntArray(bucketCount(windowLength)) + sizeOfIntArray(windowLength);
        }

        private int bucketFor(Object backing)
        {
            // Vary the hash seed across passes so a bucket collision does not pin a backing permanently.
            int hash = System.identityHashCode(backing) ^ hashSalt;
            hash = (hash ^ (hash >>> 16)) * 0x85EBCA6B;
            hash ^= hash >>> 13;
            return hash & (bucketHeads.length - 1);
        }
    }
}
