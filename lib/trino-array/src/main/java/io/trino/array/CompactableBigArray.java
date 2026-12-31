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
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;

/**
 * Big array that periodically compacts views pinning much larger input buffers.
 * <p>
 * Compaction runs in bounded passes over the array capacity. Up to 1,048,576 positions
 * are indexed in a single window. Larger arrays partition backings by identity hash into
 * 8 windows sized from capacity so every reference to a backing lands in the same window
 * while keeping pass work linear and index memory near 2.25 bytes per position. Each call
 * to {@link #compact()} copies at most one bounded batch, the index keeps no references to
 * input buffers, and each bucket is re-validated against the live array before copying.
 */
public abstract sealed class CompactableBigArray<T>
        permits BlockBigArray,
                SliceBigArray,
                SqlMapBigArray,
                SqlRowBigArray
{
    // Amortize scans over several input pages and at least 64 bytes of growth per slot.
    private static final long MIN_COMPACTION_GROWTH = 4 * 1024 * 1024;
    private static final long COMPACTION_GROWTH_PER_ELEMENT = 64;
    private static final int MAX_POSITIONS = 1 << 20;
    private static final int MAX_BUCKETS = 1 << 16;
    private static final int HASH_WINDOW_COUNT = 8;
    // Disjoint from the top 3 window bits (hash >>> 29).
    private static final int MAX_HASH_BUCKETS = 1 << 28;
    private static final int MAX_HASH_WINDOW_ENTRIES = Integer.MAX_VALUE - 8;
    static final long MAX_COPY_SIZE = 4 * 1024 * 1024;

    final ObjectBigArray<T> array;
    final ReferenceCountMap trackedObjects = new ReferenceCountMap();
    long sizeOfValues;
    // Estimated compact copy bytes maintained by each subclass: all non-null slices; flat
    // blocks; non-empty rows whose fields are all flat; and maps whose key and value blocks
    // are both flat. Zero-field rows count as zero.
    long sizeOfCopies;

    private long lowestCompactableSizeSincePass;
    private long lastUpdatedIndex;
    private long passCapacity;
    private int passWindowCount;
    private int nextWindow;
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
            if (isPassInProgress()) {
                finishPass();
            }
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
        long capacity = isPassInProgress() ? passCapacity : array.getCapacity();
        long indexSize = windowIndex == null ? BucketIndex.sizeOf(capacity) : 0;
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
                // Keep a newly built index across pages only if the first batch already paid for it,
                // so compaction never raises standing retained size. On large capacity-scaled windows
                // with moderate waste this caps reclamation at one batch for this window in the pass.
                if (!newWindow || sizeBefore - sizeOfValues >= windowIndex.sizeOf()) {
                    return;
                }
                break;
            }
            remaining -= copySize;
            windowIndex.advanceBucket();
        }

        nextWindow++;
        windowIndex = null;
        if (nextWindow == passWindowCount || !hasCompactableValues()) {
            finishPass();
        }
    }

    private boolean needsCompaction()
    {
        return isPassInProgress() || shouldStartPass();
    }

    private boolean isPassInProgress()
    {
        return passWindowCount > 0;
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
            passCapacity = array.getCapacity();
            passWindowCount = passCapacity <= MAX_POSITIONS ? 1 : HASH_WINDOW_COUNT;
            nextWindow = 0;
            passNumber++;
        }
        BucketIndex index = new BucketIndex(passCapacity, nextWindow, passWindowCount, passNumber);
        for (long position = 0; position < passCapacity; position++) {
            Object backing = indexBacking(array.get(position));
            if (backing != null) {
                index.add(position, backing);
            }
        }
        return index;
    }

    private void finishPass()
    {
        lowestCompactableSizeSincePass = compactableSize();
        passCapacity = 0;
        passWindowCount = 0;
        nextWindow = 0;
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

    // Indexes positions by backing identity hash without retaining references to the
    // backing objects. For <= MAX_POSITIONS slots, entries are direct position offsets
    // (windowCount == 1). For larger arrays, backings are partitioned by high hash bits
    // into HASH_WINDOW_COUNT windows sized from capacity so all references to a backing
    // land in one window.
    static final class BucketIndex
    {
        private static final int INSTANCE_SIZE = instanceSize(BucketIndex.class);

        private final int[] bucketHeads;
        private final int[] nextEntry;
        private final long[] entryPositions;
        private final int window;
        private final int windowMask;
        private final int hashSalt;
        private int entryCount;
        private int currentBucket;

        public BucketIndex(long capacity, int window, int windowCount, int passNumber)
        {
            this.window = window;
            this.windowMask = windowCount - 1;
            this.hashSalt = passNumber * 0x9E3779B9;
            if (windowCount == 1) {
                int positions = (int) capacity;
                this.bucketHeads = new int[bucketCount(positions)];
                this.nextEntry = new int[positions];
                this.entryPositions = null;
            }
            else {
                int entries = hashWindowEntries(capacity);
                this.bucketHeads = new int[hashBucketCount(entries)];
                this.nextEntry = new int[entries];
                this.entryPositions = new long[entries];
            }
        }

        private static int bucketCount(int positions)
        {
            return Integer.highestOneBit(min(MAX_BUCKETS, positions));
        }

        public void add(long position, Object backing)
        {
            int hash = hashBacking(backing);
            if (windowMask != 0 && windowFor(hash) != window) {
                return;
            }
            int entry;
            if (entryPositions == null) {
                entry = (int) position;
            }
            else {
                // Cap entries to the reserved index size. Once the window is full, the
                // rest of the window is skipped for this pass; any partially indexed
                // backing fails the referenceCount check and is left alone.
                if (entryCount == entryPositions.length) {
                    return;
                }
                entry = entryCount++;
                entryPositions[entry] = position;
            }
            // One-based entry links leave 0 as the end of a chain.
            int bucket = bucketFor(hash);
            nextEntry[entry] = bucketHeads[bucket];
            bucketHeads[bucket] = entry + 1;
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

        public int firstEntry()
        {
            return bucketHeads[currentBucket] - 1;
        }

        public int nextEntry(int entry)
        {
            return nextEntry[entry] - 1;
        }

        public long position(int entry)
        {
            return entryPositions == null ? entry : entryPositions[entry];
        }

        public boolean hashesToCurrentBucket(Object backing)
        {
            int hash = hashBacking(backing);
            return (windowMask == 0 || windowFor(hash) == window) && bucketFor(hash) == currentBucket;
        }

        public long sizeOf()
        {
            long size = INSTANCE_SIZE + sizeOfIntArray(bucketHeads.length) + sizeOfIntArray(nextEntry.length);
            if (entryPositions != null) {
                size += sizeOfLongArray(entryPositions.length);
            }
            return size;
        }

        public static long sizeOf(long capacity)
        {
            if (capacity <= MAX_POSITIONS) {
                int positions = (int) capacity;
                return INSTANCE_SIZE + sizeOfIntArray(bucketCount(positions)) + sizeOfIntArray(positions);
            }
            int entries = hashWindowEntries(capacity);
            return INSTANCE_SIZE
                    + sizeOfIntArray(hashBucketCount(entries))
                    + sizeOfIntArray(entries)
                    + sizeOfLongArray(entries);
        }

        private static int hashWindowEntries(long capacity)
        {
            // Target at most 75% fill across HASH_WINDOW_COUNT windows to absorb hash skew
            // (~2 bytes per position for entryPositions + nextEntry).
            long entries = (capacity - 1) / 6 + 1;
            return toIntExact(min(MAX_HASH_WINDOW_ENTRIES, entries));
        }

        private static int hashBucketCount(int entries)
        {
            // Scale bucket count with window entries (~0.25 bytes per position) so large
            // arrays do not saturate at a fixed bucket count.
            return max(MAX_BUCKETS, Integer.highestOneBit(min(MAX_HASH_BUCKETS, entries / 2)));
        }

        private int windowFor(int hash)
        {
            // Top 3 bits support HASH_WINDOW_COUNT (8) windows without overlapping bucketFor().
            return (hash >>> 29) & windowMask;
        }

        private int bucketFor(int hash)
        {
            return hash & (bucketHeads.length - 1);
        }

        private int hashBacking(Object backing)
        {
            // Vary the hash seed across passes so a bucket collision or full hash window
            // does not pin a backing permanently. Mix all 32 bits so high window bits and
            // low bucket bits are both well distributed.
            int hash = System.identityHashCode(backing) ^ hashSalt;
            hash = (hash ^ (hash >>> 16)) * 0x85EBCA6B;
            hash = (hash ^ (hash >>> 13)) * 0xC2B2AE35;
            return hash ^ (hash >>> 16);
        }
    }
}
