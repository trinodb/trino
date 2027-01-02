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
package io.trino.sql.planner.runtimeconstraint;

import com.google.errorprone.annotations.concurrent.GuardedBy;
import jakarta.annotation.Nullable;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.BLOCK_BYTES;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.MIN_BITS_PER_KEY;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.bitMask;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.blockOffset;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.fold;
import static io.trino.sql.planner.runtimeconstraint.SplitBlockBloomFilter.remix;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;

/// The split-block Bloom filter of one join task's build keys, shared by the task's build drivers.
///
/// Drivers insert stock raw row hashes concurrently. The first hashes are kept in a buffer of [#bufferCapacity] hashes,
/// and a build that never outgrows it is built directly at the width its row count needs. The insert that overflows the
/// buffer allocates the slab at its capacity and moves the buffered hashes into it, and [#build] folds the slab to the
/// width its row count needs, which is the same filter as one built at that width. Once more rows arrive than the capacity
/// holds at [SplitBlockBloomFilter#MIN_BITS_PER_KEY] bits per key, the builder abandons the filter: it drops the buffer
/// or the slab at once, ignores later inserts, and builds no filter, so every key passes.
///
/// The slab is split into up to 32 regions of whole blocks, each with a lock of its own, and the bits of a region are only
/// set while holding its lock. Once the build outgrows the buffer, each driver inserts through an [Inserter], which
/// buffers the hashes of each region and sets their bits once the region's buffer is full, so the lines of a region are
/// written by one core at a time, with plain ORs, and a driver takes a region's lock about once per 64 of its hashes.
public final class SplitBlockBloomFilterBuilder
{
    /// The largest slab, whose base64 JSON form stays under 16 MB.
    public static final int MAX_SLAB_BYTES = 8 * 1024 * 1024;
    private static final int BITS_PER_KEY = 10;
    // at most 64 kB of hashes
    private static final int MAX_BUFFER_CAPACITY = 8192;
    // 32 regions of 64 hashes are 16 kB of buffers per driver
    private static final int MAX_REGIONS = 32;
    private static final int REGION_HASHES = 64;

    private final int slabCapacityBytes;
    private final long maxRows;
    private final int bufferCapacity;
    private final AtomicLong rowCount = new AtomicLong();
    // the mask of a block index in the slab at capacity, and the shift from a block index to its region
    private final int blockMask;
    private final int regionShift;
    // each an array of 64 bytes, so no two locks share a cache line
    private final Object[] regionLocks;
    // null until the insert that overflows the buffer, and again once abandoned or built; written only while holding this
    private volatile long[] slab;
    // the raw hashes inserted before the slab, allocated by the first insert
    @GuardedBy("this")
    private long[] buffer;
    @GuardedBy("this")
    private int buffered;
    private volatile boolean abandoned;
    private volatile boolean built;

    public SplitBlockBloomFilterBuilder(int slabCapacityBytes)
    {
        checkArgument(slabCapacityBytes >= BLOCK_BYTES && Integer.bitCount(slabCapacityBytes) == 1, "slab capacity must be a power of two of at least %s bytes: %s", BLOCK_BYTES, slabCapacityBytes);
        this.slabCapacityBytes = slabCapacityBytes;
        this.maxRows = (long) slabCapacityBytes * Byte.SIZE / MIN_BITS_PER_KEY;
        this.bufferCapacity = bufferCapacity(slabCapacityBytes);
        int blocks = slabCapacityBytes / BLOCK_BYTES;
        int regions = min(MAX_REGIONS, blocks);
        this.blockMask = blocks - 1;
        this.regionShift = Integer.numberOfTrailingZeros(blocks) - Integer.numberOfTrailingZeros(regions);
        this.regionLocks = new Object[regions];
        for (int region = 0; region < regions; region++) {
            regionLocks[region] = new long[8];
        }
    }

    /// The number of hashes a builder with a slab of `slabCapacityBytes` buffers before it allocates the slab: one per 32
    /// bytes of the slab, so the buffer takes at most a quarter of the slab's bytes, and holds at most 8,192 hashes (64 kB).
    public static int bufferCapacity(int slabCapacityBytes)
    {
        return min(MAX_BUFFER_CAPACITY, slabCapacityBytes / 32);
    }

    /// The slab capacity of each of `partitionCount` partitions sharing a budget of `budgetBytes`: the largest power of two
    /// that fits both the budget share and [#MAX_SLAB_BYTES], and at least one block.
    public static int slabCapacity(long budgetBytes, int partitionCount)
    {
        checkArgument(budgetBytes >= 0, "budgetBytes is negative");
        checkArgument(partitionCount > 0, "partitionCount must be positive");
        long share = min(budgetBytes / partitionCount, MAX_SLAB_BYTES);
        return (int) max(BLOCK_BYTES, Long.highestOneBit(share));
    }

    /// Inserts the hashes at once, as one driver that finishes its input after them: into the buffer while they fit, and
    /// otherwise through an [Inserter].
    public void insert(long[] rawHashes, int count)
    {
        if (tryBuffer(rawHashes, count)) {
            return;
        }
        Inserter inserter = new Inserter();
        inserter.insert(rawHashes, count);
        inserter.flush();
    }

    /// Buffers the hashes while the builder has no slab and they fit in the buffer. Returns whether the hashes need no
    /// insert into the slab, because they were buffered, there are none, or the filter was abandoned. Otherwise, the
    /// builder has a slab or the hashes overflow the buffer, no row is counted, and the caller inserts them into the slab
    /// through an [Inserter], whose insert allocates the slab if no other driver did.
    public boolean tryBuffer(long[] rawHashes, int count)
    {
        checkArgument(count >= 0 && count <= rawHashes.length, "invalid count %s for %s hashes", count, rawHashes.length);
        if (count == 0 || abandoned) {
            return true;
        }
        // once the slab exists, a page returns here without taking the builder's lock
        if (slab != null) {
            return false;
        }
        synchronized (this) {
            if (abandoned) {
                return true;
            }
            if (slab != null || buffered + count > bufferCapacity) {
                return false;
            }
            checkState(!built, "filter already built");
            if (rowCount.addAndGet(count) > maxRows) {
                abandon();
                return true;
            }
            if (buffer == null) {
                buffer = new long[bufferCapacity];
            }
            System.arraycopy(rawHashes, 0, buffer, buffered, count);
            buffered += count;
            return true;
        }
    }

    /// The buffers of one driver's inserts into the slab, which only that driver uses.
    public Inserter newInserter()
    {
        return new Inserter();
    }

    /// Whether the builder dropped its buffer or slab, because the build had too many rows for it or a build that could
    /// not finish called [#abandon], so it builds no filter.
    public boolean isAbandoned()
    {
        return abandoned;
    }

    /// The bytes of the buffer, held from the first insert until the slab replaces it, and of the slab, held from the
    /// insert that overflows the buffer until the builder abandons the filter or builds it.
    public synchronized long getRetainedSizeInBytes()
    {
        return sizeOf(buffer) + sizeOf(slab);
    }

    /// Builds the filter, folded to `pow2ceil(ceil(rows * 10 / 8))` bytes within one block and the capacity. A build
    /// without rows gives an empty one-block slab, which rejects every key. An abandoned builder gives no filter, so every
    /// key passes.
    ///
    /// The caller guarantees that every insert and [Inserter#flush] into a filter it has not abandoned happens-before the
    /// build, and inserts nothing after it. Inserts into an abandoned filter do nothing, even after the build, and the hashes
    /// an inserter buffered are dropped.
    public synchronized Optional<SplitBlockBloomFilter> build()
    {
        checkState(!built, "filter already built");
        built = true;
        long[] slab = this.slab;
        this.slab = null;
        long[] buffer = this.buffer;
        int buffered = this.buffered;
        this.buffer = null;
        this.buffered = 0;
        if (abandoned) {
            return Optional.empty();
        }
        long rows = rowCount.get();
        int slabLongs = sizedSlabBytes(rows, slabCapacityBytes) / Long.BYTES;
        if (slab == null) {
            // a build that never outgrew its buffer is built at its final width, which is the fold of the slab at capacity
            checkState(rows == buffered, "%s rows were counted for %s buffered hashes without a slab", rows, buffered);
            slab = new long[slabLongs];
            drain(buffer, buffered, slab);
        }
        return Optional.of(new SplitBlockBloomFilter(rows, fold(slab, slabLongs)));
    }

    private static int sizedSlabBytes(long rows, int slabCapacityBytes)
    {
        long bytes = (rows * BITS_PER_KEY + Byte.SIZE - 1) / Byte.SIZE;
        long powerOfTwo = bytes <= 1 ? 1 : Long.highestOneBit(bytes - 1) << 1;
        return clamp(powerOfTwo, BLOCK_BYTES, slabCapacityBytes);
    }

    private long[] slab()
    {
        long[] slab = this.slab;
        if (slab == null) {
            slab = allocate();
        }
        return slab;
    }

    private synchronized long[] allocate()
    {
        // a driver may still insert after another abandons the filter and builds it
        if (abandoned) {
            return null;
        }
        checkState(!built, "filter already built");
        if (slab == null) {
            // The volatile write below publishes the slab only once it holds the buffered hashes, and every insert reads the
            // slab from that field before it sets bits, so the drain's plain ORs happen-before every write under a region's
            // lock, and the drain takes no region lock.
            long[] allocated = new long[slabCapacityBytes / Long.BYTES];
            drain(buffer, buffered, allocated);
            buffer = null;
            buffered = 0;
            slab = allocated;
        }
        return slab;
    }

    // no other thread sees the slab yet, so its bits are set without the region locks
    private static void drain(@Nullable long[] buffer, int buffered, long[] slab)
    {
        for (int i = 0; i < buffered; i++) {
            setBits(slab, remix(buffer[i]));
        }
    }

    private int region(long hash)
    {
        return ((int) (hash >>> 32) & blockMask) >>> regionShift;
    }

    /// Drops the buffer or the slab at once and ignores later inserts, so the builder builds no filter. A build that cannot
    /// finish abandons the filter to free its memory.
    public void abandon()
    {
        if (abandoned) {
            return;
        }
        synchronized (this) {
            abandoned = true;
            slab = null;
            buffer = null;
            buffered = 0;
        }
    }

    // the caller holds the lock of the hash's region, or no other thread sees the slab yet
    private static void setBits(long[] slab, long hash)
    {
        int offset = blockOffset(hash, slab.length);
        int key = (int) hash;
        long mask0 = bitMask(key, 0);
        long mask1 = bitMask(key, 1);
        long mask2 = bitMask(key, 2);
        long mask3 = bitMask(key, 3);
        long word0 = slab[offset];
        long word1 = slab[offset + 1];
        long word2 = slab[offset + 2];
        long word3 = slab[offset + 3];
        // a block that already holds the key's bits, as for a repeated key, is only read, so its line stays clean in the
        // caches of the other drivers; one branch per block, rather than per long, keeps distinct keys as fast
        if (((~word0 & mask0) | (~word1 & mask1) | (~word2 & mask2) | (~word3 & mask3)) != 0) {
            slab[offset] = word0 | mask0;
            slab[offset + 1] = word1 | mask1;
            slab[offset + 2] = word2 | mask2;
            slab[offset + 3] = word3 | mask3;
        }
    }

    /// The inserts of one driver into the slab, once [#tryBuffer] refused the driver's hashes. It buffers the remixed
    /// hashes of each region of the slab, and sets the bits of a region's buffer while holding the region's lock once
    /// the buffer is full, or when the driver flushes at the end of its input. The rows count toward the builder's row
    /// count when they are inserted, buffered or not. A driver that stops inserting into an abandoned filter drops the
    /// inserter without a flush.
    public final class Inserter
    {
        // REGION_HASHES hashes per region, and the number each holds
        private final long[] regionBuffers = new long[regionLocks.length * REGION_HASHES];
        private final int[] regionCounts = new int[regionLocks.length];

        private Inserter() {}

        public void insert(long[] rawHashes, int count)
        {
            checkArgument(count >= 0 && count <= rawHashes.length, "invalid count %s for %s hashes", count, rawHashes.length);
            if (count == 0 || abandoned) {
                return;
            }
            if (rowCount.addAndGet(count) > maxRows) {
                abandon();
                return;
            }
            long[] slab = slab();
            if (slab == null) {
                return;
            }
            for (int i = 0; i < count; i++) {
                long hash = remix(rawHashes[i]);
                int region = region(hash);
                int regionCount = regionCounts[region];
                regionBuffers[region * REGION_HASHES + regionCount] = hash;
                regionCount++;
                if (regionCount == REGION_HASHES) {
                    flushRegion(slab, region, regionCount);
                    regionCount = 0;
                }
                regionCounts[region] = regionCount;
            }
        }

        /// Sets the bits of every buffered hash. The driver flushes once, after its last insert and before the barrier that
        /// orders its inserts before the build.
        public void flush()
        {
            // a hash is only buffered once the slab exists, and the slab is dropped once the filter is abandoned
            long[] slab = SplitBlockBloomFilterBuilder.this.slab;
            if (slab == null) {
                return;
            }
            for (int region = 0; region < regionCounts.length; region++) {
                if (regionCounts[region] > 0) {
                    flushRegion(slab, region, regionCounts[region]);
                }
            }
        }

        /// The bytes of the buffers.
        public long getRetainedSizeInBytes()
        {
            return sizeOf(regionBuffers) + sizeOf(regionCounts);
        }

        private void flushRegion(long[] slab, int region, int count)
        {
            // an abandoned filter discards the buffered hashes
            if (abandoned) {
                return;
            }
            int base = region * REGION_HASHES;
            synchronized (regionLocks[region]) {
                for (int i = 0; i < count; i++) {
                    setBits(slab, regionBuffers[base + i]);
                }
            }
        }
    }
}
