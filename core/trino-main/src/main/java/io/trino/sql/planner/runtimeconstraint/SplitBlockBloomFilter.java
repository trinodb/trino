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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.airlift.slice.SliceInput;
import io.airlift.slice.SliceOutput;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Objects;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static it.unimi.dsi.fastutil.HashCommon.murmurHash3;
import static java.util.Objects.requireNonNull;

/// A split-block Bloom filter over the stock raw row hashes of a set of keys.
///
/// The filter is a slab of 256-bit blocks, a power of two of them, in the Parquet split-block layout: a key sets one bit in
/// each of the eight 32-bit words of one block. Keys are the stock raw row hashes that hash partitioning and the join build
/// compute, remixed with the murmur3 finalizer. The block index masks the high half of the remixed hash rather than scaling
/// it, so folding a slab in half gives exactly the slab built at half the width.
public final class SplitBlockBloomFilter
{
    public static final int BLOCK_BYTES = 32;
    /// A slab with fewer bits per key passes too many keys to be worth testing.
    public static final int MIN_BITS_PER_KEY = 4;

    static final int LONGS_PER_BLOCK = BLOCK_BYTES / Long.BYTES;

    private static final int INSTANCE_SIZE = instanceSize(SplitBlockBloomFilter.class);
    // Parquet's split-block salts, one per 32-bit word of a block
    private static final int[] SALT = {
            0x47B6137B, 0x44974D91, 0x8824AD5B, 0xA2B7289D,
            0x705495C7, 0x2DF1424B, 0x9EFC4947, 0x5C6BFB31,
    };
    // an allowance for the JSON around the base64 slab
    private static final long ENCODED_OVERHEAD = 64;

    private final long keyCount;
    private final long[] slab;

    @JsonCreator
    public static SplitBlockBloomFilter fromJson(
            @JsonProperty("keyCount") long keyCount,
            @JsonProperty("slab") byte[] slab)
    {
        requireNonNull(slab, "slab is null");
        checkArgument(slab.length % Long.BYTES == 0, "slab is not whole longs");
        long[] longs = new long[slab.length / Long.BYTES];
        ByteBuffer.wrap(slab).order(ByteOrder.LITTLE_ENDIAN).asLongBuffer().get(longs);
        return new SplitBlockBloomFilter(keyCount, longs);
    }

    SplitBlockBloomFilter(long keyCount, long[] slab)
    {
        checkArgument(keyCount >= 0, "keyCount is negative");
        requireNonNull(slab, "slab is null");
        checkArgument(slab.length >= LONGS_PER_BLOCK && Integer.bitCount(slab.length) == 1, "slab must be a power-of-two number of blocks");
        this.keyCount = keyCount;
        this.slab = slab;
    }

    /// The number of rows inserted, an upper bound on the distinct keys in the slab.
    @JsonProperty
    public long keyCount()
    {
        return keyCount;
    }

    /// The slab as its little-endian longs, which is Parquet's byte layout. JSON carries it as base64.
    @JsonProperty("slab")
    public byte[] slabBytes()
    {
        ByteBuffer buffer = ByteBuffer.allocate(slab.length * Long.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        buffer.asLongBuffer().put(slab);
        return buffer.array();
    }

    /// Writes the slab as little-endian longs, which is Parquet's byte layout.
    public void writeSlab(SliceOutput output)
    {
        requireNonNull(output, "output is null");
        output.writeLongs(slab);
    }

    /// Reads the filter of `keyCount` keys whose slab of `slabBytes` [#writeSlab] wrote. `input` must report every
    /// remaining byte in `available()`, as the input of a [io.airlift.slice.Slice] does.
    public static SplitBlockBloomFilter readSlab(long keyCount, int slabBytes, SliceInput input)
    {
        requireNonNull(input, "input is null");
        checkArgument(slabBytes >= BLOCK_BYTES && Integer.bitCount(slabBytes) == 1, "invalid slab size: %s", slabBytes);
        checkArgument(slabBytes <= input.available(), "slab of %s bytes is truncated", slabBytes);
        long[] slab = new long[slabBytes / Long.BYTES];
        input.readLongs(slab);
        return new SplitBlockBloomFilter(keyCount, slab);
    }

    public int slabSizeInBytes()
    {
        return slab.length * Long.BYTES;
    }

    /// The slab itself, not a copy, for the payload to hand to a probe loop that must not modify it.
    long[] slab()
    {
        return slab;
    }

    /// Whether the filter may hold a key with the given stock raw row hash. A key that was inserted always tests true.
    public boolean mightContain(long rawHash)
    {
        return mightContain(slab, rawHash);
    }

    /// Whether the filter whose slab is `slab` may hold a key with the given stock raw row hash. A probe loop tests the
    /// slabs it resolved once through this, rather than reaching each through its filter on every row.
    public static boolean mightContain(long[] slab, long rawHash)
    {
        long hash = remix(rawHash);
        int offset = blockOffset(hash, slab.length);
        int key = (int) hash;
        for (int i = 0; i < LONGS_PER_BLOCK; i++) {
            long mask = bitMask(key, i);
            if ((slab[offset + i] & mask) != mask) {
                return false;
            }
        }
        return true;
    }

    /// The filter folded to a slab of `slabBytes`, a power of two of at least one block and at most this slab. It is the
    /// filter built at that width from the same keys.
    public SplitBlockBloomFilter fold(int slabBytes)
    {
        checkArgument(slabBytes % Long.BYTES == 0, "invalid slab size: %s", slabBytes);
        long[] folded = fold(slab, slabBytes / Long.BYTES);
        if (folded == slab) {
            return this;
        }
        return new SplitBlockBloomFilter(keyCount, folded);
    }

    @JsonIgnore
    public long getRetainedSizeInBytes()
    {
        return retainedSizeOf(slabSizeInBytes());
    }

    /// The bytes a filter with a slab of `slabBytes` retains.
    static long retainedSizeOf(int slabBytes)
    {
        return INSTANCE_SIZE + sizeOfLongArray(slabBytes / Long.BYTES);
    }

    /// An upper bound on the size of the filter's JSON form.
    @JsonIgnore
    public long getEstimatedEncodedSizeInBytes()
    {
        return ENCODED_OVERHEAD + base64Length(slabSizeInBytes());
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SplitBlockBloomFilter that)) {
            return false;
        }
        return keyCount == that.keyCount &&
                Arrays.equals(slab, that.slab);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(keyCount, Arrays.hashCode(slab));
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("keyCount", keyCount)
                .add("slabBytes", slabSizeInBytes())
                .toString();
    }

    private static long base64Length(long bytes)
    {
        return (bytes + 2) / 3 * 4;
    }

    /// The murmur3 finalizer. The stock raw row hash also picks the exchange partition and the local partition, so the
    /// filter must not use its bits as they are.
    static long remix(long rawHash)
    {
        return murmurHash3(rawHash);
    }

    /// The index of the first long of the block that a remixed hash selects.
    static int blockOffset(long hash, int slabLongs)
    {
        return ((int) (hash >>> 32) & (slabLongs / LONGS_PER_BLOCK - 1)) * LONGS_PER_BLOCK;
    }

    /// The bits a key sets in one long of its block, which holds two of the block's 32-bit words.
    static long bitMask(int key, int longIndex)
    {
        int lowWord = 2 * longIndex;
        return (1L << ((key * SALT[lowWord]) >>> 27)) | (1L << (Integer.SIZE + ((key * SALT[lowWord + 1]) >>> 27)));
    }

    /// ORs the slab onto its first `targetLongs` longs. Because the block index is a mask, the result is the slab built at
    /// that width from the same keys.
    static long[] fold(long[] slab, int targetLongs)
    {
        checkArgument(targetLongs >= LONGS_PER_BLOCK && Integer.bitCount(targetLongs) == 1 && targetLongs <= slab.length, "invalid fold of %s longs to %s", slab.length, targetLongs);
        if (targetLongs == slab.length) {
            return slab;
        }
        long[] folded = Arrays.copyOf(slab, targetLongs);
        for (int offset = targetLongs; offset < slab.length; offset += targetLongs) {
            for (int i = 0; i < targetLongs; i++) {
                folded[i] |= slab[offset + i];
            }
        }
        return folded;
    }
}
