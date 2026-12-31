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
package io.trino.operator;

import io.trino.annotation.UsedByGeneratedCode;

import java.util.Arrays;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static io.trino.operator.FixedSizeRecords.slabShift;
import static java.lang.Math.max;
import static java.lang.Math.min;

/**
 * Sort entries of 16 bytes, interleaved in chunked {@code long[]} arrays. {@code word0} holds the 64 high bits of the
 * current 96-bit key segment, {@code word1} holds the 32 low key bits ({@link #KEY_MASK1}) above the 32-bit row id
 * (insertion order). Comparing {@code (word0, word1)} unsigned orders by key and then by row id. After sorting only the
 * row ids are read, so the key bits are scratch.
 * <p>
 * A full chunk holds {@link #CHUNK_ENTRIES} entries, the largest power of two that fits in
 * {@link FixedSizeRecords#MAX_SLAB_BYTES}. While there is only one chunk it starts small and doubles, so a small sort
 * does not allocate and zero a full chunk. The entries do no memory accounting: their owner reports
 * {@link #retainedSizeInBytes()}.
 */
final class FlatSortEntries
{
    private static final int INSTANCE_SIZE = instanceSize(FlatSortEntries.class);

    private static final int ENTRY_BYTES = 2 * Long.BYTES;
    static final int CHUNK_SHIFT = slabShift(ENTRY_BYTES);
    static final int CHUNK_ENTRIES = 1 << CHUNK_SHIFT;
    static final int CHUNK_MASK = CHUNK_ENTRIES - 1;
    // the key bits of word1; the row id is below them
    static final long KEY_MASK1 = 0xFFFF_FFFF_0000_0000L;
    private static final int MIN_FIRST_CHUNK_ENTRIES = 1024;
    private static final long[][] EMPTY_CHUNKS = new long[0][];

    private long[][] chunks = EMPTY_CHUNKS;
    private int chunkCount;
    private int size;
    private long chunksRetainedSizeInBytes;

    public int size()
    {
        return size;
    }

    /**
     * Direct access to the chunk array for hot loops; it is replaced when the entries grow.
     */
    public long[][] chunks()
    {
        return chunks;
    }

    public long[] chunk(int entry)
    {
        return chunks[entry >>> CHUNK_SHIFT];
    }

    /**
     * The index of the {@code word0} of an entry in its chunk; its {@code word1} follows.
     */
    @UsedByGeneratedCode
    public static int wordIndex(int entry)
    {
        return (entry & CHUNK_MASK) << 1;
    }

    /**
     * Whether the entries {@code [from, to)} lie in one chunk, so they can be addressed as one array range.
     */
    public static boolean inOneChunk(int from, int to)
    {
        return (from >>> CHUNK_SHIFT) == ((to - 1) >>> CHUNK_SHIFT);
    }

    /**
     * The row id in an entry's {@code word1}.
     */
    private static int rowId(long word1)
    {
        return (int) word1;
    }

    /**
     * Clears the key bits of the entry at {@code index} of {@code chunk}, keeping its row id, and returns the row id.
     */
    @UsedByGeneratedCode
    public static int resetKey(long[] chunk, int index)
    {
        int rowId = rowId(chunk[index + 1]);
        chunk[index] = 0;
        chunk[index + 1] = rowId;
        return rowId;
    }

    /**
     * The row id of entry {@code entry}.
     */
    public int rowIdOf(int entry)
    {
        return rowId(chunk(entry)[wordIndex(entry) + 1]);
    }

    /**
     * Appends {@code count} entries with zero key bits and row ids equal to their entry index.
     */
    public void append(int count)
    {
        checkArgument(count >= 0, "count is negative: %s", count);
        long newSize = (long) size + count;
        // leave room for a whole last chunk, so every entry it can hold has an int index
        checkState(newSize <= Integer.MAX_VALUE - CHUNK_ENTRIES, "too many entries: %s", newSize);
        ensureCapacity((int) newSize);
        for (int entry = size; entry < newSize; entry++) {
            chunk(entry)[wordIndex(entry) + 1] = entry;
        }
        size = (int) newSize;
    }

    private void ensureCapacity(int newSize)
    {
        while (capacity() < newSize) {
            if (chunkCount == 1 && chunks[0].length < 2 * CHUNK_ENTRIES) {
                // only the first chunk grows; it at least doubles
                int firstEntries = chunks[0].length / 2;
                int entries = min(CHUNK_ENTRIES, max(Integer.highestOneBit(newSize - 1) << 1, 2 * firstEntries));
                chunksRetainedSizeInBytes += sizeOfLongArray(2 * entries) - sizeOfLongArray(chunks[0].length);
                chunks[0] = Arrays.copyOf(chunks[0], 2 * entries);
                continue;
            }
            int entries = CHUNK_ENTRIES;
            if (chunkCount == 0) {
                entries = min(CHUNK_ENTRIES, max(MIN_FIRST_CHUNK_ENTRIES, Integer.highestOneBit(newSize - 1) << 1));
            }
            if (chunkCount == chunks.length) {
                int newChunksLength = max(16, chunks.length * 2);
                chunksRetainedSizeInBytes += sizeOfObjectArray(newChunksLength);
                if (chunks.length > 0) {
                    chunksRetainedSizeInBytes -= sizeOfObjectArray(chunks.length);
                }
                chunks = Arrays.copyOf(chunks, newChunksLength);
            }
            chunks[chunkCount++] = new long[2 * entries];
            chunksRetainedSizeInBytes += sizeOfLongArray(2 * entries);
        }
    }

    private long capacity()
    {
        if (chunkCount == 0) {
            return 0;
        }
        return (long) (chunkCount - 1) * CHUNK_ENTRIES + chunks[chunkCount - 1].length / 2;
    }

    public long retainedSizeInBytes()
    {
        return INSTANCE_SIZE + chunksRetainedSizeInBytes;
    }

    /**
     * Drops every chunk.
     */
    public void release()
    {
        chunks = EMPTY_CHUNKS;
        chunkCount = 0;
        size = 0;
        chunksRetainedSizeInBytes = 0;
    }
}
