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
package io.trino.execution.v2.join;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.airlift.slice.SizeOf.sizeOfObjectArray;
import static java.lang.Math.addExact;
import static java.lang.Math.min;

/**
 * One bit per dense build row, set when the row produced output, for RIGHT and FULL joins.
 * Chunks hold at most {@link #WORDS_PER_CHUNK} (32,768) longs (~256 KiB, strictly below G1's
 * 512 KiB humongous threshold on 1 MiB regions) and are preallocated whole at finalize, so
 * concurrent probes never allocate.
 * <p>
 * {@link #mark(int)} and {@link #mark(long[], int, int)} are safe from many probe threads at once.
 * Each reads the word plainly first and only when the bit is clear sets it with an atomic release OR,
 * so a hot row that every thread matches costs a shared cache-line read rather than read-for-ownership
 * per match.
 * <p>
 * {@link #nextUnmarked}, {@link #unmarked}, {@link #anyMarked}, and {@link #anyUnmarked} read plainly,
 * so they must run after every marking thread has finished, ordered after their marks by a
 * happens-before edge.
 */
public final class MatchedRows
{
    public static final int ROWS_PER_CHUNK_SHIFT = 21;
    private static final int ROWS_PER_CHUNK_MASK = (1 << ROWS_PER_CHUNK_SHIFT) - 1;
    public static final int WORDS_PER_CHUNK = 1 << (ROWS_PER_CHUNK_SHIFT - 6);
    private static final long[][] EMPTY_CHUNKS = new long[0][];

    private static final VarHandle WORD_HANDLE = MethodHandles.arrayElementVarHandle(long[].class);

    private final int rowCount;
    private long[][] chunks;
    private long retainedSizeInBytes;
    private volatile boolean anyMarked;

    private MatchedRows(int rowCount, long[][] chunks, long retainedSizeInBytes, boolean anyMarked)
    {
        this.rowCount = rowCount;
        this.chunks = chunks;
        this.retainedSizeInBytes = retainedSizeInBytes;
        this.anyMarked = anyMarked;
    }

    /**
     * Exact bytes retained by a preallocated {@link MatchedRows} for {@code rowCount} rows.
     */
    public static long requiredBytes(int rowCount)
    {
        checkArgument(rowCount >= 0, "rowCount is negative");
        if (rowCount == 0) {
            return 0;
        }
        int chunkCount = chunkCountForRows(rowCount);
        long bytes = sizeOfObjectArray(chunkCount);
        for (int chunkIndex = 0; chunkIndex < chunkCount; chunkIndex++) {
            bytes = addExact(bytes, sizeOfLongArray(wordsInChunk(rowCount, chunkIndex)));
        }
        return bytes;
    }

    /**
     * Preallocates all bitset chunks for {@code rowCount} rows, {@link #requiredBytes} in all.
     */
    public static MatchedRows preallocate(int rowCount)
    {
        checkArgument(rowCount >= 0, "rowCount is negative");
        if (rowCount == 0) {
            return new MatchedRows(0, EMPTY_CHUNKS, 0, false);
        }
        long bytes = requiredBytes(rowCount);
        int chunkCount = chunkCountForRows(rowCount);
        long[][] chunks = new long[chunkCount][];
        for (int chunkIndex = 0; chunkIndex < chunkCount; chunkIndex++) {
            chunks[chunkIndex] = new long[wordsInChunk(rowCount, chunkIndex)];
        }
        return new MatchedRows(rowCount, chunks, bytes, false);
    }

    public int rowCount()
    {
        return rowCount;
    }

    public long retainedSizeInBytes()
    {
        return retainedSizeInBytes;
    }

    /**
     * Whether any row was marked; for a caller ordered after the marks like {@link #nextUnmarked}.
     */
    public boolean anyMarked()
    {
        return anyMarked;
    }

    /**
     * Whether any row in {@code [0, rowCount)} is unmarked; caller must be ordered after all marks.
     */
    public boolean anyUnmarked()
    {
        checkNotReleased();
        if (rowCount == 0) {
            return false;
        }
        if (!anyMarked) {
            return true;
        }
        return nextUnmarked(-1) >= 0;
    }

    public void mark(int row)
    {
        long[] chunk = chunks[row >>> ROWS_PER_CHUNK_SHIFT];
        int word = (row & ROWS_PER_CHUNK_MASK) >>> 6;
        long bit = 1L << row;
        if ((chunk[word] & bit) == 0) {
            WORD_HANDLE.getAndBitwiseOrRelease(chunk, word, bit);
            if (!anyMarked) {
                anyMarked = true;
            }
        }
    }

    /**
     * Marks every row in {@code rows[offset .. offset + count)}; high-bit partition tags are ignored.
     */
    public void mark(long[] rows, int offset, int count)
    {
        checkArgument(offset >= 0 && count >= 0 && offset + count <= rows.length, "invalid range [%s, %s) for length %s", offset, offset + count, rows.length);
        long[][] chunks = this.chunks;
        boolean markedAny = false;
        int end = offset + count;
        for (int i = offset; i < end; i++) {
            int row = (int) rows[i];
            long[] chunk = chunks[row >>> ROWS_PER_CHUNK_SHIFT];
            int word = (row & ROWS_PER_CHUNK_MASK) >>> 6;
            long bit = 1L << row;
            if ((chunk[word] & bit) == 0) {
                WORD_HANDLE.getAndBitwiseOrRelease(chunk, word, bit);
                markedAny = true;
            }
        }
        if (markedAny && !anyMarked) {
            anyMarked = true;
        }
    }

    /**
     * Drops every chunk.
     */
    public void release()
    {
        chunks = EMPTY_CHUNKS;
        retainedSizeInBytes = 0;
        anyMarked = false;
    }

    /**
     * First row after {@code previousRow} not marked, or -1; pass -1 to start.
     */
    public int nextUnmarked(int previousRow)
    {
        checkNotReleased();
        int row = previousRow + 1;
        while (row < rowCount) {
            long[] chunk = chunks[row >>> ROWS_PER_CHUNK_SHIFT];
            long unmarked = ~chunk[(row & ROWS_PER_CHUNK_MASK) >>> 6] & (-1L << row);
            if (unmarked != 0) {
                int candidate = (row & ~63) + Long.numberOfTrailingZeros(unmarked);
                if (candidate < rowCount) {
                    return candidate;
                }
                return -1;
            }
            row = (row | 63) + 1;
        }
        return -1;
    }

    /**
     * Writes up to {@code max} unmarked row ids starting at {@code fromRow} (inclusive), ORed with
     * {@code rowTag} (which must occupy only the upper 32 bits), into {@code out[0 .. written)} and
     * returns the count written.
     */
    public int unmarked(int fromRow, long rowTag, long[] out, int max)
    {
        checkNotReleased();
        checkArgument(fromRow >= 0, "fromRow is negative");
        checkArgument((rowTag & 0xFFFF_FFFFL) == 0, "rowTag must occupy only the upper 32 bits: %s", rowTag);
        checkArgument(max >= 0 && max <= out.length, "invalid max %s for output length %s", max, out.length);
        if (max == 0 || fromRow >= rowCount) {
            return 0;
        }
        int written = 0;
        int row = fromRow;
        while (row < rowCount && written < max) {
            long[] chunk = chunks[row >>> ROWS_PER_CHUNK_SHIFT];
            int wordBase = row & ~63;
            long unmarked = ~chunk[(row & ROWS_PER_CHUNK_MASK) >>> 6] & (-1L << row);
            int remainingInTable = rowCount - wordBase;
            if (remainingInTable < Long.SIZE) {
                unmarked &= (1L << remainingInTable) - 1;
            }
            while (unmarked != 0 && written < max) {
                int bit = Long.numberOfTrailingZeros(unmarked);
                out[written++] = rowTag | (wordBase + bit);
                unmarked &= unmarked - 1;
            }
            row = wordBase + Long.SIZE;
        }
        return written;
    }

    private void checkNotReleased()
    {
        checkState(rowCount == 0 || chunks.length > 0, "matched rows already released");
    }

    private static int chunkCountForRows(int rowCount)
    {
        return (int) ((rowCount + (long) ROWS_PER_CHUNK_MASK) >>> ROWS_PER_CHUNK_SHIFT);
    }

    private static int wordsInChunk(int rowCount, int chunkIndex)
    {
        int chunkFirstRow = chunkIndex << ROWS_PER_CHUNK_SHIFT;
        return (int) min(WORDS_PER_CHUNK, ((long) rowCount - chunkFirstRow + 63) >>> 6);
    }
}
