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

import io.trino.memory.context.LocalMemoryContext;
import io.trino.operator.FlatSortKeyLayout.KeyKind;
import io.trino.operator.FlatSortKeyLayout.KeySegment;
import it.unimi.dsi.fastutil.ints.IntArrays;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.operator.FlatSortEntries.CHUNK_ENTRIES;
import static io.trino.operator.FlatSortEntries.CHUNK_MASK;
import static io.trino.operator.FlatSortEntries.KEY_MASK1;
import static io.trino.operator.FlatSortEntries.inOneChunk;
import static io.trino.operator.FlatSortEntries.wordIndex;
import static io.trino.operator.FlatSortKeyLayout.KEY_BITS;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/**
 * Sorts {@link FlatSortEntries} by their 96-bit key segments.
 * <ul>
 * <li>At most {@code smallSortMaxEntries} entries in total are sorted with a comparison sort on
 * {@code (word0, word1)} unsigned, where a radix pass over a few thousand entries costs more than it saves.</li>
 * <li>Otherwise an in-place MSD radix sort (American flag) runs over the key bytes that vary, out-of-place 8-bit
 * LSD sorts buckets of at most {@link #LSD_MAX_ENTRIES} entries in one chunk with at most {@link #LSD_MAX_BYTES}
 * varying bytes left, and insertion sort finishes buckets of at most {@link #INSERTION_SORT_MAX_ENTRIES}
 * entries.</li>
 * </ul>
 * When a bucket's key bytes are exhausted and the segment does not decide ties, the next segment is encoded in
 * place for that bucket only and the bucket is sorted again. Each MSD pass and each extension of a run of ties within
 * a bucket recurses one level, while a bucket whose keys are all equal is extended in a loop at the same level. A
 * bucket that reaches {@link #MAX_RECURSION_DEPTH} levels is sorted by comparing its rows
 * ({@link SegmentEncoder#compareRows}) from the first key of its segment, so the stack stays bounded however long the
 * keys are and however many there are.
 * <p>
 * The MSD permutation and the comparison of rows are not stable, so entries with equal keys in the last segment end
 * in an arbitrary order; like {@code PagesIndex}, the sort does not promise stability.
 * <p>
 * Working memory (MSD bucket arrays, LSD scratch and histograms, the row ids of a comparison of rows) is added to the
 * memory context of the sort before it is allocated, and dropped and removed from it when the sort returns or fails.
 */
final class FlatSortRadixSorter
{
    // at or below this many rows, a comparison sort of the entries beats the radix passes
    static final int SMALL_SORT_MAX_ENTRIES = 4096;
    static final int INSERTION_SORT_MAX_ENTRIES = 32;
    // 256 KiB of entries: one full chunk, and the size of the reused LSD scratch
    static final int LSD_MAX_ENTRIES = CHUNK_ENTRIES;
    static final int LSD_MAX_BYTES = 8;
    // recursion levels before a bucket is handed to the comparison of rows: deep enough that real keys finish in the
    // radix sort, and a few stack frames per level
    static final int MAX_RECURSION_DEPTH = 64;
    private static final int RADIX = 256;
    private static final int KEY_BYTES = KEY_BITS / Byte.SIZE;

    /**
     * Encodes later key segments into the entries, and compares rows where the key segments do not order them.
     */
    interface SegmentEncoder
    {
        /**
         * Replaces the key bits of the entries {@code [from, to)} with {@code segment}, keeping their row ids.
         */
        void encodeSegment(KeySegment segment, int from, int to);

        /**
         * Compares two rows by the sort keys from {@code firstKey} on.
         */
        int compareRows(int firstKey, int leftRow, int rightRow);
    }

    /**
     * The OR and the AND of the keys of the entries added, from which follow the key bytes that vary among them.
     */
    static final class KeyMasks
    {
        private long orMask0;
        private long andMask0 = -1;
        private long orMask1;
        private long andMask1 = -1;

        /**
         * Adds the keys of the entries {@code [from, to)}.
         */
        public void add(FlatSortEntries entries, int from, int to)
        {
            long orMask0 = this.orMask0;
            long andMask0 = this.andMask0;
            long orMask1 = this.orMask1;
            long andMask1 = this.andMask1;
            for (int entry = from; entry < to; entry++) {
                long[] chunk = entries.chunk(entry);
                int index = wordIndex(entry);
                orMask0 |= chunk[index];
                andMask0 &= chunk[index];
                orMask1 |= chunk[index + 1];
                andMask1 &= chunk[index + 1];
            }
            this.orMask0 = orMask0;
            this.andMask0 = andMask0;
            this.orMask1 = orMask1;
            this.andMask1 = andMask1;
        }

        /**
         * Key byte numbers (0 is the most significant byte of {@code word0}, 8 the most significant of
         * {@code word1}) whose bits differ between the entries added.
         */
        public int[] varyingBytes()
        {
            long diff0 = orMask0 ^ andMask0;
            long diff1 = (orMask1 ^ andMask1) & KEY_MASK1;
            int[] bytes = new int[KEY_BYTES];
            int count = 0;
            for (int keyByte = 0; keyByte < 8; keyByte++) {
                if (((diff0 >>> (56 - 8 * keyByte)) & 0xFF) != 0) {
                    bytes[count++] = keyByte;
                }
            }
            for (int keyByte = 8; keyByte < KEY_BYTES; keyByte++) {
                if (((diff1 >>> (120 - 8 * keyByte)) & 0xFF) != 0) {
                    bytes[count++] = keyByte;
                }
            }
            return Arrays.copyOf(bytes, count);
        }
    }

    private final FlatSortEntries entries;
    private final FlatSortKeyLayout layout;
    private final SegmentEncoder encoder;
    private final int smallSortMaxEntries;

    // per recursion depth, the counts, next positions and ends of the buckets of an MSD pass
    private final List<int[]> msdBuckets = new ArrayList<>();
    private long[] lsdScratch;
    private int[] lsdHistograms;
    private int[] comparatorRows;
    private long scratchBytes;
    // the memory context the working memory is charged to, while sorting
    @Nullable
    private LocalMemoryContext scratchMemoryContext;

    FlatSortRadixSorter(FlatSortEntries entries, FlatSortKeyLayout layout, SegmentEncoder encoder, int smallSortMaxEntries)
    {
        this.entries = requireNonNull(entries, "entries is null");
        this.layout = requireNonNull(layout, "layout is null");
        this.encoder = requireNonNull(encoder, "encoder is null");
        checkArgument(smallSortMaxEntries >= 0 && smallSortMaxEntries <= CHUNK_ENTRIES, "smallSortMaxEntries must be in [0, %s]: %s", CHUNK_ENTRIES, smallSortMaxEntries);
        this.smallSortMaxEntries = smallSortMaxEntries;
    }

    /**
     * Sorts all entries, whose keys hold {@code firstSegment}; {@code firstSegmentMasks} holds those keys. The working
     * memory is added to {@code scratchMemoryContext} before it is allocated, which may fail the sort, and is removed
     * again before this returns or throws.
     */
    public void sort(KeySegment firstSegment, KeyMasks firstSegmentMasks, LocalMemoryContext scratchMemoryContext)
    {
        this.scratchMemoryContext = requireNonNull(scratchMemoryContext, "scratchMemoryContext is null");
        try {
            sortEntries(firstSegment, firstSegmentMasks);
        }
        finally {
            releaseScratch();
        }
    }

    /**
     * An upper bound on the working memory a sort of all entries adds to its memory context: when the radix sort runs,
     * an MSD bucket array per recursion level and the LSD scratch and histograms, and when the sort may compare rows,
     * the row ids of every entry.
     */
    public long maxScratchBytes()
    {
        int count = entries.size();
        Optional<KeySegment> firstSegment = layout.firstSegment();
        if (count < 2 || firstSegment.isEmpty()) {
            return 0;
        }
        long bytes = 0;
        if (firstSegment.get().kind() != KeyKind.COMPARATOR && count > smallSortMaxEntries) {
            bytes += MAX_RECURSION_DEPTH * sizeOfIntArray(3 * RADIX) + sizeOfLongArray(2 * min(LSD_MAX_ENTRIES, count)) + sizeOfIntArray(LSD_MAX_BYTES * RADIX);
        }
        if (mayCompareRows(firstSegment.get())) {
            bytes += sizeOfIntArray(count);
        }
        return bytes;
    }

    /**
     * Whether a sort whose first segment is {@code firstSegment} may compare rows: a key without an exact prefix is
     * compared, and so is a bucket that reaches {@link #MAX_RECURSION_DEPTH}, which the segments of a long string key
     * can reach, and prefix segments can when there are enough of them.
     */
    private boolean mayCompareRows(KeySegment firstSegment)
    {
        // a prefix segment takes a recursion level per key byte, and one more to extend its ties
        int maxDepth = 0;
        KeySegment segment = firstSegment;
        while (segment.kind() == KeyKind.PREFIX && !segment.nextComparator()) {
            maxDepth += KEY_BYTES + 1;
            if (maxDepth >= MAX_RECURSION_DEPTH) {
                return true;
            }
            if (segment.last()) {
                return false;
            }
            segment = layout.startSegments().get(segment.nextKey());
        }
        return true;
    }

    private void sortEntries(KeySegment firstSegment, KeyMasks firstSegmentMasks)
    {
        int count = entries.size();
        if (count < 2) {
            return;
        }
        if (firstSegment.kind() == KeyKind.COMPARATOR) {
            comparatorSort(0, count, firstSegment.startKey());
            return;
        }
        if (count <= smallSortMaxEntries) {
            smallSort(0, count, firstSegment, 0);
            return;
        }
        sortBucket(0, count, firstSegment, firstSegmentMasks.varyingBytes(), 0, 0);
    }

    /**
     * Drops the working memory of the sort and removes it from the memory context.
     */
    private void releaseScratch()
    {
        msdBuckets.clear();
        lsdScratch = null;
        lsdHistograms = null;
        comparatorRows = null;
        releaseScratchBytes(scratchBytes);
        scratchMemoryContext = null;
    }

    /**
     * Comparison sort of {@code [from, to)}, which lies in the first chunk, then extension of every run of equal keys
     * with the next segment.
     */
    private void smallSort(int from, int to, KeySegment segment, int depth)
    {
        long[] chunk = entries.chunk(from);
        sortPairs(chunk, wordIndex(from), wordIndex(to - 1) + 2);
        if (segment.last()) {
            return;
        }
        int runStart = from;
        for (int entry = from + 1; entry <= to; entry++) {
            if (entry < to && sameKey(chunk, wordIndex(runStart), wordIndex(entry))) {
                continue;
            }
            if (entry - runStart > 1) {
                KeySegment next = layout.next(segment, chunk[wordIndex(runStart) + 1]);
                if (next != null) {
                    if (next.kind() == KeyKind.COMPARATOR || depth >= MAX_RECURSION_DEPTH) {
                        comparatorSort(runStart, entry, next.startKey());
                    }
                    else {
                        encoder.encodeSegment(next, runStart, entry);
                        smallSort(runStart, entry, next, depth + 1);
                    }
                }
            }
            runStart = entry;
        }
    }

    private static boolean sameKey(long[] chunk, int leftIndex, int rightIndex)
    {
        return chunk[leftIndex] == chunk[rightIndex] && (chunk[leftIndex + 1] & KEY_MASK1) == (chunk[rightIndex + 1] & KEY_MASK1);
    }

    /**
     * Sorts the entries {@code chunk[fromIndex, toIndex)} (two longs each) by {@code (word0, word1)} unsigned. Entries
     * are distinct because {@code word1} ends with the row id, so a quicksort partition needs no equal-key handling.
     */
    private static void sortPairs(long[] chunk, int fromIndex, int toIndex)
    {
        while (toIndex - fromIndex > 2 * INSERTION_SORT_MAX_ENTRIES) {
            int middle = fromIndex + (((toIndex - fromIndex) >>> 2) << 1);
            int last = toIndex - 2;
            // median of three as the pivot
            int pivot = middle;
            if (lessThan(chunk, fromIndex, middle)) {
                if (!lessThan(chunk, middle, last)) {
                    pivot = lessThan(chunk, fromIndex, last) ? last : fromIndex;
                }
            }
            else if (!lessThan(chunk, last, middle)) {
                pivot = lessThan(chunk, fromIndex, last) ? fromIndex : last;
            }
            long pivot0 = chunk[pivot];
            long pivot1 = chunk[pivot + 1];
            int left = fromIndex;
            int right = last;
            while (left <= right) {
                while (lessThan(chunk[left], chunk[left + 1], pivot0, pivot1)) {
                    left += 2;
                }
                while (lessThan(pivot0, pivot1, chunk[right], chunk[right + 1])) {
                    right -= 2;
                }
                if (left <= right) {
                    long swap0 = chunk[left];
                    long swap1 = chunk[left + 1];
                    chunk[left] = chunk[right];
                    chunk[left + 1] = chunk[right + 1];
                    chunk[right] = swap0;
                    chunk[right + 1] = swap1;
                    left += 2;
                    right -= 2;
                }
            }
            // recurse into the smaller side, loop on the larger
            if (right + 2 - fromIndex < toIndex - left) {
                sortPairs(chunk, fromIndex, right + 2);
                fromIndex = left;
            }
            else {
                sortPairs(chunk, left, toIndex);
                toIndex = right + 2;
            }
        }
        insertionSortPairs(chunk, fromIndex, toIndex);
    }

    private static void insertionSortPairs(long[] chunk, int fromIndex, int toIndex)
    {
        for (int index = fromIndex + 2; index < toIndex; index += 2) {
            long word0 = chunk[index];
            long word1 = chunk[index + 1];
            int position = index - 2;
            while (position >= fromIndex && lessThan(word0, word1, chunk[position], chunk[position + 1])) {
                chunk[position + 2] = chunk[position];
                chunk[position + 3] = chunk[position + 1];
                position -= 2;
            }
            chunk[position + 2] = word0;
            chunk[position + 3] = word1;
        }
    }

    private static boolean lessThan(long[] chunk, int leftIndex, int rightIndex)
    {
        return lessThan(chunk[leftIndex], chunk[leftIndex + 1], chunk[rightIndex], chunk[rightIndex + 1]);
    }

    private static boolean lessThan(long left0, long left1, long right0, long right1)
    {
        if (left0 != right0) {
            return Long.compareUnsigned(left0, right0) < 0;
        }
        return Long.compareUnsigned(left1, right1) < 0;
    }

    /**
     * Sorts the bucket {@code [from, to)}, whose keys hold {@code segment}, from key byte {@code bytes[byteIndex]} on;
     * {@code bytes} are the key bytes that vary in the bucket, or null until a sort that needs them finds them.
     */
    private void sortBucket(int from, int to, KeySegment segment, int[] bytes, int byteIndex, int depth)
    {
        while (true) {
            int count = to - from;
            if (count < 2) {
                return;
            }
            if (depth >= MAX_RECURSION_DEPTH) {
                comparatorSort(from, to, segment.startKey());
                return;
            }
            if (count <= INSERTION_SORT_MAX_ENTRIES) {
                insertionSort(from, to);
                resolveTies(from, to, segment, depth);
                return;
            }
            if (bytes == null) {
                KeyMasks masks = new KeyMasks();
                masks.add(entries, from, to);
                bytes = masks.varyingBytes();
            }
            if (byteIndex == bytes.length) {
                // every key in the bucket is equal in this segment
                KeySegment next = layout.next(segment, entries.chunk(from)[wordIndex(from) + 1]);
                if (next == null) {
                    return;
                }
                if (next.kind() == KeyKind.COMPARATOR) {
                    comparatorSort(from, to, next.startKey());
                    return;
                }
                segment = next;
                encoder.encodeSegment(segment, from, to);
                bytes = null;
                byteIndex = 0;
                continue;
            }
            if (count <= LSD_MAX_ENTRIES && bytes.length - byteIndex <= LSD_MAX_BYTES && inOneChunk(from, to)) {
                lsdSort(from, to, bytes, byteIndex);
                resolveTies(from, to, segment, depth);
                return;
            }

            int[] buckets = msdBuckets(depth);
            int keyByte = bytes[byteIndex];
            countDigits(from, to, keyByte, buckets);
            long[] firstChunk = entries.chunk(from);
            int firstIndex = wordIndex(from);
            if (buckets[digit(firstChunk[firstIndex], firstChunk[firstIndex + 1], keyByte)] == count) {
                // the byte is constant within this bucket
                byteIndex++;
                continue;
            }
            permute(from, keyByte, buckets);
            int start = from;
            for (int digit = 0; digit < RADIX; digit++) {
                int size = buckets[digit];
                if (size > 1) {
                    sortBucket(start, start + size, segment, bytes, byteIndex + 1, depth + 1);
                }
                start += size;
            }
            return;
        }
    }

    /**
     * Extends every run of equal keys in the sorted range {@code [from, to)} with the next segment.
     */
    private void resolveTies(int from, int to, KeySegment segment, int depth)
    {
        if (segment.last()) {
            return;
        }
        int runStart = from;
        long[] runChunk = entries.chunk(runStart);
        int runIndex = wordIndex(runStart);
        long runWord0 = runChunk[runIndex];
        long runKey1 = runChunk[runIndex + 1] & KEY_MASK1;
        for (int entry = from + 1; entry <= to; entry++) {
            long word0 = 0;
            long key1 = 0;
            boolean equal = false;
            if (entry < to) {
                long[] chunk = entries.chunk(entry);
                int index = wordIndex(entry);
                word0 = chunk[index];
                key1 = chunk[index + 1] & KEY_MASK1;
                equal = word0 == runWord0 && key1 == runKey1;
            }
            if (equal) {
                continue;
            }
            if (entry - runStart > 1) {
                extendRun(runStart, entry, segment, depth);
            }
            runStart = entry;
            runWord0 = word0;
            runKey1 = key1;
        }
    }

    private void extendRun(int from, int to, KeySegment segment, int depth)
    {
        KeySegment next = layout.next(segment, entries.chunk(from)[wordIndex(from) + 1]);
        if (next == null) {
            return;
        }
        if (next.kind() == KeyKind.COMPARATOR) {
            comparatorSort(from, to, next.startKey());
            return;
        }
        encoder.encodeSegment(next, from, to);
        sortBucket(from, to, next, null, 0, depth + 1);
    }

    private static int digit(long word0, long word1, int keyByte)
    {
        if (keyByte < 8) {
            return (int) (word0 >>> (56 - 8 * keyByte)) & 0xFF;
        }
        return (int) (word1 >>> (120 - 8 * keyByte)) & 0xFF;
    }

    private int[] msdBuckets(int depth)
    {
        while (msdBuckets.size() <= depth) {
            reserveScratch(sizeOfIntArray(3 * RADIX));
            msdBuckets.add(new int[3 * RADIX]);
        }
        return msdBuckets.get(depth);
    }

    private void countDigits(int from, int to, int keyByte, int[] buckets)
    {
        Arrays.fill(buckets, 0, RADIX, 0);
        boolean high = keyByte < 8;
        int wordOffset = high ? 0 : 1;
        int shift = high ? 56 - 8 * keyByte : 120 - 8 * keyByte;
        int entry = from;
        while (entry < to) {
            long[] chunk = entries.chunk(entry);
            int spanEnd = min(to, (entry | CHUNK_MASK) + 1);
            int end = wordIndex(spanEnd - 1) + 2;
            for (int index = wordIndex(entry) + wordOffset; index < end; index += 2) {
                buckets[(int) (chunk[index] >>> shift) & 0xFF]++;
            }
            entry = spanEnd;
        }
    }

    /**
     * American flag permutation: moves every entry of the bucket starting at {@code from} into its digit's bucket in
     * place. {@code buckets[0, 256)} holds the counts and is left unchanged.
     */
    private void permute(int from, int keyByte, int[] buckets)
    {
        int nextOffset = RADIX;
        int endOffset = 2 * RADIX;
        int start = from;
        for (int digit = 0; digit < RADIX; digit++) {
            buckets[nextOffset + digit] = start;
            start += buckets[digit];
            buckets[endOffset + digit] = start;
        }
        for (int digit = 0; digit < RADIX; digit++) {
            while (buckets[nextOffset + digit] < buckets[endOffset + digit]) {
                int entry = buckets[nextOffset + digit];
                long[] chunk = entries.chunk(entry);
                int index = wordIndex(entry);
                long word0 = chunk[index];
                long word1 = chunk[index + 1];
                int entryDigit = digit(word0, word1, keyByte);
                while (entryDigit != digit) {
                    int target = buckets[nextOffset + entryDigit]++;
                    long[] targetChunk = entries.chunk(target);
                    int targetIndex = wordIndex(target);
                    long displaced0 = targetChunk[targetIndex];
                    long displaced1 = targetChunk[targetIndex + 1];
                    targetChunk[targetIndex] = word0;
                    targetChunk[targetIndex + 1] = word1;
                    word0 = displaced0;
                    word1 = displaced1;
                    entryDigit = digit(word0, word1, keyByte);
                }
                chunk[index] = word0;
                chunk[index + 1] = word1;
                buckets[nextOffset + digit]++;
            }
        }
    }

    /**
     * Sorts {@code [from, to)}, which lies in one chunk, by the key bytes from {@code byteIndex} on, least
     * significant first, ping-ponging between the chunk and the scratch array. Bytes that are constant within the
     * range are skipped.
     */
    private void lsdSort(int from, int to, int[] bytes, int byteIndex)
    {
        int count = to - from;
        long[] chunk = entries.chunk(from);
        int base = wordIndex(from);
        int byteCount = bytes.length - byteIndex;
        if (lsdScratch == null) {
            // every range sorted here holds at most this many entries
            int scratchEntries = min(LSD_MAX_ENTRIES, entries.size());
            reserveScratch(sizeOfLongArray(2 * scratchEntries));
            lsdScratch = new long[2 * scratchEntries];
        }
        if (lsdHistograms == null) {
            reserveScratch(sizeOfIntArray(LSD_MAX_BYTES * RADIX));
            lsdHistograms = new int[LSD_MAX_BYTES * RADIX];
        }
        int[] histograms = lsdHistograms;
        Arrays.fill(histograms, 0, byteCount * RADIX, 0);
        for (int i = 0; i < count; i++) {
            long word0 = chunk[base + 2 * i];
            long word1 = chunk[base + 2 * i + 1];
            for (int pass = 0; pass < byteCount; pass++) {
                histograms[pass * RADIX + digit(word0, word1, bytes[byteIndex + pass])]++;
            }
        }

        long[] source = chunk;
        int sourceBase = base;
        long[] target = lsdScratch;
        int targetBase = 0;
        for (int pass = byteCount - 1; pass >= 0; pass--) {
            int keyByte = bytes[byteIndex + pass];
            int histogram = pass * RADIX;
            if (histograms[histogram + digit(source[sourceBase], source[sourceBase + 1], keyByte)] == count) {
                continue;
            }
            int sum = 0;
            for (int digit = 0; digit < RADIX; digit++) {
                int digitCount = histograms[histogram + digit];
                histograms[histogram + digit] = sum;
                sum += digitCount;
            }
            for (int i = 0; i < count; i++) {
                long word0 = source[sourceBase + 2 * i];
                long word1 = source[sourceBase + 2 * i + 1];
                int position = histograms[histogram + digit(word0, word1, keyByte)]++;
                target[targetBase + 2 * position] = word0;
                target[targetBase + 2 * position + 1] = word1;
            }
            long[] swap = source;
            source = target;
            target = swap;
            int swapBase = sourceBase;
            sourceBase = targetBase;
            targetBase = swapBase;
        }
        if (source != chunk) {
            System.arraycopy(source, sourceBase, chunk, base, 2 * count);
        }
    }

    private void insertionSort(int from, int to)
    {
        for (int entry = from + 1; entry < to; entry++) {
            long[] chunk = entries.chunk(entry);
            int index = wordIndex(entry);
            long word0 = chunk[index];
            long word1 = chunk[index + 1];
            int position = entry - 1;
            while (position >= from) {
                long[] previousChunk = entries.chunk(position);
                int previousIndex = wordIndex(position);
                long previous0 = previousChunk[previousIndex];
                long previous1 = previousChunk[previousIndex + 1];
                if (!lessThan(word0, word1, previous0, previous1)) {
                    break;
                }
                long[] nextChunk = entries.chunk(position + 1);
                int nextIndex = wordIndex(position + 1);
                nextChunk[nextIndex] = previous0;
                nextChunk[nextIndex + 1] = previous1;
                position--;
            }
            long[] targetChunk = entries.chunk(position + 1);
            int targetIndex = wordIndex(position + 1);
            targetChunk[targetIndex] = word0;
            targetChunk[targetIndex + 1] = word1;
        }
    }

    /**
     * Sorts {@code [from, to)} by comparing rows from sort key {@code firstKey} on, with a quicksort of their row ids.
     * Only the row ids of the entries are read after the sort, so the sorted row ids are written to {@code word1}
     * without key bits, and {@code word0} is left stale.
     */
    private void comparatorSort(int from, int to, int firstKey)
    {
        int count = to - from;
        int[] rows = comparatorRows(count);
        for (int i = 0; i < count; i++) {
            rows[i] = entries.rowIdOf(from + i);
        }
        IntArrays.quickSort(rows, 0, count, (left, right) -> encoder.compareRows(firstKey, left, right));
        for (int i = 0; i < count; i++) {
            int entry = from + i;
            entries.chunk(entry)[wordIndex(entry) + 1] = rows[i];
        }
    }

    /**
     * The row id array of a comparison of rows, with room for {@code count} rows; it is reused by every comparison of
     * the sort and grows by at least doubling, to at most a row id per entry.
     */
    private int[] comparatorRows(int count)
    {
        if (comparatorRows == null || comparatorRows.length < count) {
            int length = count;
            if (comparatorRows != null) {
                length = max(count, min(entries.size(), 2 * comparatorRows.length));
                // every comparison fills in its row ids, so the old array is dropped before the new one is added, and
                // the row ids never take more than maxScratchBytes allows for
                releaseScratchBytes(sizeOfIntArray(comparatorRows.length));
                comparatorRows = null;
            }
            reserveScratch(sizeOfIntArray(length));
            comparatorRows = new int[length];
        }
        return comparatorRows;
    }

    private void reserveScratch(long bytes)
    {
        scratchMemoryContext.addBytes(bytes);
        scratchBytes += bytes;
    }

    private void releaseScratchBytes(long bytes)
    {
        if (bytes > 0) {
            scratchBytes -= bytes;
            scratchMemoryContext.addBytes(-bytes);
        }
    }
}
