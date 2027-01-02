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
package io.trino.execution.v2;

import com.google.common.collect.ImmutableList;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.IntStream;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Comparator.comparingInt;

/// The rows one driver at a time scatters into partitions by the top bits of their hash.
///
/// Each partition has one open line of [#LINE_WORDS] words in a buffer that fits in the L2
/// cache. A full line moves to the end of a log, so the scatter writes memory in one sequential
/// stream however many partitions there are. The log is sorted by partition only by reference,
/// once all rows are in.
///
/// A row is the rest of its hash after the partition, and then the other fields of a [RadixBatch]
/// row, packed into as few words as their values need. The widths come from the values seen so
/// far. When a value does not fit, the open lines move to the log as they are and later lines use
/// a wider [Format].
final class RadixRows
{
    static final int MAX_PARTITION_BITS = 15;
    private static final int LINE_SHIFT = 5;
    private static final int LINE_WORDS = 1 << LINE_SHIFT;

    // Slightly less than a power of two, so that a slab with its array header does not spill into another G1 region
    private static final int SLAB_LINE_BITS = 17;
    private static final int MAX_SLAB_LINES = (1 << SLAB_LINE_BITS) - 1;
    private static final int MIN_SLAB_LINES = (1 << 12) - 1;
    private static final int SLAB_GROWTH = 2;
    private static final long LOW_HALF = 0xFFFF_FFFFL;
    private static final int MAX_FORMATS = 255;

    /// How the fields of a row pack into words. The fields are the key words after the first, or
    /// each half of one that two keys share, the nulls word, and the state columns.
    ///
    /// @param words the words of a row, including the one with the hash
    /// @param hashBits the bits of the hash, which are the highest of the first word
    /// @param widths the bits of each field, or 0 for a field that is 0 in every row
    /// @param places the word of each field that has bits
    /// @param shifts the lowest bit in that word of each field that has bits
    private record Format(int words, int hashBits, int[] widths, int[] places, int[] shifts)
    {
        private static Format create(int hashBits, int[] widths)
        {
            List<Integer> fields = IntStream.range(0, widths.length)
                    .filter(field -> widths[field] > 0)
                    .boxed()
                    .sorted(comparingInt((Integer field) -> widths[field]).reversed())
                    .collect(toImmutableList());
            int[] places = new int[widths.length];
            int[] shifts = new int[widths.length];
            int[] used = new int[widths.length + 1];
            int words = 1;
            for (int field : fields) {
                int word = 0;
                while (used[word] + widths[field] > (word == 0 ? Long.SIZE - hashBits : Long.SIZE)) {
                    word++;
                }
                places[field] = word;
                shifts[field] = used[word];
                used[word] += widths[field];
                words = max(words, word + 1);
            }
            checkArgument(words <= LINE_WORDS, "Row of %s words does not fit in a line", words);
            return new Format(words, hashBits, widths, places, shifts);
        }
    }

    private final int partitionBits;
    private int maxSlabLines;
    // The key fields in the order of their words, of which those that are half a word start at the bit in keyShifts
    private final int keyFields;
    private final int[] keyWords;
    private final int[] keyShifts;
    private final boolean[] keyHalves;
    private final int fieldCount;

    private final List<Format> formats = new ArrayList<>();
    private Format format;
    // Bits the hash and the fields of the batch being appended need
    private int requiredHashBits;
    private final int[] requiredWidths;
    // What later batches need, see expect
    private int expectedHashBits;
    private final int[] expectedWidths;

    // The open line of each partition and the number of its words in use
    private long[] lines;
    private int[] used;

    private final List<long[]> slabs = new ArrayList<>();
    // For each line of a slab, its partition in the low 16 bits, then its rows in 8 bits, then its format in 8 bits
    private final List<int[]> slabLines = new ArrayList<>();
    // The lines in use of each slab but the last
    private final List<Integer> closedSlabLines = new ArrayList<>();
    private long[] slab;
    private int[] slabLine;
    private int nextLine;
    private int slabCapacity;

    // Each word of the rows of a batch, which is an array of the batch or one that this packs
    private final long[][] payload;
    private final long[][] packed;

    // The lines by partition, once sealed. A reference is a slab and a line in it, then the rows and format of the line.
    private long[] sortedLines;
    private int[] partitionStarts;
    private int[] partitionRows;

    private boolean hasNulls;
    private long rowCount;

    /// @param expectedBytes about as many bytes of rows as this is for. More fit, in more slabs.
    RadixRows(RadixAggregationLayout layout, int partitionBits, long expectedBytes)
    {
        checkArgument(partitionBits > 0 && partitionBits <= MAX_PARTITION_BITS, "Invalid partitionBits %s", partitionBits);
        this.partitionBits = partitionBits;
        // The last slab is half empty on average, so a slab takes at most an eighth of the bytes
        maxSlabLines = clamp(expectedBytes / 8 / (LINE_WORDS * Long.BYTES) - 1, MIN_SLAB_LINES, MAX_SLAB_LINES);
        int[] fields = IntStream.range(1, layout.keyWords())
                .flatMap(word -> layout.isShared(word) ? IntStream.of(word, word) : IntStream.of(word))
                .toArray();
        keyFields = fields.length;
        keyWords = new int[keyFields];
        keyShifts = new int[keyFields];
        keyHalves = new boolean[keyFields];
        for (int field = 0; field < keyFields; field++) {
            keyWords[field] = fields[field] - 1;
            keyHalves[field] = layout.isShared(fields[field]);
            keyShifts[field] = field > 0 && fields[field] == fields[field - 1] ? Integer.SIZE : 0;
        }
        fieldCount = keyFields + 1 + layout.stateColumns();
        requiredWidths = new int[fieldCount];
        expectedWidths = new int[fieldCount];
        payload = new long[fieldCount + 1][];
        packed = new long[fieldCount + 1][];
    }

    private int partitionCount()
    {
        return 1 << partitionBits;
    }

    boolean isEmpty()
    {
        return format == null;
    }

    boolean hasNulls()
    {
        return hasNulls;
    }

    /// The rows added so far, without those of dropped partitions
    long rowCount()
    {
        return rowCount;
    }

    /// Takes as little memory as possible for the last few rows
    void useSmallSlabs()
    {
        maxSlabLines = MIN_SLAB_LINES;
    }

    /// Makes the next format wide enough for the batch too, so that the rows of several batches change it only once
    void expect(RadixBatch batch)
    {
        measure(batch);
        expectedHashBits = requiredHashBits;
        System.arraycopy(requiredWidths, 0, expectedWidths, 0, fieldCount);
    }

    /// The most bytes that [#append] allocates for this many more rows with small slabs, once it [expects][#expect] them
    long maxAppendBytes(long rows)
    {
        int rowWords = min(LINE_WORDS, 1 + fieldCount);
        // A slab can have too little room left for one more batch
        long slabs = rows / (LINE_WORDS / rowWords) / (MIN_SLAB_LINES - RadixBatch.CAPACITY) + 1;
        // One change of the format moves all open lines
        return openLinesBytes() + slabs * slabBytes(MIN_SLAB_LINES) + slabBytes(partitionCount() + RadixBatch.CAPACITY);
    }

    // The bytes that the first batch allocates whatever its rows, and that sealing adds for each partition
    private long openLinesBytes()
    {
        if (lines != null) {
            return 0;
        }
        // One number for the words in use, and three to sort the lines
        return sizeOfLongArray(partitionCount() << LINE_SHIFT) +
                4 * sizeOfIntArray(partitionCount() + 1) +
                packed.length * sizeOfLongArray(RadixBatch.CAPACITY);
    }

    /// The bytes [#append] allocates for the batch, which the caller accounts for first
    long prepareAppend(RadixBatch batch)
    {
        measure(batch);
        long bytes = openLinesBytes();
        int newLines = linesNeeded(batch);
        if (nextLine + newLines > slabCapacity) {
            bytes += slabBytes(nextSlabCapacity(newLines));
        }
        return bytes;
    }

    /// Adds the rows of the batch that [#prepareAppend] saw last
    void append(RadixBatch batch)
    {
        if (lines == null) {
            lines = new long[partitionCount() << LINE_SHIFT];
            used = new int[partitionCount()];
        }
        int newLines = linesNeeded(batch);
        if (nextLine + newLines > slabCapacity) {
            addSlab(nextSlabCapacity(newLines));
        }
        if (format == null || !fits()) {
            changeFormat();
        }
        hasNulls |= batch.hasNulls;
        rowCount += batch.count;
        pack(batch);
        switch (format.words()) {
            case 1 -> scatter(batch.hashes, payload[0], batch.count);
            case 2 -> scatter(batch.hashes, payload[0], payload[1], batch.count);
            case 3 -> scatter(batch.hashes, payload[0], payload[1], payload[2], batch.count);
            default -> scatter(batch.hashes, payload, format.words(), batch.count);
        }
    }

    // The most lines the batch can complete, and every open line if the format changes
    private int linesNeeded(RadixBatch batch)
    {
        if (format == null || fits()) {
            return batch.count;
        }
        return batch.count + partitionCount();
    }

    private int nextSlabCapacity(int newLines)
    {
        int capacity = slab == null ? MIN_SLAB_LINES : (int) min((long) slabCapacity * SLAB_GROWTH, maxSlabLines);
        return max(capacity, newLines);
    }

    private static long slabBytes(int lines)
    {
        // Sealing adds a reference for each line
        return sizeOfLongArray(lines << LINE_SHIFT) + sizeOfIntArray(lines) + (long) lines * Long.BYTES;
    }

    private void addSlab(int capacity)
    {
        if (slab != null) {
            closedSlabLines.add(nextLine);
        }
        slab = new long[capacity << LINE_SHIFT];
        slabLine = new int[capacity];
        slabs.add(slab);
        slabLines.add(slabLine);
        slabCapacity = capacity;
        nextLine = 0;
    }

    private int usedLines(int slabIndex)
    {
        return slabIndex == slabs.size() - 1 ? nextLine : closedSlabLines.get(slabIndex);
    }

    // Finds the bits each field of the batch needs
    private void measure(RadixBatch batch)
    {
        requiredHashBits = Long.SIZE - partitionBits - (haveSpareBits(batch.hashes, batch.count) ? RadixAggregationLayout.SPARE_HASH_BITS : 0);
        for (int field = 0; field < keyFields; field++) {
            long[] words = batch.keyWords[keyWords[field]];
            requiredWidths[field] = keyHalves[field] ? halfBits(words, keyShifts[field], batch.count) : bits(words, batch.count);
        }
        requiredWidths[keyFields] = batch.hasNulls ? bits(batch.nulls, batch.count) : 0;
        for (int column = 0; column < batch.columns.length; column++) {
            requiredWidths[keyFields + 1 + column] = bits(batch.columns[column], batch.count);
        }
        requiredHashBits = max(requiredHashBits, expectedHashBits);
        for (int field = 0; field < fieldCount; field++) {
            requiredWidths[field] = max(requiredWidths[field], expectedWidths[field]);
        }
    }

    private static boolean haveSpareBits(long[] hashes, int count)
    {
        long any = 0;
        for (int i = 0; i < count; i++) {
            any |= hashes[i];
        }
        return Long.numberOfTrailingZeros(any) >= RadixAggregationLayout.SPARE_HASH_BITS;
    }

    // The width of a signed field that can hold every value, or 0 if all are 0
    private static int bits(long[] values, int count)
    {
        long magnitude = 0;
        long any = 0;
        for (int i = 0; i < count; i++) {
            long value = values[i];
            magnitude |= value ^ (value >> 63);
            any |= value;
        }
        return any == 0 ? 0 : Long.SIZE + 1 - Long.numberOfLeadingZeros(magnitude);
    }

    // The same for one half of each word
    private static int halfBits(long[] words, int shift, int count)
    {
        int magnitude = 0;
        int any = 0;
        for (int i = 0; i < count; i++) {
            int value = (int) (words[i] >>> shift);
            magnitude |= value ^ (value >> 31);
            any |= value;
        }
        return any == 0 ? 0 : Integer.SIZE + 1 - Integer.numberOfLeadingZeros(magnitude);
    }

    // Whether the batch that was measured last fits into the current format
    private boolean fits()
    {
        if (requiredHashBits > format.hashBits()) {
            return false;
        }
        for (int field = 0; field < fieldCount; field++) {
            if (requiredWidths[field] > format.widths()[field]) {
                return false;
            }
        }
        return true;
    }

    private void changeFormat()
    {
        int[] widths = new int[fieldCount];
        for (int field = 0; field < fieldCount; field++) {
            int width = format == null ? 0 : format.widths()[field];
            widths[field] = requiredWidths[field] > width ? roundWidth(requiredWidths[field]) : width;
        }
        int hashBits = format == null ? requiredHashBits : max(format.hashBits(), requiredHashBits);
        if (formats.size() == MAX_FORMATS - 1) {
            // The last format fits any row
            hashBits = Long.SIZE - partitionBits;
            for (int field = 0; field < fieldCount; field++) {
                widths[field] = field < keyFields && keyHalves[field] ? Integer.SIZE : Long.SIZE;
            }
        }
        closeLines();
        format = Format.create(hashBits, widths);
        formats.add(format);
    }

    // Some room to grow, so the format settles soon
    private static int roundWidth(int width)
    {
        int rounded = (width + 3) & ~3;
        return rounded > 56 ? Long.SIZE : rounded;
    }

    private void closeLines()
    {
        if (format == null) {
            return;
        }
        for (int partition = 0; partition < used.length; partition++) {
            if (used[partition] > 0) {
                closeLine(partition, used[partition]);
                used[partition] = 0;
            }
        }
    }

    private void closeLine(int partition, int words)
    {
        System.arraycopy(lines, partition << LINE_SHIFT, slab, nextLine << LINE_SHIFT, words);
        slabLine[nextLine] = partition | ((words / format.words()) << 16) | ((formats.size() - 1) << 24);
        nextLine++;
    }

    // Sets payload[word] to the words of the rows
    private void pack(RadixBatch batch)
    {
        for (int word = 1; word < format.words(); word++) {
            payload[word] = null;
        }
        if (packed[0] == null) {
            packed[0] = new long[RadixBatch.CAPACITY];
        }
        payload[0] = packed[0];
        packHashes(batch.hashes, partitionBits, packed[0], batch.count);
        for (int field = 0; field < fieldCount; field++) {
            if (format.widths()[field] > 0) {
                pack(batch, field);
            }
        }
    }

    private void pack(RadixBatch batch, int field)
    {
        long[] values;
        int from = 0;
        if (field < keyFields) {
            values = batch.keyWords[keyWords[field]];
            from = keyShifts[field];
        }
        else if (field == keyFields) {
            values = batch.nulls;
            if (!batch.hasNulls) {
                Arrays.fill(values, 0, batch.count, 0);
            }
        }
        else {
            values = batch.columns[field - keyFields - 1];
        }
        int word = format.places()[field];
        int width = format.widths()[field];
        int shift = format.shifts()[field];
        if (width == Long.SIZE) {
            payload[word] = values;
            return;
        }
        long mask = -1L >>> (Long.SIZE - width);
        if (packed[word] == null) {
            packed[word] = new long[RadixBatch.CAPACITY];
        }
        if (payload[word] == null) {
            payload[word] = packed[word];
            packFirst(values, from, mask, shift, packed[word], batch.count);
        }
        else {
            packNext(values, from, mask, shift, packed[word], batch.count);
        }
    }

    private static void packHashes(long[] hashes, int partitionBits, long[] target, int count)
    {
        for (int i = 0; i < count; i++) {
            target[i] = hashes[i] << partitionBits;
        }
    }

    private static void packFirst(long[] values, int from, long mask, int shift, long[] target, int count)
    {
        for (int i = 0; i < count; i++) {
            target[i] = ((values[i] >>> from) & mask) << shift;
        }
    }

    private static void packNext(long[] values, int from, long mask, int shift, long[] target, int count)
    {
        for (int i = 0; i < count; i++) {
            target[i] |= ((values[i] >>> from) & mask) << shift;
        }
    }

    private void scatter(long[] hashes, long[] first, int count)
    {
        long[] lines = this.lines;
        int[] used = this.used;
        int partitionShift = Long.SIZE - partitionBits;
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            int partition = (int) (hash >>> partitionShift);
            int next = used[partition];
            lines[(partition << LINE_SHIFT) + next] = first[i];
            next++;
            if (next == LINE_WORDS) {
                closeLine(partition, next);
                next = 0;
            }
            used[partition] = next;
        }
    }

    private void scatter(long[] hashes, long[] first, long[] second, int count)
    {
        long[] lines = this.lines;
        int[] used = this.used;
        int partitionShift = Long.SIZE - partitionBits;
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            int partition = (int) (hash >>> partitionShift);
            int next = used[partition];
            int at = (partition << LINE_SHIFT) + next;
            lines[at] = first[i];
            lines[at + 1] = second[i];
            next += 2;
            if (next == LINE_WORDS) {
                closeLine(partition, next);
                next = 0;
            }
            used[partition] = next;
        }
    }

    private void scatter(long[] hashes, long[] first, long[] second, long[] third, int count)
    {
        long[] lines = this.lines;
        int[] used = this.used;
        int partitionShift = Long.SIZE - partitionBits;
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            int partition = (int) (hash >>> partitionShift);
            int next = used[partition];
            int at = (partition << LINE_SHIFT) + next;
            lines[at] = first[i];
            lines[at + 1] = second[i];
            lines[at + 2] = third[i];
            next += 3;
            if (next > LINE_WORDS - 3) {
                closeLine(partition, next);
                next = 0;
            }
            used[partition] = next;
        }
    }

    private void scatter(long[] hashes, long[][] payload, int words, int count)
    {
        long[] lines = this.lines;
        int[] used = this.used;
        int partitionShift = Long.SIZE - partitionBits;
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            int partition = (int) (hash >>> partitionShift);
            int next = used[partition];
            int at = (partition << LINE_SHIFT) + next;
            for (int word = 0; word < words; word++) {
                lines[at + word] = payload[word][i];
            }
            next += words;
            if (next > LINE_WORDS - words) {
                closeLine(partition, next);
                next = 0;
            }
            used[partition] = next;
        }
    }

    /// Sorts the lines by partition. No row can be added afterwards.
    void seal()
    {
        checkState(partitionStarts == null, "Rows are already sealed");
        Arrays.fill(payload, null);
        Arrays.fill(packed, null);
        slab = null;
        slabLine = null;
        int[] starts = new int[partitionCount() + 1];
        int[] rows = new int[partitionCount()];
        partitionStarts = starts;
        partitionRows = rows;
        if (isEmpty()) {
            return;
        }
        for (int slabIndex = 0; slabIndex < slabs.size(); slabIndex++) {
            int[] slabLine = slabLines.get(slabIndex);
            int count = usedLines(slabIndex);
            for (int line = 0; line < count; line++) {
                int partition = slabLine[line] & 0xFFFF;
                starts[partition + 1]++;
                rows[partition] += (slabLine[line] >>> 16) & 0xFF;
            }
        }
        for (int partition = 0; partition < rows.length; partition++) {
            starts[partition + 1] += starts[partition];
            rows[partition] += used[partition] / format.words();
        }
        long[] sorted = new long[starts[rows.length]];
        int[] next = Arrays.copyOf(starts, rows.length);
        for (int slabIndex = 0; slabIndex < slabs.size(); slabIndex++) {
            int[] slabLine = slabLines.get(slabIndex);
            int count = usedLines(slabIndex);
            for (int line = 0; line < count; line++) {
                int partition = slabLine[line] & 0xFFFF;
                sorted[next[partition]] = ((long) (slabLine[line] >>> 16) << Integer.SIZE) | ((long) slabIndex << SLAB_LINE_BITS) | line;
                next[partition]++;
            }
        }
        sortedLines = sorted;
        slabLines.clear();
    }

    /// The rows of a partition, once sealed
    int rows(int partition)
    {
        return partitionRows[partition];
    }

    /// Leaves out the rows of the first partitions, once sealed
    void dropPartitions(int count)
    {
        if (isEmpty()) {
            return;
        }
        for (int partition = 0; partition < count; partition++) {
            rowCount -= partitionRows[partition];
        }
        Arrays.fill(partitionRows, 0, count, 0);
        Arrays.fill(partitionStarts, 0, count, partitionStarts[count]);
        Arrays.fill(used, 0, count, 0);
    }

    // Adds packed rows of one partition to the batch. Several drivers read the same rows.
    private void unpack(Format format, int partition, long[] source, int offset, int rows, RadixBatch batch, long[] highHalves)
    {
        int at = batch.count;
        unpackHashes(source, offset, format.words(), -1L << -format.hashBits(), partitionBits, (long) partition << -partitionBits, batch.hashes, at, rows);
        for (int field = 0; field < keyFields; field++) {
            long[] words = batch.keyWords[keyWords[field]];
            if (keyShifts[field] > 0) {
                unpack(format, field, source, offset, rows, highHalves, 0);
                addHighHalves(words, at, highHalves, rows);
                continue;
            }
            unpack(format, field, source, offset, rows, words, at);
            if (keyHalves[field]) {
                clearHighHalves(words, at, rows);
            }
        }
        if (format.widths()[keyFields] > 0) {
            if (!batch.hasNulls) {
                Arrays.fill(batch.nulls, 0, at, 0);
                batch.hasNulls = true;
            }
            unpack(format, keyFields, source, offset, rows, batch.nulls, at);
        }
        else if (batch.hasNulls) {
            Arrays.fill(batch.nulls, at, at + rows, 0);
        }
        for (int column = 0; column < batch.columns.length; column++) {
            unpack(format, keyFields + 1 + column, source, offset, rows, batch.columns[column], at);
        }
        batch.count = at + rows;
    }

    private static void unpack(Format format, int field, long[] source, int offset, int rows, long[] target, int at)
    {
        int width = format.widths()[field];
        if (width == 0) {
            Arrays.fill(target, at, at + rows, 0);
        }
        else if (width == Long.SIZE) {
            copyWords(source, offset + format.places()[field], format.words(), target, at, rows);
        }
        else {
            int right = Long.SIZE - width;
            unpackWords(source, offset + format.places()[field], format.words(), right - format.shifts()[field], right, target, at, rows);
        }
    }

    private static void clearHighHalves(long[] words, int at, int rows)
    {
        for (int i = 0; i < rows; i++) {
            words[at + i] &= LOW_HALF;
        }
    }

    private static void addHighHalves(long[] words, int at, long[] halves, int rows)
    {
        for (int i = 0; i < rows; i++) {
            words[at + i] |= halves[i] << Integer.SIZE;
        }
    }

    private static void unpackHashes(long[] source, int offset, int stride, long mask, int partitionBits, long partition, long[] target, int at, int rows)
    {
        for (int i = 0; i < rows; i++) {
            target[at + i] = ((source[offset + i * stride] & mask) >>> partitionBits) | partition;
        }
    }

    private static void copyWords(long[] source, int offset, int stride, long[] target, int at, int rows)
    {
        for (int i = 0; i < rows; i++) {
            target[at + i] = source[offset + i * stride];
        }
    }

    private static void unpackWords(long[] source, int offset, int stride, int left, int right, long[] target, int at, int rows)
    {
        for (int i = 0; i < rows; i++) {
            target[at + i] = (source[offset + i * stride] << left) >> right;
        }
    }

    /// Reads the rows of one partition at a time from the sealed rows of every driver
    static final class Reader
    {
        // Enough words for a batch of rows of two words
        private static final int GATHERED_WORDS = 2 * RadixBatch.CAPACITY;

        private final List<RadixRows> sources;
        // Lines come from all over memory. Copying a run of them first lets their cache misses overlap.
        private final long[] gathered = new long[GATHERED_WORDS + LINE_WORDS];
        private final long[] highHalves = new long[RadixBatch.CAPACITY];

        private int partition;
        private int source;
        private int line;
        private boolean openLineRead;

        Reader(List<RadixRows> sources)
        {
            this.sources = ImmutableList.copyOf(sources);
        }

        static long sizeInBytes()
        {
            return sizeOfLongArray(GATHERED_WORDS + LINE_WORDS) + sizeOfLongArray(RadixBatch.CAPACITY);
        }

        void open(int partition)
        {
            this.partition = partition;
            openSource(0);
        }

        private void openSource(int source)
        {
            this.source = source;
            if (source < sources.size()) {
                line = sources.get(source).partitionStarts[partition];
                openLineRead = false;
            }
        }

        /// Fills the batch, and returns whether it has any rows
        boolean next(RadixBatch batch)
        {
            batch.clear();
            while (source < sources.size()) {
                RadixRows rows = sources.get(source);
                if (!openLineRead) {
                    if (!readOpenLine(rows, batch)) {
                        return true;
                    }
                    openLineRead = true;
                }
                if (!readLines(rows, batch)) {
                    return true;
                }
                openSource(source + 1);
            }
            return batch.count > 0;
        }

        // Returns false if the batch has too little room for the line, which then stays for the next one
        private boolean readOpenLine(RadixRows rows, RadixBatch batch)
        {
            if (rows.isEmpty() || rows.used[partition] == 0) {
                return true;
            }
            int count = rows.used[partition] / rows.format.words();
            if (batch.count + count > RadixBatch.CAPACITY) {
                return false;
            }
            rows.unpack(rows.format, partition, rows.lines, partition << LINE_SHIFT, count, batch, highHalves);
            return true;
        }

        // Returns false if the batch is full before the last line of the partition
        private boolean readLines(RadixRows rows, RadixBatch batch)
        {
            long[] sortedLines = rows.sortedLines;
            int end = rows.partitionStarts[partition + 1];
            int line = this.line;
            while (line < end) {
                // Lines of one format in a row
                int formatIndex = (int) (sortedLines[line] >>> 40);
                Format format = rows.formats.get(formatIndex);
                int room = RadixBatch.CAPACITY - batch.count;
                int count = 0;
                int words = 0;
                while (line < end && words < GATHERED_WORDS) {
                    long reference = sortedLines[line];
                    int lineRows = (int) (reference >>> 32) & 0xFF;
                    if ((int) (reference >>> 40) != formatIndex || count + lineRows > room) {
                        break;
                    }
                    int location = (int) reference;
                    int lineWords = lineRows * format.words();
                    System.arraycopy(
                            rows.slabs.get(location >>> SLAB_LINE_BITS),
                            (location & MAX_SLAB_LINES) << LINE_SHIFT,
                            gathered,
                            words,
                            lineWords);
                    words += lineWords;
                    count += lineRows;
                    line++;
                }
                if (count == 0) {
                    this.line = line;
                    return false;
                }
                rows.unpack(format, partition, gathered, 0, count, batch, highHalves);
            }
            this.line = line;
            return true;
        }
    }
}
