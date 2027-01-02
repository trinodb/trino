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

import io.trino.execution.v2.RadixAggregationLayout.Merge;
import io.trino.execution.v2.RadixAggregationLayout.State;
import io.trino.execution.v2.RadixAggregationLayout.TableLayout;
import io.trino.spi.TrinoException;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.Decimals.overflows;
import static java.lang.Double.doubleToRawLongBits;
import static java.lang.Double.longBitsToDouble;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;

/// A hash table of the groups of one partition, meant to fit in the L2 cache.
///
/// The key words and states of a group sit together, in the order in which the groups came. An
/// open addressing index has the number of each group. A batch first finds the place of the group
/// of each row, adding new groups, and then merges one state at a time. A new group is not a
/// branch: its hash is written either way, and its states start out as zeros.
final class RadixGroupTable
{
    private static final int MIN_CAPACITY = 1 << 8;

    private final TableLayout tableLayout;
    private final List<State> states;
    private final int keyWords;
    private final int words;
    // The null bits of the keys, and of the aggregations
    private final long keyNullMask;
    private final long stateNullMask;
    // Whether the only state is a sum of bigints or a count, and the only key word is in the hash
    private final boolean singleSum;

    // The number of a group for each slot, or 0
    private int[] index = new int[0];
    private int capacity;
    private int slotShift;
    private int partitionBits;
    // The groups, from number 1
    private long[] table = new long[0];
    private int groups;
    // The groups up to this number were cleared since the last reset. Later ones can hold words of an earlier partition.
    private int clearedGroups;
    private int outputGroups;

    // The place of the group of each row of a batch
    private final int[] places = new int[RadixBatch.CAPACITY];

    /// @param nullable whether any key or state can be null. Without it, the nulls of a batch are lost.
    RadixGroupTable(RadixAggregationLayout layout, boolean nullable)
    {
        tableLayout = layout.tableLayout(nullable);
        states = layout.states();
        keyWords = layout.keyWords();
        words = tableLayout.words();
        keyNullMask = layout.keyNullMask();
        stateNullMask = layout.stateNullMask();
        singleSum = words == 2 && states.size() == 1 && (states.getFirst().merge() == Merge.SUM || states.getFirst().merge() == Merge.ADD);
    }

    TableLayout tableLayout()
    {
        return tableLayout;
    }

    boolean isNullable()
    {
        return tableLayout.nulls() >= 0;
    }

    int groups()
    {
        return groups;
    }

    /// A capacity these groups fill at most by half
    static int capacityFor(long groups)
    {
        long capacity = max(MIN_CAPACITY, Long.highestOneBit(max(groups, 1) * 2 - 1) << 1);
        checkArgument(capacity <= 1 << 30, "Too many groups: %s", groups);
        return (int) capacity;
    }

    /// The most groups a table of the capacity holds
    private static int maxGroups(int capacity)
    {
        return capacity / 2 + capacity / 8;
    }

    long sizeInBytes()
    {
        return sizeOfLongArray(table.length) + sizeOfIntArray(index.length) + sizeOfIntArray(places.length);
    }

    /// The size after a reset to the capacity
    long sizeInBytes(int capacity)
    {
        return sizeOfLongArray(max(table.length, tableWords(capacity))) + sizeOfIntArray(max(index.length, capacity)) + sizeOfIntArray(places.length);
    }

    /// The size while it grows, when new arrays exist next to those they replace
    long growingSizeInBytes()
    {
        int newCapacity = capacity * 2;
        int newTableWords = tableWords(newCapacity);
        return sizeInBytes() +
                (index.length < newCapacity ? sizeOfIntArray(newCapacity) : 0) +
                (table.length < newTableWords ? sizeOfLongArray(newTableWords) : 0);
    }

    private int tableWords(int capacity)
    {
        return toIntExact((maxGroups(capacity) + 1L) * words);
    }

    /// Whether the table has to grow before it takes this many more groups
    boolean needsGrowth(int newGroups)
    {
        return groups + newGroups > maxGroups(capacity);
    }

    /// Empties the table for the rows of one partition
    ///
    /// @param partitionBits the number of top bits all hashes share
    void reset(int capacity, int partitionBits)
    {
        if (index.length < capacity) {
            index = new int[capacity];
        }
        else {
            Arrays.fill(index, 0, capacity, 0);
        }
        this.capacity = capacity;
        this.partitionBits = partitionBits;
        slotShift = Long.SIZE - Integer.numberOfTrailingZeros(capacity);
        int tableWords = tableWords(capacity);
        clearedGroups = 0;
        if (table.length < tableWords) {
            table = new long[tableWords];
            clearedGroups = maxGroups(capacity);
        }
        groups = 0;
        outputGroups = 0;
    }

    /// Doubles the capacity
    void grow()
    {
        capacity *= 2;
        slotShift--;
        if (index.length < capacity) {
            index = new int[capacity];
        }
        else {
            Arrays.fill(index, 0, capacity, 0);
        }
        for (int group = 1; group <= groups; group++) {
            int slot = (int) ((table[group * words] << partitionBits) >>> slotShift);
            while (index[slot] != 0) {
                slot = (slot + 1) & (capacity - 1);
            }
            index[slot] = group;
        }
        int tableWords = tableWords(capacity);
        if (table.length < tableWords) {
            table = Arrays.copyOf(table, tableWords);
        }
    }

    /// Adds the groups of the batch and merges their states. The caller makes room first.
    void merge(RadixBatch batch)
    {
        clearGroups(batch.count);
        if (singleSum) {
            mergeSingleSum(batch);
            return;
        }
        findGroups(batch);
        int count = batch.count;
        for (int i = 0; i < states.size(); i++) {
            State state = states.get(i);
            int offset = tableLayout.states()[i];
            long[] column = batch.columns[state.column()];
            switch (state.merge()) {
                case ADD -> add(table, places, offset, column, count);
                case SUM -> mergeSums(offset, column, count);
                case ADD_DOUBLE -> addDouble(table, places, offset, column, count);
                case ADD_INT128 -> addInt128(table, places, offset, column, batch.columns[state.column() + 1], batch.columns[state.column() + 2], count);
                // A maximum flips the sign bit and a minimum all others, so that the largest unsigned value wins and
                // the 0 of a new group is the smallest
                case MIN -> keepLargest(state, offset, batch, Long.MAX_VALUE);
                case MAX -> keepLargest(state, offset, batch, Long.MIN_VALUE);
            }
        }
    }

    // Clears the words of the next groups
    private void clearGroups(int count)
    {
        int cleared = groups + count;
        if (cleared > clearedGroups) {
            Arrays.fill(table, (clearedGroups + 1) * words, (cleared + 1) * words, 0);
            clearedGroups = cleared;
        }
    }

    private void keepLargest(State state, int offset, RadixBatch batch, long flip)
    {
        long[] column = batch.columns[state.column()];
        if (batch.hasNulls) {
            keepLargest(table, places, offset, column, flip, batch.nulls, state.nullBit(), batch.count);
        }
        else {
            keepLargest(table, places, offset, column, flip, batch.count);
        }
    }

    private void mergeSingleSum(RadixBatch batch)
    {
        groups = findSingleWords(index, capacity - 1, table, partitionBits, slotShift, batch.hashes, groups, batch.count, places);
        mergeSums(1, batch.columns[0], batch.count);
    }

    private void mergeSums(int offset, long[] column, int count)
    {
        if (addChecked(table, places, offset, column, count) < 0) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "bigint addition overflow");
        }
    }

    private void findGroups(RadixBatch batch)
    {
        int slotMask = capacity - 1;
        long[] hashes = batch.hashes;
        int count = batch.count;
        if (isNullable()) {
            if (!batch.hasNulls) {
                Arrays.fill(batch.nulls, 0, count, 0);
            }
            groups = findNullable(index, slotMask, table, words, partitionBits, slotShift, hashes, batch.keyWords, batch.nulls, keyNullMask, stateNullMask, groups, count, places);
        }
        else if (keyWords == 1) {
            groups = find(index, slotMask, table, words, partitionBits, slotShift, hashes, groups, count, places);
        }
        else if (keyWords == 2) {
            groups = find(index, slotMask, table, words, partitionBits, slotShift, hashes, batch.keyWords[0], groups, count, places);
        }
        else {
            groups = find(index, slotMask, table, words, partitionBits, slotShift, hashes, batch.keyWords, groups, count, places);
        }
    }

    // Each finds the place of the group of each row and returns the number of groups then

    // Groups of two words
    private static int findSingleWords(int[] index, int slotMask, long[] table, int partitionBits, int slotShift, long[] hashes, int groups, int count, int[] places)
    {
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            int slot = (int) ((hash << partitionBits) >>> slotShift);
            int group = index[slot];
            while (group != 0 && table[group * 2] != hash) {
                slot = (slot + 1) & slotMask;
                group = index[slot];
            }
            groups += group == 0 ? 1 : 0;
            group = group == 0 ? groups : group;
            index[slot] = group;
            int place = group * 2;
            table[place] = hash;
            places[i] = place;
        }
        return groups;
    }

    private static int find(int[] index, int slotMask, long[] table, int words, int partitionBits, int slotShift, long[] hashes, int groups, int count, int[] places)
    {
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            int slot = (int) ((hash << partitionBits) >>> slotShift);
            int group = index[slot];
            while (group != 0 && table[group * words] != hash) {
                slot = (slot + 1) & slotMask;
                group = index[slot];
            }
            groups += group == 0 ? 1 : 0;
            group = group == 0 ? groups : group;
            index[slot] = group;
            int place = group * words;
            table[place] = hash;
            places[i] = place;
        }
        return groups;
    }

    private static int find(int[] index, int slotMask, long[] table, int words, int partitionBits, int slotShift, long[] hashes, long[] second, int groups, int count, int[] places)
    {
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            long word = second[i];
            int slot = (int) ((hash << partitionBits) >>> slotShift);
            int group = index[slot];
            while (group != 0 && (table[group * words] != hash || table[group * words + 1] != word)) {
                slot = (slot + 1) & slotMask;
                group = index[slot];
            }
            groups += group == 0 ? 1 : 0;
            group = group == 0 ? groups : group;
            index[slot] = group;
            int place = group * words;
            table[place] = hash;
            table[place + 1] = word;
            places[i] = place;
        }
        return groups;
    }

    private static int find(
            int[] index,
            int slotMask,
            long[] table,
            int words,
            int partitionBits,
            int slotShift,
            long[] hashes,
            long[][] keyWords,
            int groups,
            int count,
            int[] places)
    {
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            int slot = (int) ((hash << partitionBits) >>> slotShift);
            int group = index[slot];
            while (group != 0 && (table[group * words] != hash || !sameKey(table, group * words, keyWords, i))) {
                slot = (slot + 1) & slotMask;
                group = index[slot];
            }
            groups += group == 0 ? 1 : 0;
            group = group == 0 ? groups : group;
            index[slot] = group;
            int place = group * words;
            table[place] = hash;
            for (int word = 0; word < keyWords.length; word++) {
                table[place + 1 + word] = keyWords[word][i];
            }
            places[i] = place;
        }
        return groups;
    }

    // The nulls word of a group has a bit for each null key, as in a row, and a bit for each
    // aggregation that has seen a value, which is the opposite of a row
    private static int findNullable(
            int[] index,
            int slotMask,
            long[] table,
            int words,
            int partitionBits,
            int slotShift,
            long[] hashes,
            long[][] keyWords,
            long[] nulls,
            long keyNullMask,
            long stateNullMask,
            int groups,
            int count,
            int[] places)
    {
        int nullsOffset = 1 + keyWords.length;
        for (int i = 0; i < count; i++) {
            long hash = hashes[i];
            long rowNulls = nulls[i];
            long keyNulls = rowNulls & keyNullMask;
            int slot = (int) ((hash << partitionBits) >>> slotShift);
            int group = index[slot];
            while (group != 0 &&
                    (table[group * words] != hash || (table[group * words + nullsOffset] & keyNullMask) != keyNulls || !sameKey(table, group * words, keyWords, i))) {
                slot = (slot + 1) & slotMask;
                group = index[slot];
            }
            groups += group == 0 ? 1 : 0;
            group = group == 0 ? groups : group;
            index[slot] = group;
            int place = group * words;
            table[place] = hash;
            for (int word = 0; word < keyWords.length; word++) {
                table[place + 1 + word] = keyWords[word][i];
            }
            table[place + nullsOffset] |= keyNulls | (~rowNulls & stateNullMask);
            places[i] = place;
        }
        return groups;
    }

    private static boolean sameKey(long[] table, int place, long[][] keyWords, int row)
    {
        for (int word = 0; word < keyWords.length; word++) {
            if (table[place + 1 + word] != keyWords[word][row]) {
                return false;
            }
        }
        return true;
    }

    private static void add(long[] table, int[] places, int offset, long[] values, int count)
    {
        for (int i = 0; i < count; i++) {
            table[places[i] + offset] += values[i];
        }
    }

    // Negative if any sum overflowed
    private static long addChecked(long[] table, int[] places, int offset, long[] values, int count)
    {
        long overflow = 0;
        for (int i = 0; i < count; i++) {
            int word = places[i] + offset;
            long value = values[i];
            long previous = table[word];
            long sum = previous + value;
            overflow |= (previous ^ sum) & (value ^ sum);
            table[word] = sum;
        }
        return overflow;
    }

    private static void addDouble(long[] table, int[] places, int offset, long[] values, int count)
    {
        for (int i = 0; i < count; i++) {
            int word = places[i] + offset;
            table[word] = doubleToRawLongBits(longBitsToDouble(table[word]) + longBitsToDouble(values[i]));
        }
    }

    private static void addInt128(long[] table, int[] places, int offset, long[] lows, long[] highs, long[] overflows, int count)
    {
        for (int i = 0; i < count; i++) {
            int word = places[i] + offset;
            long previousLow = table[word];
            long low = previousLow + lows[i];
            long previousHigh = table[word + 1];
            long high = previousHigh + highs[i] + carry(previousLow, lows[i], low);
            table[word] = low;
            table[word + 1] = high;
            // One more when two positive values give a negative sum, and one less for the opposite
            long passed = ((previousHigh ^ high) & (highs[i] ^ high)) >> 63;
            table[word + 2] += overflows[i] + (passed & -((high >> 63) | 1));
        }
    }

    private static long carry(long left, long right, long sum)
    {
        return ((left & right) | ((left | right) & ~sum)) >>> 63;
    }

    private static void keepLargest(long[] table, int[] places, int offset, long[] values, long flip, int count)
    {
        for (int i = 0; i < count; i++) {
            int word = places[i] + offset;
            table[word] = unsignedMax(table[word], values[i] ^ flip);
        }
    }

    private static void keepLargest(long[] table, int[] places, int offset, long[] values, long flip, long[] nulls, int nullBit, int count)
    {
        for (int i = 0; i < count; i++) {
            int word = places[i] + offset;
            long notNull = ((nulls[i] >>> nullBit) & 1) - 1;
            table[word] = unsignedMax(table[word], (values[i] ^ flip) & notNull);
        }
    }

    private static long unsignedMax(long left, long right)
    {
        return max(left ^ Long.MIN_VALUE, right ^ Long.MIN_VALUE) ^ Long.MIN_VALUE;
    }

    /// Fills the batch with the next groups, and returns whether there are any. Once there are none, the
    /// next call starts again from the first group.
    boolean nextGroups(RadixBatch batch)
    {
        batch.clear();
        int first = outputGroups;
        int count = min(groups - first, RadixBatch.CAPACITY);
        if (count == 0) {
            outputGroups = 0;
            return false;
        }
        outputGroups += count;

        batch.count = count;
        copyWords(0, first, count, batch.hashes);
        for (int word = 0; word < batch.keyWords.length; word++) {
            copyWords(1 + word, first, count, batch.keyWords[word]);
        }
        if (isNullable()) {
            copyWords(tableLayout.nulls(), first, count, batch.nulls);
            batch.hasNulls = flipBits(batch.nulls, stateNullMask, count);
        }
        for (int i = 0; i < states.size(); i++) {
            State state = states.get(i);
            int offset = tableLayout.states()[i];
            for (int column = 0; column < state.merge().columns(); column++) {
                copyWords(offset + column, first, count, batch.columns[state.column() + column]);
            }
            if (state.merge() == Merge.MIN || state.merge() == Merge.MAX) {
                restoreExtremes(state, batch.columns[state.column()], batch.hasNulls ? batch.nulls : null, count);
            }
        }
        return true;
    }

    /// Turns the words of a minimum or maximum into values
    ///
    /// @param nulls the nulls word of each row, as in a [RadixBatch], or null if no row has any
    static void restoreExtremes(State state, long[] words, @Nullable long[] nulls, int count)
    {
        flipBits(words, state.merge() == Merge.MIN ? Long.MAX_VALUE : Long.MIN_VALUE, count);
        if (nulls != null) {
            for (int i = 0; i < count; i++) {
                words[i] &= ((nulls[i] >>> state.nullBit()) & 1) - 1;
            }
        }
    }

    /// Copies one word of each group in a range
    ///
    /// @param offset the offset of the word in a group
    void copyWords(int offset, int firstGroup, int count, long[] target)
    {
        copyWords(table, (firstGroup + 1) * words + offset, words, count, target);
    }

    /// Copies one word of each of some groups
    void copyWords(int offset, int[] groups, int count, long[] target)
    {
        copyWords(table, words + offset, words, groups, count, target);
    }

    private static void copyWords(long[] table, int from, int stride, int count, long[] target)
    {
        for (int i = 0; i < count; i++) {
            target[i] = table[from + i * stride];
        }
    }

    private static void copyWords(long[] table, int from, int stride, int[] groups, int count, long[] target)
    {
        for (int i = 0; i < count; i++) {
            target[i] = table[from + groups[i] * stride];
        }
    }

    /// Fails if a sum of decimals has too many digits
    ///
    /// @param offset the offset of the low word of the sum in a group
    void checkDecimalSums(int offset)
    {
        for (int group = 1; group <= groups; group++) {
            int word = group * words + offset;
            if (table[word + 2] != 0 || overflows(table[word + 1], table[word])) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Decimal overflow");
            }
        }
    }

    /// Flips the bits of the mask in each word, and returns whether any bit is set afterwards
    static boolean flipBits(long[] words, long mask, int count)
    {
        long any = 0;
        for (int i = 0; i < count; i++) {
            words[i] ^= mask;
            any |= words[i];
        }
        return any != 0;
    }
}
