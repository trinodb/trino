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

import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.type.Type;

import java.util.Arrays;
import java.util.List;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.base.Verify.verify;
import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static it.unimi.dsi.fastutil.HashCommon.nextPowerOfTwo;
import static java.lang.Math.max;
import static java.lang.Math.min;

/**
 * Finds the groups of several integer keys that are each in a small range, without a hash and without a comparison of keys. This
 * is only a shortcut in front of a {@link FlatHash}, which has every group, so it can miss a group, and it can be dropped at any
 * time.
 * <p>
 * The slot of a combination of keys is a number with one digit for each column. The digit is zero for null, and otherwise the
 * distance from the smallest key in the range of the column, plus one.
 */
final class DenseCombinationLookup
{
    private static final int INSTANCE_SIZE = instanceSize(DenseCombinationLookup.class);
    // the group id for every slot but one fits in a char
    private static final int MAX_SLOTS = 65_536;

    // For each column, one less than the smallest key of its range, the number of digits, and the weight of its digit in the slot.
    // The first wraps around when the range starts at the smallest long, and the distance from it to a key then wraps back to the
    // digit.
    private long[] bases;
    private int[] radixes;
    private int[] weights;
    // indexed by the slot, zero when the group of the slot is not known
    private char[] groupIdsPlusOne = new char[0];
    // reusable array for the slot of each position in the last batch
    private int[] slots;
    // Positions to look up before the next tryWiden. That takes time in proportion to the slots, so it waits for as many positions.
    private int positionsUntilWiden;
    private boolean exhausted;

    public DenseCombinationLookup(int columnCount)
    {
        checkArgument(columnCount > 1, "a single column does not need combinations");
        bases = new long[columnCount];
        radixes = new int[columnCount];
        weights = new int[columnCount];
    }

    private DenseCombinationLookup(DenseCombinationLookup other)
    {
        bases = other.bases.clone();
        radixes = other.radixes.clone();
        weights = other.weights.clone();
        groupIdsPlusOne = other.groupIdsPlusOne.clone();
        positionsUntilWiden = other.positionsUntilWiden;
        exhausted = other.exhausted;
    }

    public static boolean isSupported(List<Type> types)
    {
        return types.size() > 1 && types.stream().allMatch(LongGroupByHash::isSupportedType);
    }

    /**
     * A scan can return a dictionary for one column next to plain values for the others, which none of the paths for dictionaries
     * can process. A page with a run length encoded block is left to the hash table, or to a path for pages with only encoded blocks.
     */
    private static boolean isSupported(Block[] blocks)
    {
        for (Block block : blocks) {
            if (!(block instanceof ValueBlock) && !(block instanceof DictionaryBlock)) {
                return false;
            }
        }
        return true;
    }

    public DenseCombinationLookup copy()
    {
        return new DenseCombinationLookup(this);
    }

    public long getRetainedSizeInBytes()
    {
        return INSTANCE_SIZE + sizeOf(bases) + sizeOf(radixes) + sizeOf(weights) + sizeOf(groupIdsPlusOne) + sizeOf(slots);
    }

    /**
     * The number of slots, or zero before the first batch.
     */
    public int getSlotCount()
    {
        return groupIdsPlusOne.length;
    }

    /**
     * Returns whether the lookup cannot find the slots of any later batch, because the keys do not fit in small ranges, or there
     * are more groups than it can number.
     */
    public boolean isExhausted()
    {
        return exhausted;
    }

    /**
     * Finds the slots of a batch, and extends the ranges to its keys if necessary. Returns false if the hash table has to find the
     * groups of this batch.
     */
    public boolean findSlots(FlatHash flatHash, Block[] blocks, int offset, int length)
    {
        checkState(!exhausted, "lookup is exhausted");
        if (!isSupported(blocks)) {
            return false;
        }
        if (flatHash.size() <= Character.MAX_VALUE) {
            if (calculateSlots(blocks, offset, length)) {
                return true;
            }
            if (positionsUntilWiden > 0) {
                return false;
            }
            // The memory for the slots is not reserved first, because they are at most 128 KiB. The caller accounts for it after the page.
            if (tryWiden(blocks, offset)) {
                verify(calculateSlots(blocks, offset, length), "key is outside of the new ranges");
                return true;
            }
        }
        exhausted = true;
        return false;
    }

    /**
     * Writes the group ids of the batch of the last call to {@link #findSlots}, and adds the groups that are absent.
     */
    public void getGroupIds(FlatHash flatHash, Block[] blocks, int offset, int length, int[] groupIds)
    {
        int[] slots = this.slots;
        char[] groupIdsPlusOne = this.groupIdsPlusOne;
        for (int i = 0; i < length; i++) {
            int slot = slots[i];
            int groupId = groupIdsPlusOne[slot] - 1;
            if (groupId < 0) {
                groupId = putGroupIfAbsent(flatHash, blocks, offset + i, groupIdsPlusOne, slot);
            }
            groupIds[offset + i] = groupId;
        }
    }

    /**
     * Same as {@link #getGroupIds} for a caller that does not need the group ids.
     */
    public void addGroups(FlatHash flatHash, Block[] blocks, int offset, int length)
    {
        int[] slots = this.slots;
        char[] groupIdsPlusOne = this.groupIdsPlusOne;
        for (int i = 0; i < length; i++) {
            if (groupIdsPlusOne[slots[i]] == 0) {
                putGroupIfAbsent(flatHash, blocks, offset + i, groupIdsPlusOne, slots[i]);
            }
        }
    }

    /**
     * Returns the group id from the hash table, and stores it in the slot if it fits.
     */
    private static int putGroupIfAbsent(FlatHash flatHash, Block[] blocks, int position, char[] groupIdsPlusOne, int slot)
    {
        int groupId = flatHash.putIfAbsent(blocks, position);
        if (groupId < Character.MAX_VALUE) {
            groupIdsPlusOne[slot] = (char) (groupId + 1);
        }
        return groupId;
    }

    /**
     * Computes the slot of each position in a batch. Returns false if a key is outside of the range of its column.
     */
    private boolean calculateSlots(Block[] blocks, int offset, int length)
    {
        positionsUntilWiden = max(positionsUntilWiden - length, 0);
        if (groupIdsPlusOne.length == 0) {
            return false;
        }
        if (slots == null || slots.length < length) {
            slots = new int[length];
        }
        int[] slots = this.slots;
        for (int column = 0; column < blocks.length; column++) {
            long base = bases[column];
            int radix = radixes[column];
            int weight = weights[column];
            if (blocks[column] instanceof DictionaryBlock dictionaryBlock) {
                if (!addDictionaryKeys(dictionaryBlock, offset, length, base, radix, weight, column == 0, slots)) {
                    return false;
                }
                continue;
            }
            ValueBlock block = (ValueBlock) blocks[column];
            Bitmap validity = block.getValidityBitmap().orElse(null);
            boolean inRange;
            if (validity == null && block instanceof IntArrayBlock ints) {
                int valuesOffset = ints.getRawValuesOffset() + offset;
                if (column == 0) {
                    inRange = setInts(ints.getRawValues(), valuesOffset, length, (int) base, radix, weight, slots);
                }
                else {
                    inRange = addInts(ints.getRawValues(), valuesOffset, length, (int) base, radix, weight, slots);
                }
            }
            else if (validity == null && block instanceof LongArrayBlock longs) {
                inRange = addLongs(longs.getRawValues(), longs.getRawValuesOffset() + offset, length, base, radix, weight, column == 0, slots);
            }
            else {
                inRange = addKeys(block, validity, offset, length, base, radix, weight, column == 0, slots);
            }
            if (!inRange) {
                return false;
            }
        }
        return true;
    }

    // A key is in range when its digit is in [1, radix). The largest unsigned value of digit - 1 tells it for the whole batch, so
    // that the loop has no branch and can use vector instructions. Adding Integer.MIN_VALUE turns the unsigned comparison
    // into a signed one, which max needs.
    private static boolean setInts(int[] values, int valuesOffset, int length, int base, int radix, int weight, int[] slots)
    {
        int largest = Integer.MIN_VALUE;
        for (int i = 0; i < length; i++) {
            int digit = values[valuesOffset + i] - base;
            largest = max(largest, digit - 1 + Integer.MIN_VALUE);
            slots[i] = digit * weight;
        }
        return largest < radix - 1 + Integer.MIN_VALUE;
    }

    private static boolean addInts(int[] values, int valuesOffset, int length, int base, int radix, int weight, int[] slots)
    {
        int largest = Integer.MIN_VALUE;
        for (int i = 0; i < length; i++) {
            int digit = values[valuesOffset + i] - base;
            largest = max(largest, digit - 1 + Integer.MIN_VALUE);
            slots[i] += digit * weight;
        }
        return largest < radix - 1 + Integer.MIN_VALUE;
    }

    private static boolean addLongs(long[] values, int valuesOffset, int length, long base, int radix, int weight, boolean firstColumn, int[] slots)
    {
        long highBits = 0;
        int largest = Integer.MIN_VALUE;
        for (int i = 0; i < length; i++) {
            long distance = values[valuesOffset + i] - base;
            highBits |= distance >>> 32;
            int digit = (int) distance;
            largest = max(largest, digit - 1 + Integer.MIN_VALUE);
            slots[i] = (firstColumn ? 0 : slots[i]) + digit * weight;
        }
        return highBits == 0 && largest < radix - 1 + Integer.MIN_VALUE;
    }

    private static boolean addKeys(ValueBlock block, Bitmap validity, int offset, int length, long base, int radix, int weight, boolean firstColumn, int[] slots)
    {
        for (int i = 0; i < length; i++) {
            int digit = 0;
            if (validity == null || validity.isSet(offset + i)) {
                long distance = IntegerKeys.getKey(block, offset + i) - base;
                if (Long.compareUnsigned(distance - 1, radix - 1) >= 0) {
                    return false;
                }
                digit = (int) distance;
            }
            slots[i] = (firstColumn ? 0 : slots[i]) + digit * weight;
        }
        return true;
    }

    private static boolean addDictionaryKeys(DictionaryBlock block, int offset, int length, long base, int radix, int weight, boolean firstColumn, int[] slots)
    {
        ValueBlock dictionary = block.getDictionary();
        Bitmap validity = dictionary.getValidityBitmap().orElse(null);
        int[] ids = block.getRawIds();
        int idsOffset = block.getRawIdsOffset() + offset;
        for (int i = 0; i < length; i++) {
            int id = ids[idsOffset + i];
            int digit = 0;
            if (validity == null || validity.isSet(id)) {
                long distance = IntegerKeys.getKey(dictionary, id) - base;
                if (Long.compareUnsigned(distance - 1, radix - 1) >= 0) {
                    return false;
                }
                digit = (int) distance;
            }
            slots[i] = (firstColumn ? 0 : slots[i]) + digit * weight;
        }
        return true;
    }

    /**
     * Extends the range of each column to its keys at the positions from {@code offset} on. Returns false, and leaves the lookup as
     * it is, if there would be too many combinations.
     */
    private boolean tryWiden(Block[] blocks, int offset)
    {
        int columnCount = blocks.length;
        KeyRange[] ranges = getUsedRanges();
        long slotCount = 1;
        for (int column = 0; column < columnCount; column++) {
            KeyRange range = ranges[column].union(KeyRange.ofKeys(blocks[column], offset));
            if (range.isLargerThan(MAX_SLOTS)) {
                return false;
            }
            ranges[column] = range;
            slotCount *= range.size() + 1;
            if (slotCount > MAX_SLOTS) {
                return false;
            }
        }

        // Round up to powers of two as far as there is room, first the columns that have outgrown their range, because they are
        // likely to do so again.
        for (boolean roundUpOutgrown : new boolean[] {true, false}) {
            for (int column = 0; column < columnCount; column++) {
                KeyRange currentRange = getRange(column);
                KeyRange range = ranges[column];
                boolean isOutgrown = !currentRange.contains(range);
                if (isOutgrown == roundUpOutgrown && !range.isEmpty()) {
                    int radix = range.size() + 1;
                    long otherSlots = slotCount / radix;
                    int newRadix = (int) min(nextPowerOfTwo(radix), MAX_SLOTS / otherSlots);
                    ranges[column] = range.expand(newRadix - 1, currentRange, IntegerKeys.possibleKeys(blocks[column].getUnderlyingValueBlock()));
                    slotCount = otherSlots * (ranges[column].size() + 1);
                }
            }
        }
        setRanges(ranges);
        positionsUntilWiden = groupIdsPlusOne.length;
        return true;
    }

    /**
     * Returns the keys of the column that have a digit.
     */
    private KeyRange getRange(int column)
    {
        return radixes[column] <= 1 ? KeyRange.empty() : new KeyRange(bases[column] + 1, bases[column] + radixes[column] - 1);
    }

    /**
     * Returns the range of the keys in each column that are in a combination with a known group.
     */
    private KeyRange[] getUsedRanges()
    {
        int columnCount = bases.length;
        int[] firstDigits = new int[columnCount];
        int[] lastDigits = new int[columnCount];
        Arrays.fill(firstDigits, Integer.MAX_VALUE);
        for (int slot = 0; slot < groupIdsPlusOne.length; slot++) {
            if (groupIdsPlusOne[slot] != 0) {
                // the last column has the lowest digit
                int remainingDigits = slot;
                for (int column = columnCount - 1; column >= 0; column--) {
                    int quotient = remainingDigits / radixes[column];
                    int digit = remainingDigits - quotient * radixes[column];
                    remainingDigits = quotient;
                    if (digit != 0) {
                        firstDigits[column] = min(firstDigits[column], digit);
                        lastDigits[column] = max(lastDigits[column], digit);
                    }
                }
            }
        }

        KeyRange[] ranges = new KeyRange[columnCount];
        for (int column = 0; column < columnCount; column++) {
            if (lastDigits[column] == 0) {
                ranges[column] = KeyRange.empty();
            }
            else {
                ranges[column] = new KeyRange(bases[column] + firstDigits[column], bases[column] + lastDigits[column]);
            }
        }
        return ranges;
    }

    /**
     * Moves the group ids to the slots for new ranges, which have all keys in use.
     */
    private void setRanges(KeyRange[] ranges)
    {
        int columnCount = ranges.length;
        long[] newBases = new long[columnCount];
        int[] newRadixes = new int[columnCount];
        int[] newWeights = new int[columnCount];
        // what the digit of a key grows by; not used for a column without keys, for which it can be any number
        int[] digitShifts = new int[columnCount];
        int slotCount = 1;
        for (int column = columnCount - 1; column >= 0; column--) {
            newBases[column] = ranges[column].first() - 1;
            newRadixes[column] = ranges[column].size() + 1;
            newWeights[column] = slotCount;
            digitShifts[column] = (int) (bases[column] - newBases[column]);
            slotCount *= newRadixes[column];
        }

        char[] newGroupIdsPlusOne = new char[slotCount];
        for (int slot = 0; slot < groupIdsPlusOne.length; slot++) {
            if (groupIdsPlusOne[slot] != 0) {
                int newSlot = 0;
                int remainingDigits = slot;
                for (int column = columnCount - 1; column >= 0; column--) {
                    int quotient = remainingDigits / radixes[column];
                    int digit = remainingDigits - quotient * radixes[column];
                    remainingDigits = quotient;
                    if (digit != 0) {
                        newSlot += (digit + digitShifts[column]) * newWeights[column];
                    }
                }
                newGroupIdsPlusOne[newSlot] = groupIdsPlusOne[slot];
            }
        }
        bases = newBases;
        radixes = newRadixes;
        weights = newWeights;
        groupIdsPlusOne = newGroupIdsPlusOne;
    }
}
