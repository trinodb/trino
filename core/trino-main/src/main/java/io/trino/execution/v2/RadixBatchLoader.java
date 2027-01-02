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

import io.airlift.slice.Slice;
import io.trino.execution.v2.RadixAggregationLayout.AggregateColumn;
import io.trino.execution.v2.RadixAggregationLayout.KeyColumn;
import io.trino.spi.block.Bitmap;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.DictionaryBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.RunLengthEncodedBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.ValueBlock;
import io.trino.spi.block.VariableWidthBlock;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Arrays;
import java.util.List;

import static java.nio.ByteOrder.LITTLE_ENDIAN;
import static java.util.Objects.requireNonNull;

/// Turns the results of a partial aggregation into a [RadixBatch]
final class RadixBatchLoader
{
    private static final VarHandle LONG_HANDLE = MethodHandles.byteArrayViewVarHandle(long[].class, LITTLE_ENDIAN);

    private final RadixAggregationLayout layout;
    // The dictionary position of each row, for the column being loaded
    private final int[] positions = new int[RadixBatch.CAPACITY];
    private final long[] values = new long[RadixBatch.CAPACITY];
    // Where the counts of decimal states that have none go
    private final long[] unusedCounts = new long[RadixBatch.CAPACITY];

    RadixBatchLoader(RadixAggregationLayout layout)
    {
        this.layout = requireNonNull(layout, "layout is null");
    }

    /// @param blocks the key columns and then the state of each aggregation
    void load(Block[] blocks, int offset, int count, RadixBatch batch)
    {
        batch.clear();
        batch.count = count;
        List<KeyColumn> keys = layout.keys();
        // The first key of a word replaces it, and the second one adds its half
        for (int shift = 0; shift <= Integer.SIZE; shift += Integer.SIZE) {
            for (int i = 0; i < keys.size(); i++) {
                if (keys.get(i).shift() == shift) {
                    loadKey(keys.get(i), blocks[i], offset, 1L << i, batch);
                }
            }
        }
        loadStates(blocks, offset, batch);
        layout.hash(batch);
    }

    private void loadKey(KeyColumn key, Block block, int offset, long nullBit, RadixBatch batch)
    {
        int count = batch.count;
        long[] word = key.word() == 0 ? batch.hashes : batch.keyWords[key.word() - 1];
        long[] target = key.shift() == 0 ? word : values;
        loadLongs(block, offset, count, target);
        clearNulls(block, offset, target, batch, nullBit);
        if (key.shift() > 0) {
            addHighHalves(word, values, count);
        }
        else if (key.bits() == Integer.SIZE) {
            clearHighHalves(word, count);
        }
    }

    private void loadStates(Block[] blocks, int offset, RadixBatch batch)
    {
        int count = batch.count;
        int channel = layout.keys().size();
        for (AggregateColumn aggregate : layout.aggregates()) {
            long[][] columns = batch.columns;
            int column = layout.states().get(aggregate.firstState()).column();
            Block block = blocks[channel];
            channel++;
            long nullBit = 1L << aggregate.nullBit();
            switch (aggregate.function()) {
                case COUNT -> {
                    loadLongs(block, offset, count, columns[column]);
                    clearNulls(block, offset, columns[column], batch, 0);
                }
                case SUM_BIGINT, SUM_DOUBLE, MIN, MAX -> {
                    loadLongs(block, offset, count, columns[column]);
                    clearNulls(block, offset, columns[column], batch, nullBit);
                }
                case SUM_DECIMAL -> {
                    loadDecimalStates(block, offset, count, false, columns[column], columns[column + 1], columns[column + 2], unusedCounts);
                    clearNulls(block, offset, columns[column], batch, nullBit);
                }
                case AVERAGE_DOUBLE -> {
                    loadField(block, 0, offset, count, columns[column]);
                    loadField(block, 1, offset, count, columns[column + 1]);
                    clearNulls(block, offset, columns[column], batch, 0);
                    clearNulls(block, offset, columns[column + 1], batch, 0);
                }
                case AVERAGE_DECIMAL -> loadDecimalStates(block, offset, count, true, columns[column], columns[column + 1], columns[column + 2], columns[column + 3]);
            }
        }
    }

    private void loadField(Block rows, int index, int offset, int count, long[] target)
    {
        if (rows instanceof RunLengthEncodedBlock runLength) {
            loadField(runLength.getValue(), index, 0, 1, target);
            Arrays.fill(target, 1, count, target[0]);
            return;
        }
        Block field = ((RowBlock) rows.getUnderlyingValueBlock()).getFieldBlock(index);
        for (int i = 0; i < count; i++) {
            positions[i] = field.getUnderlyingValuePosition(rows.getUnderlyingValuePosition(offset + i));
        }
        loadLongs(field.getUnderlyingValueBlock(), positions, 0, count, target);
    }

    // The formats of LongDecimalWithOverflowStateSerializer, and with counts of LongDecimalWithOverflowAndLongStateSerializer
    private void loadDecimalStates(Block block, int offset, int count, boolean hasCounts, long[] lows, long[] highs, long[] overflows, long[] counts)
    {
        if (block instanceof RunLengthEncodedBlock runLength) {
            loadDecimalStates(runLength.getValue(), 0, 1, hasCounts, lows, highs, overflows, counts);
            Arrays.fill(lows, 1, count, lows[0]);
            Arrays.fill(highs, 1, count, highs[0]);
            Arrays.fill(overflows, 1, count, overflows[0]);
            Arrays.fill(counts, 1, count, counts[0]);
            return;
        }
        VariableWidthBlock states = (VariableWidthBlock) block.getUnderlyingValueBlock();
        int[] offsets = states.getRawOffsets();
        int firstOffset = states.getRawArrayBase();
        if (block instanceof DictionaryBlock dictionary) {
            System.arraycopy(dictionary.getRawIds(), dictionary.getRawIdsOffset() + offset, positions, 0, count);
        }
        else {
            for (int i = 0; i < count; i++) {
                positions[i] = offset + i;
            }
        }
        Slice slice = states.getRawSlice();
        byte[] bytes = slice.byteArray();
        int bytesOffset = slice.byteArrayOffset();
        boolean mayHaveNull = states.mayHaveNull();
        for (int i = 0; i < count; i++) {
            int position = firstOffset + positions[i];
            int from = bytesOffset + offsets[position];
            int words = mayHaveNull && states.isNull(positions[i]) ? 0 : (offsets[position + 1] - offsets[position]) >>> 3;
            long high = 0;
            long overflow = 0;
            long rows = 1;
            if (words > 1) {
                high = (long) LONG_HANDLE.get(bytes, from + Long.BYTES);
                if (words > 2) {
                    overflow = (long) LONG_HANDLE.get(bytes, from + (words - 1) * Long.BYTES);
                    if (hasCounts) {
                        rows = (long) LONG_HANDLE.get(bytes, from + (words - 2) * Long.BYTES);
                        // Three words are the low word, the count and the overflow, since a high word of 0 is left out
                        high = words == 3 ? 0 : high;
                    }
                }
            }
            lows[i] = words == 0 ? 0 : (long) LONG_HANDLE.get(bytes, from);
            highs[i] = high;
            overflows[i] = overflow;
            counts[i] = words == 0 ? 0 : rows;
        }
    }

    private void loadLongs(Block block, int offset, int count, long[] target)
    {
        switch (block) {
            case RunLengthEncodedBlock runLength -> {
                loadLongs(runLength.getValue(), 0, 1, target);
                Arrays.fill(target, 1, count, target[0]);
            }
            case DictionaryBlock dictionary -> loadLongs(dictionary.getDictionary(), dictionary.getRawIds(), dictionary.getRawIdsOffset() + offset, count, target);
            case LongArrayBlock longs -> System.arraycopy(longs.getRawValues(), longs.getRawValuesOffset() + offset, target, 0, count);
            case IntArrayBlock ints -> copyInts(ints.getRawValues(), ints.getRawValuesOffset() + offset, count, target);
            case ShortArrayBlock shorts -> copyShorts(shorts.getRawValues(), shorts.getRawValuesOffset() + offset, count, target);
            case ByteArrayBlock bytes -> copyBytes(bytes.getRawValues(), bytes.getRawValuesOffset() + offset, count, target);
            default -> throw new IllegalArgumentException("Unsupported block " + block.getClass().getSimpleName());
        }
    }

    private static void loadLongs(ValueBlock block, int[] ids, int idsOffset, int count, long[] target)
    {
        switch (block) {
            case LongArrayBlock longs -> selectLongs(longs.getRawValues(), longs.getRawValuesOffset(), ids, idsOffset, count, target);
            case IntArrayBlock ints -> selectInts(ints.getRawValues(), ints.getRawValuesOffset(), ids, idsOffset, count, target);
            case ShortArrayBlock shorts -> selectShorts(shorts.getRawValues(), shorts.getRawValuesOffset(), ids, idsOffset, count, target);
            case ByteArrayBlock bytes -> selectBytes(bytes.getRawValues(), bytes.getRawValuesOffset(), ids, idsOffset, count, target);
            default -> throw new IllegalArgumentException("Unsupported block " + block.getClass().getSimpleName());
        }
    }

    // Clears the word of each null row, and sets the null bit of the row when there is one to set
    private static void clearNulls(Block block, int offset, long[] words, RadixBatch batch, long nullBit)
    {
        if (!block.mayHaveNull()) {
            return;
        }
        int count = batch.count;
        if (nullBit != 0 && !batch.hasNulls) {
            Arrays.fill(batch.nulls, 0, count, 0);
        }
        boolean anyNull = switch (block) {
            case RunLengthEncodedBlock runLength -> {
                if (!runLength.isNull(0)) {
                    yield false;
                }
                Arrays.fill(words, 0, count, 0);
                if (nullBit != 0) {
                    addBit(batch.nulls, count, nullBit);
                }
                yield true;
            }
            case DictionaryBlock dictionary -> {
                Bitmap validity = dictionary.getDictionary().getValidityBitmap().orElse(null);
                if (validity == null) {
                    yield false;
                }
                int idsOffset = dictionary.getRawIdsOffset() + offset;
                yield clearSelectedNulls(validity.getRawWords(), validity.getRawBitOffset(), dictionary.getRawIds(), idsOffset, words, batch.nulls, nullBit, count);
            }
            case ValueBlock values -> {
                Bitmap validity = values.getValidityBitmap().orElse(null);
                yield validity != null && clearNulls(validity.getRawWords(), validity.getRawBitOffset() + offset, words, batch.nulls, nullBit, count);
            }
        };
        batch.hasNulls |= anyNull && nullBit != 0;
    }

    private static boolean clearNulls(long[] validity, int bitOffset, long[] words, long[] nulls, long nullBit, int count)
    {
        long anyNull = 0;
        for (int i = 0; i < count; i++) {
            int bit = bitOffset + i;
            // All bits set for a value, and none for a null
            long valid = -((validity[bit >>> 6] >>> bit) & 1);
            words[i] &= valid;
            nulls[i] |= ~valid & nullBit;
            anyNull |= ~valid;
        }
        return anyNull != 0;
    }

    private static boolean clearSelectedNulls(long[] validity, int bitOffset, int[] ids, int idsOffset, long[] words, long[] nulls, long nullBit, int count)
    {
        long anyNull = 0;
        for (int i = 0; i < count; i++) {
            int bit = bitOffset + ids[idsOffset + i];
            long valid = -((validity[bit >>> 6] >>> bit) & 1);
            words[i] &= valid;
            nulls[i] |= ~valid & nullBit;
            anyNull |= ~valid;
        }
        return anyNull != 0;
    }

    private static void addBit(long[] nulls, int count, long bit)
    {
        for (int i = 0; i < count; i++) {
            nulls[i] |= bit;
        }
    }

    private static void clearHighHalves(long[] words, int count)
    {
        for (int i = 0; i < count; i++) {
            words[i] &= 0xFFFF_FFFFL;
        }
    }

    private static void addHighHalves(long[] words, long[] values, int count)
    {
        for (int i = 0; i < count; i++) {
            words[i] |= values[i] << Integer.SIZE;
        }
    }

    private static void copyInts(int[] source, int offset, int count, long[] target)
    {
        for (int i = 0; i < count; i++) {
            target[i] = source[offset + i];
        }
    }

    private static void copyShorts(short[] source, int offset, int count, long[] target)
    {
        for (int i = 0; i < count; i++) {
            target[i] = source[offset + i];
        }
    }

    private static void copyBytes(byte[] source, int offset, int count, long[] target)
    {
        for (int i = 0; i < count; i++) {
            target[i] = source[offset + i];
        }
    }

    private static void selectLongs(long[] source, int offset, int[] ids, int idsOffset, int count, long[] target)
    {
        for (int i = 0; i < count; i++) {
            target[i] = source[offset + ids[idsOffset + i]];
        }
    }

    private static void selectInts(int[] source, int offset, int[] ids, int idsOffset, int count, long[] target)
    {
        for (int i = 0; i < count; i++) {
            target[i] = source[offset + ids[idsOffset + i]];
        }
    }

    private static void selectShorts(short[] source, int offset, int[] ids, int idsOffset, int count, long[] target)
    {
        for (int i = 0; i < count; i++) {
            target[i] = source[offset + ids[idsOffset + i]];
        }
    }

    private static void selectBytes(byte[] source, int offset, int[] ids, int idsOffset, int count, long[] target)
    {
        for (int i = 0; i < count; i++) {
            target[i] = source[offset + ids[idsOffset + i]];
        }
    }
}
