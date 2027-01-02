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
import io.airlift.slice.Slices;
import io.trino.execution.v2.RadixAggregationLayout.AggregateColumn;
import io.trino.execution.v2.RadixAggregationLayout.KeyColumn;
import io.trino.spi.Page;
import io.trino.spi.block.Block;
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.RowBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.block.VariableWidthBlock;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import java.util.Arrays;
import java.util.Optional;
import java.util.function.Consumer;

import static io.trino.spi.block.Bitmap.allocateWords;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// Collects groups into pages of keys and the states that a partial aggregation makes, which a
/// final aggregation reads
final class RadixStatePageBuilder
{
    private static final int PAGE_ROWS = 8 * RadixBatch.CAPACITY;

    private final RadixAggregationLayout layout;
    private final int[] stateChannels;

    // The rows that are not in a page yet: a column for each key word, then one for the nulls word, and then the state columns.
    // Null from a page, which keeps some of them, to the next row, so that both are not in memory at once.
    @Nullable
    private long[][] columns;
    private int count;

    /// @param stateChannels for each channel of a page, the index of a key, or the number of keys plus the index of an aggregation
    RadixStatePageBuilder(RadixAggregationLayout layout, int[] stateChannels)
    {
        this.layout = requireNonNull(layout, "layout is null");
        this.stateChannels = stateChannels.clone();
    }

    /// The most memory of a page, and also of the rows that are not in a page yet
    static long maxPageBytes(RadixAggregationLayout layout)
    {
        int channels = layout.keys().size() + layout.aggregates().size();
        // The rows have a word of nulls. The state of a decimal has one word more than its columns, and an offset.
        int words = layout.keys().size() + 1 + layout.stateColumns() + layout.aggregates().size();
        return PAGE_ROWS * ((long) words * Long.BYTES + channels * (Integer.BYTES + 1L));
    }

    /// Adds the rows of the batch, whose hashes it overwrites, and passes on each full page
    void add(RadixBatch batch, Consumer<Page> consumer)
    {
        layout.restoreFirstWords(batch);
        if (!batch.hasNulls) {
            Arrays.fill(batch.nulls, 0, batch.count, 0);
        }
        int nulls = layout.keyWords();
        int added = 0;
        while (added < batch.count) {
            if (columns == null) {
                columns = new long[layout.keyWords() + 1 + layout.stateColumns()][PAGE_ROWS];
            }
            int rows = min(batch.count - added, PAGE_ROWS - count);
            System.arraycopy(batch.hashes, added, columns[0], count, rows);
            for (int word = 0; word < batch.keyWords.length; word++) {
                System.arraycopy(batch.keyWords[word], added, columns[1 + word], count, rows);
            }
            System.arraycopy(batch.nulls, added, columns[nulls], count, rows);
            for (int column = 0; column < batch.columns.length; column++) {
                System.arraycopy(batch.columns[column], added, columns[nulls + 1 + column], count, rows);
            }
            added += rows;
            count += rows;
            if (count == PAGE_ROWS) {
                consumer.accept(build());
            }
        }
    }

    /// The rows added since the last full page
    @Nullable
    Page finish()
    {
        return count == 0 ? null : build();
    }

    private Page build()
    {
        int keys = layout.keys().size();
        Block[] blocks = new Block[stateChannels.length];
        for (int channel = 0; channel < blocks.length; channel++) {
            int index = stateChannels[channel];
            if (index < keys) {
                KeyColumn key = layout.keys().get(index);
                blocks[channel] = longs(key.type(), columns[key.word()], key.shift(), count, valid(index));
            }
            else {
                blocks[channel] = states(layout.aggregates().get(index - keys));
            }
        }
        Page page = new Page(count, blocks);
        columns = null;
        count = 0;
        return page;
    }

    private Block states(AggregateColumn aggregate)
    {
        int first = layout.keyWords() + 1 + layout.states().get(aggregate.firstState()).column();
        long[] words = columns[first];
        return switch (aggregate.function()) {
            case COUNT, SUM_BIGINT, SUM_DOUBLE, MIN, MAX -> longs(aggregate.intermediateType(), words, 0, count, valid(aggregate.nullBit()));
            case SUM_DECIMAL -> decimalStates(words, columns[first + 1], columns[first + 2], null, valid(aggregate.nullBit()));
            case AVERAGE_DOUBLE -> RowBlock.fromFieldBlocks(count, new Block[] {
                    new LongArrayBlock(count, Optional.empty(), words),
                    new LongArrayBlock(count, Optional.empty(), columns[first + 1]),
            });
            case AVERAGE_DECIMAL -> {
                long[] counts = columns[first + 3];
                yield decimalStates(words, columns[first + 1], columns[first + 2], counts, validCounts(counts, count));
            }
        };
    }

    private Optional<long[]> valid(int nullBit)
    {
        return valid(columns[layout.keyWords()], nullBit, count);
    }

    // The formats of LongDecimalWithOverflowStateSerializer, and with counts of LongDecimalWithOverflowAndLongStateSerializer
    private Block decimalStates(long[] lows, long[] highs, long[] overflows, @Nullable long[] counts, Optional<long[]> valid)
    {
        Slice states = Slices.allocate(count * 4 * Long.BYTES);
        int[] offsets = new int[count + 1];
        int offset = 0;
        for (int i = 0; i < count; i++) {
            if (valid.isEmpty() || (valid.get()[i >>> 6] >>> i & 1) == 1) {
                long overflow = overflows[i];
                boolean hasOverflow = overflow != 0 || (counts != null && counts[i] != 1);
                states.setLong(offset, lows[i]);
                offset += Long.BYTES;
                if (highs[i] != 0 || (counts == null && hasOverflow)) {
                    states.setLong(offset, highs[i]);
                    offset += Long.BYTES;
                }
                if (hasOverflow) {
                    if (counts != null) {
                        states.setLong(offset, counts[i]);
                        offset += Long.BYTES;
                    }
                    states.setLong(offset, overflow);
                    offset += Long.BYTES;
                }
            }
            offsets[i + 1] = offset;
        }
        return new VariableWidthBlock(count, states.slice(0, offset), offsets, valid);
    }

    /// A column of integers of up to 64 bits, or of doubles as their bits
    ///
    /// @param words the values, which the block may keep
    /// @param shift the first bit of the value in each word. Only values of 32 bits or less have a shift.
    static Block longs(Type type, long[] words, int shift, int count, Optional<long[]> valid)
    {
        Class<?> blockType = type.getValueBlockType();
        if (blockType == LongArrayBlock.class) {
            return new LongArrayBlock(count, valid, words);
        }
        if (blockType == IntArrayBlock.class) {
            int[] ints = new int[count];
            for (int i = 0; i < count; i++) {
                ints[i] = (int) (words[i] >>> shift);
            }
            return new IntArrayBlock(count, valid, ints);
        }
        if (blockType == ShortArrayBlock.class) {
            short[] shorts = new short[count];
            for (int i = 0; i < count; i++) {
                shorts[i] = (short) (words[i] >>> shift);
            }
            return new ShortArrayBlock(count, valid, shorts);
        }
        if (blockType == ByteArrayBlock.class) {
            byte[] bytes = new byte[count];
            for (int i = 0; i < count; i++) {
                bytes[i] = (byte) (words[i] >>> shift);
            }
            return new ByteArrayBlock(count, valid, bytes);
        }
        throw new IllegalArgumentException("Unsupported type " + type);
    }

    /// Bits of the rows that are not null, unless none is
    ///
    /// @param nulls the nulls word of each row, in which `nullBit` is set for a null
    static Optional<long[]> valid(long[] nulls, int nullBit, int count)
    {
        long[] words = allocateWords(count, false);
        long any = 0;
        for (int i = 0; i < count; i++) {
            long isNull = (nulls[i] >>> nullBit) & 1;
            words[i >>> 6] |= (isNull ^ 1) << i;
            any |= isNull;
        }
        return any == 0 ? Optional.empty() : Optional.of(words);
    }

    /// Bits of the rows with a count, unless every row has one
    static Optional<long[]> validCounts(long[] counts, int count)
    {
        long[] words = allocateWords(count, false);
        long nonZero = -1;
        for (int i = 0; i < count; i++) {
            long some = -counts[i] >>> 63;
            words[i >>> 6] |= some << i;
            nonZero &= -counts[i];
        }
        return nonZero < 0 ? Optional.empty() : Optional.of(words);
    }
}
