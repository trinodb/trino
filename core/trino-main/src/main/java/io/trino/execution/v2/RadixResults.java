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

import io.trino.execution.v2.RadixAggregationLayout.AggregateColumn;
import io.trino.execution.v2.RadixAggregationLayout.Function;
import io.trino.execution.v2.RadixAggregationLayout.KeyColumn;
import io.trino.operator.project.SelectedPositions;
import io.trino.spi.block.Block;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Int128;
import jakarta.annotation.Nullable;

import java.util.Optional;

import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.airlift.slice.SizeOf.sizeOfLongArray;
import static io.trino.execution.v2.RadixStatePageBuilder.longs;
import static io.trino.execution.v2.RadixStatePageBuilder.validCounts;
import static io.trino.operator.aggregation.DecimalAverageAggregation.average;
import static java.lang.Double.doubleToRawLongBits;
import static java.lang.Double.longBitsToDouble;
import static java.lang.Math.abs;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

/// Gives the groups of finished tables to the operators above.
///
/// A column is made from the table when an operator first reads it, and only for the groups that
/// are still selected. A filter over an aggregate or a top-n query rejects most groups after it
/// reads one column, so it never pays for the others.
final class RadixResults
{
    private static final int MAX_ROWS = 8 * RadixBatch.CAPACITY;

    private final RadixAggregationLayout layout;
    private final OperatorMemory.Allocation memory;
    private final long reservedBytes;

    private RadixGroupTable table;
    // The groups of the batch are the ones listed, or a range without a list
    private int firstGroup;
    @Nullable
    private int[] groups;
    private int count;

    // The first key word and the null bits of each group of the batch, once a column needs them
    private final long[] firstWords = new long[MAX_ROWS];
    private boolean hasFirstWords;
    private final long[] nulls = new long[MAX_ROWS];
    private boolean hasNullBits;

    private long blockBytes;

    /// @param reservedBytes the memory for this that is reserved already
    RadixResults(RadixAggregationLayout layout, OperatorMemory.Allocation memory, long reservedBytes)
    {
        this.layout = requireNonNull(layout, "layout is null");
        this.memory = requireNonNull(memory, "memory is null");
        this.reservedBytes = reservedBytes;
    }

    /// The memory for the groups of a batch, next to its columns
    static long maxBufferBytes()
    {
        return 2 * sizeOfLongArray(MAX_ROWS) + sizeOfIntArray(MAX_ROWS);
    }

    /// Emits all groups of the table. Returns false as soon as the consumer does.
    boolean emit(RadixGroupTable table, OperatorOutput output)
    {
        this.table = table;
        checkDecimalSums();
        int channels = layout.keys().size() + layout.aggregates().size();
        for (int first = 0; first < table.groups(); first += MAX_ROWS) {
            select(first, null, min(MAX_ROWS, table.groups() - first));
            Batch batch = Batch.sourceWithStableDictionaries(count, channels, this::trySelect, this::load);
            try {
                if (!output.emitFinal(batch)) {
                    return false;
                }
            }
            finally {
                batch.release();
            }
        }
        return true;
    }

    private void select(int firstGroup, @Nullable int[] groups, int count)
    {
        this.firstGroup = firstGroup;
        this.groups = groups;
        this.count = count;
        hasFirstWords = false;
        hasNullBits = false;
        // Operators charge the blocks they still use
        blockBytes = 0;
        memory.set(unreservedBytes());
    }

    private long unreservedBytes()
    {
        return max(0, 2 * sizeOfLongArray(MAX_ROWS) + (groups == null ? 0 : sizeOfIntArray(groups.length)) + blockBytes - reservedBytes);
    }

    private boolean trySelect(SelectedPositions positions)
    {
        int size = positions.size();
        if (groups == null && !positions.isList()) {
            select(firstGroup + positions.getOffset(), null, size);
            return true;
        }
        int[] selected = new int[size];
        for (int i = 0; i < size; i++) {
            int position = positions.position(i);
            selected[i] = groups == null ? firstGroup + position : groups[position];
        }
        select(0, selected, size);
        return true;
    }

    private Block load(int channel)
    {
        int keys = layout.keys().size();
        Block block = channel < keys ? key(channel) : result(layout.aggregates().get(channel - keys));
        blockBytes += block.getRetainedSizeInBytes();
        memory.setAndWait(unreservedBytes());
        return block;
    }

    private Block key(int index)
    {
        KeyColumn key = layout.keys().get(index);
        long[] words = new long[count];
        if (key.word() == 0) {
            System.arraycopy(firstWords(), 0, words, 0, count);
        }
        else {
            read(key.word(), words);
        }
        return longs(key.type(), words, key.shift(), count, valid(index));
    }

    private long[] firstWords()
    {
        if (!hasFirstWords) {
            read(0, firstWords);
            long[][] otherWords = new long[layout.keyWords() - 1][count];
            for (int word = 0; word < otherWords.length; word++) {
                read(1 + word, otherWords[word]);
            }
            boolean hasNulls = table.isNullable();
            RadixAggregationLayout.restoreFirstWords(firstWords, otherWords, hasNulls ? nullBits() : null, hasNulls, layout.keyNullMask(), count);
            hasFirstWords = true;
        }
        return firstWords;
    }

    // A bit for each null key and each aggregation that has seen no value
    private long[] nullBits()
    {
        if (!hasNullBits) {
            read(table.tableLayout().nulls(), nulls);
            RadixGroupTable.flipBits(nulls, layout.stateNullMask(), count);
            hasNullBits = true;
        }
        return nulls;
    }

    private Optional<long[]> valid(int nullBit)
    {
        if (!table.isNullable()) {
            return Optional.empty();
        }
        return RadixStatePageBuilder.valid(nullBits(), nullBit, count);
    }

    private void read(int offset, long[] target)
    {
        if (groups == null) {
            table.copyWords(offset, firstGroup, count, target);
        }
        else {
            table.copyWords(offset, groups, count, target);
        }
    }

    // Reads one word of a state
    private long[] state(int state, int word)
    {
        long[] words = new long[count];
        read(table.tableLayout().states()[state] + word, words);
        return words;
    }

    private Block result(AggregateColumn aggregate)
    {
        int state = aggregate.firstState();
        return switch (aggregate.function()) {
            case COUNT -> longs(aggregate.outputType(), state(state, 0), 0, count, Optional.empty());
            case SUM_BIGINT, SUM_DOUBLE -> longs(aggregate.outputType(), state(state, 0), 0, count, valid(aggregate.nullBit()));
            case MIN, MAX -> {
                long[] words = state(state, 0);
                RadixGroupTable.restoreExtremes(layout.states().get(state), words, table.isNullable() ? nullBits() : null, count);
                yield longs(aggregate.outputType(), words, 0, count, valid(aggregate.nullBit()));
            }
            case SUM_DECIMAL -> decimalSums(state(state, 0), state(state, 1), valid(aggregate.nullBit()));
            case AVERAGE_DOUBLE -> averages(state(state, 0), state(state + 1, 0));
            case AVERAGE_DECIMAL -> decimalAverages((DecimalType) aggregate.outputType(), state(state, 0), state(state, 1), state(state, 2), state(state + 1, 0));
        };
    }

    // A sum that overflows fails the query even if no operator reads it
    private void checkDecimalSums()
    {
        for (AggregateColumn aggregate : layout.aggregates()) {
            if (aggregate.function() == Function.SUM_DECIMAL) {
                table.checkDecimalSums(table.tableLayout().states()[aggregate.firstState()]);
            }
        }
    }

    private Block decimalSums(long[] lows, long[] highs, Optional<long[]> valid)
    {
        long[] sums = new long[2 * count];
        for (int i = 0; i < count; i++) {
            sums[2 * i] = highs[i];
            sums[2 * i + 1] = lows[i];
        }
        return new Int128ArrayBlock(count, valid, sums);
    }

    private Block averages(long[] sums, long[] counts)
    {
        for (int i = 0; i < count; i++) {
            // Without a count this is not a number, and is null below
            sums[i] = doubleToRawLongBits(longBitsToDouble(sums[i]) / counts[i]);
        }
        return new LongArrayBlock(count, validCounts(counts, count), sums);
    }

    private Block decimalAverages(DecimalType type, long[] lows, long[] highs, long[] overflows, long[] counts)
    {
        long[] averages = new long[type.isShort() ? count : 2 * count];
        for (int i = 0; i < count; i++) {
            if (counts[i] == 0) {
                continue;
            }
            if (type.isShort() && overflows[i] == 0 && highs[i] == lows[i] >> 63) {
                averages[i] = divideHalfUp(lows[i], counts[i]);
                continue;
            }
            Int128 average = average(highs[i], lows[i], overflows[i], counts[i], type);
            if (type.isShort()) {
                averages[i] = average.toLongExact();
            }
            else {
                averages[2 * i] = average.getHigh();
                averages[2 * i + 1] = average.getLow();
            }
        }
        if (type.isShort()) {
            return new LongArrayBlock(count, validCounts(counts, count), averages);
        }
        return new Int128ArrayBlock(count, validCounts(counts, count), averages);
    }

    private static long divideHalfUp(long sum, long count)
    {
        long quotient = sum / count;
        long remainder = abs(sum % count);
        if (remainder >= count - remainder) {
            quotient += sum < 0 ? -1 : 1;
        }
        return quotient;
    }
}
