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
package io.trino.sql.gen.columnar;

import io.trino.operator.project.InputChannels;
import io.trino.spi.block.BitArrayBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;

import static io.trino.spi.block.Bitmap.getBits;
import static java.lang.Math.min;
import static java.util.Objects.requireNonNull;

public class BooleanColumnarFilter
        implements ColumnarFilter
{
    private final InputChannels inputChannels;
    private final boolean negated;
    private final boolean selectNulls;

    public BooleanColumnarFilter(InputChannels inputChannels)
    {
        this(inputChannels, false, false);
    }

    private BooleanColumnarFilter(InputChannels inputChannels, boolean negated, boolean selectNulls)
    {
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.negated = negated;
        this.selectNulls = selectNulls;
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage page)
    {
        BitArrayBlock block = (BitArrayBlock) page.getBlock(0);
        long[] values = block.getRawValues();
        long[] validity = block.getRawValueIsValid();
        int rawOffset = block.getRawValuesOffset();

        int outputCount = 0;
        int end = offset + size;
        for (int position = offset; position < end; position += Long.SIZE) {
            int bitsInWord = min(Long.SIZE, end - position);
            long selected = getBits(values, rawOffset, position, bitsInWord);
            if (negated) {
                selected = ~selected;
            }
            if (validity != null) {
                long valid = getBits(validity, rawOffset, position, bitsInWord);
                selected = selectNulls ? selected | ~valid : selected & valid;
            }
            while (selected != 0) {
                int bit = Long.numberOfTrailingZeros(selected);
                if (bit >= bitsInWord) {
                    break;
                }
                outputPositions[outputCount++] = position + bit;
                selected &= selected - 1;
            }
        }
        return outputCount;
    }

    @Override
    public int filterPositionsList(ConnectorSession session, int[] outputPositions, int[] activePositions, int offset, int size, SourcePage page)
    {
        BitArrayBlock block = (BitArrayBlock) page.getBlock(0);
        long[] values = block.getRawValues();
        long[] validity = block.getRawValueIsValid();
        int rawOffset = block.getRawValuesOffset();

        if (validity == null) {
            return filterList(outputPositions, activePositions, offset, size, values, rawOffset, negated ? 1 : 0);
        }
        return filterNullableList(outputPositions, activePositions, offset, size, values, validity, rawOffset, negated ? 1 : 0, selectNulls ? 1 : 0);
    }

    // The list loops compute each result as 0 or 1 from the bits, because the JIT can compile a boolean into a branch,
    // which is mispredicted often when the values are mixed

    private static int filterList(int[] outputPositions, int[] activePositions, int offset, int size, long[] values, int rawOffset, int negated)
    {
        int outputCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            outputPositions[outputCount] = position;
            outputCount += bit(values, rawOffset + position) ^ negated;
        }
        return outputCount;
    }

    private static int filterNullableList(int[] outputPositions, int[] activePositions, int offset, int size, long[] values, long[] validity, int rawOffset, int negated, int selectNulls)
    {
        int outputCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            int valid = bit(validity, rawOffset + position);
            outputPositions[outputCount] = position;
            outputCount += ((bit(values, rawOffset + position) ^ negated) & valid) | (selectNulls & (valid ^ 1));
        }
        return outputCount;
    }

    private static int bit(long[] words, int index)
    {
        return (int) (words[index >>> 6] >>> index) & 1;
    }

    /**
     * Selects the positions that are false.
     */
    public static final class Negated
            extends BooleanColumnarFilter
    {
        public Negated(InputChannels inputChannels)
        {
            super(inputChannels, true, false);
        }
    }

    /**
     * Selects the positions that are false or null.
     */
    public static final class NotTrue
            extends BooleanColumnarFilter
    {
        public NotTrue(InputChannels inputChannels)
        {
            super(inputChannels, true, true);
        }
    }
}
