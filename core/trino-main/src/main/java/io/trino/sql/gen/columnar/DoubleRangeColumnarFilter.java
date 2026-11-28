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
import io.trino.spi.block.Block;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.sql.gen.columnar.ColumnarFilterUtils.removeNullPositions;
import static java.lang.Double.longBitsToDouble;
import static java.lang.Float.intBitsToFloat;
import static java.util.Objects.requireNonNull;

/**
 * Selects the non-null positions of a DOUBLE or REAL column whose value is between a lower and
 * an upper bound, each inclusive or exclusive, or, when negated, whose value is not. The bounds
 * are compared with the same IEEE 754 comparisons as the comparison operators of these types,
 * so NaN is never in the range, and 0.0 and -0.0 are equal.
 * <p>
 * Runs in a loop over the raw values of the block, without a branch on the result. Nulls are
 * removed from the selected positions afterward, instead of tested for each position.
 */
public final class DoubleRangeColumnarFilter
        implements ColumnarFilter
{
    private final InputChannels inputChannels;
    private final Type type;
    private final double low;
    private final boolean lowInclusive;
    private final double high;
    private final boolean highInclusive;
    private final boolean negated;

    public DoubleRangeColumnarFilter(InputChannels inputChannels, Type type, double low, boolean lowInclusive, double high, boolean highInclusive, boolean negated)
    {
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.type = requireNonNull(type, "type is null");
        checkArgument(type.equals(DOUBLE) || type.equals(REAL), "Unsupported type: %s", type);
        this.low = low;
        this.lowInclusive = lowInclusive;
        this.high = high;
        this.highInclusive = highInclusive;
        this.negated = negated;
    }

    @Override
    public InputChannels getInputChannels()
    {
        return inputChannels;
    }

    @Override
    public int filterPositionsRange(ConnectorSession session, int[] outputPositions, int offset, int size, SourcePage page)
    {
        Block block = page.getBlock(0);
        if (type.equals(DOUBLE) && block instanceof LongArrayBlock longBlock) {
            return removeNullPositions(
                    outputPositions,
                    filterDoubleRange(longBlock.getRawValues(), longBlock.getRawValuesOffset(), outputPositions, offset, size),
                    longBlock.getRawValueIsValid(),
                    longBlock.getRawValuesOffset());
        }
        if (type.equals(REAL) && block instanceof IntArrayBlock intBlock) {
            return removeNullPositions(
                    outputPositions,
                    filterRealRange(intBlock.getRawValues(), intBlock.getRawValuesOffset(), outputPositions, offset, size),
                    intBlock.getRawValueIsValid(),
                    intBlock.getRawValuesOffset());
        }
        int outputPositionsCount = 0;
        for (int position = offset; position < offset + size; position++) {
            if (!block.isNull(position) && matches(readValue(block, position))) {
                outputPositions[outputPositionsCount++] = position;
            }
        }
        return outputPositionsCount;
    }

    @Override
    public int filterPositionsList(ConnectorSession session, int[] outputPositions, int[] activePositions, int offset, int size, SourcePage page)
    {
        Block block = page.getBlock(0);
        if (type.equals(DOUBLE) && block instanceof LongArrayBlock longBlock) {
            return removeNullPositions(
                    outputPositions,
                    filterDoubleList(longBlock.getRawValues(), longBlock.getRawValuesOffset(), outputPositions, activePositions, offset, size),
                    longBlock.getRawValueIsValid(),
                    longBlock.getRawValuesOffset());
        }
        if (type.equals(REAL) && block instanceof IntArrayBlock intBlock) {
            return removeNullPositions(
                    outputPositions,
                    filterRealList(intBlock.getRawValues(), intBlock.getRawValuesOffset(), outputPositions, activePositions, offset, size),
                    intBlock.getRawValueIsValid(),
                    intBlock.getRawValuesOffset());
        }
        int outputPositionsCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            if (!block.isNull(position) && matches(readValue(block, position))) {
                outputPositions[outputPositionsCount++] = position;
            }
        }
        return outputPositionsCount;
    }

    private int filterDoubleRange(long[] values, int valuesOffset, int[] outputPositions, int offset, int size)
    {
        int outputPositionsCount = 0;
        for (int position = offset; position < offset + size; position++) {
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += matches(longBitsToDouble(values[valuesOffset + position])) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterRealRange(int[] values, int valuesOffset, int[] outputPositions, int offset, int size)
    {
        int outputPositionsCount = 0;
        for (int position = offset; position < offset + size; position++) {
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += matches(intBitsToFloat(values[valuesOffset + position])) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterDoubleList(long[] values, int valuesOffset, int[] outputPositions, int[] activePositions, int offset, int size)
    {
        int outputPositionsCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += matches(longBitsToDouble(values[valuesOffset + position])) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterRealList(int[] values, int valuesOffset, int[] outputPositions, int[] activePositions, int offset, int size)
    {
        int outputPositionsCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += matches(intBitsToFloat(values[valuesOffset + position])) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private double readValue(Block block, int position)
    {
        if (type.equals(REAL)) {
            return intBitsToFloat((int) type.getLong(block, position));
        }
        return type.getDouble(block, position);
    }

    // a float widened to a double compares with the bounds as the float would
    private boolean matches(double value)
    {
        boolean aboveLow = lowInclusive ? value >= low : value > low;
        boolean belowHigh = highInclusive ? value <= high : value < high;
        return (aboveLow & belowHigh) != negated;
    }

    @Override
    public String toString()
    {
        return "DoubleRangeColumnarFilter{type=" + type +
                ", low=" + low + (lowInclusive ? " inclusive" : " exclusive") +
                ", high=" + high + (highInclusive ? " inclusive" : " exclusive") +
                ", negated=" + negated + "}";
    }
}
