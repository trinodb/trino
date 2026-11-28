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
import io.trino.spi.block.ByteArrayBlock;
import io.trino.spi.block.IntArrayBlock;
import io.trino.spi.block.LongArrayBlock;
import io.trino.spi.block.ShortArrayBlock;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.SourcePage;
import io.trino.spi.type.Type;

import static io.trino.sql.gen.columnar.ColumnarFilterUtils.removeNullPositions;
import static java.util.Objects.requireNonNull;

/**
 * Selects the non-null positions of a column of a type stored as a long, such as BIGINT,
 * INTEGER or a short DECIMAL, whose value is in the range {@code [low, low + span]}.
 * <p>
 * The range is evaluated on unsigned 64-bit arithmetic, so a range can wrap around: the
 * values other than {@code c} are the range {@code [c + 1, c - 1]}, of span {@code 2^64 - 2}.
 * Comparisons with constants, BETWEEN and {@code <>} all reduce to one unsigned comparison per
 * position, which runs in a loop over the raw values of the block, without a branch on the
 * result. Nulls are removed from the selected positions afterward, instead of tested for
 * each position.
 */
public final class LongRangeColumnarFilter
        implements ColumnarFilter
{
    private final InputChannels inputChannels;
    private final Type type;
    private final long low;
    private final long span;

    public LongRangeColumnarFilter(InputChannels inputChannels, Type type, long low, long span)
    {
        this.inputChannels = requireNonNull(inputChannels, "inputChannels is null");
        this.type = requireNonNull(type, "type is null");
        this.low = low;
        this.span = span;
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
        return switch (block) {
            case LongArrayBlock longBlock -> removeNullPositions(
                    outputPositions,
                    filterRange(longBlock.getRawValues(), longBlock.getRawValuesOffset(), outputPositions, offset, size),
                    longBlock.getRawValueIsValid(),
                    longBlock.getRawValuesOffset());
            case IntArrayBlock intBlock -> removeNullPositions(
                    outputPositions,
                    filterRange(intBlock.getRawValues(), intBlock.getRawValuesOffset(), outputPositions, offset, size),
                    intBlock.getRawValueIsValid(),
                    intBlock.getRawValuesOffset());
            case ShortArrayBlock shortBlock -> removeNullPositions(
                    outputPositions,
                    filterRange(shortBlock.getRawValues(), shortBlock.getRawValuesOffset(), outputPositions, offset, size),
                    shortBlock.getRawValueIsValid(),
                    shortBlock.getRawValuesOffset());
            case ByteArrayBlock byteBlock -> removeNullPositions(
                    outputPositions,
                    filterRange(byteBlock.getRawValues(), byteBlock.getRawValuesOffset(), outputPositions, offset, size),
                    byteBlock.getRawValueIsValid(),
                    byteBlock.getRawValuesOffset());
            default -> filterRangeGeneric(block, outputPositions, offset, size);
        };
    }

    @Override
    public int filterPositionsList(ConnectorSession session, int[] outputPositions, int[] activePositions, int offset, int size, SourcePage page)
    {
        Block block = page.getBlock(0);
        return switch (block) {
            case LongArrayBlock longBlock -> removeNullPositions(
                    outputPositions,
                    filterList(longBlock.getRawValues(), longBlock.getRawValuesOffset(), outputPositions, activePositions, offset, size),
                    longBlock.getRawValueIsValid(),
                    longBlock.getRawValuesOffset());
            case IntArrayBlock intBlock -> removeNullPositions(
                    outputPositions,
                    filterList(intBlock.getRawValues(), intBlock.getRawValuesOffset(), outputPositions, activePositions, offset, size),
                    intBlock.getRawValueIsValid(),
                    intBlock.getRawValuesOffset());
            case ShortArrayBlock shortBlock -> removeNullPositions(
                    outputPositions,
                    filterList(shortBlock.getRawValues(), shortBlock.getRawValuesOffset(), outputPositions, activePositions, offset, size),
                    shortBlock.getRawValueIsValid(),
                    shortBlock.getRawValuesOffset());
            case ByteArrayBlock byteBlock -> removeNullPositions(
                    outputPositions,
                    filterList(byteBlock.getRawValues(), byteBlock.getRawValuesOffset(), outputPositions, activePositions, offset, size),
                    byteBlock.getRawValueIsValid(),
                    byteBlock.getRawValuesOffset());
            default -> filterListGeneric(block, outputPositions, activePositions, offset, size);
        };
    }

    private int filterRange(long[] values, int valuesOffset, int[] outputPositions, int offset, int size)
    {
        long low = this.low;
        long span = this.span;
        int outputPositionsCount = 0;
        for (int position = offset; position < offset + size; position++) {
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += isInRange(values[valuesOffset + position], low, span) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterRange(int[] values, int valuesOffset, int[] outputPositions, int offset, int size)
    {
        long low = this.low;
        long span = this.span;
        int outputPositionsCount = 0;
        for (int position = offset; position < offset + size; position++) {
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += isInRange(values[valuesOffset + position], low, span) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterRange(short[] values, int valuesOffset, int[] outputPositions, int offset, int size)
    {
        long low = this.low;
        long span = this.span;
        int outputPositionsCount = 0;
        for (int position = offset; position < offset + size; position++) {
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += isInRange(values[valuesOffset + position], low, span) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterRange(byte[] values, int valuesOffset, int[] outputPositions, int offset, int size)
    {
        long low = this.low;
        long span = this.span;
        int outputPositionsCount = 0;
        for (int position = offset; position < offset + size; position++) {
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += isInRange(values[valuesOffset + position], low, span) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterList(long[] values, int valuesOffset, int[] outputPositions, int[] activePositions, int offset, int size)
    {
        long low = this.low;
        long span = this.span;
        int outputPositionsCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += isInRange(values[valuesOffset + position], low, span) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterList(int[] values, int valuesOffset, int[] outputPositions, int[] activePositions, int offset, int size)
    {
        long low = this.low;
        long span = this.span;
        int outputPositionsCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += isInRange(values[valuesOffset + position], low, span) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterList(short[] values, int valuesOffset, int[] outputPositions, int[] activePositions, int offset, int size)
    {
        long low = this.low;
        long span = this.span;
        int outputPositionsCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += isInRange(values[valuesOffset + position], low, span) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    private int filterList(byte[] values, int valuesOffset, int[] outputPositions, int[] activePositions, int offset, int size)
    {
        long low = this.low;
        long span = this.span;
        int outputPositionsCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            outputPositions[outputPositionsCount] = position;
            outputPositionsCount += isInRange(values[valuesOffset + position], low, span) ? 1 : 0;
        }
        return outputPositionsCount;
    }

    // for blocks of other classes, which the types handled here do not produce
    private int filterRangeGeneric(Block block, int[] outputPositions, int offset, int size)
    {
        int outputPositionsCount = 0;
        for (int position = offset; position < offset + size; position++) {
            if (!block.isNull(position) && isInRange(type.getLong(block, position), low, span)) {
                outputPositions[outputPositionsCount++] = position;
            }
        }
        return outputPositionsCount;
    }

    private int filterListGeneric(Block block, int[] outputPositions, int[] activePositions, int offset, int size)
    {
        int outputPositionsCount = 0;
        for (int index = offset; index < offset + size; index++) {
            int position = activePositions[index];
            if (!block.isNull(position) && isInRange(type.getLong(block, position), low, span)) {
                outputPositions[outputPositionsCount++] = position;
            }
        }
        return outputPositionsCount;
    }

    private static boolean isInRange(long value, long low, long span)
    {
        return Long.compareUnsigned(value - low, span) <= 0;
    }

    @Override
    public String toString()
    {
        return "LongRangeColumnarFilter{type=" + type + ", low=" + low + ", span=" + Long.toUnsignedString(span) + "}";
    }
}
