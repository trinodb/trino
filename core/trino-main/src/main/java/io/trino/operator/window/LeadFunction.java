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
package io.trino.operator.window;

import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.ValueWindowFunction;
import io.trino.spi.function.WindowFunctionSignature;

import java.util.Arrays;
import java.util.List;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;

@WindowFunctionSignature(name = "lead", typeVariable = "T", returnType = "T", argumentTypes = "T")
@WindowFunctionSignature(name = "lead", typeVariable = "T", returnType = "T", argumentTypes = {"T", "bigint"})
@WindowFunctionSignature(name = "lead", typeVariable = "T", returnType = "T", argumentTypes = {"T", "bigint", "T"})
public class LeadFunction
        extends ValueWindowFunction
{
    private static final int INITIAL_NON_NULL_INDEX_CAPACITY = 16;

    private final int valueChannel;
    private final int offsetChannel;
    private final int defaultChannel;
    private final boolean ignoreNulls;

    // with IGNORE NULLS and constant offset, the position of the recordedOffset-th non-null value after recordedPosition
    private long recordedOffset;
    private int recordedPosition;
    private long recordedValuePosition;

    // with IGNORE NULLS and varying offset, the non-null positions scanned so far up to scannedUpTo,
    // with firstAfterCurrentIndex the first entry after the current row (or nonNullCount when there is none)
    // TODO: report the size to the memory context, as it can grow with the number of rows in the partition
    private int[] nonNullPositions;
    private int nonNullCount;
    private int scannedUpTo = -1;
    private int firstAfterCurrentIndex;

    public LeadFunction(List<Integer> argumentChannels, boolean ignoreNulls)
    {
        this.valueChannel = argumentChannels.get(0);
        this.offsetChannel = (argumentChannels.size() > 1) ? argumentChannels.get(1) : -1;
        this.defaultChannel = (argumentChannels.size() > 2) ? argumentChannels.get(2) : -1;
        this.ignoreNulls = ignoreNulls;
    }

    @Override
    public void reset()
    {
        recordedOffset = 0;
        nonNullPositions = null;
        nonNullCount = 0;
        scannedUpTo = -1;
        firstAfterCurrentIndex = 0;
    }

    @SqlNullable
    @Override
    public void processRow(BlockBuilder output, int frameStart, int frameEnd, int currentPosition, int excludedStart, int excludedEnd, int keptRow)
    {
        // lead operates over the partition and ignores the frame and its exclusion
        checkCondition(offsetChannel < 0 || !windowIndex.isNull(offsetChannel, currentPosition), INVALID_FUNCTION_ARGUMENT, "Offset must not be null");

        long offset = (offsetChannel < 0) ? 1 : windowIndex.getLong(offsetChannel, currentPosition);
        checkCondition(offset >= 0, INVALID_FUNCTION_ARGUMENT, "Offset must be at least 0");

        long valuePosition;

        if (ignoreNulls && (offset > 0)) {
            if (nonNullPositions != null) {
                valuePosition = findLeadPosition(currentPosition, offset);
            }
            else if (offset == recordedOffset || recordedOffset == 0) {
                if (offset == recordedOffset) {
                    valuePosition = recordedValuePosition;
                    for (int position = recordedPosition + 1; position <= currentPosition && withinPartition(valuePosition); position++) {
                        // with offset 1, the value position is the next non-null position
                        if (position == valuePosition || (offset > 1 && !windowIndex.isNull(valueChannel, position))) {
                            // one fewer non-null value follows the current row
                            do {
                                valuePosition++;
                            }
                            while (withinPartition(valuePosition) && windowIndex.isNull(valueChannel, toIntExact(valuePosition)));
                        }
                    }
                }
                else {
                    recordedOffset = offset;
                    int partitionSize = windowIndex.size();
                    if (offset > partitionSize - 1 - currentPosition) {
                        valuePosition = partitionSize;
                    }
                    else {
                        long count = 0;
                        valuePosition = currentPosition + 1;
                        while (withinPartition(valuePosition)) {
                            if (!windowIndex.isNull(valueChannel, toIntExact(valuePosition))) {
                                count++;
                                if (count == offset) {
                                    break;
                                }
                            }
                            valuePosition++;
                        }
                    }
                }
                recordedPosition = currentPosition;
                recordedValuePosition = valuePosition;
            }
            else {
                // varying offset: switch to indexed lookup for the remainder of the partition
                nonNullPositions = new int[min(INITIAL_NON_NULL_INDEX_CAPACITY, windowIndex.size())];
                valuePosition = findLeadPosition(currentPosition, offset);
            }
        }
        else {
            valuePosition = currentPosition + offset;
        }

        if (withinPartition(valuePosition)) {
            windowIndex.appendTo(valueChannel, toIntExact(valuePosition), output);
        }
        else if (defaultChannel >= 0) {
            windowIndex.appendTo(defaultChannel, currentPosition, output);
        }
        else {
            output.appendNull();
        }

        if (currentPosition == windowIndex.size() - 1) {
            // this was the last row, so do not keep the index while the next partition is loaded
            nonNullPositions = null;
        }
    }

    private long findLeadPosition(int currentPosition, long offset)
    {
        int partitionSize = windowIndex.size();
        if (offset > partitionSize - 1 - currentPosition) {
            return -1;
        }

        if (currentPosition > scannedUpTo) {
            scannedUpTo = currentPosition;
            nonNullCount = 0;
            firstAfterCurrentIndex = 0;
        }
        else {
            while (firstAfterCurrentIndex < nonNullCount && nonNullPositions[firstAfterCurrentIndex] <= currentPosition) {
                firstAfterCurrentIndex++;
            }
        }

        while (nonNullCount - firstAfterCurrentIndex < offset && scannedUpTo + 1 < partitionSize) {
            scannedUpTo++;
            if (!windowIndex.isNull(valueChannel, scannedUpTo)) {
                appendNonNullPosition(scannedUpTo, partitionSize);
            }
        }

        if (offset <= nonNullCount - firstAfterCurrentIndex) {
            return nonNullPositions[firstAfterCurrentIndex + (int) offset - 1];
        }
        return -1;
    }

    private void appendNonNullPosition(int position, int partitionSize)
    {
        if (nonNullCount == nonNullPositions.length) {
            if (2L * firstAfterCurrentIndex >= nonNullPositions.length) {
                int liveCount = nonNullCount - firstAfterCurrentIndex;
                if (liveCount > 0) {
                    System.arraycopy(nonNullPositions, firstAfterCurrentIndex, nonNullPositions, 0, liveCount);
                }
                nonNullCount = liveCount;
                firstAfterCurrentIndex = 0;
            }
            else {
                int newCapacity = toIntExact(min(partitionSize, 2L * nonNullPositions.length));
                nonNullPositions = Arrays.copyOf(nonNullPositions, newCapacity);
            }
        }
        nonNullPositions[nonNullCount++] = position;
    }

    private boolean withinPartition(long valuePosition)
    {
        return valuePosition >= 0 && valuePosition < windowIndex.size();
    }
}
