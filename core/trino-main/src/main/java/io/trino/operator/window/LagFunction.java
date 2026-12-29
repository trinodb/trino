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

@WindowFunctionSignature(name = "lag", typeVariable = "T", returnType = "T", argumentTypes = "T")
@WindowFunctionSignature(name = "lag", typeVariable = "T", returnType = "T", argumentTypes = {"T", "bigint"})
@WindowFunctionSignature(name = "lag", typeVariable = "T", returnType = "T", argumentTypes = {"T", "bigint", "T"})
public class LagFunction
        extends ValueWindowFunction
{
    private static final int INITIAL_NON_NULL_INDEX_CAPACITY = 16;

    private final int valueChannel;
    private final int offsetChannel;
    private final int defaultChannel;
    private final boolean ignoreNulls;

    // with IGNORE NULLS and constant offset, the number of non-null values before recordedPosition,
    // up to recordedOffset, and the position of the oldest one
    private long recordedOffset;
    private int recordedPosition;
    private long recordedNonNullCount;
    private int recordedOldestNonNullPosition;

    // with IGNORE NULLS and varying offset, the non-null positions up to scannedUpTo
    // TODO: report the size to the memory context, as it can grow with the number of rows in the partition
    private int[] nonNullPositions;
    private int nonNullCount;
    private int scannedUpTo = -1;

    public LagFunction(List<Integer> argumentChannels, boolean ignoreNulls)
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
    }

    @SqlNullable
    @Override
    public void processRow(BlockBuilder output, int frameStart, int frameEnd, int currentPosition, int excludedStart, int excludedEnd, int keptRow)
    {
        // lag operates over the partition and ignores the frame and its exclusion
        checkCondition(offsetChannel < 0 || !windowIndex.isNull(offsetChannel, currentPosition), INVALID_FUNCTION_ARGUMENT, "Offset must not be null");

        long offset = (offsetChannel < 0) ? 1 : windowIndex.getLong(offsetChannel, currentPosition);
        checkCondition(offset >= 0, INVALID_FUNCTION_ARGUMENT, "Offset must be at least 0");

        long valuePosition;

        if (ignoreNulls && (offset > 0)) {
            if (nonNullPositions != null) {
                valuePosition = findLagPosition(currentPosition, offset);
            }
            else if (offset == recordedOffset || recordedOffset == 0) {
                if (offset == recordedOffset) {
                    for (int position = recordedPosition; position < currentPosition; position++) {
                        if (!windowIndex.isNull(valueChannel, position)) {
                            if (recordedNonNullCount < offset) {
                                if (recordedNonNullCount == 0) {
                                    recordedOldestNonNullPosition = position;
                                }
                                recordedNonNullCount++;
                            }
                            else if (offset == 1) {
                                // this value replaces the only one within the offset
                                recordedOldestNonNullPosition = position;
                            }
                            else {
                                // the oldest value is now beyond the offset
                                do {
                                    recordedOldestNonNullPosition++;
                                }
                                while (windowIndex.isNull(valueChannel, recordedOldestNonNullPosition));
                            }
                        }
                    }
                }
                else {
                    long count = 0;
                    int oldestNonNullPosition = -1;
                    for (int position = currentPosition - 1; position >= 0 && count < offset; position--) {
                        if (!windowIndex.isNull(valueChannel, position)) {
                            count++;
                            oldestNonNullPosition = position;
                        }
                    }
                    recordedOffset = offset;
                    recordedNonNullCount = count;
                    recordedOldestNonNullPosition = oldestNonNullPosition;
                }
                recordedPosition = currentPosition;
                valuePosition = (recordedNonNullCount == offset) ? recordedOldestNonNullPosition : -1;
            }
            else {
                // varying offset: switch to indexed lookup for the remainder of the partition
                nonNullPositions = new int[min(INITIAL_NON_NULL_INDEX_CAPACITY, windowIndex.size())];
                valuePosition = findLagPosition(currentPosition, offset);
            }
        }
        else {
            valuePosition = currentPosition - offset;
        }

        if (withinPartition(valuePosition, currentPosition)) {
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

    private long findLagPosition(int currentPosition, long offset)
    {
        if (offset > currentPosition) {
            return -1;
        }

        while (scannedUpTo + 1 < currentPosition) {
            scannedUpTo++;
            if (!windowIndex.isNull(valueChannel, scannedUpTo)) {
                appendNonNullPosition(scannedUpTo);
            }
        }

        if (offset <= nonNullCount) {
            return nonNullPositions[nonNullCount - (int) offset];
        }
        return -1;
    }

    private void appendNonNullPosition(int position)
    {
        if (nonNullCount == nonNullPositions.length) {
            int newCapacity = toIntExact(min(windowIndex.size(), 2L * nonNullPositions.length));
            nonNullPositions = Arrays.copyOf(nonNullPositions, newCapacity);
        }
        nonNullPositions[nonNullCount++] = position;
    }

    private boolean withinPartition(long valuePosition, long currentPosition)
    {
        return valuePosition >= 0 && valuePosition <= currentPosition;
    }
}
