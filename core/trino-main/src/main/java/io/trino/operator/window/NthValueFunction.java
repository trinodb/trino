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
import io.trino.spi.function.WindowIndex;

import java.util.List;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Math.toIntExact;

@WindowFunctionSignature(name = "nth_value", typeVariable = "T", returnType = "T", argumentTypes = {"T", "bigint"})
public class NthValueFunction
        extends ValueWindowFunction
{
    private final int valueChannel;
    private final int offsetChannel;
    private final boolean ignoreNulls;

    private final NonNullWindowCursor mainCursor = new NonNullWindowCursor();
    private final NonNullWindowCursor leftExclusionCursor = new NonNullWindowCursor();
    private final NonNullWindowCursor rightExclusionCursor = new NonNullWindowCursor();

    public NthValueFunction(List<Integer> argumentChannels, boolean ignoreNulls)
    {
        this.valueChannel = argumentChannels.get(0);
        this.offsetChannel = argumentChannels.get(1);
        this.ignoreNulls = ignoreNulls;
    }

    @Override
    public void reset()
    {
        mainCursor.reset();
        leftExclusionCursor.reset();
        rightExclusionCursor.reset();
    }

    @SqlNullable
    @Override
    public void processRow(BlockBuilder output, int frameStart, int frameEnd, int currentPosition, int excludedStart, int excludedEnd, int keptRow)
    {
        if (frameStart < 0 || windowIndex.isNull(offsetChannel, currentPosition)) {
            output.appendNull();
            return;
        }

        long offset = windowIndex.getLong(offsetChannel, currentPosition);
        checkCondition(offset >= 1, INVALID_FUNCTION_ARGUMENT, "Offset must be at least 1");

        int valuePosition;
        if (excludedStart <= excludedEnd) {
            valuePosition = findNthInExcludedFrame(frameStart, frameEnd, excludedStart, excludedEnd, keptRow, offset);
        }
        else if (!ignoreNulls) {
            long frameSize = (long) frameEnd - frameStart + 1;
            valuePosition = offset <= frameSize ? toIntExact(frameStart + (offset - 1)) : -1;
        }
        else {
            valuePosition = mainCursor.findNthNonNull(windowIndex, valueChannel, frameStart, frameEnd, offset);
        }

        if (valuePosition < 0) {
            output.appendNull();
        }
        else {
            windowIndex.appendTo(valueChannel, valuePosition, output);
        }
    }

    private int findNthInExcludedFrame(int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow, long offset)
    {
        // Search left of the excluded rows, then the kept row, then right
        long leftCount = excludedStart - frameStart;
        long rightCount = frameEnd - excludedEnd;

        if (!ignoreNulls) {
            if (offset <= leftCount) {
                return toIntExact(frameStart + (offset - 1));
            }
            long remaining = offset - leftCount;
            if (keptRow >= 0) {
                if (remaining == 1) {
                    return keptRow;
                }
                remaining--;
            }
            if (remaining <= rightCount) {
                return toIntExact(excludedEnd + remaining);
            }
            return -1;
        }

        long survivingSize = leftCount + rightCount;
        if (keptRow >= 0) {
            survivingSize++;
        }
        if (offset > survivingSize) {
            return -1;
        }

        long remaining = offset;
        if (leftCount > 0) {
            // A miss scans the full left segment and leaves its count in nonNullCount()
            int leftPosition = leftExclusionCursor.findNthNonNullOrCount(windowIndex, valueChannel, frameStart, excludedStart - 1, remaining);
            if (leftPosition >= 0) {
                return leftPosition;
            }
            remaining -= leftExclusionCursor.nonNullCount();
        }

        if (keptRow >= 0 && !windowIndex.isNull(valueChannel, keptRow)) {
            if (remaining == 1) {
                return keptRow;
            }
            remaining--;
        }

        if (rightCount > 0) {
            return rightExclusionCursor.findNthNonNull(windowIndex, valueChannel, excludedEnd + 1, frameEnd, remaining);
        }

        return -1;
    }

    private static final class NonNullWindowCursor
    {
        // Tracks the exact number of non-null values in [rangeStart, rangeEnd] (empty when rangeEnd == rangeStart - 1).
        // rangeEnd can sit past or short of a requested frameEnd when frames shrink or scanning stops early at offset.
        // When nonNullCount > 0, lastNonNull is the largest non-null position in [rangeStart, rangeEnd];
        // when nonNullCount == 0, lastNonNull is -1.
        private int rangeStart;
        private int rangeEnd = -1;
        private int nonNullCount;
        private int lastNonNull = -1;

        public void reset()
        {
            rangeStart = 0;
            rangeEnd = -1;
            nonNullCount = 0;
            lastNonNull = -1;
        }

        public int nonNullCount()
        {
            return nonNullCount;
        }

        public int findNthNonNull(WindowIndex windowIndex, int channel, int frameStart, int frameEnd, long offset)
        {
            long frameSize = (long) frameEnd - frameStart + 1;
            if (offset > frameSize) {
                return -1;
            }
            return findNthNonNullOrCount(windowIndex, channel, frameStart, frameEnd, offset);
        }

        public int findNthNonNullOrCount(WindowIndex windowIndex, int channel, int frameStart, int frameEnd, long offset)
        {
            if (frameStart < rangeStart || frameStart > rangeEnd) {
                rangeStart = frameStart;
                rangeEnd = frameStart - 1;
                nonNullCount = 0;
                lastNonNull = -1;
            }
            else {
                while (rangeStart < frameStart) {
                    if (!windowIndex.isNull(channel, rangeStart)) {
                        nonNullCount--;
                    }
                    rangeStart++;
                }
                if (nonNullCount == 0) {
                    lastNonNull = -1;
                }
            }

            if (nonNullCount == offset) {
                return lastNonNull <= frameEnd ? lastNonNull : -1;
            }

            if (nonNullCount > offset) {
                rangeStart = frameStart;
                rangeEnd = frameStart - 1;
                nonNullCount = 0;
                lastNonNull = -1;
            }

            while (rangeEnd < frameEnd) {
                rangeEnd++;
                if (!windowIndex.isNull(channel, rangeEnd)) {
                    nonNullCount++;
                    lastNonNull = rangeEnd;
                    if (nonNullCount == offset) {
                        return lastNonNull;
                    }
                }
            }

            return -1;
        }
    }
}
