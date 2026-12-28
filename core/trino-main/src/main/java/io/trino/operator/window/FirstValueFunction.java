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

import static com.google.common.collect.Iterables.getOnlyElement;

@WindowFunctionSignature(name = "first_value", typeVariable = "T", returnType = "T", argumentTypes = "T")
public class FirstValueFunction
        extends ValueWindowFunction
{
    private final int argumentChannel;
    private final boolean ignoreNulls;

    // First non-null position in [frameStart, frameEnd], ignoring the exclusion.
    private final FirstNonNullCache primaryCache = new FirstNonNullCache();
    // First non-null position after the excluded range, used when the first non-null value of the frame is excluded.
    private final FirstNonNullCache postExclusionCache = new FirstNonNullCache();

    public FirstValueFunction(List<Integer> argumentChannels, boolean ignoreNulls)
    {
        this.argumentChannel = getOnlyElement(argumentChannels);
        this.ignoreNulls = ignoreNulls;
    }

    @Override
    public void reset()
    {
        primaryCache.reset();
        postExclusionCache.reset();
    }

    @SqlNullable
    @Override
    public void processRow(BlockBuilder output, int frameStart, int frameEnd, int currentPosition, int excludedStart, int excludedEnd, int keptRow)
    {
        // empty frame
        if (frameStart < 0) {
            output.appendNull();
            return;
        }

        if (!ignoreNulls) {
            int position = findFirstSurvivingPosition(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
            if (position < 0) {
                output.appendNull();
                return;
            }
            windowIndex.appendTo(argumentChannel, position, output);
            return;
        }

        int valuePosition = primaryCache.findFirstNonNull(windowIndex, argumentChannel, frameStart, frameEnd);
        if (valuePosition < 0) {
            output.appendNull();
            return;
        }

        if (valuePosition < excludedStart || valuePosition > excludedEnd || valuePosition == keptRow) {
            windowIndex.appendTo(argumentChannel, valuePosition, output);
            return;
        }

        // valuePosition lies inside the excluded range, so every position in [frameStart, valuePosition - 1]
        // (including [frameStart, excludedStart - 1]) is null. Only keptRow (if it follows valuePosition
        // inside the excluded range) or [excludedEnd + 1, frameEnd] can provide a non-null value.
        if (keptRow > valuePosition && !windowIndex.isNull(argumentChannel, keptRow)) {
            windowIndex.appendTo(argumentChannel, keptRow, output);
            return;
        }

        if (excludedEnd < frameEnd) {
            int postExclusionPosition = postExclusionCache.findFirstNonNull(windowIndex, argumentChannel, excludedEnd + 1, frameEnd);
            if (postExclusionPosition >= 0) {
                windowIndex.appendTo(argumentChannel, postExclusionPosition, output);
                return;
            }
        }

        output.appendNull();
    }

    private static int findFirstSurvivingPosition(int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        if (excludedStart > excludedEnd || frameStart < excludedStart) {
            return frameStart;
        }
        if (keptRow >= 0) {
            return keptRow;
        }
        if (excludedEnd < frameEnd) {
            return excludedEnd + 1;
        }
        return -1;
    }

    private static final class FirstNonNullCache
    {
        // Records a range start with either its first non-null position or last confirmed null position.
        // Invariant: when recordedStart >= 0, exactly one of the following holds:
        // - recordedValuePosition >= recordedStart (and recordedNullPosition == -1):
        //   [recordedStart, recordedValuePosition - 1] are null and recordedValuePosition is non-null.
        // - recordedNullPosition >= recordedStart (and recordedValuePosition == -1):
        //   [recordedStart, recordedNullPosition] are null.
        private int recordedStart = -1;
        private int recordedValuePosition = -1;
        private int recordedNullPosition = -1;

        public void reset()
        {
            recordedStart = -1;
            recordedValuePosition = -1;
            recordedNullPosition = -1;
        }

        public int findFirstNonNull(WindowIndex windowIndex, int argumentChannel, int rangeStart, int rangeEnd)
        {
            if (recordedStart >= 0 && rangeStart >= recordedStart) {
                if (recordedValuePosition >= 0 && rangeStart <= recordedValuePosition) {
                    if (rangeEnd < recordedValuePosition) {
                        return -1;
                    }
                    return recordedValuePosition;
                }
                if (recordedNullPosition >= 0 && rangeStart <= recordedNullPosition) {
                    if (rangeEnd <= recordedNullPosition) {
                        return -1;
                    }
                    return scanAndRecord(windowIndex, argumentChannel, recordedStart, recordedNullPosition + 1, rangeEnd);
                }
            }

            return scanAndRecord(windowIndex, argumentChannel, rangeStart, rangeStart, rangeEnd);
        }

        private int scanAndRecord(WindowIndex windowIndex, int argumentChannel, int newRecordedStart, int scanStart, int rangeEnd)
        {
            int valuePosition = scanStart;
            while (valuePosition <= rangeEnd) {
                if (!windowIndex.isNull(argumentChannel, valuePosition)) {
                    recordedStart = newRecordedStart;
                    recordedValuePosition = valuePosition;
                    recordedNullPosition = -1;
                    return valuePosition;
                }
                valuePosition++;
            }

            recordedStart = newRecordedStart;
            recordedValuePosition = -1;
            recordedNullPosition = rangeEnd;
            return -1;
        }
    }
}
