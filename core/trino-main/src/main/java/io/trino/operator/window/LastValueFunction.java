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
import static java.lang.Math.max;

@WindowFunctionSignature(name = "last_value", typeVariable = "T", returnType = "T", argumentTypes = "T")
public class LastValueFunction
        extends ValueWindowFunction
{
    private final int argumentChannel;
    private final boolean ignoreNulls;

    private final LastNonNullCache mainCache = new LastNonNullCache();
    private final LastNonNullCache leftExclusionCache = new LastNonNullCache();
    private final LastNonNullCache rightExclusionCache = new LastNonNullCache();

    public LastValueFunction(List<Integer> argumentChannels, boolean ignoreNulls)
    {
        this.argumentChannel = getOnlyElement(argumentChannels);
        this.ignoreNulls = ignoreNulls;
    }

    @Override
    public void reset()
    {
        mainCache.reset();
        leftExclusionCache.reset();
        rightExclusionCache.reset();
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

        int valuePosition;
        if (excludedStart <= excludedEnd) {
            valuePosition = findLastInExcludedFrame(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
        }
        else if (!ignoreNulls) {
            valuePosition = frameEnd;
        }
        else {
            valuePosition = mainCache.findLastNonNull(windowIndex, argumentChannel, frameStart, frameEnd);
        }

        if (valuePosition < 0) {
            output.appendNull();
        }
        else {
            windowIndex.appendTo(argumentChannel, valuePosition, output);
        }
    }

    private int findLastInExcludedFrame(int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        // Search right of the excluded rows, then the kept row, then left
        if (!ignoreNulls) {
            if (excludedEnd < frameEnd) {
                return frameEnd;
            }
            if (keptRow >= 0) {
                return keptRow;
            }
            if (frameStart < excludedStart) {
                return excludedStart - 1;
            }
            return -1;
        }

        if (excludedEnd < frameEnd) {
            int position = rightExclusionCache.findLastNonNull(windowIndex, argumentChannel, excludedEnd + 1, frameEnd);
            if (position >= 0) {
                return position;
            }
        }

        if (keptRow >= 0 && !windowIndex.isNull(argumentChannel, keptRow)) {
            return keptRow;
        }

        if (frameStart < excludedStart) {
            return leftExclusionCache.findLastNonNull(windowIndex, argumentChannel, frameStart, excludedStart - 1);
        }

        return -1;
    }

    private static final class LastNonNullCache
    {
        // Records a frame end together with either:
        // - recordedValuePosition >= 0: non-null at recordedValuePosition and all nulls in (recordedValuePosition, recordedFrameEnd]
        // - recordedNullPosition >= 0: all nulls in [recordedNullPosition, recordedFrameEnd]
        private int recordedFrameEnd = -1;
        private int recordedValuePosition = -1;
        private int recordedNullPosition = -1;

        public void reset()
        {
            recordedFrameEnd = -1;
            recordedValuePosition = -1;
            recordedNullPosition = -1;
        }

        public int findLastNonNull(WindowIndex windowIndex, int channel, int frameStart, int frameEnd)
        {
            if (recordedFrameEnd >= 0 && frameEnd > recordedFrameEnd) {
                int scanStop = max(frameStart, recordedFrameEnd + 1);
                int valuePosition = scanBackward(windowIndex, channel, frameEnd, scanStop);
                if (valuePosition >= scanStop) {
                    return recordValue(frameEnd, valuePosition);
                }
                if (frameStart > recordedFrameEnd + 1) {
                    return recordNull(frameEnd, frameStart);
                }
                // [recordedFrameEnd + 1, frameEnd] is all null, so extend the recorded suffix
                recordedFrameEnd = frameEnd;
            }

            if (recordedFrameEnd >= 0 && frameEnd <= recordedFrameEnd) {
                if (recordedValuePosition >= 0 && frameEnd >= recordedValuePosition) {
                    return frameStart <= recordedValuePosition ? recordedValuePosition : -1;
                }
                if (recordedNullPosition >= 0 && frameEnd >= recordedNullPosition) {
                    if (frameStart >= recordedNullPosition) {
                        return -1;
                    }
                    int valuePosition = scanBackward(windowIndex, channel, recordedNullPosition - 1, frameStart);
                    if (valuePosition < frameStart) {
                        return recordNull(recordedFrameEnd, frameStart);
                    }
                    return recordValue(recordedFrameEnd, valuePosition);
                }
            }

            int valuePosition = scanBackward(windowIndex, channel, frameEnd, frameStart);
            if (valuePosition < frameStart) {
                return recordNull(frameEnd, frameStart);
            }
            return recordValue(frameEnd, valuePosition);
        }

        private int recordValue(int frameEnd, int valuePosition)
        {
            recordedFrameEnd = frameEnd;
            recordedValuePosition = valuePosition;
            recordedNullPosition = -1;
            return valuePosition;
        }

        private int recordNull(int frameEnd, int nullPosition)
        {
            recordedFrameEnd = frameEnd;
            recordedValuePosition = -1;
            recordedNullPosition = nullPosition;
            return -1;
        }

        private static int scanBackward(WindowIndex windowIndex, int channel, int startPosition, int stopPosition)
        {
            int position = startPosition;
            while (position >= stopPosition) {
                if (!windowIndex.isNull(channel, position)) {
                    return position;
                }
                position--;
            }
            return position;
        }
    }
}
