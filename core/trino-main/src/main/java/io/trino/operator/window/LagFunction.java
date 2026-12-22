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

import java.util.List;

import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Math.toIntExact;

@WindowFunctionSignature(name = "lag", typeVariable = "T", returnType = "T", argumentTypes = "T")
@WindowFunctionSignature(name = "lag", typeVariable = "T", returnType = "T", argumentTypes = {"T", "bigint"})
@WindowFunctionSignature(name = "lag", typeVariable = "T", returnType = "T", argumentTypes = {"T", "bigint", "T"})
public class LagFunction
        extends ValueWindowFunction
{
    private final int valueChannel;
    private final int offsetChannel;
    private final int defaultChannel;
    private final boolean ignoreNulls;

    // with IGNORE NULLS, the number of non-null values before recordedPosition, up to recordedOffset, and the position of the oldest one
    private long recordedOffset;
    private int recordedPosition;
    private long recordedNonNullCount;
    private int recordedOldestNonNullPosition;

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
                long nonNullCount = 0;
                int oldestNonNullPosition = -1;
                for (int position = currentPosition - 1; position >= 0 && nonNullCount < offset; position--) {
                    if (!windowIndex.isNull(valueChannel, position)) {
                        nonNullCount++;
                        oldestNonNullPosition = position;
                    }
                }
                recordedOffset = offset;
                recordedNonNullCount = nonNullCount;
                recordedOldestNonNullPosition = oldestNonNullPosition;
            }
            recordedPosition = currentPosition;
            valuePosition = (recordedNonNullCount == offset) ? recordedOldestNonNullPosition : -1;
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
    }

    private boolean withinPartition(long valuePosition, long currentPosition)
    {
        return valuePosition >= 0 && valuePosition <= currentPosition;
    }
}
