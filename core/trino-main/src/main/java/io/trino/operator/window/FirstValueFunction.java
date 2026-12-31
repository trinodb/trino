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

import com.google.common.annotations.VisibleForTesting;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.memory.context.LocalMemoryContext;
import io.trino.spi.block.Block;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.ValueWindowFunction;
import io.trino.spi.function.WindowFunctionSignature;
import io.trino.spi.function.WindowIndex;
import jakarta.annotation.Nullable;

import java.util.List;

import static com.google.common.base.Verify.verify;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.airlift.slice.SizeOf.sizeOfIntArray;
import static io.trino.operator.window.InternalWindowIndex.mayHaveNull;
import static java.util.Objects.requireNonNull;

@WindowFunctionSignature(name = "first_value", typeVariable = "T", returnType = "T", argumentTypes = "T")
public class FirstValueFunction
        extends ValueWindowFunction
        implements InternalWindowFunction, SharedFrameWindowFunction
{
    private final int argumentChannel;
    private final boolean ignoreNulls;

    // First non-null position in [frameStart, frameEnd], ignoring the exclusion.
    private final FirstNonNullCache primaryCache = new FirstNonNullCache();
    // First non-null position after the excluded range, used when the first non-null value of the frame is excluded.
    private final FirstNonNullCache postExclusionCache = new FirstNonNullCache();
    @Nullable
    private AggregatedMemoryContext memoryContext;
    @Nullable
    private LocalMemoryContext jumpTableMemoryContext;
    // Lazily allocated path-compressed jump table for non-monotonic dynamic frame bounds:
    // 0 = untested, -1 = non-null, (target + 1) >= 2 = all positions in [index, target - 1] are null.
    @Nullable
    private int[] nextCandidate;
    private boolean skipNulls;
    private int processedRows;

    public FirstValueFunction(List<Integer> argumentChannels, boolean ignoreNulls)
    {
        this.argumentChannel = getOnlyElement(argumentChannels);
        this.ignoreNulls = ignoreNulls;
    }

    @Override
    public void reset(WindowIndex windowIndex, AggregatedMemoryContext memoryContext)
    {
        requireNonNull(memoryContext, "memoryContext is null");
        reset(windowIndex);
        this.memoryContext = memoryContext;
    }

    @Override
    public void reset()
    {
        skipNulls = ignoreNulls && mayHaveNull(windowIndex, argumentChannel);
        primaryCache.reset();
        postExclusionCache.reset();
        releaseMemory();
        memoryContext = null;
        processedRows = 0;
    }

    @Override
    public void releaseMemory()
    {
        nextCandidate = null;
        if (jumpTableMemoryContext != null) {
            jumpTableMemoryContext.close();
            jumpTableMemoryContext = null;
        }
    }

    @VisibleForTesting
    boolean hasJumpTable()
    {
        return nextCandidate != null;
    }

    @Override
    public void processRows(BlockBuilder output, int rowCount, int peerGroupStart, int peerGroupEnd, int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        int position = findValuePosition(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
        if (position < 0) {
            for (int i = 0; i < rowCount; i++) {
                output.appendNull();
            }
        }
        else if (windowIndex instanceof InternalWindowIndex internalIndex) {
            Block rawBlock = internalIndex.getRawBlock(argumentChannel, position);
            output.appendRepeated(
                    rawBlock.getUnderlyingValueBlock(),
                    rawBlock.getUnderlyingValuePosition(internalIndex.getRawBlockPosition(position)),
                    rowCount);
        }
        else {
            for (int i = 0; i < rowCount; i++) {
                windowIndex.appendTo(argumentChannel, position, output);
            }
        }
        releasePartitionStateIfFinished(rowCount);
    }

    @SqlNullable
    @Override
    public void processRow(BlockBuilder output, int frameStart, int frameEnd, int currentPosition, int excludedStart, int excludedEnd, int keptRow)
    {
        int position = findValuePosition(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
        if (position < 0) {
            output.appendNull();
        }
        else {
            windowIndex.appendTo(argumentChannel, position, output);
        }
        releasePartitionStateIfFinished(1);
    }

    private void releasePartitionStateIfFinished(int rowCount)
    {
        processedRows += rowCount;
        if (processedRows == windowIndex.size()) {
            // drop the jump table after the last row so its memory is not retained while the next partition is loaded
            releaseMemory();
        }
    }

    private int findValuePosition(int frameStart, int frameEnd, int excludedStart, int excludedEnd, int keptRow)
    {
        // empty frame
        if (frameStart < 0) {
            return -1;
        }

        if (!skipNulls) {
            return findFirstSurvivingPosition(frameStart, frameEnd, excludedStart, excludedEnd, keptRow);
        }

        int valuePosition = findFirstNonNull(primaryCache, frameStart, frameEnd);
        if (valuePosition < 0) {
            return -1;
        }

        if (valuePosition < excludedStart || valuePosition > excludedEnd || valuePosition == keptRow) {
            return valuePosition;
        }

        // valuePosition lies inside the excluded range, so every position in [frameStart, valuePosition - 1]
        // (including [frameStart, excludedStart - 1]) is null. Only keptRow (if it follows valuePosition
        // inside the excluded range) or [excludedEnd + 1, frameEnd] can provide a non-null value.
        if (keptRow > valuePosition && !isNull(keptRow)) {
            return keptRow;
        }

        if (excludedEnd < frameEnd) {
            return findFirstNonNull(postExclusionCache, excludedEnd + 1, frameEnd);
        }

        return -1;
    }

    private boolean isNull(int position)
    {
        if (nextCandidate == null) {
            return windowIndex.isNull(argumentChannel, position);
        }
        int entry = nextCandidate[position];
        if (entry == -1) {
            return false;
        }
        if (entry > 0) {
            return true;
        }
        if (!windowIndex.isNull(argumentChannel, position)) {
            nextCandidate[position] = -1;
            return false;
        }
        nextCandidate[position] = position + 2;
        return true;
    }

    private int findFirstNonNull(FirstNonNullCache cache, int rangeStart, int rangeEnd)
    {
        if (nextCandidate != null) {
            return findFirstNonNullWithJumpTable(rangeStart, rangeEnd);
        }
        if (cache.movesBackward(rangeStart)) {
            allocateJumpTable();
            return findFirstNonNullWithJumpTable(rangeStart, rangeEnd);
        }
        return cache.findFirstNonNull(windowIndex, argumentChannel, rangeStart, rangeEnd);
    }

    private void allocateJumpTable()
    {
        int size = windowIndex.size();
        if (memoryContext != null) {
            verify(jumpTableMemoryContext == null, "jumpTableMemoryContext already allocated");
            LocalMemoryContext localMemoryContext = memoryContext.newLocalMemoryContext(FirstValueFunction.class.getSimpleName());
            jumpTableMemoryContext = localMemoryContext;
            try {
                localMemoryContext.setBytes(sizeOfIntArray(size));
                memoryContext.waitForMemory();
                seedJumpTable(size);
                return;
            }
            catch (Throwable failure) {
                releaseMemory();
                throw failure;
            }
        }
        seedJumpTable(size);
    }

    private void seedJumpTable(int size)
    {
        int[] table = new int[size];
        primaryCache.seedJumpTable(table);
        postExclusionCache.seedJumpTable(table);
        nextCandidate = table;
    }

    private int findFirstNonNullWithJumpTable(int rangeStart, int rangeEnd)
    {
        int[] table = nextCandidate;
        int position = rangeStart;
        while (position <= rangeEnd) {
            int entry = table[position];
            if (entry == -1) {
                compressJumpTable(table, rangeStart, position);
                return position;
            }
            if (entry == 0) {
                if (!windowIndex.isNull(argumentChannel, position)) {
                    table[position] = -1;
                    compressJumpTable(table, rangeStart, position);
                    return position;
                }
                table[position] = position + 2;
                position++;
            }
            else {
                position = entry - 1;
            }
        }
        compressJumpTable(table, rangeStart, position);
        return -1;
    }

    private static void compressJumpTable(int[] table, int start, int target)
    {
        int encodedTarget = target + 1;
        int current = start;
        while (current < target) {
            int next = table[current] - 1;
            table[current] = encodedTarget;
            current = next;
        }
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

        public boolean movesBackward(int rangeStart)
        {
            return recordedStart >= 0 && rangeStart < recordedStart;
        }

        public void seedJumpTable(int[] table)
        {
            if (recordedStart < 0) {
                return;
            }
            if (recordedValuePosition >= 0) {
                int encodedTarget = recordedValuePosition + 1;
                for (int i = recordedStart; i < recordedValuePosition; i++) {
                    if (table[i] >= 0 && table[i] < encodedTarget) {
                        table[i] = encodedTarget;
                    }
                }
                table[recordedValuePosition] = -1;
            }
            else if (recordedNullPosition >= 0) {
                int encodedTarget = recordedNullPosition + 2;
                for (int i = recordedStart; i <= recordedNullPosition; i++) {
                    if (table[i] >= 0 && table[i] < encodedTarget) {
                        table[i] = encodedTarget;
                    }
                }
            }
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
