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

import com.google.common.collect.ImmutableList;
import io.trino.memory.context.AggregatedMemoryContext;
import io.trino.operator.PagesHashStrategy;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexComparator;
import io.trino.operator.PositionSearcher.PositionComparator;
import io.trino.operator.WindowOperator.FrameBoundKey;
import io.trino.spi.PageBuilder;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.WindowIndex;
import io.trino.sql.planner.plan.FrameExclusion;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.operator.PositionSearcher.findEndPosition;
import static io.trino.operator.WindowOperator.FrameBoundKey.Type.END;
import static io.trino.operator.WindowOperator.FrameBoundKey.Type.START;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static java.lang.Math.max;
import static java.lang.Math.min;

public final class RegularWindowPartition
        implements WindowPartition
{
    private final PagesIndex pagesIndex;
    private final int partitionStart;
    private final int partitionEnd;

    private final int[] outputChannels;
    private final List<MappedWindowFunction> windowFunctions;

    private final PositionComparator peerGroupComparator;
    @Nullable
    private final PeerGroupIndex peerGroupIndex;

    private int peerGroupStart;
    private int peerGroupEnd;

    private int currentGroupIndex = -1;
    private int currentPosition;

    private final List<FrameInfo> frames;
    private final List<Framing> framings = new ArrayList<>();

    public RegularWindowPartition(
            PagesIndex pagesIndex,
            int partitionStart,
            int partitionEnd,
            int[] outputChannels,
            List<MappedWindowFunction> windowFunctions,
            List<FrameInfo> frames,
            PagesHashStrategy peerGroupHashStrategy,
            Map<FrameBoundKey, PagesIndexComparator> frameBoundComparators,
            AggregatedMemoryContext memoryContext)
    {
        checkArgument(partitionStart >= 0 && partitionStart < partitionEnd, "Invalid partition range [%s, %s)", partitionStart, partitionEnd);

        this.pagesIndex = pagesIndex;
        this.partitionStart = partitionStart;
        this.partitionEnd = partitionEnd;
        this.outputChannels = outputChannels;
        this.windowFunctions = ImmutableList.copyOf(windowFunctions);
        this.frames = ImmutableList.copyOf(frames);
        this.peerGroupComparator = (first, second) -> pagesIndex.positionIdenticalToPosition(peerGroupHashStrategy, first, second);
        this.peerGroupIndex = frames.stream().anyMatch(FrameInfo::hasGroupsOffset)
                ? new PeerGroupIndex(partitionStart, partitionEnd, peerGroupComparator, memoryContext)
                : null;

        // reset functions for new partition
        WindowIndex windowIndex = new PagesWindowIndex(pagesIndex, partitionStart, partitionEnd);
        for (MappedWindowFunction windowFunction : windowFunctions) {
            windowFunction.reset(windowIndex, memoryContext);
        }

        currentPosition = partitionStart;
        updatePeerGroup();

        for (int i = 0; i < windowFunctions.size(); i++) {
            FrameInfo frame = frames.get(i);

            Framing framing;
            switch (frame.getType()) {
                case RANGE -> {
                    PagesIndexComparator startComparator = frameBoundComparators.get(new FrameBoundKey(i, START));
                    PagesIndexComparator endComparator = frameBoundComparators.get(new FrameBoundKey(i, END));
                    if (frame.getEndType() == UNBOUNDED_FOLLOWING) {
                        framing = new RangeFraming(
                                frame,
                                partitionStart,
                                partitionEnd,
                                startComparator,
                                endComparator,
                                pagesIndex,
                                peerGroupHashStrategy,
                                new Framing.Range(0, partitionEnd - partitionStart - 1));
                    }
                    else {
                        framing = new RangeFraming(
                                frame,
                                partitionStart,
                                partitionEnd,
                                startComparator,
                                endComparator,
                                pagesIndex,
                                peerGroupHashStrategy,
                                new Framing.Range(0, peerGroupEnd - partitionStart - 1));
                    }
                }
                case ROWS -> framing = new RowsFraming(frame, partitionStart, partitionEnd, pagesIndex);
                case GROUPS -> framing = new GroupsFraming(frame, partitionStart, partitionEnd, pagesIndex, peerGroupIndex);
                default -> throw new UnsupportedOperationException("not yet implemented");
            }

            framings.add(framing);
        }
    }

    @Override
    public boolean hasNext()
    {
        return currentPosition < partitionEnd;
    }

    @Override
    public void processNextRows(PageBuilder pageBuilder, int maxRows)
    {
        checkState(hasNext(), "No more rows in partition");
        checkArgument(maxRows > 0, "maxRows must be positive");

        // copy output channels
        int rowCount = pagesIndex.appendRows(outputChannels, currentPosition, min(maxRows, partitionEnd - currentPosition), pageBuilder);

        int batchEnd = currentPosition + rowCount;
        while (currentPosition < batchEnd) {
            // check for new peer group
            if (currentPosition == peerGroupEnd) {
                updatePeerGroup();
            }

            // process the rows of the peer group that are in this batch
            int endPosition = min(peerGroupEnd, batchEnd);
            for (int i = 0; i < windowFunctions.size(); i++) {
                processRows(i, currentPosition, endPosition, pageBuilder.getBlockBuilder(outputChannels.length + i));
            }
            currentPosition = endPosition;
        }
        if (currentPosition == partitionEnd) {
            if (peerGroupIndex != null) {
                peerGroupIndex.close();
            }
            for (MappedWindowFunction windowFunction : windowFunctions) {
                windowFunction.releaseMemory();
            }
        }
    }

    private void processRows(int functionIndex, int startPosition, int endPosition, BlockBuilder output)
    {
        MappedWindowFunction windowFunction = windowFunctions.get(functionIndex);
        Framing framing = framings.get(functionIndex);
        FrameInfo frame = frames.get(functionIndex);
        if (frame.isSharedByPeerGroup()) {
            Framing.Range range = framing.getRange(startPosition, currentGroupIndex, peerGroupStart, peerGroupEnd);
            windowFunction.processRows(
                    output,
                    endPosition - startPosition,
                    peerGroupStart - partitionStart,
                    peerGroupEnd - partitionStart - 1,
                    range.getStart(),
                    range.getEnd(),
                    NO_EXCLUSION.start(),
                    NO_EXCLUSION.end(),
                    NO_EXCLUSION.keptRow());
            return;
        }

        for (int position = startPosition; position < endPosition; position++) {
            Framing.Range range = framing.getRange(position, currentGroupIndex, peerGroupStart, peerGroupEnd);
            int frameStart = range.getStart();
            int frameEnd = range.getEnd();
            Exclusion exclusion = exclusion(frame.getExclusion(), position - partitionStart, frameStart, frameEnd);
            windowFunction.processRow(
                    output,
                    peerGroupStart - partitionStart,
                    peerGroupEnd - partitionStart - 1,
                    frameStart,
                    frameEnd,
                    exclusion.start(),
                    exclusion.end(),
                    exclusion.keptRow());
        }
    }

    /// Resolves the frame exclusion into the range of positions to remove from the current row's
    /// frame `[frameStart, frameEnd]`. The excluded range is the current row or its peer group
    /// (per the `EXCLUDE` clause), intersected with the frame. `EXCLUDE TIES` keeps the
    /// current row, reported as `keptRow`. All positions are relative to the partition start.
    private Exclusion exclusion(FrameExclusion frameExclusion, int currentRow, int frameStart, int frameEnd)
    {
        if (frameStart < 0 || frameExclusion == FrameExclusion.NO_OTHERS) {
            // empty frame, or no rows to exclude
            return NO_EXCLUSION;
        }

        int excludedStart;
        int excludedEnd;
        int keptRow = -1;
        if (frameExclusion == FrameExclusion.CURRENT_ROW) {
            excludedStart = currentRow;
            excludedEnd = currentRow;
        }
        else {
            // EXCLUDE GROUP or EXCLUDE TIES: exclude the current row's whole peer group
            excludedStart = peerGroupStart - partitionStart;
            excludedEnd = peerGroupEnd - partitionStart - 1;
            if (frameExclusion == FrameExclusion.TIES) {
                keptRow = currentRow;
            }
        }

        // restrict the excluded range to the frame
        excludedStart = max(excludedStart, frameStart);
        excludedEnd = min(excludedEnd, frameEnd);
        if (excludedStart > excludedEnd) {
            // nothing to exclude within the frame
            return NO_EXCLUSION;
        }
        // the current row is only kept if it lies within the frame
        if (keptRow < frameStart || keptRow > frameEnd) {
            keptRow = -1;
        }
        if (excludedStart == excludedEnd && excludedEnd == keptRow) {
            // EXCLUDE TIES over a peer group of one (e.g. a unique ordering key): the only excluded row is the
            // kept row, so nothing is actually removed. Report no exclusion to keep the incremental fast path.
            return NO_EXCLUSION;
        }
        return new Exclusion(excludedStart, excludedEnd, keptRow);
    }

    private static final Exclusion NO_EXCLUSION = new Exclusion(0, -1, -1);

    private record Exclusion(int start, int end, int keptRow) {}

    private void updatePeerGroup()
    {
        currentGroupIndex++;
        peerGroupStart = currentPosition;
        // find end of peer group
        peerGroupEnd = findEndPosition(peerGroupStart, partitionEnd, peerGroupComparator);
    }
}
