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

import io.trino.operator.PagesIndex;
import jakarta.annotation.Nullable;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static io.trino.sql.planner.plan.WindowFrameType.GROUPS;
import static java.util.Objects.requireNonNull;

public class GroupsFraming
        implements Framing
{
    private final FrameInfo frameInfo;
    private final int partitionStart;
    private final int partitionSize;
    private final PagesIndex pagesIndex;

    // Only set for a frame with an offset.
    // The peer group of a frame bound never moves back while the offset is constant, and a cursor that
    // only remembers one peer group is enough to find it. The index is used for bounds that move back.
    @Nullable
    private final PeerGroupIndex peerGroupIndex;
    @Nullable
    private final PeerGroupCursor startCursor;
    @Nullable
    private final PeerGroupCursor endCursor;

    /**
     * @param peerGroupIndex can be shared by the frames of a partition, and is required for a frame with an offset
     */
    GroupsFraming(
            FrameInfo frameInfo,
            int partitionStart,
            int partitionEnd,
            PagesIndex pagesIndex,
            @Nullable PeerGroupIndex peerGroupIndex)
    {
        checkArgument(frameInfo.getType() == GROUPS, "Frame must be of type GROUPS, actual: %s", frameInfo.getType());
        checkArgument(peerGroupIndex != null || !frameInfo.hasGroupsOffset(), "peerGroupIndex is missing");

        this.frameInfo = frameInfo;
        this.partitionStart = partitionStart;
        this.partitionSize = partitionEnd - partitionStart;
        this.pagesIndex = requireNonNull(pagesIndex, "pagesIndex is null");
        this.peerGroupIndex = peerGroupIndex;
        this.startCursor = frameInfo.hasStartOffset() ? new PeerGroupCursor() : null;
        this.endCursor = frameInfo.hasEndOffset() ? new PeerGroupCursor() : null;
    }

    @Override
    public Range getRange(int currentPosition, int currentGroup, int peerGroupStart, int peerGroupEnd)
    {
        int start = switch (frameInfo.getStartType()) {
            case UNBOUNDED_PRECEDING -> 0;
            case CURRENT_ROW -> peerGroupStart - partitionStart;
            case PRECEDING -> {
                long offset = getOffset(frameInfo.getStartChannel(), currentPosition);
                yield offset >= currentGroup ? 0 : findGroupStart((int) (currentGroup - offset));
            }
            case FOLLOWING -> {
                long offset = getOffset(frameInfo.getStartChannel(), currentPosition);
                yield offset >= partitionSize - currentGroup ? partitionSize : findGroupStart((int) (currentGroup + offset));
            }
            case UNBOUNDED_FOLLOWING -> throw new IllegalArgumentException("Unsupported frame start type: " + frameInfo.getStartType());
        };

        int end = switch (frameInfo.getEndType()) {
            case UNBOUNDED_FOLLOWING -> partitionSize - 1;
            case CURRENT_ROW -> peerGroupEnd - partitionStart - 1;
            case PRECEDING -> {
                long offset = getOffset(frameInfo.getEndChannel(), currentPosition);
                yield offset > currentGroup ? -1 : findGroupEnd((int) (currentGroup - offset));
            }
            case FOLLOWING -> {
                long offset = getOffset(frameInfo.getEndChannel(), currentPosition);
                yield offset >= partitionSize - currentGroup ? partitionSize - 1 : findGroupEnd((int) (currentGroup + offset));
            }
            case UNBOUNDED_PRECEDING -> throw new IllegalArgumentException("Unsupported frame end type: " + frameInfo.getEndType());
        };

        if (start > end || start >= partitionSize || end < 0) {
            return Range.EMPTY;
        }
        return new Range(start, end);
    }

    /**
     * Returns the first position of the peer group, or the partition size if there is no such peer group.
     */
    private int findGroupStart(int group)
    {
        if (group < startCursor.group) {
            return peerGroupIndex.getGroupStart(group);
        }
        return startCursor.advanceTo(group) ? startCursor.groupStart : partitionSize;
    }

    /**
     * Returns the last position of the peer group, or of the partition if there is no such peer group.
     */
    private int findGroupEnd(int group)
    {
        if (group < endCursor.group) {
            return peerGroupIndex.getGroupEnd(group);
        }
        return endCursor.advanceTo(group) ? endCursor.groupEnd : partitionSize - 1;
    }

    private long getOffset(int channel, int currentPosition)
    {
        checkState(!pagesIndex.isNull(channel, currentPosition), "Window frame offset must not be null");
        long value = pagesIndex.getLong(channel, currentPosition);
        checkState(value >= 0, "Window frame offset must not be negative");
        return value;
    }

    /**
     * Walks forward over the peer groups of the partition.
     */
    private final class PeerGroupCursor
    {
        private int group;
        private int groupStart;
        private int groupEnd = peerGroupIndex.findGroupEnd(0);

        /**
         * Returns false, and stays at the last peer group, if there is no such peer group.
         */
        public boolean advanceTo(int targetGroup)
        {
            while (group < targetGroup) {
                if (groupEnd == partitionSize - 1) {
                    return false;
                }
                group++;
                groupStart = groupEnd + 1;
                groupEnd = peerGroupIndex.findGroupEnd(groupStart);
            }
            return true;
        }
    }
}
