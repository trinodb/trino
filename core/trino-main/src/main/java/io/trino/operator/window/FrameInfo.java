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

import io.trino.spi.connector.SortOrder;
import io.trino.sql.planner.plan.FrameBoundType;
import io.trino.sql.planner.plan.FrameExclusion;
import io.trino.sql.planner.plan.WindowFrameType;

import java.util.Objects;
import java.util.Optional;

import static com.google.common.base.MoreObjects.toStringHelper;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.WindowFrameType.GROUPS;
import static io.trino.sql.planner.plan.WindowFrameType.ROWS;
import static java.util.Objects.requireNonNull;

public class FrameInfo
{
    private final WindowFrameType type;
    private final FrameBoundType startType;
    private final int startChannel;
    private final int sortKeyChannelForStartComparison;
    private final FrameBoundType endType;
    private final int endChannel;
    private final int sortKeyChannelForEndComparison;
    private final int sortKeyChannel;
    private final Optional<SortOrder> sortOrder;
    private final FrameExclusion exclusion;
    private final boolean sharedByPeerGroup;

    public FrameInfo(
            WindowFrameType type,
            FrameBoundType startType,
            Optional<Integer> startChannel,
            Optional<Integer> sortKeyChannelForStartComparison,
            FrameBoundType endType,
            Optional<Integer> endChannel,
            Optional<Integer> sortKeyChannelForEndComparison,
            Optional<Integer> sortKeyChannel,
            Optional<SortOrder> sortOrder,
            FrameExclusion exclusion)
    {
        this.type = requireNonNull(type, "type is null");
        this.startType = requireNonNull(startType, "startType is null");
        this.startChannel = startChannel.orElse(-1);
        this.sortKeyChannelForStartComparison = sortKeyChannelForStartComparison.orElse(-1);
        this.endType = requireNonNull(endType, "endType is null");
        this.endChannel = endChannel.orElse(-1);
        this.sortKeyChannelForEndComparison = sortKeyChannelForEndComparison.orElse(-1);
        this.sortKeyChannel = sortKeyChannel.orElse(-1);
        this.sortOrder = requireNonNull(sortOrder, "sortOrder is null");
        this.exclusion = requireNonNull(exclusion, "exclusion is null");

        boolean wholePartition = startType == UNBOUNDED_PRECEDING && endType == UNBOUNDED_FOLLOWING;
        boolean boundedByPeerGroup = type != ROWS &&
                (startType == UNBOUNDED_PRECEDING || startType == CURRENT_ROW) &&
                (endType == UNBOUNDED_FOLLOWING || endType == CURRENT_ROW);
        sharedByPeerGroup = exclusion == NO_OTHERS && (wholePartition || boundedByPeerGroup);
    }

    public WindowFrameType getType()
    {
        return type;
    }

    public FrameBoundType getStartType()
    {
        return startType;
    }

    public int getStartChannel()
    {
        return startChannel;
    }

    public int getSortKeyChannelForStartComparison()
    {
        return sortKeyChannelForStartComparison;
    }

    /**
     * Returns true if the frame start is offset PRECEDING or offset FOLLOWING.
     */
    public boolean hasStartOffset()
    {
        return startType == PRECEDING || startType == FOLLOWING;
    }

    public FrameBoundType getEndType()
    {
        return endType;
    }

    public int getEndChannel()
    {
        return endChannel;
    }

    public int getSortKeyChannelForEndComparison()
    {
        return sortKeyChannelForEndComparison;
    }

    /**
     * Returns true if the frame end is offset PRECEDING or offset FOLLOWING.
     */
    public boolean hasEndOffset()
    {
        return endType == PRECEDING || endType == FOLLOWING;
    }

    /**
     * Returns true if the frame has a bound that is a number of peer groups away from the current row.
     */
    public boolean hasGroupsOffset()
    {
        return type == GROUPS && (hasStartOffset() || hasEndOffset());
    }

    public int getSortKeyChannel()
    {
        return sortKeyChannel;
    }

    public Optional<SortOrder> getSortOrder()
    {
        return sortOrder;
    }

    public FrameExclusion getExclusion()
    {
        return exclusion;
    }

    /**
     * Returns true if the frame has no exclusion, and all rows of a peer group have the same frame.
     */
    public boolean isSharedByPeerGroup()
    {
        return sharedByPeerGroup;
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(type, startType, startChannel, sortKeyChannelForStartComparison, endType, endChannel, sortKeyChannelForEndComparison, sortKeyChannel, sortOrder, exclusion);
    }

    @Override
    public boolean equals(Object obj)
    {
        if (this == obj) {
            return true;
        }

        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }

        FrameInfo other = (FrameInfo) obj;

        return this.type == other.type &&
                this.startType == other.startType &&
                this.startChannel == other.startChannel &&
                this.sortKeyChannelForStartComparison == other.sortKeyChannelForStartComparison &&
                this.endType == other.endType &&
                this.endChannel == other.endChannel &&
                this.sortKeyChannelForEndComparison == other.sortKeyChannelForEndComparison &&
                this.sortKeyChannel == other.sortKeyChannel &&
                Objects.equals(this.sortOrder, other.sortOrder) &&
                this.exclusion == other.exclusion;
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("type", type)
                .add("startType", startType)
                .add("startChannel", startChannel)
                .add("sortKeyChannelForStartComparison", sortKeyChannelForStartComparison)
                .add("endType", endType)
                .add("endChannel", endChannel)
                .add("sortKeyChannelForEndComparison", sortKeyChannelForEndComparison)
                .add("sortKeyChannel", sortKeyChannel)
                .add("sortOrder", sortOrder)
                .add("exclusion", exclusion)
                .toString();
    }
}
