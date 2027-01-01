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

import io.trino.operator.PagesHashStrategy;
import io.trino.operator.PagesIndex;
import io.trino.operator.PagesIndexComparator;
import io.trino.spi.type.Type;
import jakarta.annotation.Nullable;

import static com.google.common.base.Preconditions.checkArgument;
import static io.trino.operator.PositionSearcher.findEndPosition;
import static io.trino.operator.window.RangeFraming.Target.AFTER_BOUND;
import static io.trino.operator.window.RangeFraming.Target.AT_OR_AFTER_BOUND;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.sql.planner.plan.FrameBoundType.CURRENT_ROW;
import static io.trino.sql.planner.plan.FrameBoundType.PRECEDING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_FOLLOWING;
import static io.trino.sql.planner.plan.FrameBoundType.UNBOUNDED_PRECEDING;
import static io.trino.sql.planner.plan.WindowFrameType.RANGE;
import static java.lang.Float.intBitsToFloat;
import static java.lang.Math.clamp;
import static java.lang.Math.max;
import static java.lang.Math.min;
import static java.lang.Math.toIntExact;
import static java.util.Objects.requireNonNull;

public class RangeFraming
        implements Framing
{
    private final FrameInfo frameInfo;
    @Nullable
    private final PagesIndexComparator startComparator;
    @Nullable
    private final PagesIndexComparator endComparator;
    private final PagesIndex pagesIndex;
    private final PagesHashStrategy peerGroupHashStrategy;
    private final int partitionStart;
    private final int partitionEnd;

    // Inclusive range of the non-null sort keys, relative to the partition start. Only set for a frame with an offset.
    private final int nonNullStart;
    private final int nonNullEnd;

    // Recently computed frame bounds.
    // The search for the frame bounds of a row starts at the frame bounds of the previous row, and
    // tries the adjacent position first. Frame bounds for a constant offset are usually found there,
    // and a bound that moved far is found in a logarithmic number of comparisons.
    private Range recentRange;

    /**
     * @param startComparator compares a sort key to the frame start in the sort order of the partition
     * @param endComparator compares a sort key to the frame end in the sort order of the partition
     */
    public RangeFraming(
            FrameInfo frameInfo,
            int partitionStart,
            int partitionEnd,
            @Nullable PagesIndexComparator startComparator,
            @Nullable PagesIndexComparator endComparator,
            PagesIndex pagesIndex,
            PagesHashStrategy peerGroupHashStrategy,
            Range initialRange)
    {
        checkArgument(frameInfo.getType() == RANGE, "Frame must be of type RANGE, actual: %s", frameInfo.getType());
        checkArgument(startComparator != null || !frameInfo.hasStartOffset(), "startComparator is missing");
        checkArgument(endComparator != null || !frameInfo.hasEndOffset(), "endComparator is missing");

        this.frameInfo = frameInfo;
        this.partitionStart = partitionStart;
        this.partitionEnd = partitionEnd;
        this.startComparator = startComparator;
        this.endComparator = endComparator;
        this.pagesIndex = requireNonNull(pagesIndex, "pagesIndex is null");
        this.peerGroupHashStrategy = requireNonNull(peerGroupHashStrategy, "peerGroupHashStrategy is null");
        this.recentRange = requireNonNull(initialRange, "initialRange is null");

        int nonNullStart = 0;
        int nonNullEnd = partitionEnd - partitionStart - 1;
        if (frameInfo.hasStartOffset() || frameInfo.hasEndOffset()) {
            // the nulls are all at the start or all at the end of the partition
            int sortKeyChannel = frameInfo.getSortKeyChannel();
            boolean nullsFirst = pagesIndex.isNull(sortKeyChannel, partitionStart);
            if (nullsFirst != pagesIndex.isNull(sortKeyChannel, partitionEnd - 1)) {
                int transition = findEndPosition(partitionStart, partitionEnd, (first, second) -> pagesIndex.isNull(sortKeyChannel, first) == pagesIndex.isNull(sortKeyChannel, second)) - partitionStart;
                if (nullsFirst) {
                    nonNullStart = transition;
                }
                else {
                    nonNullEnd = transition - 1;
                }
            }
            else if (nullsFirst) {
                // all keys are null
                nonNullStart = partitionEnd - partitionStart;
            }
        }
        this.nonNullStart = nonNullStart;
        this.nonNullEnd = nonNullEnd;
    }

    @Override
    public Range getRange(int currentPosition, int currentGroup, int peerGroupStart, int peerGroupEnd)
    {
        Range range = getFrameRange(currentPosition, peerGroupStart, peerGroupEnd);
        recentRange = range;
        if (emptyFrame(range)) {
            return Range.EMPTY;
        }
        return range;
    }

    private Range getFrameRange(int currentPosition, int peerGroupStart, int peerGroupEnd)
    {
        // full partition
        if ((frameInfo.getStartType() == UNBOUNDED_PRECEDING && frameInfo.getEndType() == UNBOUNDED_FOLLOWING)) {
            return new Range(0, partitionEnd - partitionStart - 1);
        }

        // frame defined by peer group
        if ((frameInfo.getStartType() == CURRENT_ROW && frameInfo.getEndType() == CURRENT_ROW) ||
                (frameInfo.getStartType() == CURRENT_ROW && frameInfo.getEndType() == UNBOUNDED_FOLLOWING) ||
                (frameInfo.getStartType() == UNBOUNDED_PRECEDING && frameInfo.getEndType() == CURRENT_ROW)) {
            // same peer group as recent row
            if (currentPosition == partitionStart || pagesIndex.positionIdenticalToPosition(peerGroupHashStrategy, currentPosition - 1, currentPosition)) {
                return recentRange;
            }
            // next peer group
            return new Range(
                    frameInfo.getStartType() == UNBOUNDED_PRECEDING ? 0 : peerGroupStart - partitionStart,
                    frameInfo.getEndType() == UNBOUNDED_FOLLOWING ? partitionEnd - partitionStart - 1 : peerGroupEnd - partitionStart - 1);
        }

        // at this point, frame definition has at least one of: X PRECEDING, Y FOLLOWING
        // 1. leading or trailing nulls: frame consists of nulls peer group, possibly extended to partition start / end.
        // according to Spec, behavior of "X PRECEDING", "X FOLLOWING" frame boundaries is similar to "CURRENT ROW" for null values.
        int rowPosition = currentPosition - partitionStart;
        if (rowPosition < nonNullStart || rowPosition > nonNullEnd) {
            return new Range(
                    frameInfo.getStartType() == UNBOUNDED_PRECEDING ? 0 : peerGroupStart - partitionStart,
                    frameInfo.getEndType() == UNBOUNDED_FOLLOWING ? partitionEnd - partitionStart - 1 : peerGroupEnd - partitionStart - 1);
        }

        // 2. non-null value in current row
        int frameStart = switch (frameInfo.getStartType()) {
            case UNBOUNDED_PRECEDING -> 0;
            case CURRENT_ROW -> peerGroupStart - partitionStart;
            case PRECEDING, FOLLOWING -> findFrameStart(currentPosition);
            case UNBOUNDED_FOLLOWING -> throw new IllegalArgumentException("Unsupported frame start type: " + frameInfo.getStartType());
        };

        int frameEnd = switch (frameInfo.getEndType()) {
            case UNBOUNDED_FOLLOWING -> partitionEnd - partitionStart - 1;
            case CURRENT_ROW -> peerGroupEnd - partitionStart - 1;
            case PRECEDING, FOLLOWING -> findFrameEnd(currentPosition);
            case UNBOUNDED_PRECEDING -> throw new IllegalArgumentException("Unsupported frame end type: " + frameInfo.getEndType());
        };

        return new Range(frameStart, frameEnd);
    }

    private int findFrameStart(int currentPosition)
    {
        // Null frame bound means that the bound is out of range of its type, so it lies beyond all non-null values.
        if (pagesIndex.isNull(frameInfo.getStartChannel(), currentPosition)) {
            return frameInfo.getStartType() == PRECEDING ? nonNullStart : nonNullEnd + 1;
        }
        if (isUndefinedBound(frameInfo.getStartChannel(), frameInfo.getSortKeyChannelForStartComparison(), currentPosition)) {
            // first key that is not NaN
            int first = findFirst(AFTER_BOUND, startComparator, currentPosition, recentRange.getStart());
            return first > nonNullEnd ? nonNullStart : first;
        }
        return findFirst(AT_OR_AFTER_BOUND, startComparator, currentPosition, recentRange.getStart());
    }

    private int findFrameEnd(int currentPosition)
    {
        // Null frame bound means that the bound is out of range of its type, so it lies beyond all non-null values.
        if (pagesIndex.isNull(frameInfo.getEndChannel(), currentPosition)) {
            return frameInfo.getEndType() == PRECEDING ? nonNullStart - 1 : nonNullEnd;
        }
        if (isUndefinedBound(frameInfo.getEndChannel(), frameInfo.getSortKeyChannelForEndComparison(), currentPosition)) {
            // last key that is not NaN
            int first = findFirst(AT_OR_AFTER_BOUND, endComparator, currentPosition, recentRange.getEnd() + 1);
            return first == nonNullStart ? nonNullEnd : first - 1;
        }
        return findFirst(AFTER_BOUND, endComparator, currentPosition, recentRange.getEnd() + 1) - 1;
    }

    /**
     * Returns true if the bound is NaN while the sort key is not. This is the case for an infinite
     * offset and an infinite sort key of the opposite direction, such as {@code -infinity() + infinity()}.
     * As in PostgreSQL, all finite and infinite keys are within such a bound.
     */
    private boolean isUndefinedBound(int boundChannel, int sortKeyChannel, int position)
    {
        return isNan(boundChannel, position) && !isNan(sortKeyChannel, position);
    }

    private boolean isNan(int channel, int position)
    {
        Type type = pagesIndex.getType(channel);
        if (type.equals(DOUBLE)) {
            return Double.isNaN(pagesIndex.getDouble(channel, position));
        }
        if (type.equals(REAL)) {
            return Float.isNaN(intBitsToFloat(toIntExact(pagesIndex.getLong(channel, position))));
        }
        return false;
    }

    /**
     * Finds the first non-null sort key that is at the target with respect to the frame bound of
     * the current row, or {@code nonNullEnd + 1} if there is none. Gallops away from the hint, and
     * then does a binary search.
     */
    private int findFirst(Target target, PagesIndexComparator comparator, int currentPosition, int hint)
    {
        hint = clamp(hint, nonNullStart, nonNullEnd);

        // the target is not reached at low, and is reached at high
        int low;
        int high;
        if (!isReached(target, comparator, hint, currentPosition)) {
            low = hint;
            long step = 1;
            while (true) {
                if (low == nonNullEnd) {
                    return nonNullEnd + 1;
                }
                high = (int) min(nonNullEnd, low + step);
                if (isReached(target, comparator, high, currentPosition)) {
                    break;
                }
                low = high;
                step *= 2;
            }
        }
        else {
            high = hint;
            long step = 1;
            while (true) {
                if (high == nonNullStart) {
                    return nonNullStart;
                }
                low = (int) max(nonNullStart, high - step);
                if (!isReached(target, comparator, low, currentPosition)) {
                    break;
                }
                high = low;
                step *= 2;
            }
        }

        while (low + 1 < high) {
            int middle = (low + high) >>> 1;
            if (isReached(target, comparator, middle, currentPosition)) {
                high = middle;
            }
            else {
                low = middle;
            }
        }
        return high;
    }

    private boolean isReached(Target target, PagesIndexComparator comparator, int position, int currentPosition)
    {
        int comparison = comparator.compareTo(pagesIndex, partitionStart + position, currentPosition);
        return target == AFTER_BOUND ? comparison > 0 : comparison >= 0;
    }

    private boolean emptyFrame(Range range)
    {
        return range.getStart() > range.getEnd() ||
                range.getStart() >= partitionEnd - partitionStart ||
                range.getEnd() < 0;
    }

    enum Target
    {
        AT_OR_AFTER_BOUND,
        AFTER_BOUND,
    }
}
