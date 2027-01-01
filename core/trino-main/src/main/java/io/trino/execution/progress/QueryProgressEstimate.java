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
package io.trino.execution.progress;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.Duration;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * How much of the work of a running query is done, and a prediction interval for the time it still needs.
 *
 * @param progressPercentage the share of the estimated work that is done. This only goes back when the execution of the query
 *         changes, and {@code statusFlags} tells why while that lasts.
 * @param confidenceLevel the probability that the remaining time is between {@code remainingTimeLow} and {@code remainingTimeHigh}
 * @param remainingTimeLow empty if the remaining time is unknown, like the other times
 * @param estimatedTotalCpuTime the CPU time of the whole query according to what is known now. Before the query has used any CPU, this
 *         is a rough guess from the plan, and zero if there is no plan yet.
 * @param statusFlags what makes the query slower than, or different from, its plan
 * @param stages the estimated work of each stage, if requested
 */
public record QueryProgressEstimate(
        State state,
        double progressPercentage,
        double confidenceLevel,
        Optional<Duration> remainingTimeLow,
        Optional<Duration> remainingTimeMedian,
        Optional<Duration> remainingTimeHigh,
        Duration estimatedTotalCpuTime,
        Set<StatusFlag> statusFlags,
        List<StageEstimate> stages)
{
    static final double CONFIDENCE_LEVEL = 0.95;

    public enum State
    {
        /**
         * Too little work is done to know how long the query takes
         */
        ESTIMATING,
        /**
         * The query has run for a while, but the range for the remaining time is still too wide to be useful
         */
        CALIBRATING,
        /**
         * The remaining time is known, in all other states it is not
         */
        RUNNING,
        /**
         * No stage has made any progress for a while
         */
        STALLED,
    }

    public enum StatusFlag
    {
        /**
         * The query waits for other queries
         */
        QUEUED,
        /**
         * The query runs again after a failure, as a whole or some of its tasks
         */
        RETRYING,
        /**
         * The rest of the query was just planned again
         */
        REPLANNING,
        /**
         * An operator that is still running has written some of its rows to disk, and has to read them again
         */
        SPILLING,
    }

    public QueryProgressEstimate
    {
        requireNonNull(state, "state is null");
        checkArgument(progressPercentage >= 0 && progressPercentage <= 100, "progressPercentage is not between 0 and 100: %s", progressPercentage);
        checkArgument(confidenceLevel > 0 && confidenceLevel < 1, "confidenceLevel is not between 0 and 1: %s", confidenceLevel);
        requireNonNull(remainingTimeLow, "remainingTimeLow is null");
        requireNonNull(remainingTimeMedian, "remainingTimeMedian is null");
        requireNonNull(remainingTimeHigh, "remainingTimeHigh is null");
        requireNonNull(estimatedTotalCpuTime, "estimatedTotalCpuTime is null");
        statusFlags = ImmutableSet.copyOf(statusFlags);
        stages = ImmutableList.copyOf(stages);
    }

    /**
     * @param workPercentage the share of this stage in the estimated work of the query
     * @param progressPercentage how much of the work of this stage is done
     */
    public record StageEstimate(int stageId, double workPercentage, double progressPercentage) {}

    public QueryProgressEstimate withoutStages()
    {
        if (stages.isEmpty()) {
            return this;
        }
        return new QueryProgressEstimate(state, progressPercentage, confidenceLevel, remainingTimeLow, remainingTimeMedian, remainingTimeHigh, estimatedTotalCpuTime, statusFlags, ImmutableList.of());
    }

    /**
     * For a query whose stages do not exist yet
     */
    public static QueryProgressEstimate notStarted(boolean queued)
    {
        return new QueryProgressEstimate(
                State.ESTIMATING,
                0,
                CONFIDENCE_LEVEL,
                Optional.empty(),
                Optional.empty(),
                Optional.empty(),
                new Duration(0, NANOSECONDS),
                queued ? ImmutableSet.of(StatusFlag.QUEUED) : ImmutableSet.of(),
                ImmutableList.of());
    }
}
