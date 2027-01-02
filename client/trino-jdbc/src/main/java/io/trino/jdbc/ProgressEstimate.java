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
package io.trino.jdbc;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.OptionalLong;

import static java.util.Objects.requireNonNull;

/**
 * How much of the work of a running query is done, and a range for the time it still needs.
 */
public final class ProgressEstimate
{
    private final String state;
    private final double progressPercentage;
    private final double confidenceLevel;
    private final OptionalLong remainingTimeLowMillis;
    private final OptionalLong remainingTimeMedianMillis;
    private final OptionalLong remainingTimeHighMillis;
    private final List<String> statusFlags;

    public ProgressEstimate(
            String state,
            double progressPercentage,
            double confidenceLevel,
            OptionalLong remainingTimeLowMillis,
            OptionalLong remainingTimeMedianMillis,
            OptionalLong remainingTimeHighMillis,
            List<String> statusFlags)
    {
        this.state = requireNonNull(state, "state is null");
        this.progressPercentage = progressPercentage;
        this.confidenceLevel = confidenceLevel;
        this.remainingTimeLowMillis = requireNonNull(remainingTimeLowMillis, "remainingTimeLowMillis is null");
        this.remainingTimeMedianMillis = requireNonNull(remainingTimeMedianMillis, "remainingTimeMedianMillis is null");
        this.remainingTimeHighMillis = requireNonNull(remainingTimeHighMillis, "remainingTimeHighMillis is null");
        this.statusFlags = ImmutableList.copyOf(requireNonNull(statusFlags, "statusFlags is null"));
    }

    static ProgressEstimate create(io.trino.client.ProgressEstimate estimate)
    {
        return new ProgressEstimate(
                estimate.getState(),
                estimate.getProgressPercentage(),
                estimate.getConfidenceLevel(),
                estimate.getRemainingTimeLowMillis(),
                estimate.getRemainingTimeMedianMillis(),
                estimate.getRemainingTimeHighMillis(),
                estimate.getStatusFlags());
    }

    /**
     * Returns RUNNING when the remaining time is known. Otherwise, returns ESTIMATING at the beginning, CALIBRATING when the remaining time
     * is still too uncertain after a while, or STALLED when the query makes no progress. Newer servers may return other states.
     */
    public String getState()
    {
        return state;
    }

    /**
     * Returns how much of the estimated work is done, between 0 and 100. This can go back when the execution of the query changes, see
     * {@link #getStatusFlags}.
     */
    public double getProgressPercentage()
    {
        return progressPercentage;
    }

    /**
     * Returns the probability that the remaining time is in the range, such as 0.95.
     */
    public double getConfidenceLevel()
    {
        return confidenceLevel;
    }

    /**
     * Returns the low end of the range for the remaining time. This and the other remaining times are empty when the remaining time is unknown.
     */
    public OptionalLong getRemainingTimeLowMillis()
    {
        return remainingTimeLowMillis;
    }

    public OptionalLong getRemainingTimeMedianMillis()
    {
        return remainingTimeMedianMillis;
    }

    public OptionalLong getRemainingTimeHighMillis()
    {
        return remainingTimeHighMillis;
    }

    /**
     * Returns what makes the query slower than planned, such as QUEUED, RETRYING, REPLANNING, or SPILLING. All of these except QUEUED can
     * make the progress go back. Newer servers may return other flags.
     */
    public List<String> getStatusFlags()
    {
        return statusFlags;
    }
}
