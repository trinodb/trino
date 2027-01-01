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
package io.trino.client;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.ImmutableList;
import com.google.errorprone.annotations.Immutable;
import jakarta.annotation.Nullable;

import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;

import static com.google.common.base.MoreObjects.toStringHelper;
import static java.util.Objects.requireNonNull;

/**
 * How much of the work of a running query is done, and a range for the time it still needs.
 */
@Immutable
public class ProgressEstimate
{
    private final String state;
    private final double progressPercentage;
    private final double confidenceLevel;
    private final OptionalLong remainingTimeLowMillis;
    private final OptionalLong remainingTimeMedianMillis;
    private final OptionalLong remainingTimeHighMillis;
    private final List<String> statusFlags;

    @JsonCreator
    public ProgressEstimate(
            @JsonProperty("state") String state,
            @JsonProperty("progressPercentage") double progressPercentage,
            @JsonProperty("confidenceLevel") double confidenceLevel,
            @JsonProperty("remainingTimeLowMillis") OptionalLong remainingTimeLowMillis,
            @JsonProperty("remainingTimeMedianMillis") OptionalLong remainingTimeMedianMillis,
            @JsonProperty("remainingTimeHighMillis") OptionalLong remainingTimeHighMillis,
            @JsonProperty("statusFlags") @Nullable List<String> statusFlags)
    {
        this.state = requireNonNull(state, "state is null");
        this.progressPercentage = progressPercentage;
        this.confidenceLevel = confidenceLevel;
        this.remainingTimeLowMillis = requireNonNull(remainingTimeLowMillis, "remainingTimeLowMillis is null");
        this.remainingTimeMedianMillis = requireNonNull(remainingTimeMedianMillis, "remainingTimeMedianMillis is null");
        this.remainingTimeHighMillis = requireNonNull(remainingTimeHighMillis, "remainingTimeHighMillis is null");
        this.statusFlags = statusFlags == null ? ImmutableList.of() : ImmutableList.copyOf(statusFlags);
    }

    /**
     * Returns RUNNING when the remaining time is known. Otherwise, returns ESTIMATING at the beginning, CALIBRATING when the remaining time
     * is still too uncertain after a while, or STALLED when the query makes no progress.
     * Newer servers may return other states.
     */
    @JsonProperty
    public String getState()
    {
        return state;
    }

    /**
     * Returns how much of the estimated work is done. This does not count splits, unlike {@link StatementStats#getProgressPercentage}.
     */
    @JsonProperty
    public double getProgressPercentage()
    {
        return progressPercentage;
    }

    /**
     * Returns the probability that the remaining time is in the range, such as 0.95.
     */
    @JsonProperty
    public double getConfidenceLevel()
    {
        return confidenceLevel;
    }

    /**
     * Returns the low end of the range for the remaining time. This and the other remaining times are empty when the remaining time is unknown.
     */
    @JsonProperty
    public OptionalLong getRemainingTimeLowMillis()
    {
        return remainingTimeLowMillis;
    }

    @JsonProperty
    public OptionalLong getRemainingTimeMedianMillis()
    {
        return remainingTimeMedianMillis;
    }

    @JsonProperty
    public OptionalLong getRemainingTimeHighMillis()
    {
        return remainingTimeHighMillis;
    }

    /**
     * Returns what makes the query slower than planned, such as QUEUED, RETRYING, REPLANNING, or SPILLING. All of these except QUEUED can
     * make the progress go back. Newer servers may return other flags.
     */
    @JsonProperty
    public List<String> getStatusFlags()
    {
        return statusFlags;
    }

    @Override
    public boolean equals(Object o)
    {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ProgressEstimate that = (ProgressEstimate) o;
        return Double.compare(progressPercentage, that.progressPercentage) == 0
                && Double.compare(confidenceLevel, that.confidenceLevel) == 0
                && state.equals(that.state)
                && remainingTimeLowMillis.equals(that.remainingTimeLowMillis)
                && remainingTimeMedianMillis.equals(that.remainingTimeMedianMillis)
                && remainingTimeHighMillis.equals(that.remainingTimeHighMillis)
                && statusFlags.equals(that.statusFlags);
    }

    @Override
    public int hashCode()
    {
        return Objects.hash(state, progressPercentage, confidenceLevel, remainingTimeLowMillis, remainingTimeMedianMillis, remainingTimeHighMillis, statusFlags);
    }

    @Override
    public String toString()
    {
        return toStringHelper(this)
                .add("state", state)
                .add("progressPercentage", progressPercentage)
                .add("confidenceLevel", confidenceLevel)
                .add("remainingTimeLowMillis", remainingTimeLowMillis)
                .add("remainingTimeMedianMillis", remainingTimeMedianMillis)
                .add("remainingTimeHighMillis", remainingTimeHighMillis)
                .add("statusFlags", statusFlags)
                .toString();
    }
}
