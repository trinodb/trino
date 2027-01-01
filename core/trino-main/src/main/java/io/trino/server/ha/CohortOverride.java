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
package io.trino.server.ha;

import java.util.Comparator;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

/**
 * How an operator wants new queries to be distributed.
 *
 * @param weight percentage of the new queries, or empty to follow the number of workers
 * @param draining whether the cohort gets no new queries
 * @param updateTimeMillis the latest update wins when coordinators know different ones
 */
public record CohortOverride(Optional<Integer> weight, boolean draining, long updateTimeMillis)
{
    // the one that allows fewer queries wins when the times are equal
    private static final Comparator<CohortOverride> UPDATE_ORDER = Comparator.comparingLong(CohortOverride::updateTimeMillis)
            .thenComparing(CohortOverride::draining)
            .thenComparing(override -> override.weight().orElse(101), Comparator.reverseOrder());

    public CohortOverride
    {
        requireNonNull(weight, "weight is null");
        weight.ifPresent(value -> checkArgument(value >= 0 && value <= 100, "weight must be between 0 and 100"));
    }

    /**
     * Returns whether this override replaces the other one. All coordinators have to agree, also when operators sent
     * two updates at the same time to different coordinators.
     */
    boolean isNewerThan(CohortOverride other)
    {
        return UPDATE_ORDER.compare(this, other) > 0;
    }

    boolean acceptsNewQueries()
    {
        return !draining && weight.orElse(100) > 0;
    }
}
