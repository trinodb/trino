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

import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * The live state of a cohort.
 *
 * @param id identifies the cohort in {@code PUT /v1/cluster/cohort/{id}}
 * @param coordinators number of active coordinators
 * @param workers number of active workers
 * @param activeQueries unfinished queries, including queued ones, or empty when a coordinator of the cohort does not answer
 * @param weight percentage of the new queries set by an operator, or empty when the cohort follows the number of its workers
 * @param effectiveWeight percentage of the new queries that the cohort gets now
 */
public record CohortInfo(
        String id,
        String version,
        Optional<String> label,
        int coordinators,
        int workers,
        Optional<Long> activeQueries,
        Optional<Integer> weight,
        double effectiveWeight,
        CohortState state)
{
    public CohortInfo
    {
        requireNonNull(id, "id is null");
        requireNonNull(version, "version is null");
        requireNonNull(label, "label is null");
        requireNonNull(activeQueries, "activeQueries is null");
        requireNonNull(weight, "weight is null");
        requireNonNull(state, "state is null");
    }

    public enum CohortState
    {
        ACTIVE,
        /**
         * The cohort has no active coordinator or no active worker, so it gets no new queries.
         */
        UNAVAILABLE,
        /**
         * An operator stopped new queries, and the cohort finishes the queries it has.
         */
        DRAINING,
        /**
         * The cohort was draining, and has no queries left. Its nodes can be stopped.
         */
        DRAINED,
    }
}
