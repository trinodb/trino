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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.spi.QueryId;
import io.trino.spi.resourcegroups.SelectionCriteria;
import io.trino.spi.session.ResourceEstimates;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * All unfinished queries of a coordinator, as the owner of the admission needs to know them. Every report is
 * complete, so an owner that missed some reports, or that just became the owner, catches up with the next one.
 *
 * @param cohort cohort of the coordinator
 * @param cohortMemoryBytes memory for queries on the workers of the cohort
 * @param sequence increases with every report of a coordinator, so that the owner can ignore a report that arrives late
 */
public record AdmissionReport(String coordinatorId, String cohort, long cohortMemoryBytes, long sequence, List<ReportedQuery> queries)
{
    public AdmissionReport
    {
        requireNonNull(coordinatorId, "coordinatorId is null");
        requireNonNull(cohort, "cohort is null");
        queries = ImmutableList.copyOf(queries);
    }

    public enum ReportedState
    {
        QUEUED,
        RUNNING,
        /**
         * Reported once, with the final resource usage.
         */
        FINISHED,
    }

    /**
     * @param request how to select the resource group, which is left out after the owner knows the query
     */
    public record ReportedQuery(QueryId queryId, ReportedState state, long cpuMillis, long memoryBytes, long physicalInputBytes, Optional<AdmissionRequest> request)
    {
        public ReportedQuery
        {
            requireNonNull(queryId, "queryId is null");
            requireNonNull(state, "state is null");
            requireNonNull(request, "request is null");
        }
    }

    public record AdmissionRequest(
            long createTimeMillis,
            int priority,
            boolean authenticated,
            String user,
            Set<String> userGroups,
            String originalUser,
            Optional<String> authenticatedUser,
            Optional<String> source,
            Set<String> clientTags,
            Optional<Long> estimatedExecutionMillis,
            Optional<Long> estimatedCpuMillis,
            Optional<Long> estimatedPeakMemoryBytes,
            String queryText,
            Optional<String> queryType)
    {
        public AdmissionRequest
        {
            requireNonNull(user, "user is null");
            userGroups = ImmutableSet.copyOf(userGroups);
            requireNonNull(originalUser, "originalUser is null");
            requireNonNull(authenticatedUser, "authenticatedUser is null");
            requireNonNull(source, "source is null");
            clientTags = ImmutableSet.copyOf(clientTags);
            requireNonNull(estimatedExecutionMillis, "estimatedExecutionMillis is null");
            requireNonNull(estimatedCpuMillis, "estimatedCpuMillis is null");
            requireNonNull(estimatedPeakMemoryBytes, "estimatedPeakMemoryBytes is null");
            requireNonNull(queryText, "queryText is null");
            requireNonNull(queryType, "queryType is null");
        }

        static AdmissionRequest create(long createTimeMillis, int priority, SelectionCriteria criteria)
        {
            return new AdmissionRequest(
                    createTimeMillis,
                    priority,
                    criteria.isAuthenticated(),
                    criteria.getUser(),
                    criteria.getUserGroups(),
                    criteria.getOriginalUser(),
                    criteria.getAuthenticatedUser(),
                    criteria.getSource(),
                    criteria.getTags(),
                    criteria.getResourceEstimates().getExecutionTime().map(Duration::toMillis),
                    criteria.getResourceEstimates().getCpuTime().map(Duration::toMillis),
                    criteria.getResourceEstimates().getPeakMemoryBytes(),
                    criteria.getQueryText(),
                    criteria.getQueryType());
        }

        SelectionCriteria toSelectionCriteria()
        {
            return new SelectionCriteria(
                    authenticated,
                    user,
                    userGroups,
                    originalUser,
                    authenticatedUser,
                    source,
                    clientTags,
                    new ResourceEstimates(
                            estimatedExecutionMillis.map(Duration::ofMillis),
                            estimatedCpuMillis.map(Duration::ofMillis),
                            estimatedPeakMemoryBytes),
                    queryText,
                    queryType);
        }
    }
}
