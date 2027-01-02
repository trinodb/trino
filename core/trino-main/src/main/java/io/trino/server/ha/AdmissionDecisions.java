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
import io.trino.spi.QueryId;

import java.util.List;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/**
 * What the owner of the admission decided about the queries of one coordinator.
 *
 * @param version increases with every decision
 * @param queries all queries of the coordinator that the owner knows
 */
public record AdmissionDecisions(long version, List<QueryDecision> queries)
{
    public AdmissionDecisions
    {
        queries = ImmutableList.copyOf(queries);
    }

    public enum Decision
    {
        WAIT,
        RUN,
        REJECT,
    }

    /**
     * @param errorName name of the standard error code, when the query is rejected
     */
    public record QueryDecision(QueryId queryId, Decision decision, Optional<String> errorName, Optional<String> message)
    {
        public QueryDecision
        {
            requireNonNull(queryId, "queryId is null");
            requireNonNull(decision, "decision is null");
            requireNonNull(errorName, "errorName is null");
            requireNonNull(message, "message is null");
        }
    }
}
