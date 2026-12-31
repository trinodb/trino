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
package io.trino.memory;

import com.google.common.collect.ImmutableSet;
import com.google.errorprone.annotations.ThreadSafe;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import io.airlift.log.Logger;
import io.trino.execution.QueryState;
import io.trino.spi.QueryId;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static io.trino.execution.QueryState.RUNNING;
import static java.time.Instant.now;
import static java.util.Objects.requireNonNull;

@ThreadSafe
public class ClusterMemoryLeakDetector
{
    private static final Logger log = Logger.get(ClusterMemoryLeakDetector.class);

    // It may take some time to remove a query's memory reservations from the worker nodes, that's why
    // we check to see whether some time has passed after the query finishes to claim that it is leaked.
    private static final int DEFAULT_LEAK_CLAIM_DELTA_SEC = 60;

    @GuardedBy("this")
    private Set<QueryId> leakedQueries = ImmutableSet.of();

    /**
     * @param queryLookup Lookup function for queries that the coordinator knows about.
     * @param queryMemoryReservations The memory reservations of queries in the cluster memory pool.
     */
    void checkForMemoryLeaks(Function<QueryId, Optional<QueryStatus>> queryLookup, Map<QueryId, Long> queryMemoryReservations)
    {
        requireNonNull(queryLookup, "queryLookup is null");
        requireNonNull(queryMemoryReservations, "queryMemoryReservations is null");

        Instant leakThreshold = now().minusSeconds(DEFAULT_LEAK_CLAIM_DELTA_SEC);
        Map<QueryId, Long> leakedQueryReservations = new HashMap<>();
        for (Entry<QueryId, Long> entry : queryMemoryReservations.entrySet()) {
            if (entry.getValue() > 0 && isLeaked(queryLookup.apply(entry.getKey()), leakThreshold)) {
                leakedQueryReservations.put(entry.getKey(), entry.getValue());
            }
        }

        if (!leakedQueryReservations.isEmpty()) {
            log.debug("Memory leak detected. The following queries are already finished or untracked, " +
                    "but they have memory reservations on some worker node(s): %s", leakedQueryReservations);
        }

        synchronized (this) {
            leakedQueries = ImmutableSet.copyOf(leakedQueryReservations.keySet());
        }
    }

    private static boolean isLeaked(Optional<QueryStatus> query, Instant leakThreshold)
    {
        if (query.isEmpty()) {
            return true;
        }

        QueryStatus queryStatus = query.get();
        if (queryStatus.state() == RUNNING || queryStatus.endTime().isEmpty()) {
            return false;
        }

        return queryStatus.endTime().get().isBefore(leakThreshold);
    }

    synchronized boolean wasQueryPossiblyLeaked(QueryId queryId)
    {
        return leakedQueries.contains(queryId);
    }

    synchronized int getNumberOfLeakedQueries()
    {
        return leakedQueries.size();
    }

    record QueryStatus(QueryState state, Optional<Instant> endTime)
    {
        QueryStatus
        {
            requireNonNull(state, "state is null");
            requireNonNull(endTime, "endTime is null");
        }
    }
}
