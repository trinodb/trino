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

import com.google.common.collect.ImmutableMap;
import io.trino.memory.ClusterMemoryLeakDetector.QueryStatus;
import io.trino.spi.QueryId;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import static io.trino.execution.QueryState.FAILED;
import static io.trino.execution.QueryState.FINISHED;
import static io.trino.execution.QueryState.FINISHING;
import static io.trino.execution.QueryState.PLANNING;
import static io.trino.execution.QueryState.RUNNING;
import static org.assertj.core.api.Assertions.assertThat;

public class TestClusterMemoryLeakDetector
{
    @Test
    public void testLeakDetector()
    {
        QueryId testQuery = new QueryId("test");
        Instant oldEndTime = Instant.parse("2025-05-11T13:32:17.751968Z");
        ClusterMemoryLeakDetector leakDetector = new ClusterMemoryLeakDetector();

        // safe before first checkForMemoryLeaks call
        assertThat(leakDetector.getNumberOfLeakedQueries()).isEqualTo(0);
        assertThat(leakDetector.wasQueryPossiblyLeaked(testQuery)).isFalse();

        leakDetector.checkForMemoryLeaks(_ -> Optional.empty(), ImmutableMap.of());
        assertThat(leakDetector.getNumberOfLeakedQueries()).isEqualTo(0);

        // running query should not be reported as leaked, even if it has an old end time
        leakDetector.checkForMemoryLeaks(
                queryId -> queryId.equals(testQuery) ? Optional.of(new QueryStatus(RUNNING, Optional.of(oldEndTime))) : Optional.empty(),
                ImmutableMap.of(testQuery, 1L));
        assertThat(leakDetector.getNumberOfLeakedQueries()).isEqualTo(0);

        // finished query with an old end time should be reported as leaked
        leakDetector.checkForMemoryLeaks(
                queryId -> queryId.equals(testQuery) ? Optional.of(new QueryStatus(FINISHED, Optional.of(oldEndTime))) : Optional.empty(),
                ImmutableMap.of(testQuery, 1L));
        assertThat(leakDetector.getNumberOfLeakedQueries()).isEqualTo(1);
        assertThat(leakDetector.wasQueryPossiblyLeaked(testQuery)).isTrue();

        // zero memory reservation should not be reported as leaked
        leakDetector.checkForMemoryLeaks(
                queryId -> queryId.equals(testQuery) ? Optional.of(new QueryStatus(FINISHED, Optional.of(oldEndTime))) : Optional.empty(),
                ImmutableMap.of(testQuery, 0L));
        assertThat(leakDetector.getNumberOfLeakedQueries()).isEqualTo(0);
        assertThat(leakDetector.wasQueryPossiblyLeaked(testQuery)).isFalse();

        // untracked query with a reservation should be reported as leaked
        leakDetector.checkForMemoryLeaks(_ -> Optional.empty(), ImmutableMap.of(testQuery, 1L));
        assertThat(leakDetector.getNumberOfLeakedQueries()).isEqualTo(1);
        assertThat(leakDetector.wasQueryPossiblyLeaked(testQuery)).isTrue();

        // empty reservations should clear leaked queries without invoking the lookup function
        leakDetector.checkForMemoryLeaks(
                _ -> {
                    throw new AssertionError("Lookup should not be called when reservations are empty");
                },
                ImmutableMap.of());
        assertThat(leakDetector.getNumberOfLeakedQueries()).isEqualTo(0);
        assertThat(leakDetector.wasQueryPossiblyLeaked(testQuery)).isFalse();
    }

    @Test
    public void testLeakDetectorQueryStates()
    {
        ClusterMemoryLeakDetector detector = new ClusterMemoryLeakDetector();

        QueryId runningQuery = new QueryId("running");
        QueryId runningWithOldEndTimeQuery = new QueryId("running_old_end_time");
        QueryId planningQuery = new QueryId("planning");
        QueryId finishingQuery = new QueryId("finishing");
        QueryId recentlyFinishedQuery = new QueryId("recently_finished");
        QueryId oldFinishedQuery = new QueryId("old_finished");
        QueryId oldFailedQuery = new QueryId("old_failed");
        QueryId missingQuery = new QueryId("missing");
        QueryId zeroReservationQuery = new QueryId("zero_reservation");

        Instant oldEndTime = Instant.now().minusSeconds(120);
        Map<QueryId, QueryStatus> queries = ImmutableMap.<QueryId, QueryStatus>builder()
                .put(runningQuery, new QueryStatus(RUNNING, Optional.empty()))
                .put(runningWithOldEndTimeQuery, new QueryStatus(RUNNING, Optional.of(oldEndTime)))
                .put(planningQuery, new QueryStatus(PLANNING, Optional.empty()))
                .put(finishingQuery, new QueryStatus(FINISHING, Optional.empty()))
                .put(recentlyFinishedQuery, new QueryStatus(FINISHED, Optional.of(Instant.now().minusSeconds(10))))
                .put(oldFinishedQuery, new QueryStatus(FINISHED, Optional.of(oldEndTime)))
                .put(oldFailedQuery, new QueryStatus(FAILED, Optional.of(oldEndTime)))
                .put(zeroReservationQuery, new QueryStatus(FINISHED, Optional.of(oldEndTime)))
                .buildOrThrow();

        Map<QueryId, Long> reservations = ImmutableMap.<QueryId, Long>builder()
                .put(runningQuery, 100L)
                .put(runningWithOldEndTimeQuery, 100L)
                .put(planningQuery, 100L)
                .put(finishingQuery, 100L)
                .put(recentlyFinishedQuery, 100L)
                .put(oldFinishedQuery, 100L)
                .put(oldFailedQuery, 100L)
                .put(missingQuery, 100L)
                .put(zeroReservationQuery, 0L)
                .buildOrThrow();

        detector.checkForMemoryLeaks(queryId -> Optional.ofNullable(queries.get(queryId)), reservations);

        assertThat(detector.getNumberOfLeakedQueries()).isEqualTo(3);
        assertThat(detector.wasQueryPossiblyLeaked(runningQuery)).isFalse();
        assertThat(detector.wasQueryPossiblyLeaked(runningWithOldEndTimeQuery)).isFalse();
        assertThat(detector.wasQueryPossiblyLeaked(planningQuery)).isFalse();
        assertThat(detector.wasQueryPossiblyLeaked(finishingQuery)).isFalse();
        assertThat(detector.wasQueryPossiblyLeaked(recentlyFinishedQuery)).isFalse();
        assertThat(detector.wasQueryPossiblyLeaked(zeroReservationQuery)).isFalse();
        assertThat(detector.wasQueryPossiblyLeaked(oldFinishedQuery)).isTrue();
        assertThat(detector.wasQueryPossiblyLeaked(oldFailedQuery)).isTrue();
        assertThat(detector.wasQueryPossiblyLeaked(missingQuery)).isTrue();

        // leaks clear when only active queries retain reservations
        detector.checkForMemoryLeaks(queryId -> Optional.ofNullable(queries.get(queryId)), ImmutableMap.of(runningQuery, 50L));
        assertThat(detector.getNumberOfLeakedQueries()).isEqualTo(0);
        assertThat(detector.wasQueryPossiblyLeaked(oldFinishedQuery)).isFalse();
        assertThat(detector.wasQueryPossiblyLeaked(oldFailedQuery)).isFalse();
        assertThat(detector.wasQueryPossiblyLeaked(missingQuery)).isFalse();
    }
}
