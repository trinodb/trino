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
package io.trino.execution.querystats;

import com.google.errorprone.annotations.ThreadSafe;
import io.trino.spi.eventlistener.QueryPlanOptimizerStatistics;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.v2.cascades.SearchStatistics;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;

@ThreadSafe
public class PlanOptimizersStatsCollector
{
    private final Map<Class<?>, QueryPlanOptimizerStats> stats = new ConcurrentHashMap<>();
    private final int queryReportedRuleStatsLimit;
    private volatile Optional<SearchStatistics> v2OptimizerStatistics = Optional.empty();
    private volatile Optional<String> v2OptimizerFallbackReason = Optional.empty();
    private volatile boolean closed;

    public PlanOptimizersStatsCollector(int queryReportedRuleStatsLimit)
    {
        this.queryReportedRuleStatsLimit = queryReportedRuleStatsLimit;
    }

    public void recordRule(Rule<?> rule, boolean invoked, boolean applied, long elapsedNanos)
    {
        if (invoked) {
            statsForClass(rule.getClass())
                    .record(elapsedNanos, applied);
        }
    }

    public void recordOptimizer(PlanOptimizer planOptimizer, long duration)
    {
        statsForClass(planOptimizer.getClass())
                .record(duration, true);
    }

    public void recordFailure(Rule<?> rule)
    {
        statsForClass(rule.getClass())
                .recordFailure();
    }

    public void recordFailure(PlanOptimizer rule)
    {
        statsForClass(rule.getClass())
                .recordFailure();
    }

    public void recordV2OptimizerSearch(SearchStatistics statistics)
    {
        checkState(!closed, "Plan optimizer stats collector is closed");
        v2OptimizerStatistics = Optional.of(statistics);
    }

    public void recordV2OptimizerFallback(String reason)
    {
        checkState(!closed, "Plan optimizer stats collector is closed");
        v2OptimizerFallbackReason = Optional.of(reason);
    }

    /**
     * Returns how much work the V2 optimizer did, or empty if it was not used for the query.
     */
    public Optional<SearchStatistics> getV2OptimizerStatistics()
    {
        return v2OptimizerStatistics;
    }

    /**
     * Returns why the V2 optimizer left the query to the default optimizer, or empty if it did not.
     */
    public Optional<String> getV2OptimizerFallbackReason()
    {
        return v2OptimizerFallbackReason;
    }

    public List<QueryPlanOptimizerStatistics> getTopRuleStats()
    {
        return getTopRuleStats(queryReportedRuleStatsLimit);
    }

    public List<QueryPlanOptimizerStatistics> getTopRuleStats(int limit)
    {
        return stats.values().stream()
                .map(QueryPlanOptimizerStats::snapshot)
                .sorted(Comparator.comparingLong(QueryPlanOptimizerStatistics::totalTime).reversed())
                .limit(limit)
                .collect(toImmutableList());
    }

    /**
     * Releases the collected stats and rejects further recording.
     */
    public void close()
    {
        closed = true;
        stats.clear();
    }

    public void add(PlanOptimizersStatsCollector other)
    {
        other.stats.forEach((key, value) -> statsForClass(key).merge(value));
    }

    private QueryPlanOptimizerStats statsForClass(Class<?> clazz)
    {
        checkState(!closed, "Plan optimizer stats collector is closed");
        return stats.computeIfAbsent(clazz, key -> new QueryPlanOptimizerStats(key.getCanonicalName()));
    }

    public static PlanOptimizersStatsCollector createPlanOptimizersStatsCollector()
    {
        return new PlanOptimizersStatsCollector(Integer.MAX_VALUE);
    }
}
