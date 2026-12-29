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
package io.trino.sql.planner.optimizations;

import io.trino.metadata.TableHandle;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;

import java.util.Set;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.isConcurrentMetadataEnabled;
import static io.trino.SystemSessionProperties.isEnableStatsCalculator;
import static io.trino.SystemSessionProperties.isStatisticsPrecalculationForPushdownEnabled;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;

/**
 * Fetches the statistics of the tables read by joins concurrently, so that the cost-based join
 * rules that follow, which ask for them one table at a time, find them already fetched.
 */
public class PrefetchTableStatistics
        implements PlanOptimizer
{
    @Override
    public PlanNode optimize(PlanNode plan, Context context)
    {
        if (!isConcurrentMetadataEnabled(context.session()) || !isEnableStatsCalculator(context.session())) {
            return plan;
        }
        boolean usePrecalculatedStatistics = isStatisticsPrecalculationForPushdownEnabled(context.session());
        // the outermost joins, whose inputs include those of the joins nested in them
        Set<TableHandle> tables = searchFrom(plan)
                .where(PrefetchTableStatistics::isJoin)
                .recurseOnlyWhen(node -> !isJoin(node))
                .findAll().stream()
                .flatMap(join -> searchFrom(join)
                        .whereIsInstanceOfAny(TableScanNode.class)
                        .findAll().stream())
                .map(TableScanNode.class::cast)
                .filter(scan -> !usePrecalculatedStatistics || scan.getStatistics().isEmpty())
                .map(TableScanNode::getTable)
                .collect(toImmutableSet());
        context.tableStatsProvider().prefetchTableStatistics(tables);
        return plan;
    }

    private static boolean isJoin(PlanNode node)
    {
        return node instanceof JoinNode || node instanceof SemiJoinNode;
    }
}
