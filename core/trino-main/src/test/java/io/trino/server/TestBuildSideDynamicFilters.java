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
package io.trino.server;

import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.execution.DynamicFilterConfig;
import io.trino.execution.StageId;
import io.trino.execution.TaskId;
import io.trino.plugin.tpch.TpchTableHandle;
import io.trino.spi.QueryId;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.DynamicFilter;
import io.trino.spi.predicate.TupleDomain;
import io.trino.split.AdaptiveDynamicFilter;
import io.trino.sql.DynamicFilters;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.SubPlan;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.trino.SystemSessionProperties.DYNAMIC_FILTERING_WAIT_POLICY;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.execution.DynamicFilterConfig.DynamicFilterWaitPolicy.ADAPTIVE;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.spi.predicate.Domain.singleValue;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy.NONE;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static org.assertj.core.api.Assertions.assertThat;

public class TestBuildSideDynamicFilters
        extends BasePlanTest
{
    // Each branch groups a large table by nation name, with nation on the build side of its join.
    // The filter of the join between the branches reaches the nation scan of the probe branch.
    @Language("SQL")
    private static final String SIBLING_BRANCHES_QUERY =
            """
            SELECT o.name, o.total, l.total
            FROM (
                SELECT n.name, sum(o.totalprice) AS total
                FROM orders o JOIN customer c ON o.custkey = c.custkey JOIN nation n ON c.nationkey = n.nationkey
                GROUP BY n.name) o
            JOIN (
                SELECT n.name, sum(l.extendedprice) AS total
                FROM lineitem l JOIN supplier s ON l.suppkey = s.suppkey JOIN nation n ON s.nationkey = n.nationkey
                GROUP BY n.name) l
            ON o.name = l.name
            """;

    @Test
    public void testBuildSideScanDoesNotWaitForOuterJoinFilter()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        RegisteredQuery query = registerQuery(dynamicFilterService, getPlanTester().getDefaultSession(), SIBLING_BRANCHES_QUERY);
        QueryId queryId = query.queryId();
        SubPlan subPlan = query.subPlan();

        // only the nation scan of the probe branch stops waiting, the other scans wait for the filters of their own joins
        Map<PlanNodeId, Set<DynamicFilterId>> buildSideDynamicFilters = DynamicFilterService.getBuildSideDynamicFilters(subPlan);
        PlanNodeId nationScanId = getOnlyElement(buildSideDynamicFilters.keySet());
        FilterNode nationScanFilter = getScanFilter(subPlan, nationScanId);
        TableScanNode nationScan = (TableScanNode) nationScanFilter.getSource();
        assertThat(((TpchTableHandle) nationScan.getTable().connectorHandle()).tableName()).isEqualTo("nation");

        List<DynamicFilters.Descriptor> descriptors = extractDynamicFilters(nationScanFilter.getPredicate()).dynamicConjuncts();
        assertThat(descriptors.stream().map(DynamicFilters.Descriptor::getId).collect(toImmutableList()))
                .containsExactlyElementsOf(buildSideDynamicFilters.get(nationScanId));

        // the filter is collected in another stage, so a scan that is not on a build side waits for it
        DynamicFilter probeScanFilter = dynamicFilterService.createDynamicFilter(queryId, new PlanNodeId("probe_scan"), descriptors, nationScan.getAssignments());
        assertThat(probeScanFilter.isAwaitable()).isTrue();

        DynamicFilter nationScanDynamicFilter = dynamicFilterService.createDynamicFilter(queryId, nationScanId, descriptors, nationScan.getAssignments());
        assertThat(nationScanDynamicFilter.isAwaitable()).isFalse();
        assertThat(nationScanDynamicFilter.isBlocked().isDone()).isTrue();
        assertThat(nationScanDynamicFilter.isComplete()).isFalse();

        // the scan applies the filter once it is collected
        DynamicFilterId filterId = getOnlyElement(buildSideDynamicFilters.get(nationScanId));
        StageId stageId = new StageId(queryId, 0);
        dynamicFilterService.addTaskDynamicFilters(new TaskId(stageId, 0, 0), ImmutableMap.of(filterId, singleValue(createVarcharType(25), utf8Slice("FRANCE"))));
        dynamicFilterService.stageCannotScheduleMoreTasks(stageId, 0, 1);
        assertThat(nationScanDynamicFilter.isComplete()).isTrue();
        assertThat(nationScanDynamicFilter.getCurrentPredicate()).isEqualTo(TupleDomain.withColumnDomains(ImmutableMap.of(
                nationScan.getAssignments().get(Symbol.from(getOnlyElement(descriptors).getInput())), singleValue(createVarcharType(25), utf8Slice("FRANCE")))));
    }

    @Test
    public void testBuildSideScanDoesNotWaitForOuterJoinFilterWithAdaptivePolicy()
    {
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(DYNAMIC_FILTERING_WAIT_POLICY, ADAPTIVE.name())
                .build();
        RegisteredQuery query = registerQuery(dynamicFilterService, session, SIBLING_BRANCHES_QUERY);

        PlanNodeId nationScanId = getOnlyElement(DynamicFilterService.getBuildSideDynamicFilters(query.subPlan()).keySet());
        FilterNode nationScanFilter = getScanFilter(query.subPlan(), nationScanId);
        List<DynamicFilters.Descriptor> descriptors = extractDynamicFilters(nationScanFilter.getPredicate()).dynamicConjuncts();
        Map<Symbol, ColumnHandle> assignments = ((TableScanNode) nationScanFilter.getSource()).getAssignments();

        // the plan statistics do not find the filter beneficial, so the scan does not wait for it
        DynamicFilter nationScanDynamicFilter = dynamicFilterService.createDynamicFilter(query.queryId(), nationScanId, descriptors, assignments);
        assertThat(nationScanDynamicFilter).isNotInstanceOf(AdaptiveDynamicFilter.class);
        assertThat(nationScanDynamicFilter.isAwaitable()).isFalse();
    }

    @Test
    public void testBuildSideScanWaitsForLeafDimensionFilter()
    {
        // The filter on the customer key reaches the orders scan on the build side of the join with lineitem,
        // but its own build side is a filtered scan that finishes quickly, so the scan waits for it
        DynamicFilterService dynamicFilterService = createDynamicFilterService();
        Session session = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(JOIN_REORDERING_STRATEGY, NONE.name())
                .build();
        SubPlan subPlan = registerQuery(dynamicFilterService, session,
                """
                SELECT l.orderkey, o.orderdate
                FROM lineitem l
                JOIN orders o ON l.orderkey = o.orderkey
                JOIN customer c ON o.custkey = c.custkey
                WHERE c.mktsegment = 'BUILDING'
                """).subPlan();
        assertThat(DynamicFilterService.getBuildSideDynamicFilters(subPlan)).isEmpty();
    }

    private DynamicFilterService createDynamicFilterService()
    {
        return new DynamicFilterService(
                getPlanTester().getPlannerContext().getMetadata(),
                getPlanTester().getPlannerContext().getFunctionManager(),
                getPlanTester().getPlannerContext().getTypeManager(),
                new DynamicFilterConfig());
    }

    private RegisteredQuery registerQuery(DynamicFilterService dynamicFilterService, Session session, @Language("SQL") String sql)
    {
        PlanTester planTester = getPlanTester();
        return planTester.inTransaction(session, transactionSession -> {
            Plan plan = planTester.createPlan(transactionSession, sql, planTester.getPlanOptimizers(false), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector());
            SubPlan subPlan = planTester.createSubPlans(transactionSession, plan, false);
            dynamicFilterService.registerQuery(transactionSession, plan.getRoot(), plan.getStatsAndCosts(), subPlan);
            return new RegisteredQuery(transactionSession.getQueryId(), subPlan);
        });
    }

    private record RegisteredQuery(QueryId queryId, SubPlan subPlan) {}

    private static FilterNode getScanFilter(SubPlan subPlan, PlanNodeId tableScanId)
    {
        return subPlan.getAllFragments().stream()
                .map(PlanFragment::getRoot)
                .flatMap(root -> searchFrom(root)
                        .where(node -> node instanceof FilterNode filter && filter.getSource().getId().equals(tableScanId))
                        .findAll()
                        .stream())
                .map(FilterNode.class::cast)
                .collect(onlyElement());
    }
}
