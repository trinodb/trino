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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.spi.connector.ColumnMetadata;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.connector.TopNApplicationResult;
import io.trino.spi.predicate.TupleDomain;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.ExplainAnalyzeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.TASK_CONCURRENCY;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_ARBITRARY_DISTRIBUTION;
import static io.trino.sql.planner.SystemPartitioningHandle.FIXED_HASH_DISTRIBUTION;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregationFunction;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.limit;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.output;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.singleGroupingSet;
import static io.trino.sql.planner.assertions.PlanMatchPattern.sort;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.topN;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.GATHER;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.plan.TopNNode.Step.FINAL;
import static io.trino.sql.tree.SortItem.NullOrdering.LAST;
import static io.trino.sql.tree.SortItem.Ordering.ASCENDING;

public class TestAddLocalExchanges
        extends BasePlanTest
{
    @Override
    protected PlanTester createPlanTester()
    {
        PlanTester planTester = super.createPlanTester();
        MockConnectorTableHandle pushedHandle = new MockConnectorTableHandle(
                SchemaTableName.schemaTableName("default", "ordered_pushed"),
                TupleDomain.all(),
                Optional.of(ImmutableList.of(new MockConnectorColumnHandle("x", BIGINT))));
        MockConnectorFactory connectorFactory = MockConnectorFactory.builder()
                .withGetColumns(_ -> ImmutableList.of(new ColumnMetadata("x", BIGINT)))
                .withGetTableHandle((_, _) -> new MockConnectorTableHandle(
                        SchemaTableName.schemaTableName("default", "ordered"),
                        TupleDomain.all(),
                        Optional.of(ImmutableList.of(new MockConnectorColumnHandle("x", BIGINT)))))
                .withApplyTopN((_, handle, _, _, _) -> {
                    if (handle.equals(pushedHandle)) {
                        return Optional.empty();
                    }
                    return Optional.of(new TopNApplicationResult<>(pushedHandle, true, false));
                })
                .withName("mock_ordered")
                .build();
        planTester.createCatalog("mock_ordered", connectorFactory, ImmutableMap.of());
        return planTester;
    }

    @Test
    public void testSpooledUnorderedLargeLimit()
    {
        String query = "SELECT nationkey FROM nation LIMIT 10000000";

        // Without spooling, final Limit feeds OutputNode directly on a single stream
        assertDistributedPlan(
                query,
                sessionWithConcurrency(16),
                output(
                        limit(10_000_000, ImmutableList.of(), false,
                                exchange(LOCAL, GATHER,
                                        exchange(REMOTE, GATHER,
                                                limit(10_000_000,
                                                        ImmutableList.of(),
                                                        true,
                                                        tableScan("nation")))))));

        // With spooling and task_concurrency > 1, a local FIXED_ARBITRARY repartition parallelizes OutputNode
        assertDistributedPlan(
                query,
                spooled(sessionWithConcurrency(16)),
                output(
                        exchange(LOCAL, REPARTITION, FIXED_ARBITRARY_DISTRIBUTION,
                                limit(10_000_000, ImmutableList.of(), false,
                                        exchange(LOCAL, GATHER,
                                                exchange(REMOTE, GATHER,
                                                        limit(10_000_000,
                                                                ImmutableList.of(),
                                                                true,
                                                                tableScan("nation"))))))));

        // With task_concurrency = 1, no local exchange is added
        assertDistributedPlan(
                query,
                spooled(sessionWithConcurrency(1)),
                output(
                        limit(10_000_000, ImmutableList.of(), false,
                                exchange(LOCAL, GATHER,
                                        exchange(REMOTE, GATHER,
                                                limit(10_000_000,
                                                        ImmutableList.of(),
                                                        true,
                                                        tableScan("nation")))))));
    }

    @Test
    public void testSpooledDistinctLimit()
    {
        Session spooledSession = spooled(sessionWithConcurrency(16));

        // Large DistinctLimit gets parallelized for spooling
        assertDistributedPlan(
                "SELECT DISTINCT nationkey FROM nation LIMIT 10000000",
                spooledSession,
                output(
                        exchange(LOCAL, REPARTITION, FIXED_ARBITRARY_DISTRIBUTION,
                                node(DistinctLimitNode.class,
                                        anyTree(tableScan("nation"))))));

        // Small DistinctLimit stays on a single stream
        assertDistributedPlan(
                "SELECT DISTINCT nationkey FROM nation LIMIT 10",
                spooledSession,
                output(
                        node(DistinctLimitNode.class,
                                anyTree(tableScan("nation")))));
    }

    @Test
    public void testSpooledOrderByAndTopNPreserveOrder()
    {
        Session spooledSession = spooled(sessionWithConcurrency(16));

        // ORDER BY must strictly preserve row order (no local repartition above sort/merging exchange)
        assertDistributedPlan(
                "SELECT nationkey FROM nation ORDER BY nationkey",
                spooledSession,
                output(
                        exchange(REMOTE, GATHER,
                                exchange(LOCAL, GATHER,
                                        node(SortNode.class,
                                                exchange(REMOTE,
                                                        REPARTITION,
                                                        FIXED_ARBITRARY_DISTRIBUTION,
                                                        tableScan("nation")))))));

        // ORDER BY ... LIMIT (TopN) must strictly preserve row order even for large limits
        assertDistributedPlan(
                "SELECT nationkey FROM nation ORDER BY nationkey LIMIT 10000000",
                spooledSession,
                output(
                        topN(10_000_000,
                                ImmutableList.of(sort("nationkey", ASCENDING, LAST)),
                                FINAL,
                                anyTree(tableScan("nation", ImmutableMap.of("nationkey", "nationkey"))))));

        // Projection above ORDER BY must also preserve order
        assertDistributedPlan(
                "SELECT nationkey + 1 FROM nation ORDER BY nationkey",
                spooledSession,
                output(
                        project(
                                exchange(REMOTE, GATHER,
                                        exchange(LOCAL, GATHER,
                                                node(SortNode.class,
                                                        exchange(REMOTE,
                                                                REPARTITION,
                                                                FIXED_ARBITRARY_DISTRIBUTION,
                                                                project(tableScan("nation")))))))));

        // ORDER BY ... FETCH FIRST ... WITH TIES plans as TopNRanking without Sort; outermost ORDER BY keeps it serial
        assertDistributedPlan(
                "SELECT nationkey FROM nation ORDER BY nationkey FETCH FIRST 100000 ROWS WITH TIES",
                spooledSession,
                output(
                        project(
                                node(TopNRankingNode.class,
                                        anyTree(tableScan("nation"))))));
    }

    @Test
    public void testSpooledOrderByPushedDownTopNPreservesOrder()
    {
        Session spooledSession = spooled(sessionWithConcurrency(16));

        // TopN is fully pushed into the connector leaving a bare TableScanNode; outermost ORDER BY skips parallel output
        // across QuerySpecification, Table, and parenthesized TableSubquery forms.
        for (String query : ImmutableList.of(
                "SELECT x FROM mock_ordered.default.ordered ORDER BY x LIMIT 100000",
                "(SELECT x FROM mock_ordered.default.ordered ORDER BY x LIMIT 100000)",
                "TABLE mock_ordered.default.ordered ORDER BY x LIMIT 100000",
                "(TABLE mock_ordered.default.ordered ORDER BY x LIMIT 100000)")) {
            assertDistributedPlan(
                    query,
                    spooledSession,
                    output(
                            tableScan("ordered_pushed")));
        }
    }

    @Test
    public void testSpooledPrePartitionedScanKeepsStreamingAggregation()
    {
        // With any().withOrderSensitivity() as the child preference, a scan partitioned on the grouping key
        // stays a single streaming aggregation (preGroupedSymbols verifies isStreamable()) instead of splitting
        // into partial + final with a local hash exchange.
        assertDistributedPlan(
                "SELECT orderkey, count(*) FROM orders GROUP BY orderkey",
                spooled(sessionWithConcurrency(16)),
                output(
                        exchange(LOCAL, REPARTITION, FIXED_ARBITRARY_DISTRIBUTION,
                                aggregation(
                                        singleGroupingSet("orderkey"),
                                        ImmutableMap.of(Optional.of("count"), aggregationFunction("count", ImmutableList.of())),
                                        ImmutableList.of("orderkey"),
                                        Optional.empty(),
                                        SINGLE,
                                        tableScan("orders", ImmutableMap.of("orderkey", "orderkey"))))));
    }

    @Test
    public void testSpooledExplainAnalyzeAndBoundedRowNumberSkipLocalExchange()
    {
        Session spooledSession = spooled(sessionWithConcurrency(16));

        assertDistributedPlan(
                "EXPLAIN ANALYZE SELECT nationkey FROM nation",
                spooledSession,
                output(
                        node(ExplainAnalyzeNode.class,
                                anyTree(tableScan("nation")))));

        assertDistributedPlan(
                "SELECT nationkey, row_number() OVER () FROM nation LIMIT 1000",
                spooledSession,
                output(
                        node(RowNumberNode.class,
                                anyTree(tableScan("nation")))));
    }

    @Test
    public void testSpooledTableScanAndFilterDecoupledFromSplitLifecycle()
    {
        String query = "SELECT nationkey FROM nation WHERE nationkey > 5";

        // Without spooling, TableScan -> Filter feeds OutputNode directly (split lifecycle)
        assertDistributedPlan(
                query,
                sessionWithConcurrency(16),
                output(
                        node(FilterNode.class,
                                tableScan("nation"))));

        // With spooling, a local FIXED_ARBITRARY repartition decouples OutputNode into task-lifecycle drivers
        assertDistributedPlan(
                query,
                spooled(sessionWithConcurrency(16)),
                output(
                        exchange(LOCAL, REPARTITION, FIXED_ARBITRARY_DISTRIBUTION,
                                node(FilterNode.class,
                                        tableScan("nation")))));
    }

    @Test
    public void testSpooledUnpartitionedWindowAndOffset()
    {
        Session spooledSession = spooled(sessionWithConcurrency(16));

        // Unpartitioned WindowNode outputs a single unordered stream; spooling parallelizes OutputNode
        assertDistributedPlan(
                "SELECT sum(nationkey) OVER () FROM nation",
                spooledSession,
                output(
                        exchange(LOCAL, REPARTITION, FIXED_ARBITRARY_DISTRIBUTION,
                                project(
                                        node(WindowNode.class,
                                                anyTree(tableScan("nation")))))));

        // Unordered OFFSET uses RowNumberNode on a single stream; spooling parallelizes FilterProject and OutputNode
        assertDistributedPlan(
                "SELECT nationkey FROM nation OFFSET 10",
                spooledSession,
                output(
                        project(
                                node(FilterNode.class,
                                        exchange(LOCAL, REPARTITION, FIXED_ARBITRARY_DISTRIBUTION,
                                                node(RowNumberNode.class,
                                                        anyTree(tableScan("nation"))))))));
    }

    @Test
    public void testSpooledSmallQueriesSkipLocalExchange()
    {
        Session spooledSession = spooled(sessionWithConcurrency(16));

        // Scalar VALUES
        assertDistributedPlan(
                "SELECT 1",
                spooledSession,
                output(
                        node(ValuesNode.class)));

        // Global scalar aggregation
        assertDistributedPlan(
                "SELECT count(*) FROM nation",
                spooledSession,
                output(
                        node(AggregationNode.class,
                                exchange(LOCAL, GATHER,
                                        exchange(REMOTE, GATHER,
                                                node(AggregationNode.class,
                                                        tableScan("nation")))))));

        // Small LIMIT
        assertDistributedPlan(
                "SELECT nationkey FROM nation LIMIT 10",
                spooledSession,
                output(
                        limit(10, ImmutableList.of(), false,
                                exchange(LOCAL, GATHER,
                                        exchange(REMOTE, GATHER,
                                                limit(10,
                                                        ImmutableList.of(),
                                                        true,
                                                        tableScan("nation")))))));
    }

    @Test
    public void testSpooledGroupByAndRightJoin()
    {
        Session spooledSession = spooled(sessionWithConcurrency(16));

        // GROUP BY already produces FIXED stream distribution, so no extra local exchange is added above AggregationNode
        assertDistributedPlan(
                "SELECT regionkey, count(*) FROM nation GROUP BY regionkey",
                spooledSession,
                output(
                        node(AggregationNode.class,
                                exchange(LOCAL, REPARTITION, FIXED_HASH_DISTRIBUTION,
                                        exchange(REMOTE, REPARTITION, FIXED_HASH_DISTRIBUTION,
                                                node(AggregationNode.class,
                                                        tableScan("nation")))))));

        // RIGHT OUTER JOIN produces MULTIPLE distribution; spooling adds local FIXED_ARBITRARY repartition above it
        Session partitionedJoinSession = Session.builder(spooledSession)
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, JoinDistributionType.PARTITIONED.name())
                .build();
        assertDistributedPlan(
                "SELECT n.nationkey, r.regionkey FROM nation n RIGHT OUTER JOIN region r ON n.regionkey = r.regionkey",
                partitionedJoinSession,
                output(
                        exchange(LOCAL, REPARTITION, FIXED_ARBITRARY_DISTRIBUTION,
                                join(RIGHT, builder -> builder
                                        .equiCriteria("nation_regionkey", "region_regionkey")
                                        .left(anyTree(tableScan("nation", ImmutableMap.of("nationkey", "nationkey", "nation_regionkey", "regionkey"))))
                                        .right(anyTree(tableScan("region", ImmutableMap.of("region_regionkey", "regionkey"))))))));
    }

    private Session sessionWithConcurrency(int taskConcurrency)
    {
        return Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(TASK_CONCURRENCY, Integer.toString(taskConcurrency))
                .build();
    }

    private static Session spooled(Session session)
    {
        return Session.builder(session)
                .setQueryDataEncoding(Optional.of("json+zstd"))
                .build();
    }
}
