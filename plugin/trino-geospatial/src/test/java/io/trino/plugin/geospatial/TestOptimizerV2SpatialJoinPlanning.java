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
package io.trino.plugin.geospatial;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.execution.warnings.WarningCollector;
import io.trino.geospatial.KdbTree;
import io.trino.geospatial.KdbTreeUtils;
import io.trino.geospatial.Rectangle;
import io.trino.plugin.memory.MemoryConnectorFactory;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.Partitioning.ArgumentBinding;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.SPATIAL_PARTITIONING_TABLE_NAME;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.geospatial.KdbTree.Node.newLeaf;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPARTITION;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.V2_OPTIMIZER_ENABLED;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Tests how the V2 optimizer distributes spatial joins.
 */
@TestInstance(PER_CLASS)
final class TestOptimizerV2SpatialJoinPlanning
{
    private static final String INNER_JOIN = "SELECT o.orderkey, c.custkey FROM orders o JOIN customer c ON ST_Contains(ST_GeometryFromText(c.comment), ST_GeometryFromText(o.comment))";

    private PlanTester planTester;

    @BeforeAll
    void setUp()
    {
        Session session = testSessionBuilder()
                .setCatalog("tpch")
                .setSchema("sf1")
                .setSystemProperty(V2_OPTIMIZER_ENABLED, "true")
                .build();
        planTester = PlanTester.create(session, 8);
        planTester.installPlugin(new GeoPlugin());
        planTester.createCatalog("tpch", new TpchConnectorFactory(1), ImmutableMap.of());
        planTester.createCatalog("memory", new MemoryConnectorFactory(), ImmutableMap.of());
        String kdbTree = KdbTreeUtils.toJson(new KdbTree(newLeaf(new Rectangle(0, 0, 10, 10), 0))).toStringUtf8();
        planTester.executeStatement("CREATE TABLE memory.default.kdb_tree AS SELECT '%s' AS v".formatted(kdbTree));
    }

    @AfterAll
    void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    void testReplicatedJoin()
    {
        // The setting is about joins on equal keys. A spatial join without partitions can only copy its build side to every task.
        for (JoinDistributionType distributionType : JoinDistributionType.values()) {
            Session session = Session.builder(planTester.getDefaultSession())
                    .setSystemProperty(JOIN_DISTRIBUTION_TYPE, distributionType.name())
                    .build();
            assertReplicated(spatialJoin(session, INNER_JOIN), SpatialJoinNode.Type.INNER);
            assertReplicated(spatialJoin(session, INNER_JOIN.replace("JOIN", "LEFT JOIN")), SpatialJoinNode.Type.LEFT);
        }

        // The statistics show that copying the regions is cheaper than gathering the customers on one task
        String smallBuildSide = "SELECT c.comment, r.name FROM customer c JOIN region r ON ST_Contains(ST_GeometryFromText(c.comment), ST_GeometryFromText(r.comment))";
        assertReplicated(spatialJoin(planTester.getDefaultSession(), smallBuildSide), SpatialJoinNode.Type.INNER);
    }

    private static void assertReplicated(SpatialJoinNode join, SpatialJoinNode.Type type)
    {
        assertThat(join.getType()).isEqualTo(type);
        assertThat(remoteExchanges(join.getLeft())).isEmpty();
        assertThat(remoteExchanges(join.getRight())).singleElement().returns(REPLICATE, ExchangeNode::getType);
    }

    @Test
    void testPartitionedJoin()
    {
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(SPATIAL_PARTITIONING_TABLE_NAME, "memory.default.kdb_tree")
                .build();
        SpatialJoinNode join = spatialJoin(session, INNER_JOIN);
        assertPartitioned(join.getLeft(), join.getLeftPartitionSymbol());
        assertPartitioned(join.getRight(), join.getRightPartitionSymbol());

        // The rows of a customer are in several partitions, so an aggregation needs another exchange
        assertThat(remoteExchanges(plan(session, "SELECT custkey, count(*) FROM (" + INNER_JOIN + ") GROUP BY custkey"))).hasSize(3);

        // All partitions could be too large for the memory of one task, even if the result has to be on one
        join = spatialJoin(session, "SELECT count(*), count(DISTINCT n.comment) FROM nation n JOIN region r ON ST_Contains(ST_GeometryFromText(n.comment), ST_GeometryFromText(r.comment))");
        assertPartitioned(join.getLeft(), join.getLeftPartitionSymbol());
        assertPartitioned(join.getRight(), join.getRightPartitionSymbol());
    }

    private static void assertPartitioned(PlanNode input, Optional<Symbol> partition)
    {
        assertThat(remoteExchanges(input)).singleElement().satisfies(exchange -> {
            assertThat(exchange.getType()).isEqualTo(REPARTITION);
            assertThat(exchange.getPartitioningScheme().getPartitioning().getArguments())
                    .extracting(ArgumentBinding::getColumn)
                    .isEqualTo(ImmutableList.of(partition.orElseThrow()));
        });
    }

    private SpatialJoinNode spatialJoin(Session session, String query)
    {
        return (SpatialJoinNode) searchFrom(plan(session, query)).whereIsInstanceOfAny(SpatialJoinNode.class).findOnlyElement();
    }

    private PlanNode plan(Session session, String query)
    {
        return planTester.inTransaction(session, transactionSession -> planTester.createPlan(
                        transactionSession,
                        query,
                        planTester.getPlanOptimizersFactory(false).getPlanOptimizers(transactionSession),
                        OPTIMIZED_AND_VALIDATED,
                        WarningCollector.NOOP,
                        createPlanOptimizersStatsCollector())
                .getRoot());
    }

    private static List<ExchangeNode> remoteExchanges(PlanNode plan)
    {
        return searchFrom(plan).whereIsInstanceOfAny(ExchangeNode.class).findAll().stream()
                .map(ExchangeNode.class::cast)
                .filter(exchange -> exchange.getScope() == REMOTE)
                .collect(toImmutableList());
    }
}
