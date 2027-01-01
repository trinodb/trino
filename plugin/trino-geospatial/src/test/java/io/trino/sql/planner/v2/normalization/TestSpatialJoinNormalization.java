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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.ScalarStatsCalculator;
import io.trino.plugin.geospatial.GeoPlugin;
import io.trino.plugin.memory.MemoryConnectorFactory;
import io.trino.sql.planner.OptimizerTuning;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.PlanOptimizer;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.sql.planner.LogicalPlanner.Stage.CREATED;
import static io.trino.sql.planner.SymbolsExtractor.extractOutputSymbols;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

/**
 * Checks the spatial joins that the normalizer makes. Their functions are not available to its other tests.
 */
@TestInstance(PER_CLASS)
class TestSpatialJoinNormalization
{
    private PlanTester planTester;
    private PlanNormalizer normalizer;

    @BeforeAll
    void setUp()
    {
        planTester = PlanTester.create(testSessionBuilder()
                .setCatalog("memory")
                .setSchema("default")
                .build());
        planTester.installPlugin(new GeoPlugin());
        planTester.createCatalog("memory", new MemoryConnectorFactory(), ImmutableMap.of());
        normalizer = new PlanNormalizer(
                planTester.getPlannerContext(),
                planTester.getStatsCalculator(),
                new ScalarStatsCalculator(planTester.getPlannerContext()),
                planTester.getTaskCountEstimator(),
                planTester.getNodePartitioningManager(),
                planTester.getSplitManager(),
                planTester.getPageSourceManager(),
                _ -> false,
                _ -> false,
                OptimizerTuning.DEFAULT.topNMinDeferredSizePerRow());
        planTester.executeStatement("CREATE TABLE points (lng, lat, name) AS (VALUES (2.1e0, 2.1e0, 'x'))");
        planTester.executeStatement("CREATE TABLE polygons (wkt, name) AS (VALUES ('POLYGON ((30 10, 40 40, 20 40, 10 20, 30 10))', 'a'))");
    }

    @AfterAll
    void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    void testSpatialJoin()
    {
        assertThat(spatialJoin("SELECT b.name, a.name FROM points a, polygons b WHERE ST_Contains(ST_GeometryFromText(wkt), ST_Point(lng, lat))").getType())
                .isEqualTo(SpatialJoinNode.Type.INNER);
        assertThat(spatialJoin("SELECT b.name, a.name FROM points a LEFT JOIN polygons b ON ST_Contains(ST_GeometryFromText(wkt), ST_Point(lng, lat))").getType())
                .isEqualTo(SpatialJoinNode.Type.LEFT);
        assertThat(spatialJoin("SELECT b.name, a.name FROM points a, points b WHERE ST_Distance(ST_Point(a.lng, a.lat), ST_Point(b.lng, b.lat)) <= 3.1").getType())
                .isEqualTo(SpatialJoinNode.Type.INNER);
    }

    private SpatialJoinNode spatialJoin(String sql)
    {
        PlanNode plan = planTester.inTransaction(session -> {
            PlanNode initialPlan = planTester.createPlan(session, sql, ImmutableList.of(), CREATED, NOOP, createPlanOptimizersStatsCollector()).getRoot();
            return normalizer.optimize(initialPlan, new PlanOptimizer.Context(
                    session,
                    new SymbolAllocator(extractOutputSymbols(initialPlan)),
                    // The nodes of the initial plan have lower ids
                    new PlanNodeIdAllocator(1000),
                    NOOP,
                    createPlanOptimizersStatsCollector(),
                    new CachingTableStatsProvider(planTester.getPlannerContext().getMetadata(), session, () -> false),
                    RuntimeInfoProvider.noImplementation()));
        });
        return (SpatialJoinNode) searchFrom(plan).whereIsInstanceOfAny(SpatialJoinNode.class).findOnlyElement();
    }
}
