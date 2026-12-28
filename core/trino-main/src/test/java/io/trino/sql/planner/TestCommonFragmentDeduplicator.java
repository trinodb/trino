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
package io.trino.sql.planner;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.SqlAggregationFunction;
import io.trino.plugin.tpch.TpchConnectorFactory;
import io.trino.spi.function.AggregationFunctionMetadata;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.Signature;
import io.trino.spi.type.FunctionType;
import io.trino.sql.DynamicFilters.Descriptor;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;

import java.util.List;
import java.util.Set;
import java.util.function.Predicate;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.DEFAULT_FILTER_FACTOR_ENABLED;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.RETRY_POLICY;
import static io.trino.SystemSessionProperties.SHARE_COMMON_FRAGMENTS;
import static io.trino.SystemSessionProperties.USE_TABLE_SCAN_NODE_PARTITIONING;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.DynamicFilters.extractDynamicFilters;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.TestInstance.Lifecycle.PER_CLASS;

@TestInstance(PER_CLASS)
public class TestCommonFragmentDeduplicator
{
    @Language("SQL")
    private static final String SELF_JOIN =
            """
            WITH t AS (SELECT orderkey % 5000 k, sum(quantity) quantity FROM lineitem GROUP BY orderkey % 5000)
            SELECT a.k, a.quantity, b.quantity
            FROM t a JOIN t b ON a.k = b.k + 1
            """;

    private PlanTester planTester;

    @BeforeAll
    public void setUp()
    {
        Session session = testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema(TINY_SCHEMA_NAME)
                .setSystemProperty(JOIN_DISTRIBUTION_TYPE, "PARTITIONED")
                .build();
        planTester = PlanTester.create(session);
        planTester.createCatalog(TEST_CATALOG_NAME, new TpchConnectorFactory(), ImmutableMap.of());
        planTester.addFunctions(new InternalFunctionBundle(
                planningAggregation(FunctionMetadata.aggregateBuilder("volatile_agg")
                        .signature(Signature.builder().argumentType(BIGINT).returnType(BIGINT).build())
                        .description("")
                        .nondeterministic()
                        .build()),
                planningAggregation(FunctionMetadata.aggregateBuilder("lambda_agg")
                        .signature(Signature.builder().argumentType(BIGINT).argumentType(new FunctionType(ImmutableList.of(), BIGINT)).returnType(BIGINT).build())
                        .description("")
                        .build())));
    }

    private static SqlAggregationFunction planningAggregation(FunctionMetadata functionMetadata)
    {
        return new SqlAggregationFunction(functionMetadata, AggregationFunctionMetadata.builder().intermediateType(BIGINT).build()) {};
    }

    @AfterAll
    public void tearDown()
    {
        planTester.close();
        planTester = null;
    }

    @Test
    public void testSharedWithoutRetries()
    {
        assertThat(fragmentCount("NONE", true)).isLessThan(fragmentCount("NONE", false));
    }

    @Test
    public void testRepeatedExternalDynamicFilter()
    {
        @Language("SQL") String sql =
                """
                WITH t AS (SELECT linenumber, partkey, suppkey, sum(quantity) total FROM lineitem GROUP BY linenumber, partkey, suppkey)
                SELECT sum(u.total)
                FROM (
                    SELECT linenumber, partkey, suppkey, total FROM t
                    UNION ALL
                    SELECT linenumber, partkey, suppkey, total + 1 FROM t
                    UNION ALL
                    SELECT linenumber, partkey, suppkey + 1, total FROM t
                ) u JOIN customer b ON u.linenumber = b.nationkey AND b.custkey BETWEEN u.partkey AND u.suppkey
                """;
        // Both BETWEEN bounds use the dynamic filter on b.custkey. Only the first two scans can consume both bounds.
        Set<ComparisonOperator> bothBounds = ImmutableSet.of(LESS_THAN_OR_EQUAL, GREATER_THAN_OR_EQUAL);
        Set<ComparisonOperator> lowerBound = ImmutableSet.of(LESS_THAN_OR_EQUAL);
        assertThat(scanBounds(sql, false)).containsExactlyInAnyOrder(bothBounds, bothBounds, lowerBound);
        assertThat(scanBounds(sql, true)).containsExactlyInAnyOrder(bothBounds, lowerBound);
    }

    @Test
    public void testNotSharedWithRetries()
    {
        // the fault-tolerant scheduler does not support fragments that have several consumers
        assertThat(fragmentCount("TASK", true)).isEqualTo(fragmentCount("TASK", false));
        assertThat(fragmentCount("QUERY", true)).isEqualTo(fragmentCount("QUERY", false));
    }

    @Test
    public void testNonDeterministicAggregationArgument()
    {
        assertNotShared(
                """
                WITH t AS (SELECT lambda_agg(orderkey, () -> random(BIGINT '2')) v FROM orders GROUP BY custkey)
                SELECT a.v FROM t a JOIN t b ON a.v = b.v
                """,
                AggregationNode.class);
    }

    @Test
    public void testNonDeterministicAggregateFunction()
    {
        assertNotShared(
                """
                WITH t AS (SELECT volatile_agg(orderkey) v FROM orders GROUP BY custkey)
                SELECT a.v FROM t a JOIN t b ON a.v = b.v
                """,
                AggregationNode.class);
    }

    @Test
    public void testNonDeterministicWindowFunction()
    {
        // The limit gives the fragment containing the window a known output size so it is eligible for sharing.
        assertNotShared(
                """
                WITH t AS (SELECT volatile_agg(orderkey) OVER (PARTITION BY custkey) AS v FROM orders LIMIT 10)
                SELECT a.v FROM t a JOIN t b ON a.v = b.v
                """,
                WindowNode.class);
    }

    @Test
    public void testNonDeterministicProjection()
    {
        // the partial aggregations below the projections can be shared, the projections themselves are not
        @Language("SQL") String sql =
                """
                WITH t AS (SELECT orderkey % 5000 k, sum(quantity) * random() r FROM lineitem GROUP BY orderkey % 5000)
                SELECT count(*) FROM t a JOIN t b ON a.k = b.k + 1 WHERE a.r < b.r
                """;
        assertThat(nodeCount(sql, false, TestCommonFragmentDeduplicator::isNonDeterministicProjection)).isEqualTo(2);
        assertThat(nodeCount(sql, true, TestCommonFragmentDeduplicator::isNonDeterministicProjection)).isEqualTo(2);
    }

    private static boolean isNonDeterministicProjection(PlanNode node)
    {
        return node instanceof ProjectNode project &&
                !project.getAssignments().expressions().stream().allMatch(DeterminismEvaluator::isDeterministic);
    }

    @Test
    public void testZeroColumnBuildWithUnknownRowCount()
    {
        @Language("SQL") String sql =
                """
                WITH t AS (SELECT * FROM orders WHERE regexp_like(comment, 'special.*requests'))
                SELECT count(*) FROM nation CROSS JOIN t a CROSS JOIN t b
                """;
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(DEFAULT_FILTER_FACTOR_ENABLED, "false")
                .build();
        assertThat(fragments(session, true, sql)).hasSameSizeAs(fragments(session, false, sql));

        Session estimated = Session.builder(session).setSystemProperty(DEFAULT_FILTER_FACTOR_ENABLED, "true").build();
        assertThat(fragments(estimated, true, sql)).hasSizeLessThan(fragments(estimated, false, sql).size());
    }

    private void assertNotShared(@Language("SQL") String sql, Class<? extends PlanNode> nodeType)
    {
        int original = nodeCount(sql, false, nodeType::isInstance);
        assertThat(original).isGreaterThanOrEqualTo(2);
        assertThat(nodeCount(sql, true, nodeType::isInstance)).isEqualTo(original);
    }

    private int nodeCount(@Language("SQL") String sql, boolean share, Predicate<PlanNode> predicate)
    {
        return fragments(sql, "NONE", share).stream()
                .mapToInt(fragment -> searchFrom(fragment.getRoot()).where(predicate).count())
                .sum();
    }

    private List<Set<ComparisonOperator>> scanBounds(@Language("SQL") String sql, boolean share)
    {
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(JOIN_REORDERING_STRATEGY, "NONE")
                .setSystemProperty(USE_TABLE_SCAN_NODE_PARTITIONING, "false")
                .build();
        return fragments(session, share, sql).stream()
                .flatMap(fragment -> searchFrom(fragment.getRoot()).whereIsInstanceOfAny(FilterNode.class).findAll().stream())
                .map(FilterNode.class::cast)
                .map(filter -> extractDynamicFilters(filter.getPredicate()).dynamicConjuncts().stream()
                        .map(Descriptor::getOperator)
                        .filter(operator -> operator != EQUAL)
                        .collect(toImmutableSet()))
                .collect(toImmutableList());
    }

    private int fragmentCount(String retryPolicy, boolean share)
    {
        return fragments(SELF_JOIN, retryPolicy, share).size();
    }

    private List<PlanFragment> fragments(@Language("SQL") String sql, String retryPolicy, boolean share)
    {
        Session session = Session.builder(planTester.getDefaultSession())
                .setSystemProperty(RETRY_POLICY, retryPolicy)
                .build();
        return fragments(session, share, sql);
    }

    private List<PlanFragment> fragments(Session session, boolean share, @Language("SQL") String sql)
    {
        Session testSession = Session.builder(session).setSystemProperty(SHARE_COMMON_FRAGMENTS, Boolean.toString(share)).build();
        return planTester.inTransaction(testSession, transactionSession -> {
            Plan plan = planTester.createPlan(transactionSession, sql, planTester.getPlanOptimizers(false), OPTIMIZED_AND_VALIDATED, NOOP, createPlanOptimizersStatsCollector());
            return planTester.createSubPlans(transactionSession, plan, false).getAllFragments();
        });
    }
}
