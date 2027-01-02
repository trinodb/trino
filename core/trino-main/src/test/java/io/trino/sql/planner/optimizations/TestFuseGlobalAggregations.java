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

import com.google.common.collect.ConcurrentHashMultiset;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Multiset;
import io.trino.Session;
import io.trino.connector.MockConnectorColumnHandle;
import io.trino.connector.MockConnectorFactory;
import io.trino.connector.MockConnectorTableHandle;
import io.trino.metadata.InternalFunctionBundle;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.operator.aggregation.state.LongState;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.connector.AggregateFunction;
import io.trino.spi.connector.AggregationApplicationResult;
import io.trino.spi.connector.Assignment;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.connector.ConnectorSession;
import io.trino.spi.connector.ConnectorTableHandle;
import io.trino.spi.connector.Constraint;
import io.trino.spi.connector.ConstraintApplicationResult;
import io.trino.spi.connector.ProjectionApplicationResult;
import io.trino.spi.connector.SchemaTableName;
import io.trino.spi.expression.ConnectorExpression;
import io.trino.spi.expression.Variable;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.predicate.TupleDomain;
import io.trino.spi.statistics.ColumnStatistics;
import io.trino.spi.statistics.DoubleRange;
import io.trino.spi.statistics.Estimate;
import io.trino.spi.statistics.TableStatistics;
import io.trino.spi.type.StandardTypes;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.testing.PlanTester;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.DISTINCT_AGGREGATIONS_STRATEGY;
import static io.trino.SystemSessionProperties.FUSE_GLOBAL_AGGREGATIONS_ENABLED;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.execution.warnings.WarningCollector.NOOP;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.RowType.field;
import static io.trino.spi.type.RowType.rowType;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.ifExpression;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregationFunction;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.globalAggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static io.trino.testing.TestingSession.testSessionBuilder;
import static java.util.stream.Collectors.joining;
import static org.assertj.core.api.Assertions.assertThat;

public class TestFuseGlobalAggregations
        extends BasePlanTest
{
    private static final String TABLE_WITHOUT_STATISTICS = "table_without_statistics";
    // keeps the columns of the first projection in the table handle, and never adds a column again
    private static final String TABLE_WITHOUT_WIDENING = "table_without_widening";
    // keeps the columns in the table handle, and returns them in another order when they are requested again
    private static final String TABLE_WITH_CHANGED_PROJECTION = "table_with_changed_projection";
    // enforces the filters, so it computes the aggregations of the filtered rows
    private static final String TABLE_WITH_AGGREGATION_PUSHDOWN = "table_with_aggregation_pushdown";
    // computes the global aggregations of all the rows, but does not enforce the filters
    private static final String TABLE_WITH_UNFILTERED_AGGREGATION_PUSHDOWN = "table_with_unfiltered_aggregation_pushdown";
    // partitioned by month
    private static final String PARTITIONED_TABLE = "partitioned_table";
    private static final String LARGE_TABLE = "large_table";
    private static final String TABLE_WITH_COUNTED_CALLS = "table_with_counted_calls";

    private static final List<MockConnectorColumnHandle> COLUMNS = ImmutableList.of(
            new MockConnectorColumnHandle("k", BIGINT),
            new MockConnectorColumnHandle("v", BIGINT),
            new MockConnectorColumnHandle("month", BIGINT),
            new MockConnectorColumnHandle("region", VARCHAR),
            new MockConnectorColumnHandle("r", rowType(field("x", BIGINT), field("y", BIGINT))));

    private static final ResolvedFunction DIVIDE = new TestingFunctionResolution().resolveOperator(OperatorType.DIVIDE, ImmutableList.of(BIGINT, BIGINT));

    private final Multiset<ConnectorTableHandle> countPushdowns = ConcurrentHashMultiset.create();
    private final Multiset<String> statisticsReads = ConcurrentHashMultiset.create();

    @Override
    protected PlanTester createPlanTester()
    {
        PlanTester planTester = PlanTester.create(testSessionBuilder()
                .setCatalog(TEST_CATALOG_NAME)
                .setSchema("schema")
                .setSystemProperty(FUSE_GLOBAL_AGGREGATIONS_ENABLED, "true")
                .build());
        planTester.addFunctions(InternalFunctionBundle.builder()
                .aggregates(NonDecomposableCount.class)
                .build());
        planTester.createCatalog(
                TEST_CATALOG_NAME,
                MockConnectorFactory.builder()
                        .withGetColumnHandles(_ -> COLUMNS)
                        .withGetTableStatistics(this::getTableStatistics)
                        .withGetPartitionColumns(table -> table.getTableName().equals(PARTITIONED_TABLE) ? ImmutableSet.of(new MockConnectorColumnHandle("month", BIGINT)) : ImmutableSet.of())
                        .withApplyProjection(this::applyProjection)
                        .withApplyFilter(this::applyFilter)
                        .withApplyAggregation(this::applyAggregation)
                        .build(),
                ImmutableMap.of());
        return planTester;
    }

    @Test
    public void testFuse()
    {
        Reference key = new Reference(BIGINT, "k");
        Reference value = new Reference(BIGINT, "v");
        Expression firstCondition = comparison(LESS_THAN, key, new Constant(BIGINT, 10L));
        Expression thirdCondition = comparison(EQUAL, key, new Constant(BIGINT, 50L));
        Reference thirdConditionSymbol = new Reference(BOOLEAN, "third_condition");
        assertPlan(
                """
                SELECT *
                FROM (VALUES 1, 2) o (x)
                CROSS JOIN (SELECT sum(v) FROM test_table WHERE k < 10)
                CROSS JOIN (SELECT count(k) > 5 FROM test_table WHERE k < 10)
                CROSS JOIN (SELECT sum(100 / v) FILTER (WHERE v > 3), count(v) FROM test_table WHERE k = 50)
                """,
                anyTree(join(INNER, join -> join
                        .right(node(ValuesNode.class))
                        .left(anyTree(aggregation(
                                globalAggregation(),
                                ImmutableMap.of(
                                        Optional.of("first"), aggregationFunction("sum", ImmutableList.of("v")),
                                        Optional.of("second"), aggregationFunction("count", ImmutableList.of("k")),
                                        Optional.of("third"), aggregationFunction("sum", ImmutableList.of("guarded_value")),
                                        Optional.of("fourth"), aggregationFunction("count", ImmutableList.of("v"))),
                                ImmutableList.of(),
                                ImmutableList.of("first_condition", "third_mask", "third_condition"),
                                Optional.empty(),
                                PARTIAL,
                                project(
                                        ImmutableMap.of(
                                                "first_condition", expression(firstCondition),
                                                "guarded_value", expression(ifExpression(
                                                        thirdConditionSymbol,
                                                        new Call(DIVIDE, ImmutableList.of(new Constant(BIGINT, 100L), value)))),
                                                "third_mask", expression(new Logical(AND, ImmutableList.of(
                                                        thirdConditionSymbol,
                                                        comparison(GREATER_THAN, value, new Constant(BIGINT, 3L)))))),
                                        project(
                                                ImmutableMap.of("third_condition", expression(thirdCondition)),
                                                filter(
                                                        new Logical(OR, ImmutableList.of(firstCondition, thirdCondition)),
                                                        tableScan("test_table", ImmutableMap.of("k", "k", "v", "v")))))))))));
    }

    @Test
    public void testFusedBranches()
    {
        // each table separately
        assertScans(
                2,
                "SELECT sum(k) FROM test_table WHERE k < 10",
                "SELECT sum(k) FROM other_table WHERE k < 10",
                "SELECT sum(k) FROM test_table WHERE k = 50",
                "SELECT sum(k) FROM other_table WHERE k = 50");

        // in a subquery that is an input of another cross join
        assertScans(
                1,
                "SELECT 1",
                """
                SELECT count(DISTINCT a + b)
                FROM (SELECT sum(k) FROM test_table WHERE k < 10) s (a)
                CROSS JOIN (SELECT sum(k) FROM test_table WHERE k = 50) t (b)
                CROSS JOIN (VALUES 1, 2)
                """);

        // a condition of all the branches does not prevent pruning on another column
        assertScans(
                1,
                "SELECT max(k) FROM test_table WHERE region = 'x' AND month = 1",
                "SELECT max(k) FROM test_table WHERE region = 'x' AND month = 2");

        // equal filters read the same rows
        assertScans(
                1,
                "SELECT sum(v) FROM table_without_statistics WHERE substr(region, 1, 1) = 'a'",
                "SELECT sum(k) FROM table_without_statistics WHERE substr(region, 1, 1) = 'a'");
        assertScans(
                1,
                "SELECT max(r.x) FROM test_table WHERE k < 10",
                "SELECT max(r.y) FROM test_table WHERE k < 10");

        // filters that the connector may use, but not to skip more data
        assertScans(
                1,
                "SELECT max(region) FROM test_table WHERE region LIKE '%a%'",
                "SELECT max(region) FROM test_table WHERE region LIKE '%b%'");

        // one branch reads the rows and the columns of all the branches
        assertScans(
                1,
                "SELECT max(k) FROM table_without_statistics WHERE k < 10",
                "SELECT count(k) + count(region) FROM table_without_statistics");
    }

    @Test
    public void testSeparateBranches()
    {
        assertNotFused(
                "SELECT sum(k) FROM test_table WHERE random() < 0.5",
                "SELECT sum(k) FROM test_table WHERE random() < 0.5");

        // the other branch would lose partial aggregation
        assertNotFused(
                "SELECT array_agg(k ORDER BY k) FROM test_table WHERE k < 10",
                "SELECT max(k) FROM test_table WHERE k < 10");
        assertNotFused(
                "SELECT non_decomposable_count(k) FROM test_table WHERE k < 10",
                "SELECT max(k) FROM test_table WHERE k < 10");

        // the connector cannot use the combined filter
        assertNotFused(
                "SELECT max(v) FROM test_table WHERE k < 10",
                "SELECT max(k) FROM test_table WHERE v < 10");
        assertNotFused(
                "SELECT max(k) FROM test_table WHERE substr(region, 1, 1) = 'a' AND k < 10",
                "SELECT max(k) FROM test_table WHERE substr(region, 1, 1) = 'b' AND k BETWEEN 20 AND 30");
        assertNotFused(
                "SELECT max(k) FROM test_table WHERE r.x = 1",
                "SELECT max(k) FROM test_table WHERE r.y = 1");

        // a column would be read for the rows of a branch that does not use it
        assertNotFused(
                "SELECT max(region) FROM test_table WHERE k <= 95",
                "SELECT max(k) FROM test_table");
        assertNotFused(
                "SELECT max(k) FROM test_table WHERE month = 1 OR v = 1",
                "SELECT max(k) FROM test_table WHERE month = 2");
        assertNotFused(
                "SELECT max(r.x) FROM test_table WHERE k < 10",
                "SELECT max(r.y) FROM test_table WHERE k BETWEEN 20 AND 30");

        // the connector may read the rows between the ranges
        assertNotFused(
                "SELECT max(k) FROM table_without_statistics WHERE k < 10",
                "SELECT max(k) FROM table_without_statistics WHERE k BETWEEN 20 AND 30");

        // the connector cannot read the columns of both branches with one handle
        assertNotFused(
                "SELECT sum(k) FROM table_without_widening",
                "SELECT sum(v) FROM table_without_widening");
        assertNotFused(
                "SELECT sum(k) FROM table_with_changed_projection",
                "SELECT sum(v) FROM table_with_changed_projection");

        // the connector computes the aggregations
        assertNotFused(
                "SELECT sum(k) FROM table_with_aggregation_pushdown WHERE k < 10",
                "SELECT sum(k) FROM table_with_aggregation_pushdown WHERE k = 50");
        // the connector computes the aggregations only without a filter
        assertScans(
                1,
                "SELECT sum(k) FROM table_with_unfiltered_aggregation_pushdown WHERE k < 10",
                "SELECT sum(k) FROM table_with_unfiltered_aggregation_pushdown WHERE k = 50");
        assertNotFused(
                "SELECT sum(k) FROM table_with_unfiltered_aggregation_pushdown WHERE k < 10",
                "SELECT sum(k) FROM table_with_unfiltered_aggregation_pushdown");
    }

    @Test
    public void testFuseJoins()
    {
        Reference firstCondition = new Reference(BOOLEAN, "first_condition");
        Reference value = new Reference(BIGINT, "v");
        Reference dimensionValue = new Reference(BIGINT, "dimension_v");
        Reference dimensionMonth = new Reference(BIGINT, "dimension_month");
        assertPlan(
                """
                SELECT *
                FROM (
                    SELECT sum(f.v), count(*) FILTER (WHERE f.v > 3)
                    FROM test_table f
                    JOIN test_table s ON f.region = s.region
                    JOIN other_table d ON f.k = d.k
                    WHERE s.v = 5 AND d.month = 1 AND d.v >= 30)
                CROSS JOIN (
                    SELECT max(f.v)
                    FROM test_table f
                    JOIN test_table s ON f.region = s.region
                    JOIN other_table d ON f.k = d.k
                    WHERE s.v = 5 AND d.month = 2 AND d.v < 30)
                """,
                anyTree(aggregation(
                        globalAggregation(),
                        ImmutableMap.of(
                                Optional.of("first"), aggregationFunction("sum", ImmutableList.of("v")),
                                Optional.of("second"), aggregationFunction("count", ImmutableList.of()),
                                Optional.of("third"), aggregationFunction("max", ImmutableList.of("v"))),
                        ImmutableList.of(),
                        ImmutableList.of("first_condition", "second_mask", "second_condition"),
                        Optional.empty(),
                        PARTIAL,
                        project(
                                ImmutableMap.of("second_mask", expression(new Logical(AND, ImmutableList.of(
                                        firstCondition,
                                        comparison(GREATER_THAN, value, new Constant(BIGINT, 3L)))))),
                                join(INNER, join -> join
                                        .equiCriteria("k", "dimension_k")
                                        .left(join(INNER, shared -> shared
                                                .equiCriteria("region", "shared_region")
                                                .left(anyTree(tableScan("test_table", ImmutableMap.of("k", "k", "v", "v", "region", "region"))))
                                                .right(anyTree(filter(
                                                        comparison(EQUAL, new Reference(BIGINT, "shared_v"), new Constant(BIGINT, 5L)),
                                                        tableScan("test_table", ImmutableMap.of("shared_region", "region", "shared_v", "v")))))))
                                        .right(anyTree(project(
                                                ImmutableMap.of(
                                                        "first_condition", expression(new Logical(AND, ImmutableList.of(
                                                                comparison(EQUAL, dimensionMonth, new Constant(BIGINT, 1L)),
                                                                comparison(GREATER_THAN_OR_EQUAL, dimensionValue, new Constant(BIGINT, 30L))))),
                                                        "second_condition", expression(new Logical(AND, ImmutableList.of(
                                                                comparison(EQUAL, dimensionMonth, new Constant(BIGINT, 2L)),
                                                                comparison(LESS_THAN, dimensionValue, new Constant(BIGINT, 30L)))))),
                                                node(
                                                        FilterNode.class,
                                                        tableScan("other_table", ImmutableMap.of("dimension_k", "k", "dimension_v", "v", "dimension_month", "month")))))))))));

        // equal filters read the same rows
        assertPlan(
                """
                SELECT
                    (SELECT sum(f.v) FROM table_without_statistics f JOIN table_without_statistics d ON f.k = d.k WHERE d.v = 1 AND f.month = 1),
                    (SELECT max(f.v) FROM table_without_statistics f JOIN table_without_statistics d ON f.k = d.k WHERE d.v = 1 AND f.month = 1)
                """,
                anyTree(aggregation(
                        globalAggregation(),
                        ImmutableMap.of(
                                Optional.of("first"), aggregationFunction("sum", ImmutableList.of("v")),
                                Optional.of("second"), aggregationFunction("max", ImmutableList.of("v"))),
                        ImmutableList.of(),
                        ImmutableList.of(),
                        Optional.empty(),
                        PARTIAL,
                        join(INNER, join -> join
                                .equiCriteria("k", "dimension_k")
                                .left(anyTree(tableScan(TABLE_WITHOUT_STATISTICS, ImmutableMap.of("k", "k", "v", "v"))))
                                .right(anyTree(tableScan(TABLE_WITHOUT_STATISTICS, ImmutableMap.of("dimension_k", "k"))))))));
    }

    @Test
    public void testFusedJoins()
    {
        // one branch reads all the rows, so the dynamic filter for the partition column does not become wider
        assertScans(
                2,
                "SELECT count(*) + max(d.month) FROM partitioned_table f JOIN large_table d ON f.month = d.k",
                "SELECT count(*) FROM partitioned_table f JOIN large_table d ON f.month = d.k WHERE d.month = 1");

        // the combined dynamic filter for the partition column stays a list of values
        assertScans(
                2,
                "SELECT count(*) FROM partitioned_table f JOIN test_table d ON f.month = d.k WHERE d.month = 1",
                "SELECT count(*) FROM partitioned_table f JOIN test_table d ON f.month = d.k WHERE d.month = 2");

        // the dynamic filter for the partition column is the same in both branches
        assertScans(
                3,
                "SELECT count(*) FROM partitioned_table f JOIN large_table s ON f.month = s.k JOIN test_table d ON f.v = d.v WHERE d.month = 1",
                "SELECT count(*) FROM partitioned_table f JOIN large_table s ON f.month = s.k JOIN test_table d ON f.v = d.v WHERE d.month = 2");
    }

    @Test
    public void testSeparateJoins()
    {
        // the joins are different
        assertJoinsNotFused(
                "SELECT count(*) FROM test_table f JOIN test_table d ON f.k = d.k WHERE d.month = 1",
                "SELECT count(*) FROM test_table f JOIN test_table d ON f.v = d.k WHERE d.month = 1");
        assertJoinsNotFused(
                "SELECT count(*) FROM test_table f JOIN test_table d ON f.k = d.k WHERE d.month = 1",
                "SELECT count(*) FROM test_table f JOIN other_table d ON f.k = d.k WHERE d.month = 1");

        // more than one table has different filters
        assertJoinsNotFused(
                "SELECT count(*) FROM test_table f JOIN other_table d ON f.k = d.k WHERE f.month = 1 AND d.month = 1",
                "SELECT count(*) FROM test_table f JOIN other_table d ON f.k = d.k WHERE f.month = 2 AND d.month = 2");

        // only inner joins with equalities are supported
        assertJoinsNotFused(
                "SELECT count(d.k) FROM test_table f LEFT JOIN other_table d ON f.k = d.k WHERE f.month = 1",
                "SELECT count(d.k) FROM test_table f LEFT JOIN other_table d ON f.k = d.k WHERE f.month = 2");
        assertJoinsNotFused(
                "SELECT count(*) FROM test_table f JOIN other_table d ON f.k = d.k AND f.v < d.v WHERE d.month = 1",
                "SELECT count(*) FROM test_table f JOIN other_table d ON f.k = d.k AND f.v < d.v WHERE d.month = 2");

        // a column would be read for the rows of a branch that does not use it
        assertJoinsNotFused(
                "SELECT sum(f.v) FROM test_table f JOIN other_table d ON f.k = d.k WHERE d.month = 1",
                "SELECT count(*) FROM test_table f JOIN other_table d ON f.k = d.k WHERE d.month = 2");

        // the table with different filters could be read in full, which is or may be more than the saved scans of the other tables
        assertScans(
                4,
                "SELECT count(*) FROM test_table f JOIN other_table d ON f.k = d.k WHERE f.v < 50 AND d.month = 1 AND d.v < 10",
                "SELECT count(f.k) FROM test_table f JOIN other_table d ON f.k = d.k WHERE f.v < 50 AND d.month = 1 AND d.v < 10",
                "SELECT count(*) FROM test_table f JOIN other_table d ON f.k = d.k WHERE f.v < 50 AND d.month = 2 AND d.v > 10",
                "SELECT count(f.k) FROM test_table f JOIN other_table d ON f.k = d.k WHERE f.v < 50 AND d.month = 2 AND d.v > 10");
        assertScans(
                6,
                "SELECT count(*) FROM partitioned_table f JOIN other_table s ON f.month = s.k JOIN test_table d ON f.k = d.k WHERE s.v = 1 AND d.month = 1 AND d.v < 10",
                "SELECT count(*) FROM partitioned_table f JOIN other_table s ON f.month = s.k JOIN test_table d ON f.k = d.k WHERE s.v = 1 AND d.month = 2 AND d.v > 10");
        assertJoinsNotFused(
                "SELECT count(*) FROM table_without_statistics f JOIN test_table d ON f.k = d.k WHERE d.month = 1 AND d.v < 10",
                "SELECT count(*) FROM table_without_statistics f JOIN test_table d ON f.k = d.k WHERE d.month = 2 AND d.v > 10");

        // the scan of the partitioned table is not counted as saved, because its partitions are skipped depending on the different filters
        assertJoinsNotFused(
                "SELECT count(*) FROM partitioned_table f JOIN test_table d ON f.month = d.k WHERE d.month < 50 AND d.v < 50",
                "SELECT count(*) FROM partitioned_table f JOIN test_table d ON f.month = d.k WHERE d.month > 50 AND d.v > 50");

        // the combined dynamic filter for the partition column can become a range
        assertJoinsNotFused(
                "SELECT count(*) FROM large_table d JOIN partitioned_table f ON f.month = d.k WHERE d.month = 1",
                "SELECT count(*) FROM large_table d JOIN partitioned_table f ON f.month = d.k WHERE d.month = 2");
        assertJoinsNotFused(
                "SELECT count(*) FROM partitioned_table f JOIN large_table d ON f.month = d.k WHERE d.region LIKE '%a%'",
                "SELECT count(*) FROM partitioned_table f JOIN large_table d ON f.month = d.k WHERE d.region LIKE '%b%'");
        assertScans(
                6,
                "SELECT count(*) FROM partitioned_table f JOIN test_table s ON f.month = s.k JOIN test_table d ON s.v = d.v WHERE d.month = 1",
                "SELECT count(*) FROM partitioned_table f JOIN test_table s ON f.month = s.k JOIN test_table d ON s.v = d.v WHERE d.month = 2");

        // the connector computes the aggregations
        assertJoinsNotFused(
                "SELECT count(*) FROM test_table f JOIN table_with_aggregation_pushdown d ON f.k = d.k WHERE f.month = 1",
                "SELECT count(*) FROM test_table f JOIN table_with_aggregation_pushdown d ON f.k = d.k WHERE f.month = 2");
        // the connector does not compute the aggregations grouped by the join keys
        assertScans(
                2,
                "SELECT count(*) FROM test_table f JOIN table_with_unfiltered_aggregation_pushdown d ON f.k = d.k WHERE f.month = 1",
                "SELECT count(*) FROM test_table f JOIN table_with_unfiltered_aggregation_pushdown d ON f.k = d.k WHERE f.month = 2");
    }

    @Test
    public void testDisabled()
    {
        Session disabled = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(FUSE_GLOBAL_AGGREGATIONS_ENABLED, "false")
                .build();
        assertScans(
                disabled,
                2,
                "SELECT sum(k) FROM test_table WHERE k < 10",
                "SELECT sum(k) FROM test_table WHERE k = 50");
    }

    @Test
    public void testOrderOfBranches()
    {
        List<String> branches = ImmutableList.of(
                "SELECT max(k) + max(month) FROM test_table WHERE k < 10",
                "SELECT max(k) + max(month) FROM test_table WHERE month = 1",
                "SELECT max(k) + max(month) FROM test_table WHERE 100 / k > month",
                "SELECT max(k) + max(month) FROM test_table");
        assertScans(2, branches.toArray(String[]::new));
        assertScans(2, branches.reversed().toArray(String[]::new));
    }

    @Test
    public void testDistinct()
    {
        // the same argument
        List<String> sameArgument = ImmutableList.of(
                "SELECT count(DISTINCT k) + sum(k) FROM test_table WHERE k < 10",
                "SELECT count(DISTINCT k) + sum(k) FROM test_table WHERE k = 50");
        assertScans(1, sameArgument.toArray(String[]::new));

        // pre-aggregation would not be chosen for the fused aggregation
        assertNotFused(
                "SELECT count(DISTINCT k) + sum(k) FROM test_table",
                "SELECT sum(k) FROM test_table WHERE k < 10");
        Session markDistinct = Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(DISTINCT_AGGREGATIONS_STRATEGY, "mark_distinct")
                .build();
        assertScans(markDistinct, 2, sameArgument.toArray(String[]::new));
        assertNotFused(
                "SELECT count(DISTINCT k) + sum(k) FROM test_table WHERE k < 10",
                "SELECT checksum(k) FROM test_table WHERE k = 50");

        // each distinct argument repeats the input
        assertNotFused(
                "SELECT count(DISTINCT k) + max(month) FROM test_table WHERE k < 10",
                "SELECT count(DISTINCT month) + max(k) FROM test_table WHERE k = 50");
        assertNotFused(
                "SELECT count(DISTINCT 100 / k) + max(k) FROM test_table WHERE k BETWEEN 1 AND 10",
                "SELECT count(DISTINCT 100 / k) + max(k) FROM test_table WHERE k = 50");
    }

    @Test
    public void testConnectorIsProbedOnce()
    {
        // the statistics do not matter when one branch reads all the rows and columns, or when the filters are equal
        assertScans(
                1,
                "SELECT sum(k) FROM table_with_counted_calls WHERE k = 1",
                "SELECT sum(v) FROM table_with_counted_calls WHERE k = 1",
                "SELECT sum(k) + sum(v) + sum(month) FROM table_with_counted_calls");
        assertThat(statisticsReads.count(TABLE_WITH_COUNTED_CALLS)).isEqualTo(0);
        // the connector does not enforce the filter of the other branches, so only the branch without a filter asks it for an aggregation
        assertThat(countPushdowns.entrySet())
                .filteredOn(entry -> ((MockConnectorTableHandle) entry.getElement()).getTableName().getTableName().equals(TABLE_WITH_COUNTED_CALLS))
                .hasSize(1)
                .allMatch(entry -> entry.getCount() == 1);

        assertScans(
                1,
                "SELECT sum(k) FROM table_with_counted_calls WHERE k = 1",
                "SELECT sum(k) FROM table_with_counted_calls WHERE k = 2",
                "SELECT sum(k) FROM table_with_counted_calls WHERE k = 3");
        assertThat(statisticsReads.count(TABLE_WITH_COUNTED_CALLS)).isEqualTo(1);
    }

    private void assertJoinsNotFused(String... branches)
    {
        assertScans(branches.length * 2, branches);
    }

    private void assertNotFused(String... branches)
    {
        assertScans(branches.length, branches);
    }

    private void assertScans(int expectedScans, String... branches)
    {
        assertScans(getPlanTester().getDefaultSession(), expectedScans, branches);
    }

    private void assertScans(Session session, int expectedScans, String... branches)
    {
        @Language("SQL") String query = ImmutableList.copyOf(branches).stream()
                .collect(joining("), (", "SELECT (", ")"));
        PlanTester planTester = getPlanTester();
        Plan plan = planTester.inTransaction(session, transactionSession -> planTester.createPlan(
                transactionSession,
                query,
                planTester.getPlanOptimizers(true),
                OPTIMIZED_AND_VALIDATED,
                NOOP,
                createPlanOptimizersStatsCollector()));
        assertThat(searchFrom(plan.getRoot()).whereIsInstanceOfAny(TableScanNode.class).count())
                .describedAs(query)
                .isEqualTo(expectedScans);
    }

    private TableStatistics getTableStatistics(SchemaTableName table)
    {
        statisticsReads.add(table.getTableName());
        if (table.getTableName().equals(TABLE_WITHOUT_STATISTICS)) {
            return TableStatistics.empty();
        }
        boolean large = table.getTableName().equals(LARGE_TABLE);
        TableStatistics.Builder statistics = TableStatistics.builder()
                .setRowCount(Estimate.of(large ? 1_000_000 : 1000));
        COLUMNS.forEach(column -> {
            int distinctValues = large && column.name().equals("k") ? 1_000_000 : 100;
            ColumnStatistics.Builder columnStatistics = ColumnStatistics.builder()
                    .setNullsFraction(Estimate.zero())
                    .setDistinctValuesCount(Estimate.of(distinctValues));
            if (column.type().equals(BIGINT)) {
                columnStatistics.setRange(new DoubleRange(0, distinctValues));
            }
            statistics.setColumnStatistics(column, columnStatistics.build());
        });
        return statistics.build();
    }

    private Optional<ProjectionApplicationResult<ConnectorTableHandle>> applyProjection(
            ConnectorSession session,
            ConnectorTableHandle table,
            List<ConnectorExpression> projections,
            Map<String, ColumnHandle> assignments)
    {
        if (!projections.stream().allMatch(Variable.class::isInstance)) {
            return Optional.empty();
        }
        MockConnectorTableHandle handle = (MockConnectorTableHandle) table;
        List<ColumnHandle> columns = projections.stream()
                .map(projection -> assignments.get(((Variable) projection).getName()))
                .collect(toImmutableList());
        if (handle.getColumns().equals(Optional.of(columns))) {
            return Optional.empty();
        }
        if (handle.getTableName().getTableName().equals(TABLE_WITHOUT_WIDENING)
                && handle.getColumns().isPresent()
                && !handle.getColumns().get().containsAll(columns)) {
            return Optional.empty();
        }
        if (handle.getTableName().getTableName().equals(TABLE_WITH_CHANGED_PROJECTION) && handle.getColumns().isPresent()) {
            projections = projections.reversed();
        }
        return Optional.of(new ProjectionApplicationResult<>(
                new MockConnectorTableHandle(handle.getTableName(), handle.getConstraint(), Optional.of(columns)),
                projections,
                assignments.entrySet().stream()
                        .map(entry -> new Assignment(entry.getKey(), entry.getValue(), ((MockConnectorColumnHandle) entry.getValue()).type()))
                        .collect(toImmutableList()),
                false));
    }

    private Optional<ConstraintApplicationResult<ConnectorTableHandle>> applyFilter(ConnectorSession session, ConnectorTableHandle table, Constraint constraint)
    {
        MockConnectorTableHandle handle = (MockConnectorTableHandle) table;
        if (!handle.getTableName().getTableName().equals(TABLE_WITH_AGGREGATION_PUSHDOWN)) {
            return Optional.empty();
        }
        TupleDomain<ColumnHandle> enforced = handle.getConstraint().intersect(constraint.getSummary());
        if (enforced.equals(handle.getConstraint())) {
            return Optional.empty();
        }
        return Optional.of(new ConstraintApplicationResult<>(
                new MockConnectorTableHandle(handle.getTableName(), enforced, handle.getColumns()),
                TupleDomain.all(),
                constraint.getExpression(),
                false));
    }

    private Optional<AggregationApplicationResult<ConnectorTableHandle>> applyAggregation(
            ConnectorSession session,
            ConnectorTableHandle table,
            List<AggregateFunction> aggregates,
            Map<String, ColumnHandle> assignments,
            List<List<ColumnHandle>> groupingSets)
    {
        AggregateFunction aggregate = aggregates.getFirst();
        if (!aggregate.getFunctionName().equals("count") || !aggregate.getArguments().isEmpty()) {
            return Optional.empty();
        }
        countPushdowns.add(table);
        MockConnectorTableHandle handle = (MockConnectorTableHandle) table;
        String tableName = handle.getTableName().getTableName();
        if (!tableName.equals(TABLE_WITH_AGGREGATION_PUSHDOWN)
                && !(tableName.equals(TABLE_WITH_UNFILTERED_AGGREGATION_PUSHDOWN) && handle.getConstraint().isAll() && groupingSets.equals(ImmutableList.of(ImmutableList.of())))) {
            return Optional.empty();
        }
        return Optional.of(new AggregationApplicationResult<>(
                table,
                ImmutableList.of(new Variable("count", BIGINT)),
                ImmutableList.of(new Assignment("count", new MockConnectorColumnHandle("count", BIGINT), BIGINT)),
                ImmutableMap.of(),
                false));
    }

    @AggregationFunction(value = "non_decomposable_count", decomposable = false)
    public static final class NonDecomposableCount
    {
        private NonDecomposableCount() {}

        @InputFunction
        public static void input(@AggregationState LongState state, @SqlType(StandardTypes.BIGINT) long value)
        {
            state.setValue(state.getValue() + 1);
        }

        @OutputFunction(StandardTypes.BIGINT)
        public static void output(@AggregationState LongState state, BlockBuilder out)
        {
            BIGINT.writeLong(out, state.getValue());
        }
    }
}
