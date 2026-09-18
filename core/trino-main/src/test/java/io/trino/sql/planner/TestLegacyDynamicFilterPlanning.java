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
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.type.CharVarcharCoercion;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.LEGACY_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.any;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyNot;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.assignUniqueId;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.output;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.singleGroupingSet;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.JoinType.INNER;

public class TestLegacyDynamicFilterPlanning
        extends BasePlanTest
{
    private static final CharVarcharCoercion CHAR_VARCHAR_COERCION = getCharVarcharCoercion(TEST_SESSION);

    public TestLegacyDynamicFilterPlanning()
    {
        // the planner places dynamic filters only in the legacy mode
        super(ImmutableMap.of(LEGACY_DYNAMIC_FILTERING, "true"));
    }

    @Test
    public void testInnerInequalityJoinWithEquiJoinConjuncts()
    {
        assertPlan("SELECT 1 FROM orders o JOIN lineitem l ON o.shippriority = l.linenumber AND o.orderkey < l.orderkey",
                anyTree(
                        anyNot(FilterNode.class,
                                join(INNER, builder -> builder
                                        .equiCriteria("L_LINENUMBER", "O_SHIPPRIORITY")
                                        .filter(comparison(LESS_THAN, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_ORDERKEY")))
                                        .addDynamicFilter("DF_SHIPPRIORITY", "O_SHIPPRIORITY")
                                        .addDynamicFilter("DF_ORDERKEY", "O_ORDERKEY")
                                        .left(
                                                filter(
                                                        TRUE,
                                                        dynamicFilters -> dynamicFilters
                                                                .addConsumer(consumer -> consumer.alias("DF_SHIPPRIORITY").expression(INTEGER, "L_LINENUMBER"))
                                                                .addConsumer(consumer -> consumer.alias("DF_ORDERKEY").expression(BIGINT, "L_ORDERKEY").operator(GREATER_THAN)),
                                                        tableScan("lineitem",
                                                                ImmutableMap.of(
                                                                        "L_LINENUMBER", "linenumber",
                                                                        "L_ORDERKEY", "orderkey"))))
                                        .right(
                                                anyTree(
                                                        tableScan("orders",
                                                                ImmutableMap.of(
                                                                        "O_SHIPPRIORITY", "shippriority",
                                                                        "O_ORDERKEY", "orderkey"))))))));
    }

    @Test
    public void testInnerInequalityJoinNoEquiJoinConjuncts()
    {
        assertPlan("SELECT 1 FROM orders o JOIN lineitem l ON o.orderkey < l.orderkey",
                anyTree(
                        filter(
                                comparison(LESS_THAN, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_ORDERKEY")),
                                join(INNER, builder -> builder
                                        .addDynamicFilter("DF", "O_ORDERKEY")
                                        .left(
                                                filter(
                                                        TRUE,
                                                        dynamicFilters -> dynamicFilters
                                                                .addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "L_ORDERKEY").operator(GREATER_THAN)),
                                                        tableScan("lineitem", ImmutableMap.of("L_ORDERKEY", "orderkey"))))
                                        .right(any(tableScan("orders", ImmutableMap.of("O_ORDERKEY", "orderkey"))))))));
    }

    @Test
    public void testCorrelatedIn()
    {
        assertPlan(
                "SELECT name FROM region r WHERE regionkey IN (SELECT regionkey FROM nation WHERE name < r.name)",
                output(
                        project(
                                ImmutableMap.of("region_name", expression(new Reference(VARCHAR, "region_name"))),
                                aggregation(
                                        singleGroupingSet("region_regionkey", "region_name", "unique"),
                                        ImmutableMap.of(),
                                        Optional.empty(),
                                        FINAL,
                                        anyTree(project(
                                                ImmutableMap.of(
                                                        "region_regionkey", expression(new Reference(BIGINT, "region_regionkey")),
                                                        "region_name", expression(new Reference(VARCHAR, "region_name")),
                                                        "unique", expression(new Reference(BIGINT, "unique"))),
                                                filter(
                                                        new Logical(AND, ImmutableList.of(new Logical(OR, ImmutableList.of(new IsNull(new Reference(BIGINT, "region_regionkey")), comparison(EQUAL, new Reference(BIGINT, "region_regionkey"), new Reference(BIGINT, "nation_regionkey")), new IsNull(new Reference(BIGINT, "nation_regionkey")))), comparison(LESS_THAN, new Reference(VARCHAR, "nation_name"), new Reference(VARCHAR, "region_name")))),
                                                        join(INNER, builder -> builder
                                                                .addDynamicFilter("DF", "region_name")
                                                                .left(
                                                                        filter(
                                                                                not(getPlanTester().getPlannerContext().getMetadata(), CHAR_VARCHAR_COERCION, new IsNull(new Reference(BIGINT, "nation_regionkey"))),
                                                                                dynamicFilters -> dynamicFilters
                                                                                        .addConsumer(consumer -> consumer
                                                                                                .alias("DF")
                                                                                                .expression(VARCHAR, "nation_name")
                                                                                                .operator(LESS_THAN)),
                                                                                tableScan("nation", ImmutableMap.of(
                                                                                        "nation_name", "name",
                                                                                        "nation_regionkey", "regionkey"))))
                                                                .right(
                                                                        any(
                                                                                assignUniqueId(
                                                                                        "unique",
                                                                                        filter(
                                                                                                not(getPlanTester().getPlannerContext().getMetadata(), CHAR_VARCHAR_COERCION, new IsNull(new Reference(BIGINT, "region_regionkey"))),
                                                                                                tableScan("region", ImmutableMap.of(
                                                                                                        "region_regionkey", "regionkey",
                                                                                                        "region_name", "name"))))))))))))));
    }

    @Test
    public void testJoinWithCaseOnJoinKey()
    {
        assertPlan(
                "SELECT c.name, o.orderkey FROM customer c, orders o WHERE o.custkey = IF(c.nationkey = 1, NULL, c.custkey)",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("O_CUSTKEY", "CASE_KEY")
                                .addDynamicFilter("DF", "CASE_KEY")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "O_CUSTKEY")),
                                                tableScan("orders", ImmutableMap.of("O_CUSTKEY", "custkey"))))
                                .right(
                                        exchange(
                                                project(
                                                        ImmutableMap.of("CASE_KEY", expression(new Case(
                                                                ImmutableList.of(new WhenClause(
                                                                        comparison(EQUAL, new Reference(BIGINT, "C_NATIONKEY"), new Constant(BIGINT, 1L)),
                                                                        new Constant(BIGINT, null))),
                                                                new Reference(BIGINT, "C_CUSTKEY")))),
                                                        tableScan("customer", ImmutableMap.of("C_CUSTKEY", "custkey", "C_NATIONKEY", "nationkey"))))))));
    }
}
