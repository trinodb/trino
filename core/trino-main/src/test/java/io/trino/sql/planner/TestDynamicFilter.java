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
import io.trino.Session;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.function.OperatorType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OptimizerConfig.JoinDistributionType;
import io.trino.sql.planner.OptimizerConfig.JoinReorderingStrategy;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.ENABLE_DYNAMIC_FILTERING;
import static io.trino.SystemSessionProperties.FILTERING_SEMI_JOIN_TO_INNER;
import static io.trino.SystemSessionProperties.JOIN_DISTRIBUTION_TYPE;
import static io.trino.SystemSessionProperties.JOIN_REORDERING_STRATEGY;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.spi.type.VarcharType.createVarcharType;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.Cast.Kind.REINTERPRET;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN_OR_EQUAL;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN_OR_EQUAL;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.TestingIr.between;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyNot;
import static io.trino.sql.planner.assertions.PlanMatchPattern.anyTree;
import static io.trino.sql.planner.assertions.PlanMatchPattern.equiJoinClause;
import static io.trino.sql.planner.assertions.PlanMatchPattern.exchange;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.output;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.semiJoin;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.SemiJoinDynamicFilterProducer.dynamicFilter;
import static io.trino.sql.planner.assertions.SemiJoinDynamicFilterProducer.noDynamicFilter;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.type.UnknownType.UNKNOWN;
import static org.assertj.core.api.Assertions.assertThat;

public class TestDynamicFilter
        extends BasePlanTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction MOD_BIGINT = FUNCTIONS.resolveFunction("mod", fromTypes(BIGINT, BIGINT));
    private static final ResolvedFunction ADD_BIGINT = FUNCTIONS.resolveOperator(OperatorType.ADD, ImmutableList.of(BIGINT, BIGINT));
    private static final ResolvedFunction SUBTRACT_BIGINT = FUNCTIONS.resolveOperator(OperatorType.SUBTRACT, ImmutableList.of(BIGINT, BIGINT));

    public TestDynamicFilter()
    {
        super(ImmutableMap.of(
                ENABLE_DYNAMIC_FILTERING, "true",
                JOIN_REORDERING_STRATEGY, JoinReorderingStrategy.NONE.name(),
                JOIN_DISTRIBUTION_TYPE, JoinDistributionType.BROADCAST.name()));
    }

    @Test
    public void testLeftEquiJoin()
    {
        assertPlan("SELECT o.orderkey FROM orders o LEFT JOIN lineitem l ON l.orderkey = o.orderkey",
                anyTree(
                        join(LEFT, builder -> builder
                                .equiCriteria("ORDERS_OK", "LINEITEM_OK")
                                .left(tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey")))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))));
    }

    @Test
    public void testFullEquiJoin()
    {
        assertPlan("SELECT o.orderkey FROM orders o FULL JOIN lineitem l ON l.orderkey = o.orderkey",
                anyTree(
                        join(FULL, builder -> builder
                                .equiCriteria("ORDERS_OK", "LINEITEM_OK")
                                .left(tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey")))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))));
    }

    @Test
    public void testRightEquiJoin()
    {
        assertPlan("SELECT o.orderkey FROM orders o RIGHT JOIN lineitem l ON l.orderkey = o.orderkey",
                anyTree(
                        join(RIGHT, builder -> builder
                                .equiCriteria("ORDERS_OK", "LINEITEM_OK")
                                .addDynamicFilter("DF", "LINEITEM_OK")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "ORDERS_OK")),
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))));
    }

    @Test
    public void testRightEquiJoinWithLeftExpression()
    {
        assertPlan("SELECT o.orderkey FROM orders o RIGHT JOIN lineitem l ON l.orderkey + 1 = o.orderkey",
                output(
                        join(RIGHT, builder -> builder
                                .equiCriteria("ORDERS_OK", "expr")
                                .addDynamicFilter("DF", "expr")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "ORDERS_OK")),
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                .right(
                                        anyTree(
                                                project(
                                                        ImmutableMap.of("expr", expression(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "LINEITEM_OK"), new Constant(BIGINT, 1L))))),
                                                        tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey"))))))));
    }

    @Test
    public void testRightNonEquiJoin()
    {
        assertPlan("SELECT o.orderkey FROM orders o RIGHT JOIN lineitem l ON l.orderkey < o.orderkey",
                anyTree(
                        join(RIGHT, builder -> builder
                                .addDynamicFilter("DF", "LINEITEM_OK")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "ORDERS_OK").operator(GREATER_THAN)),
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey"))))
                                .filter(comparison(LESS_THAN, new Reference(BIGINT, "LINEITEM_OK"), new Reference(BIGINT, "ORDERS_OK"))))));
    }

    @Test
    public void testEmptyJoinCriteria()
    {
        assertPlan("SELECT o.orderkey FROM orders o CROSS JOIN lineitem l",
                anyTree(
                        join(INNER, builder -> builder
                                .left(tableScan("orders"))
                                .right(exchange(tableScan("lineitem"))))));
    }

    @Test
    public void testCrossJoinInequalityDF()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE o.orderkey > l.orderkey",
                anyTree(filter(
                        comparison(GREATER_THAN, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_ORDERKEY")),
                        join(INNER, builder -> builder
                                .addDynamicFilter("DF", "L_ORDERKEY")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "O_ORDERKEY").operator(GREATER_THAN)),
                                                tableScan("orders", ImmutableMap.of("O_ORDERKEY", "orderkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("L_ORDERKEY", "orderkey"))))))));
    }

    @Test
    public void testCrossJoinInequalityDFWithConditionReversed()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE l.orderkey < o.orderkey",
                anyTree(filter(
                        comparison(GREATER_THAN, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_ORDERKEY")),
                        join(INNER, builder -> builder
                                .addDynamicFilter("DF", "L_ORDERKEY")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "O_ORDERKEY").operator(GREATER_THAN)),
                                                tableScan("orders", ImmutableMap.of("O_ORDERKEY", "orderkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("L_ORDERKEY", "orderkey"))))))));
    }

    @Test
    public void testCrossJoinBetweenDF()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE o.orderkey BETWEEN l.orderkey AND l.partkey",
                anyTree(filter(
                        between(new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_ORDERKEY"), new Reference(BIGINT, "L_PARTKEY")),
                        join(INNER, builder -> builder
                                .addDynamicFilter("DF_ORDERKEY", "L_ORDERKEY")
                                .addDynamicFilter("DF_PARTKEY", "L_PARTKEY")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF_ORDERKEY").expression(BIGINT, "O_ORDERKEY").operator(GREATER_THAN_OR_EQUAL))
                                                        .addConsumer(consumer -> consumer.alias("DF_PARTKEY").expression(BIGINT, "O_ORDERKEY").operator(LESS_THAN_OR_EQUAL)),
                                                tableScan("orders", ImmutableMap.of("O_ORDERKEY", "orderkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("L_ORDERKEY", "orderkey", "L_PARTKEY", "partkey"))))))));

        // The AND-of-comparisons surface now lets each side of the BETWEEN turn into its own
        // dynamic filter: the build-side computed bound (`partkey - 1`) is projected to a symbol
        // on the right side of the join and consumed as a DF on the left.
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE o.orderkey BETWEEN l.orderkey AND l.partkey - 1",
                anyTree(filter(
                        between(new Reference(BIGINT, "O_ORDERKEY"),
                                new Reference(BIGINT, "L_ORDERKEY"),
                                new Reference(BIGINT, "PARTKEY_MINUS_1")),
                        join(INNER, builder -> builder
                                .addDynamicFilter("DF_ORDERKEY", "L_ORDERKEY")
                                .addDynamicFilter("DF_PARTKEY_MINUS_1", "PARTKEY_MINUS_1")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF_ORDERKEY").expression(BIGINT, "O_ORDERKEY").operator(GREATER_THAN_OR_EQUAL))
                                                        .addConsumer(consumer -> consumer.alias("DF_PARTKEY_MINUS_1").expression(BIGINT, "O_ORDERKEY").operator(LESS_THAN_OR_EQUAL)),
                                                tableScan("orders", ImmutableMap.of("O_ORDERKEY", "orderkey"))))
                                .right(
                                        exchange(
                                                project(
                                                        ImmutableMap.of("PARTKEY_MINUS_1", expression(new Call(SUBTRACT_BIGINT, ImmutableList.of(new Reference(BIGINT, "L_PARTKEY"), new Constant(BIGINT, 1L))))),
                                                        tableScan("lineitem", ImmutableMap.of("L_ORDERKEY", "orderkey", "L_PARTKEY", "partkey")))))))));

        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE o.orderkey BETWEEN l.orderkey + 1 AND l.partkey",
                anyTree(filter(
                        // The simpler (bare-column) comparison appears first in the AND in this
                        // case because the right-side projection of `orderkey + 1` is introduced
                        // after `l.partkey`.
                        new Logical(Logical.Operator.AND, ImmutableList.of(
                                comparison(LESS_THAN_OR_EQUAL, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_PARTKEY")),
                                comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "ORDERKEY_PLUS_1")))),
                        join(INNER, builder -> builder
                                .addDynamicFilter("DF_ORDERKEY_PLUS_1", "ORDERKEY_PLUS_1")
                                .addDynamicFilter("DF_PARTKEY", "L_PARTKEY")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF_PARTKEY").expression(BIGINT, "O_ORDERKEY").operator(LESS_THAN_OR_EQUAL))
                                                        .addConsumer(consumer -> consumer.alias("DF_ORDERKEY_PLUS_1").expression(BIGINT, "O_ORDERKEY").operator(GREATER_THAN_OR_EQUAL)),
                                                tableScan("orders", ImmutableMap.of("O_ORDERKEY", "orderkey"))))
                                .right(
                                        exchange(
                                                project(
                                                        ImmutableMap.of("ORDERKEY_PLUS_1", expression(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "L_ORDERKEY"), new Constant(BIGINT, 1L))))),
                                                        tableScan("lineitem", ImmutableMap.of("L_ORDERKEY", "orderkey", "L_PARTKEY", "partkey")))))))));
    }

    @Test
    public void testCrossJoinInequalityWithCastOnTheLeft()
    {
        assertPlan("SELECT o.comment, l.comment FROM lineitem l, orders o WHERE o.comment < l.comment",
                anyTree(filter(
                        comparison(GREATER_THAN, new Cast(new Reference(VARCHAR, "L_COMMENT"), createVarcharType(79), REINTERPRET), new Reference(createVarcharType(79), "O_COMMENT")),
                        join(INNER, builder -> builder
                                .addDynamicFilter("DF", "O_COMMENT")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer
                                                                .alias("DF")
                                                                .expression(typeOnlyCast("L_COMMENT", createVarcharType(79)))
                                                                .operator(GREATER_THAN)),
                                                tableScan("lineitem", ImmutableMap.of("L_COMMENT", "comment"))))
                                .right(
                                        exchange(
                                                tableScan("orders", ImmutableMap.of("O_COMMENT", "comment"))))))));
    }

    private Expression typeOnlyCast(String symbol, Type asDataType)
    {
        return new Cast(new Symbol(UNKNOWN, symbol).toSymbolReference(), asDataType, REINTERPRET);
    }

    @Test
    public void testCrossJoinInequalityWithCastOnTheRight()
    {
        // "o.comment < l.comment" expression is automatically transformed to "o.comment < CAST(l.comment AS varchar(79))"
        // with PushInequalityFilterExpressionBelowJoinRuleSet the cast "CAST(l.comment AS varchar(79))" is pushed down and dynamic filters are applied
        assertPlan("SELECT o.comment, l.comment FROM orders o, lineitem l WHERE o.comment < l.comment",
                anyTree(
                        project(
                                filter(
                                        comparison(LESS_THAN, new Reference(VARCHAR, "O_COMMENT"), new Reference(VARCHAR, "expr")),
                                        join(INNER, builder -> builder
                                                .addDynamicFilter("DF", "expr")
                                                .left(
                                                        filter(
                                                                TRUE,
                                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(VARCHAR, "O_COMMENT").operator(LESS_THAN)),
                                                                tableScan("orders", ImmutableMap.of("O_COMMENT", "comment"))))
                                                .right(
                                                        anyTree(
                                                                project(
                                                                        ImmutableMap.of("expr", expression(new Cast(new Reference(VARCHAR, "L_COMMENT"), createVarcharType(79)))),
                                                                        tableScan(
                                                                                "lineitem",
                                                                                ImmutableMap.of("L_COMMENT", "comment"))))))))));
    }

    @Test
    public void testJoin()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE l.orderkey = o.orderkey",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("ORDERS_OK", "LINEITEM_OK")
                                .addDynamicFilter("DF", "LINEITEM_OK")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "ORDERS_OK")),
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))));
    }

    @Test
    public void testInnerJoinWithConditionReversed()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE o.orderkey = l.orderkey",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("ORDERS_OK", "LINEITEM_OK")
                                .addDynamicFilter("DF", "LINEITEM_OK")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "ORDERS_OK")),
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))));
    }

    @Test
    public void testIsNotDistinctFromJoin()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE l.orderkey IS NOT DISTINCT FROM o.orderkey",
                anyTree(filter(
                        comparison(IDENTICAL, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_ORDERKEY")),
                        join(INNER, builder -> builder
                                .addDynamicFilter("DF", "L_ORDERKEY")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "O_ORDERKEY").nullAllowed(true)),
                                                tableScan("orders", ImmutableMap.of("O_ORDERKEY", "orderkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("L_ORDERKEY", "orderkey"))))))));

        // Dynamic filter is not supported for IS DISTINCT FROM
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE l.orderkey IS DISTINCT FROM o.orderkey",
                anyTree(filter(
                        not(getPlanTester().getPlannerContext().getMetadata(), getCharVarcharCoercion(TEST_SESSION), comparison(IDENTICAL, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_ORDERKEY"))),
                        join(INNER, builder -> builder
                                .left(tableScan("orders", ImmutableMap.of("O_ORDERKEY", "orderkey")))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("L_ORDERKEY", "orderkey"))))))));

        // extendedprice and totalprice are of DOUBLE type, dynamic filter is not supported with IS NOT DISTINCT FROM clause on DOUBLE or REAL types
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE l.extendedprice IS NOT DISTINCT FROM o.totalprice",
                anyTree(filter(
                        comparison(IDENTICAL, new Reference(DOUBLE, "O_TOTALPRICE"), new Reference(DOUBLE, "L_EXTENDEDPRICE")),
                        join(INNER, builder -> builder
                                .left(tableScan("orders", ImmutableMap.of("O_TOTALPRICE", "totalprice")))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("L_EXTENDEDPRICE", "extendedprice"))))))));

        // NaN is not equal to itself in NUMBER either, while the same join with = gets a dynamic filter
        assertThat(joinDynamicFilters("SELECT 1 FROM (SELECT CAST(orderkey AS number) k FROM orders) o, (SELECT CAST(orderkey AS number) k FROM lineitem) l WHERE l.k IS NOT DISTINCT FROM o.k")).isEmpty();
        assertThat(joinDynamicFilters("SELECT 1 FROM (SELECT CAST(orderkey AS number) k FROM orders) o, (SELECT CAST(orderkey AS number) k FROM lineitem) l WHERE l.k = o.k")).isNotEmpty();
    }

    @Test
    public void testNullSafeEqualityPatternJoin()
    {
        for (String sql : ImmutableList.of(
                "SELECT o.orderkey FROM orders o JOIN lineitem l ON l.orderkey = o.orderkey OR (l.orderkey IS NULL AND o.orderkey IS NULL)",
                "SELECT o.orderkey FROM orders o, lineitem l WHERE l.orderkey = o.orderkey OR (l.orderkey IS NULL AND o.orderkey IS NULL)",
                "SELECT o.orderkey FROM orders o JOIN lineitem l ON (l.orderkey = o.orderkey OR l.orderkey IS NULL) AND (l.orderkey = o.orderkey OR o.orderkey IS NULL)")) {
            assertPlan(sql,
                    anyTree(filter(
                            comparison(IDENTICAL, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_ORDERKEY")),
                            join(INNER, builder -> builder
                                    .addDynamicFilter("DF", "L_ORDERKEY")
                                    .left(
                                            filter(
                                                    TRUE,
                                                    dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "O_ORDERKEY").nullAllowed(true)),
                                                    tableScan("orders", ImmutableMap.of("O_ORDERKEY", "orderkey"))))
                                    .right(
                                            exchange(
                                                    tableScan("lineitem", ImmutableMap.of("L_ORDERKEY", "orderkey"))))))));
        }

        // DOUBLE declares its own IDENTICAL operator, so the pattern is not rewritten to IS NOT DISTINCT FROM
        assertThat(joinDynamicFilters("SELECT o.orderkey FROM orders o JOIN lineitem l ON l.extendedprice = o.totalprice OR (l.extendedprice IS NULL AND o.totalprice IS NULL)")).isEmpty();
    }

    private List<PlanNode> joinDynamicFilters(@Language("SQL") String sql)
    {
        return searchFrom(plan(sql).getRoot())
                .where(node -> node instanceof JoinNode join && !join.getDynamicFilters().isEmpty())
                .findAll();
    }

    @Test
    public void testNotDistinctFromLeftJoin()
    {
        // IS NOT DISTINCT FROM condition does not promote LEFT to INNER
        assertPlan("SELECT 1 FROM (SELECT o.orderkey FROM nation n LEFT JOIN orders o ON n.nationkey = o.orderkey) o JOIN lineitem l ON o.orderkey IS NOT DISTINCT FROM l.orderkey",
                anyTree(
                        join(INNER, builder -> builder
                                .left(
                                        join(LEFT, leftJoinBuilder -> leftJoinBuilder
                                                .equiCriteria("nationkey", "ORDERS_OK")
                                                .left(tableScan("nation", ImmutableMap.of("nationkey", "nationkey")))
                                                .right(
                                                        anyTree(
                                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))))
                                .right(
                                        anyTree(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))));

        // equi condition promotes LEFT to INNER
        assertPlan("SELECT 1 FROM (SELECT o.orderkey FROM nation n LEFT JOIN orders o ON n.nationkey = o.orderkey) o JOIN lineitem l ON o.orderkey = l.orderkey",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("nationkey", "LINEITEM_OK")
                                .left(
                                        join(INNER, leftJoinBuilder -> leftJoinBuilder
                                                .equiCriteria("nationkey", "ORDERS_OK")
                                                .left(
                                                        anyTree(
                                                                tableScan("nation", ImmutableMap.of("nationkey", "nationkey"))))
                                                .right(
                                                        anyTree(
                                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))))
                                .right(
                                        anyTree(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))));
    }

    @Test
    public void testJoinOnCast()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE cast(l.orderkey as int) = cast(o.orderkey as int)",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("expr_orders", "expr_lineitem")
                                .left(
                                        project(
                                                ImmutableMap.of("expr_orders", expression(new Cast(new Reference(BIGINT, "ORDERS_OK"), INTEGER))),
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                .right(
                                        anyTree(
                                                project(
                                                        ImmutableMap.of("expr_lineitem", expression(new Cast(new Reference(BIGINT, "LINEITEM_OK"), INTEGER))),
                                                        tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey"))))))));

        // Dynamic filter is removed due to double cast on orders.orderkey
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE l.orderkey = cast(o.orderkey as int)",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("expr_orders", "LINEITEM_OK")
                                .left(
                                        project(
                                                ImmutableMap.of("expr_orders", expression(new Cast(new Cast(new Reference(BIGINT, "ORDERS_OK"), INTEGER), BIGINT))),
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                .right(
                                        anyTree(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))));
    }

    @Test
    public void testJoinImplicitCoercions()
    {
        // linenumber is integer and orderkey is bigint
        assertPlan("SELECT o.orderkey FROM lineitem l, orders o WHERE l.linenumber = o.orderkey",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("expr_linenumber", "ORDERS_OK")
                                .addDynamicFilter("DF", "ORDERS_OK")
                                .left(
                                        project(
                                                ImmutableMap.of("expr_linenumber", expression(new Cast(new Reference(INTEGER, "LINEITEM_LN"), BIGINT))),
                                                filter(
                                                        TRUE,
                                                        dynamicFilters -> dynamicFilters
                                                                .addConsumer(consumer -> consumer
                                                                        .alias("DF")
                                                                        .expression(new Cast(new Reference(INTEGER, "LINEITEM_LN"), BIGINT))),
                                                        tableScan("lineitem", ImmutableMap.of("LINEITEM_LN", "linenumber")))))
                                .right(
                                        exchange(
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey")))))));
    }

    @Test
    public void testJoinMultipleEquiJoinClauses()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE l.orderkey = o.orderkey AND l.partkey = o.custkey",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria(ImmutableList.of(
                                        equiJoinClause("ORDERS_OK", "LINEITEM_OK"),
                                        equiJoinClause("ORDERS_CK", "LINEITEM_PK")))
                                .addDynamicFilter("DF_OK", "LINEITEM_OK")
                                .addDynamicFilter("DF_PK", "LINEITEM_PK")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF_OK").expression(BIGINT, "ORDERS_OK"))
                                                        .addConsumer(consumer -> consumer.alias("DF_PK").expression(BIGINT, "ORDERS_CK")),
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey", "ORDERS_CK", "custkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey", "LINEITEM_PK", "partkey")))))));
    }

    @Test
    public void testJoinWithOrderBySameKey()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE l.orderkey = o.orderkey ORDER BY l.orderkey ASC, o.orderkey ASC",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("ORDERS_OK", "LINEITEM_OK")
                                .addDynamicFilter("DF", "LINEITEM_OK")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "ORDERS_OK")),
                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                .right(
                                        exchange(
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))));
    }

    @Test
    public void testUncorrelatedSubqueries()
    {
        assertPlan("SELECT * FROM orders WHERE orderkey = (SELECT orderkey FROM lineitem ORDER BY orderkey LIMIT 1)",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("X", "Y")
                                .addDynamicFilter("DF", "Y")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "X")),
                                                tableScan("orders", ImmutableMap.of("X", "orderkey"))))
                                .right(
                                        node(
                                                EnforceSingleRowNode.class,
                                                anyTree(
                                                        tableScan("lineitem", ImmutableMap.of("Y", "orderkey"))))))));
    }

    @Test
    public void testInnerInequalityJoinWithEquiJoinConjuncts()
    {
        assertPlan("SELECT 1 FROM orders o JOIN lineitem l ON o.shippriority = l.linenumber AND o.orderkey < l.orderkey",
                anyTree(
                        anyNot(
                                FilterNode.class,
                                join(INNER, builder -> builder
                                        .equiCriteria("O_SHIPPRIORITY", "L_LINENUMBER")
                                        .filter(comparison(LESS_THAN, new Reference(BIGINT, "O_ORDERKEY"), new Reference(BIGINT, "L_ORDERKEY")))
                                        .addDynamicFilter("DF_SHIPPRIORITY", "L_LINENUMBER")
                                        .addDynamicFilter("DF_ORDERKEY", "L_ORDERKEY")
                                        .left(
                                                filter(
                                                        TRUE,
                                                        dynamicFilters -> dynamicFilters
                                                                .addConsumer(consumer -> consumer.alias("DF_SHIPPRIORITY").expression(createVarcharType(1), "O_SHIPPRIORITY"))
                                                                .addConsumer(consumer -> consumer.alias("DF_ORDERKEY").expression(BIGINT, "O_ORDERKEY").operator(LESS_THAN)),
                                                        tableScan("orders", ImmutableMap.of(
                                                                "O_SHIPPRIORITY", "shippriority",
                                                                "O_ORDERKEY", "orderkey"))))
                                        .right(
                                                anyTree(tableScan("lineitem", ImmutableMap.of(
                                                        "L_LINENUMBER", "linenumber",
                                                        "L_ORDERKEY", "orderkey"))))))));
    }

    @Test
    public void testSubTreeJoinDFOnProbeSide()
    {
        assertPlan(
                "SELECT part.partkey from part JOIN (lineitem JOIN orders ON lineitem.orderkey = orders.orderkey) ON part.partkey = lineitem.orderkey",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("PART_PK", "LINEITEM_OK")
                                .addDynamicFilter("DF_PART", "LINEITEM_OK")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF_PART").expression(BIGINT, "PART_PK")),
                                                tableScan("part", ImmutableMap.of("PART_PK", "partkey"))))
                                .right(
                                        anyTree(
                                                join(INNER, rightJoinBuilder -> rightJoinBuilder
                                                        .equiCriteria("LINEITEM_OK", "ORDERS_OK")
                                                        .addDynamicFilter("DF_LINEITEM", "ORDERS_OK")
                                                        .left(
                                                                filter(
                                                                        TRUE,
                                                                        dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF_LINEITEM").expression(BIGINT, "LINEITEM_OK")),
                                                                        tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey"))))
                                                        .right(
                                                                exchange(
                                                                        tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))))))));
    }

    @Test
    public void testSubTreeJoinDFOnBuildSide()
    {
        assertPlan(
                "SELECT part.partkey from (lineitem JOIN orders ON lineitem.orderkey = orders.orderkey) JOIN part ON lineitem.orderkey = part.partkey",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("LINEITEM_OK", "PART_PK")
                                .addDynamicFilter("DF_PART", "PART_PK")
                                .left(
                                        join(INNER, leftJoinBuilder -> leftJoinBuilder
                                                .equiCriteria("LINEITEM_OK", "ORDERS_OK")
                                                .addDynamicFilter("DF_ORDERS", "ORDERS_OK")
                                                .left(
                                                        filter(
                                                                TRUE,
                                                                dynamicFilters -> dynamicFilters
                                                                        .addConsumer(consumer -> consumer.alias("DF_PART").expression(BIGINT, "LINEITEM_OK"))
                                                                        .addConsumer(consumer -> consumer.alias("DF_ORDERS").expression(BIGINT, "LINEITEM_OK")),
                                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey"))))
                                                .right(
                                                        anyTree(
                                                                filter(
                                                                        TRUE,
                                                                        dynamicFilters -> dynamicFilters
                                                                                .addConsumer(consumer -> consumer.alias("DF_PART").expression(BIGINT, "ORDERS_OK")),
                                                                        tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey")))))))
                                .right(
                                        exchange(
                                                tableScan("part", ImmutableMap.of("PART_PK", "partkey")))))));
    }

    @Test
    public void testNestedDynamicFiltersRemoval()
    {
        assertPlan(
                "WITH t AS (" +
                        "  SELECT o.clerk FROM (" +
                        "    (orders o LEFT JOIN orders o1 ON o1.clerk = o.clerk) " +
                        "      LEFT JOIN orders o2 ON o2.clerk = o1.clerk)" +
                        ") " +
                        "SELECT t.clerk " +
                        "FROM orders o3 JOIN t ON t.clerk = o3.clerk",
                anyTree(
                        join(INNER, builder -> builder
                                .equiCriteria("ORDERS_CK", "ORDERS_CK6")
                                .addDynamicFilter("DF", "ORDERS_CK6")
                                .left(
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(VARCHAR, "ORDERS_CK")),
                                                tableScan("orders", ImmutableMap.of("ORDERS_CK", "clerk"))))
                                .right(
                                        anyTree(
                                                join(LEFT, rightJoinBuilder -> rightJoinBuilder
                                                        .equiCriteria("ORDERS_CK16", "ORDERS_CK27")
                                                        .left(
                                                                join(LEFT, leftJoinBuilder -> leftJoinBuilder
                                                                        .equiCriteria("ORDERS_CK6", "ORDERS_CK16")
                                                                        .left(tableScan("orders", ImmutableMap.of("ORDERS_CK6", "clerk")))
                                                                        .right(
                                                                                exchange(
                                                                                        tableScan("orders", ImmutableMap.of("ORDERS_CK16", "clerk"))))))
                                                        .right(
                                                                anyTree(
                                                                        tableScan("orders", ImmutableMap.of("ORDERS_CK27", "clerk"))))))))));
    }

    @Test
    public void testNonPushedDownJoinFilterRemoval()
    {
        assertPlan(
                "SELECT 1 FROM part t0, part t1, part t2 " +
                        "WHERE t0.partkey = t1.partkey AND t0.partkey = t2.partkey " +
                        "AND t0.size + t1.size = t2.size",
                anyTree(
                        // Expected filter should be ImmutableMap.of("K0", "K2", "K1", "K2") but K1 symbol is not available when matching current join node
                        join(INNER, builder -> builder
                                .equiCriteria(ImmutableList.of(equiJoinClause("K0", "K2"), equiJoinClause("S", "V2")))
                                .addDynamicFilter("DF_K2", "K2")
                                .left(
                                        project(
                                                ImmutableMap.of("S", expression(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "V0"), new Reference(BIGINT, "V1"))))),
                                                join(INNER, leftJoinBuilder -> leftJoinBuilder
                                                        .equiCriteria("K0", "K1")
                                                        .addDynamicFilter("DF_K1", "K1")
                                                        .left(
                                                                filter(
                                                                        TRUE,
                                                                        dynamicFilters -> dynamicFilters
                                                                                .addConsumer(consumer -> consumer.alias("DF_K1").expression(BIGINT, "K0"))
                                                                                .addConsumer(consumer -> consumer.alias("DF_K2").expression(BIGINT, "K0")),
                                                                        tableScan("part", ImmutableMap.of("K0", "partkey", "V0", "size"))))
                                                        .right(
                                                                exchange(
                                                                        filter(
                                                                                TRUE,
                                                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF_K2").expression(BIGINT, "K1")),
                                                                                tableScan("part", ImmutableMap.of("K1", "partkey", "V1", "size"))))))))
                                .right(
                                        exchange(
                                                tableScan("part", ImmutableMap.of("K2", "partkey", "V2", "size")))))));
    }

    @Test
    public void testSemiJoin()
    {
        assertPlan(
                "SELECT * FROM orders WHERE orderkey IN (SELECT orderkey FROM lineitem WHERE linenumber % 4 = 0)",
                noSemiJoinRewrite(),
                anyTree(
                        filter(
                                new Reference(BOOLEAN, "S"),
                                semiJoin("X",
                                        "Y",
                                        "S",
                                        dynamicFilter("DF"),
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "X")),
                                                tableScan("orders", ImmutableMap.of("X", "orderkey"))),
                                        anyTree(
                                                tableScan("lineitem", ImmutableMap.of("Y", "orderkey")))))));
    }

    @Test
    public void testNonFilteringSemiJoin()
    {
        // Dynamic filtering is not applied to non-filtering semi-join queries
        assertPlan(
                "SELECT * FROM orders WHERE orderkey NOT IN (SELECT orderkey FROM lineitem WHERE linenumber < 0)",
                anyTree(
                        filter(
                                not(getPlanTester().getPlannerContext().getMetadata(), getCharVarcharCoercion(TEST_SESSION), new Reference(BOOLEAN, "S")),
                                semiJoin("X",
                                        "Y",
                                        "S",
                                        noDynamicFilter(),
                                        tableScan("orders", ImmutableMap.of("X", "orderkey")),
                                        anyTree(
                                                tableScan("lineitem", ImmutableMap.of("Y", "orderkey")))))));

        assertPlan(
                "SELECT orderkey IN (SELECT orderkey FROM lineitem WHERE linenumber < 0) FROM orders",
                anyTree(
                        semiJoin("X",
                                "Y",
                                "S",
                                noDynamicFilter(),
                                tableScan("orders", ImmutableMap.of("X", "orderkey")),
                                anyTree(
                                        tableScan("lineitem", ImmutableMap.of("Y", "orderkey"))))));
    }

    @Test
    public void testSemiJoinWithStaticFiltering()
    {
        assertPlan(
                "SELECT * FROM orders WHERE orderkey IN (SELECT orderkey FROM lineitem WHERE linenumber % 4 = 0) AND orderkey > 0",
                noSemiJoinRewrite(),
                anyTree(
                        filter(
                                new Reference(BOOLEAN, "S"),
                                semiJoin("X",
                                        "Y",
                                        "S",
                                        dynamicFilter("DF"),
                                        filter(
                                                comparison(GREATER_THAN, new Reference(BIGINT, "X"), new Constant(BIGINT, 0L)),
                                                dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "X")),
                                                tableScan("orders", ImmutableMap.of("X", "orderkey"))),
                                        anyTree(
                                                tableScan("lineitem", ImmutableMap.of("Y", "orderkey")))))));
    }

    @Test
    public void testMultiSemiJoin()
    {
        assertPlan(
                "SELECT part.partkey FROM part WHERE part.partkey IN " +
                        "(SELECT lineitem.partkey FROM lineitem WHERE lineitem.orderkey IN (SELECT orders.orderkey FROM orders))",
                noSemiJoinRewrite(),
                anyTree(
                        filter(
                                new Reference(BOOLEAN, "S0"),
                                semiJoin("PART_PK",
                                        "LINEITEM_PK",
                                        "S0",
                                        dynamicFilter("DF_OUTER"),
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF_OUTER").expression(BIGINT, "PART_PK")),
                                                tableScan("part", ImmutableMap.of("PART_PK", "partkey"))),
                                        anyTree(
                                                filter(
                                                        new Reference(BOOLEAN, "S1"),
                                                        project(
                                                                semiJoin("LINEITEM_OK",
                                                                        "ORDERS_OK",
                                                                        "S1",
                                                                        dynamicFilter("DF_INNER"),
                                                                        filter(
                                                                                TRUE,
                                                                                dynamicFilters -> dynamicFilters
                                                                                        .addConsumer(consumer -> consumer.alias("DF_INNER").expression(BIGINT, "LINEITEM_OK")),
                                                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_PK", "partkey", "LINEITEM_OK", "orderkey"))),
                                                                        anyTree(
                                                                                tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey")))))))))));
    }

    @Test
    public void testSemiJoinUnsupportedDynamicFilterRemoval()
    {
        // Dynamic filters are supported only after a table scan
        assertPlan(
                "WITH t AS (SELECT lineitem.partkey + 1000 partkey FROM lineitem) " +
                        "SELECT t.partkey FROM t WHERE t.partkey IN (SELECT part.partkey FROM part)",
                noSemiJoinRewrite(),
                anyTree(
                        filter(
                                new Reference(BOOLEAN, "S0"),
                                semiJoin("LINEITEM_PK_PLUS_1000",
                                        "PART_PK",
                                        "S0",
                                        noDynamicFilter(),
                                        project(ImmutableMap.of("LINEITEM_PK_PLUS_1000", expression(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "LINEITEM_PK"), new Constant(BIGINT, 1000L))))),
                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_PK", "partkey"))),
                                        anyTree(
                                                tableScan("part", ImmutableMap.of("PART_PK", "partkey")))))));
    }

    @Test
    public void testExpressionPushedDownToLeftJoinSourceWhenUsingOn()
    {
        assertPlan("SELECT o.orderkey FROM orders o JOIN lineitem l ON o.orderkey + 1 < l.orderkey",
                anyTree(
                        filter(
                                comparison(LESS_THAN, new Reference(BIGINT, "expr"), new Reference(BIGINT, "LINEITEM_OK")),
                                join(INNER, builder -> builder
                                        .left(
                                                project(
                                                        ImmutableMap.of("expr", expression(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "ORDERS_OK"), new Constant(BIGINT, 1L))))),
                                                        tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                        .right(
                                                anyTree(
                                                        tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey"))))))));
    }

    @Test
    public void testExpressionPushedDownToRightJoinSourceWhenUsingOn()
    {
        assertPlan("SELECT o.orderkey FROM orders o JOIN lineitem l ON o.orderkey < l.orderkey + 1",
                anyTree(
                        filter(
                                comparison(LESS_THAN, new Reference(BIGINT, "ORDERS_OK"), new Reference(BIGINT, "expr")),
                                join(INNER, builder -> builder
                                        .addDynamicFilter("DF", "expr")
                                        .left(
                                                filter(
                                                        TRUE,
                                                        dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "ORDERS_OK").operator(LESS_THAN)),
                                                        tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                        .right(
                                                anyTree(
                                                        project(
                                                                ImmutableMap.of("expr", expression(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "LINEITEM_OK"), new Constant(BIGINT, 1L))))),
                                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))))));
    }

    @Test
    public void testExpressionNotPushedDownToLeftJoinSource()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE o.orderkey + 1 < l.orderkey",
                anyTree(filter(
                        comparison(LESS_THAN, new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "ORDERS_OK"), new Constant(BIGINT, 1L))), new Reference(BIGINT, "LINEITEM_OK")),
                        join(INNER, builder -> builder
                                .left(tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey")))
                                .right(exchange(
                                        tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey"))))))));
    }

    @Test
    public void testExpressionPushedDownToRightJoinSource()
    {
        assertPlan("SELECT o.orderkey FROM orders o, lineitem l WHERE o.orderkey < l.orderkey + 1",
                anyTree(
                        filter(
                                comparison(LESS_THAN, new Reference(BIGINT, "ORDERS_OK"), new Reference(BIGINT, "expr")),
                                join(INNER, builder -> builder
                                        .addDynamicFilter("DF", "expr")
                                        .left(
                                                filter(
                                                        TRUE,
                                                        dynamicFilters -> dynamicFilters.addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "ORDERS_OK").operator(LESS_THAN)),
                                                        tableScan("orders", ImmutableMap.of("ORDERS_OK", "orderkey"))))
                                        .right(
                                                anyTree(
                                                        project(
                                                                ImmutableMap.of("expr", expression(new Call(ADD_BIGINT, ImmutableList.of(new Reference(BIGINT, "LINEITEM_OK"), new Constant(BIGINT, 1L))))),
                                                                tableScan("lineitem", ImmutableMap.of("LINEITEM_OK", "orderkey")))))))));
    }

    @Test
    public void testDynamicFilterAliasDeDuplicated()
    {
        assertPlan(
                "SELECT f.name FROM supplier f, nation d " +
                        // 'mod' function is used in the join condition to trigger expression push-down by PushInequalityFilterExpressionBelowJoinRuleSet
                        "WHERE f.nationkey >= mod(d.nationkey, 2) AND f.suppkey >= mod(d.nationkey, 2)",
                anyTree(
                        filter(
                                new Logical(AND, ImmutableList.of(comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "nationkey"), new Reference(BIGINT, "mod")), comparison(GREATER_THAN_OR_EQUAL, new Reference(BIGINT, "suppkey"), new Reference(BIGINT, "mod")))),
                                join(INNER, builder -> builder
                                        .addDynamicFilter("DF_MOD", "mod")
                                        .left(
                                                filter(
                                                        TRUE,
                                                        dynamicFilters -> dynamicFilters
                                                                .addConsumer(consumer -> consumer.alias("DF_MOD").expression(BIGINT, "nationkey").operator(GREATER_THAN_OR_EQUAL))
                                                                .addConsumer(consumer -> consumer.alias("DF_MOD").expression(BIGINT, "suppkey").operator(GREATER_THAN_OR_EQUAL)),
                                                        tableScan("supplier", ImmutableMap.of("nationkey", "nationkey", "suppkey", "suppkey"))))
                                        .right(
                                                anyTree(
                                                        project(
                                                                ImmutableMap.of("mod", expression(new Call(MOD_BIGINT, ImmutableList.of(new Reference(BIGINT, "n_nationkey"), new Constant(BIGINT, 2L))))),
                                                                tableScan("nation", ImmutableMap.of("n_nationkey", "nationkey")))))))));
    }

    private Session noSemiJoinRewrite()
    {
        return Session.builder(getPlanTester().getDefaultSession())
                .setSystemProperty(FILTERING_SEMI_JOIN_TO_INNER, "false")
                .build();
    }
}
