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
package io.trino.sql.planner.iterative.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import org.junit.jupiter.api.Test;

import java.util.List;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.ir.ComparisonOperator.NOT_EQUAL;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregationFunction;
import static io.trino.sql.planner.assertions.PlanMatchPattern.assignUniqueId;
import static io.trino.sql.planner.assertions.PlanMatchPattern.expression;
import static io.trino.sql.planner.assertions.PlanMatchPattern.node;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.singleGroupingSet;
import static io.trino.sql.planner.assertions.PlanMatchPattern.strictProject;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.iterative.rule.test.PlanBuilder.aggregation;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.PARTITIONED;
import static io.trino.sql.planner.plan.JoinNode.DistributionType.REPLICATED;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;

public class TestRemoveGroupingKeysDeterminedByUniqueId
        extends BaseRuleTest
{
    @Test
    public void testDecorrelatedSubquery()
    {
        tester().assertThat(new RemoveGroupingKeysDeterminedByUniqueId(tester().getPlannerContext()))
                .on(p -> {
                    Symbol unique = p.symbol("unique", BIGINT);
                    Symbol a = p.symbol("a", BIGINT);
                    Symbol b = p.symbol("b", VARCHAR);
                    Symbol d = p.symbol("d", DOUBLE);
                    Symbol exists = p.symbol("exists", BOOLEAN);
                    Symbol c = p.symbol("c", BIGINT);
                    return p.aggregation(builder -> builder
                            .singleGroupingSet(a, b, d, exists, unique)
                            .addAggregation(p.symbol("count", BIGINT), aggregation("count", List.of()), List.of())
                            .source(p.join(
                                    LEFT,
                                    p.assignUniqueId(
                                            unique,
                                            p.project(
                                                    Assignments.builder()
                                                            .putIdentity(a)
                                                            .putIdentity(b)
                                                            .putIdentity(d)
                                                            .put(exists, new Constant(BOOLEAN, true))
                                                            .build(),
                                                    p.filter(
                                                            comparison(NOT_EQUAL, a.toSymbolReference(), new Constant(BIGINT, 0L)),
                                                            p.values(a, b, d)))),
                                    p.values(c),
                                    comparison(NOT_EQUAL, a.toSymbolReference(), c.toSymbolReference()))));
                })
                .matches(strictProject(
                        ImmutableMap.of(
                                "unique", expression(new Reference(BIGINT, "unique")),
                                "a", expression(new Reference(BIGINT, "a_value")),
                                "b", expression(new Reference(VARCHAR, "b_value")),
                                "d", expression(new Reference(DOUBLE, "d_value")),
                                "exists", expression(new Reference(BOOLEAN, "exists_value")),
                                "count", expression(new Reference(BIGINT, "count"))),
                        aggregation(
                                singleGroupingSet("unique"),
                                ImmutableMap.of(
                                        "count", aggregationFunction("count", ImmutableList.of()),
                                        "a_value", aggregationFunction("any_value", ImmutableList.of("a")),
                                        "b_value", aggregationFunction("any_value", ImmutableList.of("b")),
                                        "d_value", aggregationFunction("any_value", ImmutableList.of("d")),
                                        "exists_value", aggregationFunction("any_value", ImmutableList.of("exists"))),
                                node(JoinNode.class, assignUniqueId("unique", project(ImmutableMap.of("exists", expression(new Constant(BOOLEAN, true))), node(FilterNode.class, values("a", "b", "d")))), values("c")))));
    }

    @Test
    public void testKeysOfOtherJoinSide()
    {
        // c is equal to a in all rows of the inner join
        tester().assertThat(new RemoveGroupingKeysDeterminedByUniqueId(tester().getPlannerContext()))
                .on(p -> {
                    Symbol unique = p.symbol("unique", BIGINT);
                    Symbol a = p.symbol("a", BIGINT);
                    Symbol c = p.symbol("c", BIGINT);
                    Symbol e = p.symbol("e", BIGINT);
                    return p.aggregation(builder -> builder
                            .singleGroupingSet(unique, c, e)
                            .source(p.join(
                                    INNER,
                                    REPLICATED,
                                    p.values(c, e),
                                    p.assignUniqueId(unique, p.values(a)),
                                    new EquiJoinClause(c, a))));
                })
                .matches(strictProject(
                        ImmutableMap.of(
                                "unique", expression(new Reference(BIGINT, "unique")),
                                "c", expression(new Reference(BIGINT, "c_value")),
                                "e", expression(new Reference(BIGINT, "e"))),
                        aggregation(
                                singleGroupingSet("unique", "e"),
                                ImmutableMap.of("c_value", aggregationFunction("any_value", ImmutableList.of("c"))),
                                node(JoinNode.class, values("c", "e"), assignUniqueId("unique", values("a"))))));

        // c is null in rows of a that have no match
        tester().assertThat(new RemoveGroupingKeysDeterminedByUniqueId(tester().getPlannerContext()))
                .on(p -> {
                    Symbol unique = p.symbol("unique", BIGINT);
                    Symbol a = p.symbol("a", BIGINT);
                    Symbol c = p.symbol("c", BIGINT);
                    return p.aggregation(builder -> builder
                            .singleGroupingSet(unique, c)
                            .source(p.join(
                                    LEFT,
                                    p.assignUniqueId(unique, p.values(a)),
                                    p.values(c),
                                    new EquiJoinClause(a, c))));
                })
                .doesNotFire();

        // the unique id is null in rows of a that have no match
        tester().assertThat(new RemoveGroupingKeysDeterminedByUniqueId(tester().getPlannerContext()))
                .on(p -> {
                    Symbol unique = p.symbol("unique", BIGINT);
                    Symbol a = p.symbol("a", BIGINT);
                    Symbol c = p.symbol("c", BIGINT);
                    return p.aggregation(builder -> builder
                            .singleGroupingSet(unique, a)
                            .source(p.join(
                                    LEFT,
                                    p.values(a),
                                    p.assignUniqueId(unique, p.values(c)),
                                    new EquiJoinClause(a, c))));
                })
                .doesNotFire();
    }

    @Test
    public void testKeepPartitioningKeys()
    {
        tester().assertThat(new RemoveGroupingKeysDeterminedByUniqueId(tester().getPlannerContext()))
                .on(p -> {
                    Symbol unique = p.symbol("unique", BIGINT);
                    Symbol a = p.symbol("a", BIGINT);
                    Symbol b = p.symbol("b", VARCHAR);
                    Symbol c = p.symbol("c", BIGINT);
                    return p.aggregation(builder -> builder
                            .singleGroupingSet(unique, a, b)
                            .source(p.join(
                                    INNER,
                                    PARTITIONED,
                                    p.assignUniqueId(unique, p.values(a, b)),
                                    p.values(c),
                                    new EquiJoinClause(a, c))));
                })
                .matches(strictProject(
                        ImmutableMap.of(
                                "unique", expression(new Reference(BIGINT, "unique")),
                                "a", expression(new Reference(BIGINT, "a")),
                                "b", expression(new Reference(VARCHAR, "b_value"))),
                        aggregation(
                                singleGroupingSet("unique", "a"),
                                ImmutableMap.of("b_value", aggregationFunction("any_value", ImmutableList.of("b"))),
                                node(JoinNode.class, assignUniqueId("unique", values("a", "b")), values("c")))));
    }

    @Test
    public void testDoesNotFire()
    {
        // not a unique id
        tester().assertThat(new RemoveGroupingKeysDeterminedByUniqueId(tester().getPlannerContext()))
                .on(p -> {
                    Symbol unique = p.symbol("unique", BIGINT);
                    Symbol a = p.symbol("a", BIGINT);
                    return p.aggregation(builder -> builder
                            .singleGroupingSet(unique, a)
                            .source(p.values(unique, a)));
                })
                .doesNotFire();

        // the unique id is computed
        tester().assertThat(new RemoveGroupingKeysDeterminedByUniqueId(tester().getPlannerContext()))
                .on(p -> {
                    Symbol unique = p.symbol("unique", BIGINT);
                    Symbol modulo = p.symbol("modulo", BIGINT);
                    Symbol a = p.symbol("a", BIGINT);
                    return p.aggregation(builder -> builder
                            .singleGroupingSet(modulo, a)
                            .source(p.project(
                                    Assignments.builder()
                                            .putIdentity(a)
                                            .put(modulo, new Constant(BIGINT, 1L))
                                            .build(),
                                    p.assignUniqueId(unique, p.values(a)))));
                })
                .doesNotFire();

        // unique ids of different sources are merged
        tester().assertThat(new RemoveGroupingKeysDeterminedByUniqueId(tester().getPlannerContext()))
                .on(p -> {
                    Symbol unique = p.symbol("unique", BIGINT);
                    Symbol a = p.symbol("a", BIGINT);
                    Symbol unique1 = p.symbol("unique1", BIGINT);
                    Symbol a1 = p.symbol("a1", BIGINT);
                    Symbol unique2 = p.symbol("unique2", BIGINT);
                    Symbol a2 = p.symbol("a2", BIGINT);
                    return p.aggregation(builder -> builder
                            .singleGroupingSet(unique, a)
                            .source(p.union(
                                    ImmutableListMultimap.<Symbol, Symbol>builder()
                                            .putAll(unique, unique1, unique2)
                                            .putAll(a, a1, a2)
                                            .build(),
                                    ImmutableList.of(
                                            p.assignUniqueId(unique1, p.values(a1)),
                                            p.assignUniqueId(unique2, p.values(a2))))));
                })
                .doesNotFire();

        // c is a column of the other side of the join
        tester().assertThat(new RemoveGroupingKeysDeterminedByUniqueId(tester().getPlannerContext()))
                .on(p -> {
                    Symbol unique = p.symbol("unique", BIGINT);
                    Symbol a = p.symbol("a", BIGINT);
                    Symbol c = p.symbol("c", BIGINT);
                    return p.aggregation(builder -> builder
                            .singleGroupingSet(unique, c)
                            .source(p.join(
                                    INNER,
                                    p.assignUniqueId(unique, p.values(a)),
                                    p.values(c),
                                    comparison(NOT_EQUAL, a.toSymbolReference(), c.toSymbolReference()))));
                })
                .doesNotFire();
    }
}
