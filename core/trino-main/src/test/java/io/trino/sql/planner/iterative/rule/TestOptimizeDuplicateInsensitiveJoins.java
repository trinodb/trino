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
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Cast;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.JoinNode;
import org.junit.jupiter.api.Test;

import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.spi.type.RealType.REAL;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.aggregation;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.union;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.Assignments.identity;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static java.util.function.Predicate.not;

public class TestOptimizeDuplicateInsensitiveJoins
        extends BaseRuleTest
{
    private static final TestingFunctionResolution FUNCTIONS = new TestingFunctionResolution();
    private static final ResolvedFunction RANDOM = FUNCTIONS.resolveFunction("random", fromTypes());

    @Test
    public void testNoAggregation()
    {
        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> p.join(
                        INNER,
                        p.values(p.symbol("a")),
                        p.values(p.symbol("b"))))
                .doesNotFire();
    }

    @Test
    public void testAggregation()
    {
        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> {
                    Symbol symbolA = p.symbol("a");
                    Symbol symbolB = p.symbol("b");
                    Symbol output = p.symbol("out");
                    return p.aggregation(a -> a
                            .singleGroupingSet(symbolA)
                            .addAggregation(output, PlanBuilder.aggregation("count", ImmutableList.of()), ImmutableList.of())
                            .source(p.join(
                                    INNER,
                                    p.values(symbolA),
                                    p.values(symbolB))));
                })
                .doesNotFire();
    }

    @Test
    public void testEmptyAggregation()
    {
        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> {
                    Symbol symbolA = p.symbol("a");
                    Symbol symbolB = p.symbol("b");
                    return p.aggregation(a -> a
                            .singleGroupingSet(symbolA)
                            .source(p.join(
                                    INNER,
                                    p.values(symbolA),
                                    p.values(symbolB))));
                })
                .matches(
                        aggregation(ImmutableMap.of(),
                                join(INNER, builder -> builder
                                        .left(values("A"))
                                        .right(values("B")))
                                        .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates)));
    }

    @Test
    public void testNestedJoins()
    {
        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> {
                    Symbol symbolA = p.symbol("a");
                    Symbol symbolB = p.symbol("b");
                    Symbol symbolC = p.symbol("c");
                    return p.aggregation(a -> a
                            .singleGroupingSet(symbolA)
                            .source(p.join(
                                    INNER,
                                    p.values(symbolA),
                                    p.project(identity(symbolB),
                                            p.filter(
                                                    comparison(GREATER_THAN, new Reference(INTEGER, "b"), new Constant(INTEGER, 10L)),
                                                    p.join(
                                                            INNER,
                                                            p.values(symbolB),
                                                            p.values(symbolC)))))));
                })
                .matches(
                        aggregation(ImmutableMap.of(),
                                join(INNER, builder -> builder
                                        .left(values("A"))
                                        .right(project(
                                                filter(
                                                        comparison(GREATER_THAN, new Reference(INTEGER, "B"), new Constant(INTEGER, 10L)),
                                                        join(INNER, rightJoinBuilder -> rightJoinBuilder
                                                                .left(values("B"))
                                                                .right(values("C")))
                                                                .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates)))))
                                        .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates)));
    }

    @Test
    public void testDistinguishableJoinKeys()
    {
        // 0.0 and -0.0 are equal. IS NULL cannot tell them apart, but a cast can, even of z, which is not a key:
        // it has a key's type, and a later rewrite may replace a key with an equal output.
        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> {
                    Symbol symbolA = p.symbol("a", REAL);
                    Symbol symbolB = p.symbol("b", REAL);
                    Symbol symbolC = p.symbol("c", DOUBLE);
                    Symbol symbolD = p.symbol("d", VARCHAR);
                    Symbol symbolE = p.symbol("e", DOUBLE);
                    Symbol symbolZ = p.symbol("z", REAL);
                    return p.aggregation(a -> a
                            .singleGroupingSet(symbolD)
                            .source(p.project(
                                    Assignments.of(symbolD, new Cast(symbolZ.toSymbolReference(), VARCHAR)),
                                    p.filter(
                                            new IsNull(symbolC.toSymbolReference()),
                                            p.join(
                                                    LEFT,
                                                    p.join(
                                                            LEFT,
                                                            p.values(symbolA, symbolE),
                                                            p.values(symbolB, symbolZ),
                                                            new JoinNode.EquiJoinClause(symbolA, symbolB)),
                                                    p.values(symbolC),
                                                    new JoinNode.EquiJoinClause(symbolE, symbolC))))));
                })
                .matches(
                        aggregation(ImmutableMap.of(),
                                project(
                                        filter(
                                                new IsNull(new Reference(DOUBLE, "C")),
                                                join(LEFT, builder -> builder
                                                        .equiCriteria("E", "C")
                                                        .left(join(LEFT, leftJoinBuilder -> leftJoinBuilder
                                                                .equiCriteria("A", "B")
                                                                .left(values("A", "E"))
                                                                .right(values("B", "Z")))
                                                                .with(JoinNode.class, not(JoinNode::isMaySkipOutputDuplicates)))
                                                        .right(values("C")))
                                                        .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates)))));
    }

    @Test
    public void testNondeterministicJoins()
    {
        Call randomFunction = new Call(
                tester().getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "random", ImmutableList.of()),
                ImmutableList.of());

        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> {
                    Symbol symbolA = p.symbol("a");
                    Symbol symbolB = p.symbol("b", DOUBLE);
                    Symbol symbolC = p.symbol("c");
                    return p.aggregation(a -> a
                            .singleGroupingSet(symbolA)
                            .source(p.join(
                                    INNER,
                                    p.values(symbolA),
                                    p.join(
                                            INNER,
                                            p.values(symbolB),
                                            p.values(symbolC)),
                                    comparison(GREATER_THAN, symbolB.toSymbolReference(), randomFunction))));
                })
                .matches(
                        aggregation(ImmutableMap.of(),
                                join(INNER, builder -> builder
                                        .filter(comparison(GREATER_THAN, new Reference(DOUBLE, "B"), new Call(RANDOM, ImmutableList.of())))
                                        .left(values("A"))
                                        .right(
                                                join(INNER, rightJoinBuilder -> rightJoinBuilder
                                                        .left(values("B"))
                                                        .right(values("C")))
                                                        .with(JoinNode.class, not(JoinNode::isMaySkipOutputDuplicates))))
                                        .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates)));
    }

    @Test
    public void testNondeterministicFilter()
    {
        Call randomFunction = new Call(
                tester().getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "random", ImmutableList.of()),
                ImmutableList.of());

        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> {
                    Symbol symbolA = p.symbol("a");
                    Symbol symbolB = p.symbol("b", DOUBLE);
                    return p.aggregation(a -> a
                            .singleGroupingSet(symbolA)
                            .source(p.filter(comparison(GREATER_THAN, symbolB.toSymbolReference(), randomFunction),
                                    p.join(
                                            INNER,
                                            p.values(symbolA),
                                            p.values(symbolB)))));
                })
                .doesNotFire();
    }

    @Test
    public void testNondeterministicProjection()
    {
        Call randomFunction = new Call(
                tester().getMetadata().resolveBuiltinFunction(getCharVarcharCoercion(TEST_SESSION), "random", ImmutableList.of()),
                ImmutableList.of());

        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> {
                    Symbol symbolA = p.symbol("a");
                    Symbol symbolB = p.symbol("b");
                    Symbol symbolC = p.symbol("c", DOUBLE);
                    return p.aggregation(a -> a
                            .singleGroupingSet(symbolA)
                            .source(p.project(
                                    Assignments.builder()
                                            .putIdentity(symbolA)
                                            .put(symbolC, randomFunction)
                                            .build(),
                                    p.join(
                                            INNER,
                                            p.values(symbolA),
                                            p.values(symbolB)))));
                })
                .doesNotFire();
    }

    @Test
    public void testUnion()
    {
        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> {
                    Symbol symbolA = p.symbol("a");
                    Symbol symbolB = p.symbol("b");
                    Symbol symbolC = p.symbol("c");
                    Symbol symbolD = p.symbol("d");
                    Symbol symbolE = p.symbol("e");
                    return p.aggregation(a -> a
                            .singleGroupingSet(symbolE)
                            .source(p.union(
                                    ImmutableListMultimap.<Symbol, Symbol>builder()
                                            .put(symbolE, symbolA)
                                            .put(symbolE, symbolC)
                                            .build(),
                                    ImmutableList.of(
                                            p.join(
                                                    INNER,
                                                    p.values(symbolA),
                                                    p.values(symbolB)),
                                            p.join(
                                                    INNER,
                                                    p.values(symbolC),
                                                    p.values(symbolD))))));
                })
                .matches(
                        aggregation(ImmutableMap.of(), union(
                                join(INNER, builder -> builder
                                        .left(values("A"))
                                        .right(values("B")))
                                        .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates),
                                join(INNER, builder -> builder
                                        .left(values("C"))
                                        .right(values("D")))
                                        .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates))));
    }

    @Test
    public void testDistinguishingSymbolNotFromUnion()
    {
        // the cast above reads x, which the union does not output
        tester().assertThat(new OptimizeDuplicateInsensitiveJoins())
                .on(p -> {
                    Symbol symbolA = p.symbol("a");
                    Symbol symbolB = p.symbol("b");
                    Symbol symbolC = p.symbol("c");
                    Symbol symbolE = p.symbol("e");
                    Symbol symbolX = p.symbol("x", DOUBLE);
                    Symbol symbolY = p.symbol("y", VARCHAR);
                    return p.aggregation(a -> a
                            .singleGroupingSet(symbolY)
                            .source(p.project(
                                    Assignments.of(symbolY, new Cast(symbolX.toSymbolReference(), VARCHAR)),
                                    p.join(
                                            INNER,
                                            p.values(symbolX),
                                            p.union(
                                                    ImmutableListMultimap.<Symbol, Symbol>builder()
                                                            .put(symbolE, symbolA)
                                                            .put(symbolE, symbolC)
                                                            .build(),
                                                    ImmutableList.of(
                                                            p.join(
                                                                    INNER,
                                                                    p.values(symbolA),
                                                                    p.values(symbolB)),
                                                            p.values(symbolC)))))));
                })
                .matches(
                        aggregation(ImmutableMap.of(),
                                project(
                                        join(INNER, builder -> builder
                                                .left(values("X"))
                                                .right(union(
                                                        join(INNER, unionJoinBuilder -> unionJoinBuilder
                                                                .left(values("A"))
                                                                .right(values("B")))
                                                                .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates),
                                                        values("C"))))
                                                .with(JoinNode.class, JoinNode::isMaySkipOutputDuplicates))));
    }
}
