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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.spi.connector.SortOrder;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.OrderingScheme;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.assertions.ExpectedValueProvider;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.iterative.rule.test.BaseRuleTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DataOrganizationSpecification;
import io.trino.sql.planner.plan.FrameBoundType;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.WindowFrameType;
import io.trino.sql.planner.plan.WindowNode;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Optional;
import java.util.stream.Collectors;

import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.IntegerType.INTEGER;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.assertions.PlanMatchPattern.specification;
import static io.trino.sql.planner.assertions.PlanMatchPattern.strictProject;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.assertions.PlanMatchPattern.window;
import static io.trino.sql.planner.assertions.PlanMatchPattern.windowFunction;
import static io.trino.sql.planner.plan.FrameExclusion.NO_OTHERS;
import static io.trino.sql.planner.plan.WindowNode.Frame.DEFAULT_FRAME;

public class TestMergeAdjacentWindows
        extends BaseRuleTest
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final ResolvedFunction AVG = FUNCTION_RESOLUTION.resolveFunction("avg", fromTypes(DOUBLE));
    private static final ResolvedFunction SUM = FUNCTION_RESOLUTION.resolveFunction("sum", fromTypes(DOUBLE));
    private static final ResolvedFunction LAG = FUNCTION_RESOLUTION.resolveFunction("lag", fromTypes(DOUBLE));

    private static final String columnAAlias = "ALIAS_A";
    private static final ExpectedValueProvider<DataOrganizationSpecification> specificationA =
            specification(ImmutableList.of(columnAAlias), ImmutableList.of(), ImmutableMap.of());

    @Test
    public void testPlanWithoutWindowNode()
    {
        tester().assertThat(new GatherAndMergeWindows.MergeAdjacentWindowsOverProjects(0))
                .on(p -> p.values(p.symbol("a")))
                .doesNotFire();
    }

    @Test
    public void testPlanWithSingleWindowNode()
    {
        tester().assertThat(new GatherAndMergeWindows.MergeAdjacentWindowsOverProjects(0))
                .on(p ->
                        p.window(
                                newWindowNodeSpecification(p, "a"),
                                ImmutableMap.of(p.symbol("avg_1"), newWindowNodeFunction(AVG, "a")),
                                p.values(p.symbol("a"))))
                .doesNotFire();
    }

    @Test
    public void testDistinctAdjacentWindowSpecifications()
    {
        tester().assertThat(new GatherAndMergeWindows.MergeAdjacentWindowsOverProjects(0))
                .on(p ->
                        p.window(
                                newWindowNodeSpecification(p, "a"),
                                ImmutableMap.of(p.symbol("avg_1"), newWindowNodeFunction(AVG, "a")),
                                p.window(
                                        newWindowNodeSpecification(p, "b"),
                                        ImmutableMap.of(p.symbol("sum_1"), newWindowNodeFunction(SUM, "b")),
                                        p.values(p.symbol("b")))))
                .doesNotFire();
    }

    @Test
    public void testIntermediateNonProjectNode()
    {
        tester().assertThat(new GatherAndMergeWindows.MergeAdjacentWindowsOverProjects(1))
                .on(p ->
                        p.window(
                                newWindowNodeSpecification(p, "a"),
                                ImmutableMap.of(p.symbol("avg_2"), newWindowNodeFunction(AVG, "a")),
                                p.filter(
                                        comparison(GREATER_THAN, new Reference(INTEGER, "a"), new Constant(INTEGER, 5L)),
                                        p.window(
                                                newWindowNodeSpecification(p, "a"),
                                                ImmutableMap.of(p.symbol("avg_1"), newWindowNodeFunction(AVG, "a")),
                                                p.values(p.symbol("a"))))))
                .doesNotFire();
    }

    @Test
    public void testDependentAdjacentWindowsIdenticalSpecifications()
    {
        tester().assertThat(new GatherAndMergeWindows.MergeAdjacentWindowsOverProjects(0))
                .on(p ->
                        p.window(
                                newWindowNodeSpecification(p, "a"),
                                ImmutableMap.of(p.symbol("avg_1", DOUBLE), newWindowNodeFunction(AVG, "avg_2")),
                                p.window(
                                        newWindowNodeSpecification(p, "a"),
                                        ImmutableMap.of(p.symbol("avg_2", DOUBLE), newWindowNodeFunction(AVG, "a")),
                                        p.values(p.symbol("a", BIGINT)))))
                .doesNotFire();
    }

    @Test
    public void testDependentAdjacentWindowsDistinctSpecifications()
    {
        tester().assertThat(new GatherAndMergeWindows.MergeAdjacentWindowsOverProjects(0))
                .on(p ->
                        p.window(
                                newWindowNodeSpecification(p, "a"),
                                ImmutableMap.of(p.symbol("avg_1"), newWindowNodeFunction(AVG, "avg_2")),
                                p.window(
                                        newWindowNodeSpecification(p, "b"),
                                        ImmutableMap.of(p.symbol("avg_2"), newWindowNodeFunction(AVG, "a")),
                                        p.values(p.symbol("a"), p.symbol("b")))))
                .doesNotFire();
    }

    @Test
    public void testIdenticalAdjacentWindowSpecifications()
    {
        tester().assertThat(new GatherAndMergeWindows.MergeAdjacentWindowsOverProjects(0))
                .on(p ->
                        p.window(
                                newWindowNodeSpecification(new Symbol(DOUBLE, "a")),
                                ImmutableMap.of(p.symbol("avg_1", DOUBLE), newWindowNodeFunction(AVG, new Symbol(DOUBLE, "a"))),
                                p.window(
                                        newWindowNodeSpecification(new Symbol(DOUBLE, "a")),
                                        ImmutableMap.of(p.symbol("sum_1", DOUBLE), newWindowNodeFunction(SUM, new Symbol(DOUBLE, "a"))),
                                        p.values(p.symbol("a", DOUBLE)))))
                .matches(
                        window(windowMatcherBuilder -> windowMatcherBuilder
                                        .specification(specificationA)
                                        .addFunction(windowFunction(AVG.signature().getName().functionName(), ImmutableList.of(columnAAlias), DEFAULT_FRAME))
                                        .addFunction(windowFunction(SUM.signature().getName().functionName(), ImmutableList.of(columnAAlias), DEFAULT_FRAME)),
                                values(ImmutableMap.of(columnAAlias, 0))));
    }

    @Test
    public void testIntermediateProjectNodes()
    {
        String oneAlias = "ALIAS_one";
        String unusedAlias = "ALIAS_unused";
        String lagOutputAlias = "ALIAS_lagOutput";
        String avgOutputAlias = "ALIAS_avgOutput";

        tester().assertThat(new GatherAndMergeWindows.MergeAdjacentWindowsOverProjects(2))
                .on(p ->
                        p.window(
                                newWindowNodeSpecification(new Symbol(DOUBLE, "a")),
                                ImmutableMap.of(p.symbol("lagOutput"), newWindowNodeFunction(LAG, new Symbol(DOUBLE, "a"), new Symbol(INTEGER, "one"))),
                                p.project(
                                        Assignments.builder()
                                                .put(p.symbol("one", INTEGER), new Constant(INTEGER, 1L))
                                                .putIdentities(ImmutableList.of(new Symbol(DOUBLE, "a"), p.symbol("avgOutput", DOUBLE)))
                                                .build(),
                                        p.project(
                                                Assignments.identity(new Symbol(DOUBLE, "a"), p.symbol("avgOutput", DOUBLE), p.symbol("unused")),
                                                p.window(
                                                        newWindowNodeSpecification(new Symbol(DOUBLE, "a")),
                                                        ImmutableMap.of(p.symbol("avgOutput", DOUBLE), newWindowNodeFunction(AVG, "a")),
                                                        p.values(p.symbol("a", DOUBLE), p.symbol("unused")))))))
                .matches(
                        strictProject(
                                ImmutableMap.of(
                                        columnAAlias, PlanMatchPattern.expression(new Reference(BIGINT, columnAAlias)),
                                        oneAlias, PlanMatchPattern.expression(new Reference(BIGINT, oneAlias)),
                                        lagOutputAlias, PlanMatchPattern.expression(new Reference(DOUBLE, lagOutputAlias)),
                                        avgOutputAlias, PlanMatchPattern.expression(new Reference(DOUBLE, avgOutputAlias))),
                                window(windowMatcherBuilder -> windowMatcherBuilder
                                                .specification(specificationA)
                                                .addFunction(lagOutputAlias, windowFunction(LAG.signature().getName().functionName(), ImmutableList.of(columnAAlias, oneAlias), DEFAULT_FRAME))
                                                .addFunction(avgOutputAlias, windowFunction(AVG.signature().getName().functionName(), ImmutableList.of(columnAAlias), DEFAULT_FRAME)),
                                        strictProject(
                                                ImmutableMap.of(
                                                        oneAlias, PlanMatchPattern.expression(new Constant(INTEGER, 1L)),
                                                        columnAAlias, PlanMatchPattern.expression(new Reference(BIGINT, columnAAlias)),
                                                        unusedAlias, PlanMatchPattern.expression(new Reference(BIGINT, unusedAlias))),
                                                strictProject(
                                                        ImmutableMap.of(
                                                                columnAAlias, PlanMatchPattern.expression(new Reference(BIGINT, columnAAlias)),
                                                                unusedAlias, PlanMatchPattern.expression(new Reference(BIGINT, unusedAlias))),
                                                        values(columnAAlias, unusedAlias))))));
    }

    @Test
    public void testChainSortsAndMergesInSinglePass()
    {
        String columnBAlias = "ALIAS_B";
        String columnCAlias = "ALIAS_C";
        ExpectedValueProvider<DataOrganizationSpecification> specificationB =
                specification(ImmutableList.of(columnBAlias), ImmutableList.of(), ImmutableMap.of());
        ExpectedValueProvider<DataOrganizationSpecification> specificationC =
                specification(ImmutableList.of(columnCAlias), ImmutableList.of(), ImmutableMap.of());

        // Bottom-to-top: spec C -> spec A (sum_1) -> spec B -> identity project (drops unused) -> spec A (avg_1)
        // Expected in one pass: restrictOutputs -> spec C -> spec B -> merged spec A (avg_1, sum_1) -> values
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol a = p.symbol("a", DOUBLE);
                    Symbol b = p.symbol("b", DOUBLE);
                    Symbol c = p.symbol("c", DOUBLE);
                    Symbol unused = p.symbol("unused", BIGINT);
                    Symbol avg1 = p.symbol("avg_1", DOUBLE);
                    Symbol sum1 = p.symbol("sum_1", DOUBLE);
                    Symbol avg2 = p.symbol("avg_2", DOUBLE);
                    Symbol sum2 = p.symbol("sum_2", DOUBLE);
                    return p.window(
                            newWindowNodeSpecification(a),
                            ImmutableMap.of(avg1, newWindowNodeFunction(AVG, a)),
                            p.project(
                                    Assignments.identity(a, b, c, sum1, avg2, sum2),
                                    p.window(
                                            newWindowNodeSpecification(b),
                                            ImmutableMap.of(avg2, newWindowNodeFunction(AVG, b)),
                                            p.window(
                                                    newWindowNodeSpecification(a),
                                                    ImmutableMap.of(sum1, newWindowNodeFunction(SUM, a)),
                                                    p.window(
                                                            newWindowNodeSpecification(c),
                                                            ImmutableMap.of(sum2, newWindowNodeFunction(SUM, c)),
                                                            p.values(a, b, c, unused))))));
                })
                .matches(
                        strictProject(
                                ImmutableMap.of(
                                        columnAAlias, PlanMatchPattern.expression(new Reference(DOUBLE, columnAAlias)),
                                        columnBAlias, PlanMatchPattern.expression(new Reference(DOUBLE, columnBAlias)),
                                        columnCAlias, PlanMatchPattern.expression(new Reference(DOUBLE, columnCAlias)),
                                        "SUM_1", PlanMatchPattern.expression(new Reference(DOUBLE, "SUM_1")),
                                        "AVG_2", PlanMatchPattern.expression(new Reference(DOUBLE, "AVG_2")),
                                        "SUM_2", PlanMatchPattern.expression(new Reference(DOUBLE, "SUM_2")),
                                        "AVG_1", PlanMatchPattern.expression(new Reference(DOUBLE, "AVG_1"))),
                                window(windowMatcherBuilder -> windowMatcherBuilder
                                                .specification(specificationC)
                                                .addFunction("SUM_2", windowFunction("sum", ImmutableList.of(columnCAlias), DEFAULT_FRAME)),
                                        window(windowMatcherBuilder -> windowMatcherBuilder
                                                        .specification(specificationB)
                                                        .addFunction("AVG_2", windowFunction("avg", ImmutableList.of(columnBAlias), DEFAULT_FRAME)),
                                                window(windowMatcherBuilder -> windowMatcherBuilder
                                                                .specification(specificationA)
                                                                .addFunction("AVG_1", windowFunction("avg", ImmutableList.of(columnAAlias), DEFAULT_FRAME))
                                                                .addFunction("SUM_1", windowFunction("sum", ImmutableList.of(columnAAlias), DEFAULT_FRAME)),
                                                        values(ImmutableMap.of(columnAAlias, 0, columnBAlias, 1, columnCAlias, 2, "UNUSED", 3)))))));
    }

    @Test
    public void testChainDoesNotFireWhenAlreadySortedAndMerged()
    {
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol a = p.symbol("a", DOUBLE);
                    Symbol b = p.symbol("b", DOUBLE);
                    Symbol c = p.symbol("c", DOUBLE);
                    Symbol w1 = p.symbol("w_1", DOUBLE);
                    Symbol w2 = p.symbol("w_2", DOUBLE);
                    Symbol w3 = p.symbol("w_3", DOUBLE);
                    return p.window(
                            newWindowNodeSpecification(c),
                            ImmutableMap.of(w3, newWindowNodeFunction(AVG, c)),
                            p.project(
                                    Assignments.identity(c, w1, w2),
                                    p.window(
                                            newWindowNodeSpecification(b),
                                            ImmutableMap.of(w2, newWindowNodeFunction(AVG, b)),
                                            p.window(
                                                    newWindowNodeSpecification(a),
                                                    ImmutableMap.of(w1, newWindowNodeFunction(AVG, a)),
                                                    p.values(a, b, c)))));
                })
                .doesNotFire();
    }

    @Test
    public void testChainRespectsPartitionOrderAndFrameBoundDependencies()
    {
        // 1. Partition-by dependency: upper window partitions by lower window's output
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol z = p.symbol("z", DOUBLE);
                    Symbol aOut = p.symbol("a_out", DOUBLE);
                    Symbol topOut = p.symbol("top_out", DOUBLE);
                    return p.window(
                            newWindowNodeSpecification(aOut),
                            ImmutableMap.of(topOut, newWindowNodeFunction(AVG, z)),
                            p.window(
                                    newWindowNodeSpecification(z),
                                    ImmutableMap.of(aOut, newWindowNodeFunction(AVG, z)),
                                    p.values(z)));
                })
                .doesNotFire();

        // 2. Order-by dependency: upper window orders by lower window's output
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol a = p.symbol("a", DOUBLE);
                    Symbol z = p.symbol("z", DOUBLE);
                    Symbol wOut = p.symbol("w_out", DOUBLE);
                    Symbol topOut = p.symbol("top_out", DOUBLE);
                    DataOrganizationSpecification orderedSpec = new DataOrganizationSpecification(
                            ImmutableList.of(a),
                            Optional.of(new OrderingScheme(ImmutableList.of(wOut), ImmutableMap.of(wOut, SortOrder.ASC_NULLS_LAST))));
                    return p.window(
                            orderedSpec,
                            ImmutableMap.of(topOut, newWindowNodeFunction(AVG, a)),
                            p.window(
                                    newWindowNodeSpecification(z),
                                    ImmutableMap.of(wOut, newWindowNodeFunction(AVG, z)),
                                    p.values(a, z)));
                })
                .doesNotFire();

        // 3. Frame-bound dependency: upper window's frame startValue references lower window's output
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol a = p.symbol("a", DOUBLE);
                    Symbol z = p.symbol("z", DOUBLE);
                    Symbol frameStart = p.symbol("frame_start", BIGINT);
                    Symbol topOut = p.symbol("top_out", DOUBLE);
                    WindowNode.Frame dependentFrame = new WindowNode.Frame(
                            WindowFrameType.ROWS,
                            FrameBoundType.PRECEDING,
                            Optional.of(frameStart),
                            Optional.empty(),
                            FrameBoundType.CURRENT_ROW,
                            Optional.empty(),
                            Optional.empty(),
                            NO_OTHERS);
                    WindowNode.Function dependentFunction = new WindowNode.Function(
                            AVG,
                            ImmutableList.of(a.toSymbolReference()),
                            Optional.empty(),
                            dependentFrame,
                            false,
                            false);
                    return p.window(
                            newWindowNodeSpecification(a),
                            ImmutableMap.of(topOut, dependentFunction),
                            p.window(
                                    newWindowNodeSpecification(z),
                                    ImmutableMap.of(frameStart, newWindowNodeFunction(SUM, z)),
                                    p.values(a, z)));
                })
                .doesNotFire();
    }

    @Test
    public void testChainDoesNotMergeEqualSpecDependentWindows()
    {
        // Two equal-spec dependent windows: must not merge
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol a = p.symbol("a", DOUBLE);
                    Symbol avg1 = p.symbol("avg_1", DOUBLE);
                    Symbol avg2 = p.symbol("avg_2", DOUBLE);
                    return p.window(
                            newWindowNodeSpecification(a),
                            ImmutableMap.of(avg2, newWindowNodeFunction(AVG, avg1)),
                            p.window(
                                    newWindowNodeSpecification(a),
                                    ImmutableMap.of(avg1, newWindowNodeFunction(AVG, a)),
                                    p.values(a)));
                })
                .doesNotFire();

        // Three equal-spec windows: w1 (independent), w2 (independent), w3 (depends on w1, not w2).
        // w1 and w2 merge, while w3 MUST remain in a separate WindowNode above them.
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol a = p.symbol("a", DOUBLE);
                    Symbol w1 = p.symbol("w_1", DOUBLE);
                    Symbol w2 = p.symbol("w_2", DOUBLE);
                    Symbol w3 = p.symbol("w_3", DOUBLE);
                    return new WindowNode(
                            new PlanNodeId("w3"),
                            new WindowNode(
                                    new PlanNodeId("w2"),
                                    new WindowNode(
                                            new PlanNodeId("w1"),
                                            p.values(a),
                                            newWindowNodeSpecification(a),
                                            ImmutableMap.of(w1, newWindowNodeFunction(AVG, a)),
                                            ImmutableSet.of(),
                                            0),
                                    newWindowNodeSpecification(a),
                                    ImmutableMap.of(w2, newWindowNodeFunction(SUM, a)),
                                    ImmutableSet.of(),
                                    0),
                            newWindowNodeSpecification(a),
                            ImmutableMap.of(w3, newWindowNodeFunction(AVG, w1)),
                            ImmutableSet.of(),
                            0);
                })
                .matches(
                        window(windowMatcherBuilder -> windowMatcherBuilder
                                        .specification(specificationA)
                                        .addFunction(windowFunction("avg", ImmutableList.of("W_1"), DEFAULT_FRAME)),
                                window(windowMatcherBuilder -> windowMatcherBuilder
                                                .specification(specificationA)
                                                .addFunction("W_1", windowFunction("avg", ImmutableList.of(columnAAlias), DEFAULT_FRAME))
                                                .addFunction(windowFunction("sum", ImmutableList.of(columnAAlias), DEFAULT_FRAME)),
                                        values(ImmutableMap.of(columnAAlias, 0)))));
    }

    @Test
    public void testChainStopsAtNonIdentityProject()
    {
        // Chain at top window stops at non-identity ProjectNode (one = 1), leaving it to pairwise rules
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol a = p.symbol("a", DOUBLE);
                    Symbol b = p.symbol("b", DOUBLE);
                    Symbol c = p.symbol("c", DOUBLE);
                    Symbol one = p.symbol("one", INTEGER);
                    return p.window(
                            newWindowNodeSpecification(a),
                            ImmutableMap.of(p.symbol("w_top", DOUBLE), newWindowNodeFunction(AVG, a)),
                            p.project(
                                    Assignments.builder()
                                            .put(one, new Constant(INTEGER, 1L))
                                            .putIdentities(ImmutableList.of(a, b, c))
                                            .build(),
                                    p.window(
                                            newWindowNodeSpecification(c),
                                            ImmutableMap.of(p.symbol("w_mid", DOUBLE), newWindowNodeFunction(SUM, c)),
                                            p.window(
                                                    newWindowNodeSpecification(b),
                                                    ImmutableMap.of(p.symbol("w_bot", DOUBLE), newWindowNodeFunction(AVG, b)),
                                                    p.values(a, b, c)))));
                })
                .doesNotFire();
    }

    @Test
    public void testChainPreservesPrePartitionedInputsAndPreSortedOrderPrefix()
    {
        String columnBAlias = "ALIAS_B";
        String columnCAlias = "ALIAS_C";
        ExpectedValueProvider<DataOrganizationSpecification> orderedSpecA =
                specification(ImmutableList.of(columnAAlias), ImmutableList.of(columnBAlias), ImmutableMap.of(columnBAlias, SortOrder.ASC_NULLS_LAST));
        ExpectedValueProvider<DataOrganizationSpecification> specC =
                specification(ImmutableList.of(columnCAlias), ImmutableList.of(), ImmutableMap.of());

        // 1. Reordering preserves each window's prePartitionedInputs and preSortedOrderPrefix
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol a = p.symbol("a", DOUBLE);
                    Symbol b = p.symbol("b", DOUBLE);
                    Symbol c = p.symbol("c", DOUBLE);
                    DataOrganizationSpecification specAWithOrder = new DataOrganizationSpecification(
                            ImmutableList.of(a),
                            Optional.of(new OrderingScheme(ImmutableList.of(b), ImmutableMap.of(b, SortOrder.ASC_NULLS_LAST))));
                    return new WindowNode(
                            new PlanNodeId("w_a"),
                            new WindowNode(
                                    new PlanNodeId("w_c"),
                                    p.values(a, b, c),
                                    newWindowNodeSpecification(c),
                                    ImmutableMap.of(p.symbol("sum_c", DOUBLE), newWindowNodeFunction(SUM, c)),
                                    ImmutableSet.of(c),
                                    0),
                            specAWithOrder,
                            ImmutableMap.of(p.symbol("avg_a", DOUBLE), newWindowNodeFunction(AVG, a)),
                            ImmutableSet.of(a),
                            1);
                })
                .matches(
                        window(windowMatcherBuilder -> windowMatcherBuilder
                                        .specification(specC)
                                        .prePartitionedInputs(ImmutableSet.of(columnCAlias))
                                        .preSortedOrderPrefix(0)
                                        .addFunction(windowFunction("sum", ImmutableList.of(columnCAlias), DEFAULT_FRAME)),
                                window(windowMatcherBuilder -> windowMatcherBuilder
                                                .specification(orderedSpecA)
                                                .prePartitionedInputs(ImmutableSet.of(columnAAlias))
                                                .preSortedOrderPrefix(1)
                                                .addFunction(windowFunction("avg", ImmutableList.of(columnAAlias), DEFAULT_FRAME)),
                                        values(ImmutableMap.of(columnAAlias, 0, columnBAlias, 1, columnCAlias, 2)))));

        // 2. Merging preserves the upper node's prePartitionedInputs and preSortedOrderPrefix
        tester().assertThat(new GatherAndMergeWindows.GatherAndMergeWindowChain())
                .on(p -> {
                    Symbol a = p.symbol("a", DOUBLE);
                    Symbol b = p.symbol("b", DOUBLE);
                    DataOrganizationSpecification specAWithOrder = new DataOrganizationSpecification(
                            ImmutableList.of(a),
                            Optional.of(new OrderingScheme(ImmutableList.of(b), ImmutableMap.of(b, SortOrder.ASC_NULLS_LAST))));
                    return new WindowNode(
                            new PlanNodeId("w2"),
                            new WindowNode(
                                    new PlanNodeId("w1"),
                                    p.values(a, b),
                                    specAWithOrder,
                                    ImmutableMap.of(p.symbol("sum_1", DOUBLE), newWindowNodeFunction(SUM, a)),
                                    ImmutableSet.of(),
                                    0),
                            specAWithOrder,
                            ImmutableMap.of(p.symbol("avg_1", DOUBLE), newWindowNodeFunction(AVG, a)),
                            ImmutableSet.of(a),
                            1);
                })
                .matches(
                        window(windowMatcherBuilder -> windowMatcherBuilder
                                        .specification(orderedSpecA)
                                        .prePartitionedInputs(ImmutableSet.of(columnAAlias))
                                        .preSortedOrderPrefix(1)
                                        .addFunction(windowFunction("avg", ImmutableList.of(columnAAlias), DEFAULT_FRAME))
                                        .addFunction(windowFunction("sum", ImmutableList.of(columnAAlias), DEFAULT_FRAME)),
                                values(ImmutableMap.of(columnAAlias, 0, columnBAlias, 1))));
    }

    private static DataOrganizationSpecification newWindowNodeSpecification(Symbol symbol)
    {
        return new DataOrganizationSpecification(ImmutableList.of(symbol), Optional.empty());
    }

    private static DataOrganizationSpecification newWindowNodeSpecification(PlanBuilder planBuilder, String symbolName)
    {
        return new DataOrganizationSpecification(ImmutableList.of(planBuilder.symbol(symbolName, BIGINT)), Optional.empty());
    }

    private static WindowNode.Function newWindowNodeFunction(ResolvedFunction resolvedFunction, Symbol... symbols)
    {
        return new WindowNode.Function(
                resolvedFunction,
                Arrays.stream(symbols)
                        .map(Symbol::toSymbolReference)
                        .collect(Collectors.toList()),
                Optional.empty(),
                DEFAULT_FRAME,
                false,
                false);
    }

    private static WindowNode.Function newWindowNodeFunction(ResolvedFunction resolvedFunction, String... symbols)
    {
        return new WindowNode.Function(
                resolvedFunction,
                Arrays.stream(symbols)
                        .map(name -> new Reference(DOUBLE, name))
                        .collect(Collectors.toList()),
                Optional.empty(),
                DEFAULT_FRAME,
                false,
                false);
    }
}
