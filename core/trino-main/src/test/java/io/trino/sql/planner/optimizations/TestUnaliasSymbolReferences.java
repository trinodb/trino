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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import io.trino.Session;
import io.trino.cost.CachingTableStatsProvider;
import io.trino.cost.RuntimeInfoProvider;
import io.trino.cost.StatsAndCosts;
import io.trino.execution.warnings.WarningCollector;
import io.trino.metadata.Metadata;
import io.trino.metadata.TableHandle;
import io.trino.plugin.tpch.TpchColumnHandle;
import io.trino.spi.connector.ColumnHandle;
import io.trino.spi.type.BigintType;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.assertions.PlanAssert;
import io.trino.sql.planner.assertions.PlanMatchPattern;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.IntersectNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.OutputNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.testing.PlanTester;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Optional;
import java.util.function.BiConsumer;
import java.util.stream.IntStream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.execution.querystats.PlanOptimizersStatsCollector.createPlanOptimizersStatsCollector;
import static io.trino.plugin.tpch.TpchMetadata.TINY_SCHEMA_NAME;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.ir.TestingIr.comparison;
import static io.trino.sql.planner.PlanCopier.copyPlan;
import static io.trino.sql.planner.TestingSymbolAllocator.emptySymbolAllocator;
import static io.trino.sql.planner.assertions.PlanMatchPattern.filter;
import static io.trino.sql.planner.assertions.PlanMatchPattern.groupId;
import static io.trino.sql.planner.assertions.PlanMatchPattern.join;
import static io.trino.sql.planner.assertions.PlanMatchPattern.project;
import static io.trino.sql.planner.assertions.PlanMatchPattern.sort;
import static io.trino.sql.planner.assertions.PlanMatchPattern.strictOutput;
import static io.trino.sql.planner.assertions.PlanMatchPattern.tableScan;
import static io.trino.sql.planner.assertions.PlanMatchPattern.values;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.tree.SortItem.NullOrdering.FIRST;
import static io.trino.sql.tree.SortItem.Ordering.ASCENDING;
import static io.trino.testing.TestingHandles.TEST_CATALOG_NAME;
import static org.assertj.core.api.Assertions.assertThat;

public class TestUnaliasSymbolReferences
        extends BasePlanTest
{
    @Test
    public void testDynamicFilterIdUnAliased()
    {
        String probeTable = "supplier";
        String buildTable = "nation";
        assertOptimizedPlan(
                new UnaliasSymbolReferences(),
                (p, _, metadata) -> {
                    ColumnHandle column = new TpchColumnHandle("nationkey", BIGINT);
                    Symbol buildColumnSymbol = p.symbol("nationkey");
                    Symbol buildAlias1 = p.symbol("buildAlias1");
                    Symbol buildAlias2 = p.symbol("buildAlias2");
                    Symbol probeColumn1 = p.symbol("s_nationkey");
                    Symbol probeColumn2 = p.symbol("s_suppkey");
                    DynamicFilterId dynamicFilterId1 = new DynamicFilterId("df1");
                    DynamicFilterId dynamicFilterId2 = new DynamicFilterId("df2");

                    return p.join(
                            INNER,
                            p.filter(
                                    TRUE, // additional filter to test recursive call
                                    p.filter(
                                            and(
                                                    dynamicFilterExpression(metadata, probeColumn1, dynamicFilterId1),
                                                    dynamicFilterExpression(metadata, probeColumn2, dynamicFilterId2)),
                                            p.tableScan(
                                                    tableHandle(probeTable),
                                                    ImmutableList.of(probeColumn1, probeColumn2),
                                                    ImmutableMap.of(
                                                            probeColumn1, new TpchColumnHandle("nationkey", BIGINT),
                                                            probeColumn2, new TpchColumnHandle("suppkey", BIGINT))))),
                            p.project(
                                    Assignments.of(buildAlias1, buildColumnSymbol.toSymbolReference(), buildAlias2, buildColumnSymbol.toSymbolReference()),
                                    p.tableScan(tableHandle(buildTable), ImmutableList.of(buildColumnSymbol), ImmutableMap.of(buildColumnSymbol, column))),
                            ImmutableList.of(),
                            ImmutableList.of(),
                            ImmutableList.of(buildAlias1, buildAlias2),
                            Optional.empty(),
                            ImmutableMap.of(dynamicFilterId1, buildAlias1, dynamicFilterId2, buildAlias2));
                },
                join(INNER, builder -> builder
                        .addDynamicFilter("DF", "column")
                        .left(
                                filter(
                                        TRUE,
                                        filter(
                                                TRUE,
                                                dynamicFilters -> dynamicFilters
                                                        .addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "probeColumn1"))
                                                        .addConsumer(consumer -> consumer.alias("DF").expression(BIGINT, "probeColumn2")),
                                                tableScan(
                                                        probeTable,
                                                        ImmutableMap.of("probeColumn1", "suppkey", "probeColumn2", "nationkey")))))
                        .right(project(tableScan(buildTable, ImmutableMap.of("column", "nationkey"))))));
    }

    @Test
    public void testGroupIdGroupingSetsDeduplicated()
    {
        assertOptimizedPlan(
                new UnaliasSymbolReferences(),
                (p, _, _) -> {
                    Symbol symbol = p.symbol("symbol");
                    Symbol alias1 = p.symbol("alias1");
                    Symbol alias2 = p.symbol("alias2");

                    return p.groupId(ImmutableList.of(ImmutableList.of(alias1, alias2)),
                            ImmutableList.of(),
                            p.symbol("groupId"),
                            p.project(
                                    Assignments.of(alias1, symbol.toSymbolReference(), alias2, symbol.toSymbolReference()),
                                    p.values(symbol)));
                },
                groupId(
                        ImmutableList.of(ImmutableList.of("symbol")),
                        "groupId",
                        project(values("symbol"))));
    }

    @Test
    public void testTableScanReuseRequiresIdentityMapping()
    {
        withPlanBuilder((p, context) -> {
            Symbol first = p.symbol("first", BIGINT);
            Symbol second = p.symbol("second", BIGINT);
            TableScanNode scan = p.tableScan(ImmutableList.of(first, second), false);
            assertThat(new UnaliasSymbolReferences().optimize(scan, context)).isSameAs(scan);

            NodeAndMappings copy = copyPlan(scan, ImmutableList.of(second, first), new SymbolAllocator(scan.getOutputSymbols()), context.idAllocator());
            TableScanNode copiedScan = (TableScanNode) copy.getNode();
            List<Symbol> outputs = copiedScan.getOutputSymbols();
            assertThat(outputs).doesNotContain(first, second);
            assertThat(copy.getFields()).containsExactly(outputs.get(1), outputs.get(0));
            assertThat(copiedScan.getAssignments()).containsExactlyInAnyOrderEntriesOf(ImmutableMap.of(
                    outputs.get(0), scan.getAssignments().get(first),
                    outputs.get(1), scan.getAssignments().get(second)));
        });
    }

    @ParameterizedTest
    @EnumSource(JoinType.class)
    public void testWideJoinOutputs(JoinType type)
    {
        withPlanBuilder((p, context) -> {
            // Nine columns exercise the indexed lookup on both sides.
            List<Symbol> left = IntStream.range(0, 9).mapToObj(index -> p.symbol("left_" + index, BIGINT)).collect(toImmutableList());
            List<Symbol> right = IntStream.range(0, 9).mapToObj(index -> p.symbol("right_" + index, BIGINT)).collect(toImmutableList());
            Symbol alias = p.symbol("alias", BIGINT);
            Assignments assignments = Assignments.builder()
                    .put(alias, right.getFirst().toSymbolReference())
                    .putIdentities(right.subList(1, right.size()))
                    .build();
            JoinNode join = p.join(
                    type,
                    p.values(left.toArray(Symbol[]::new)),
                    p.project(assignments, p.values(right.toArray(Symbol[]::new))),
                    new JoinNode.EquiJoinClause(left.getLast(), alias));

            JoinNode optimized = (JoinNode) new UnaliasSymbolReferences().optimize(join, context);
            assertThat(optimized.getCriteria()).containsExactly(new JoinNode.EquiJoinClause(left.getLast(), right.getFirst()));
            assertThat(optimized.getLeftOutputSymbols()).containsExactlyElementsOf(left);
            if (type == INNER) {
                assertThat(optimized.getRightOutputSymbols()).containsExactlyElementsOf(right.subList(1, right.size()));
            }
            else {
                assertThat(optimized.getRightOutputSymbols()).containsExactlyElementsOf(right);
            }
        });
    }

    @Test
    public void testEqualDoubleKeysAreInterchangeableOnlyForComparison()
    {
        assertOptimizedPlan(
                new UnaliasSymbolReferences(),
                (p, _, _) -> {
                    Symbol first = p.symbol("first", DOUBLE);
                    Symbol second = p.symbol("second", DOUBLE);
                    Symbol third = p.symbol("third", DOUBLE);
                    JoinNode join = p.join(INNER, p.values(first), p.values(second), new JoinNode.EquiJoinClause(first, second));
                    return p.join(INNER, join, p.values(third), new JoinNode.EquiJoinClause(second, third));
                },
                join(INNER, builder -> builder
                        .equiCriteria("first", "third")
                        .left(join(INNER, inner -> inner
                                .equiCriteria("first", "second")
                                .left(values("first"))
                                .right(values("second")))
                                .withExactOutputs(ImmutableList.of("first", "second")))
                        .right(values("third"))));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testJoinRemapsIntermediateCorrelationSymbol(boolean largerRightMapping)
    {
        withPlanBuilder((p, context) -> {
            Symbol outer = p.symbol("outer", BIGINT);
            Symbol alias = p.symbol("alias", BIGINT);
            Symbol left = p.symbol("left", BIGINT);
            Symbol right = p.symbol("right", BIGINT);
            Symbol leftKey = p.symbol("left_key", BIGINT);
            Symbol rightKey = p.symbol("right_key", BIGINT);

            // The left join initially resolves alias -> outer -> left. Its build side has no match.
            JoinNode leftMatch = p.join(
                    INNER,
                    p.values(ImmutableList.of(left), ImmutableList.of(ImmutableList.of(new Constant(BIGINT, 1L)))),
                    p.project(Assignments.of(leftKey, outer.toSymbolReference()), p.values(1)),
                    new JoinNode.EquiJoinClause(left, leftKey));
            JoinNode leftJoin = p.join(LEFT, p.project(Assignments.of(alias, outer.toSymbolReference()), p.values(1)), leftMatch, TRUE);

            Assignments.Builder rightAliases = Assignments.builder().put(rightKey, outer.toSymbolReference());
            if (largerRightMapping) {
                rightAliases.put(p.symbol("extra1", BIGINT), outer.toSymbolReference());
                rightAliases.put(p.symbol("extra2", BIGINT), outer.toSymbolReference());
            }
            JoinNode rightJoin = p.join(
                    INNER,
                    p.values(ImmutableList.of(right), ImmutableList.of(ImmutableList.of(new Constant(BIGINT, 7L)))),
                    p.project(rightAliases.build(), p.values(1)),
                    new JoinNode.EquiJoinClause(right, rightKey));
            CorrelatedJoinNode correlated = p.correlatedJoin(
                    ImmutableList.of(outer),
                    p.values(ImmutableList.of(outer), ImmutableList.of(ImmutableList.of(new Constant(BIGINT, 7L)))),
                    p.join(INNER, leftJoin, rightJoin));

            // The final merge redirects outer to right. The alias must follow it instead of reading the null-extended left symbol.
            OutputNode output = p.output(ImmutableList.of("alias", "left", "right"), ImmutableList.of(alias, left, right), correlated);
            assertThat(new UnaliasSymbolReferences().optimize(output, context).getOutputSymbols()).containsExactly(right, left, right);

            NodeAndMappings copy = copyPlan(correlated, ImmutableList.of(alias, right, left), new SymbolAllocator(SymbolsExtractor.extractOutputSymbols(correlated)), context.idAllocator());
            JoinNode copiedJoin = (JoinNode) ((CorrelatedJoinNode) copy.getNode()).getSubquery();
            Symbol copiedLeft = getOnlyElement(copiedJoin.getLeftOutputSymbols());
            Symbol copiedRight = getOnlyElement(copiedJoin.getRightOutputSymbols());
            assertThat(copy.getFields()).containsExactly(copiedRight, copiedRight, copiedLeft);

            // The former target is no longer a mapped value. Reusing its name must not prevent unaliasing.
            Symbol result = p.symbol("result", BIGINT);
            ProjectNode project = p.project(Assignments.of(left, new Constant(BIGINT, 42L), result, alias.toSymbolReference()), correlated);
            assertThat(new UnaliasSymbolReferences().optimize(project, context).getOutputSymbols()).containsExactly(left, right);
        });
    }

    @Test
    public void testSiblingBranchesIsolateCorrelationMappings()
    {
        withPlanBuilder((p, context) -> {
            Symbol outer = p.symbol("outer", BIGINT);
            Symbol correlation = p.symbol("correlation", BIGINT);
            Symbol left = p.symbol("left", BIGINT);
            Symbol key = p.symbol("key", BIGINT);
            Symbol right = p.symbol("right", BIGINT);

            // Both branches inherit correlation -> outer. Only the left branch maps outer to its join key.
            JoinNode leftJoin = p.join(
                    INNER,
                    p.values(left),
                    p.project(Assignments.of(key, correlation.toSymbolReference()), p.values(1)),
                    new JoinNode.EquiJoinClause(left, key));
            FilterNode rightFilter = p.filter(new IsNull(correlation.toSymbolReference()), p.values(right));
            ApplyNode apply = p.apply(
                    ImmutableMap.of(p.symbol("exists", BOOLEAN), new ApplyNode.Exists()),
                    ImmutableList.of(correlation),
                    p.project(Assignments.of(correlation, outer.toSymbolReference()), p.values(outer)),
                    p.join(INNER, leftJoin, rightFilter));

            ApplyNode optimized = (ApplyNode) new UnaliasSymbolReferences().optimize(apply, context);
            assertThat(optimized.getCorrelation()).containsExactly(outer);
            FilterNode filter = (FilterNode) ((JoinNode) optimized.getSubquery()).getRight();
            assertThat(filter.getPredicate()).isEqualTo(new IsNull(outer.toSymbolReference()));
        });
    }

    @Test
    public void testAliasesInFilterAndSort()
    {
        assertOptimizedPlan(
                new UnaliasSymbolReferences(),
                (p, _, _) -> {
                    Symbol input = p.symbol("input", BIGINT);
                    Symbol first = p.symbol("first", BIGINT);
                    Symbol second = p.symbol("second", BIGINT);
                    PlanNode project = p.project(Assignments.of(first, input.toSymbolReference()), p.values(input));
                    PlanNode filter = p.filter(new IsNull(first.toSymbolReference()), project);
                    PlanNode sort = p.sort(ImmutableList.of(second), p.project(Assignments.of(second, first.toSymbolReference()), filter));
                    return p.output(ImmutableList.of("result"), ImmutableList.of(second), sort);
                },
                strictOutput(ImmutableList.of("input"),
                        sort(ImmutableList.of(sort("input", ASCENDING, FIRST)),
                                project(filter(new IsNull(new Reference(BIGINT, "input")), project(values("input")))))));
    }

    @Test
    public void testNestedCorrelationIncludesBothScopes()
    {
        withPlanBuilder((p, context) -> {
            Symbol outer = p.symbol("outer", BIGINT);
            Symbol outerAlias = p.symbol("outer_alias", BIGINT);
            Symbol inner = p.symbol("inner", BIGINT);
            Symbol innerAlias = p.symbol("inner_alias", BIGINT);
            CorrelatedJoinNode nested = p.correlatedJoin(
                    ImmutableList.of(outerAlias),
                    p.project(Assignments.of(outerAlias, outer.toSymbolReference()), p.values(outer)),
                    p.correlatedJoin(
                            ImmutableList.of(innerAlias),
                            p.project(Assignments.of(innerAlias, inner.toSymbolReference()), p.values(inner)),
                            p.filter(comparison(EQUAL, outerAlias.toSymbolReference(), innerAlias.toSymbolReference()), p.values(1))));

            CorrelatedJoinNode optimized = (CorrelatedJoinNode) new UnaliasSymbolReferences().optimize(nested, context);
            CorrelatedJoinNode subquery = (CorrelatedJoinNode) optimized.getSubquery();
            assertThat(optimized.getCorrelation()).containsExactly(outer);
            assertThat(subquery.getCorrelation()).containsExactly(inner);
            assertThat(((FilterNode) subquery.getSubquery()).getPredicate()).isEqualTo(comparison(EQUAL, outer.toSymbolReference(), inner.toSymbolReference()));
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testReassigningEitherEqualKeyInvalidatesComparison(boolean reassignLeft)
    {
        withPlanBuilder((p, context) -> {
            Symbol left = p.symbol("left", DOUBLE);
            Symbol right = p.symbol("right", DOUBLE);
            Symbol other = p.symbol("other", DOUBLE);
            JoinNode first = p.join(INNER, p.values(left), p.values(right), new JoinNode.EquiJoinClause(left, right));
            Assignments.Builder assignments = Assignments.builder();
            if (reassignLeft) {
                assignments.put(left, new Constant(DOUBLE, 1.0)).putIdentity(right);
            }
            else {
                assignments.putIdentity(left).put(right, new Constant(DOUBLE, 1.0));
            }
            JoinNode second = p.join(INNER, p.project(assignments.build(), first), p.values(other), new JoinNode.EquiJoinClause(right, other));

            JoinNode optimized = (JoinNode) new UnaliasSymbolReferences().optimize(second, context);
            assertThat(optimized.getCriteria()).containsExactly(new JoinNode.EquiJoinClause(right, other));
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testProjectReassignsMappingKeyOrValue(boolean reassignKey)
    {
        withPlanBuilder((p, context) -> {
            Symbol input = p.symbol("input", BIGINT);
            Symbol alias = p.symbol("alias", BIGINT);
            Symbol output = p.symbol("output", BIGINT);
            Symbol reassigned = reassignKey ? alias : input;
            Constant replacement = new Constant(BIGINT, 42L);
            ProjectNode project = p.project(
                    Assignments.of(reassigned, replacement, output, alias.toSymbolReference()),
                    p.project(Assignments.of(alias, input.toSymbolReference()), p.values(input)));

            ProjectNode optimized = (ProjectNode) new UnaliasSymbolReferences().optimize(project, context);
            assertThat(optimized.getAssignments()).isEqualTo(Assignments.of(reassigned, replacement, output, input.toSymbolReference()));
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testProjectRecognizesValuesFromEitherSideOfMerge(boolean largerLeftMapping)
    {
        withPlanBuilder((p, context) -> {
            Symbol input = p.symbol("input", BIGINT);
            Symbol first = p.symbol("first", BIGINT);
            Symbol second = p.symbol("second", BIGINT);
            Symbol firstAlias = p.symbol("first_alias", BIGINT);
            Symbol secondAlias = p.symbol("second_alias", BIGINT);
            Symbol output = p.symbol("output", BIGINT);

            // The larger mapping has fewer distinct values, so the two indexes merge in opposite directions.
            ProjectNode repeated = p.project(
                    Assignments.builder()
                            .put(p.symbol("alias1", BIGINT), input.toSymbolReference())
                            .put(p.symbol("alias2", BIGINT), input.toSymbolReference())
                            .put(p.symbol("alias3", BIGINT), input.toSymbolReference())
                            .build(),
                    p.values(input));
            ProjectNode distinct = p.project(
                    Assignments.of(firstAlias, first.toSymbolReference(), secondAlias, second.toSymbolReference()),
                    p.values(first, second));
            JoinNode join;
            if (largerLeftMapping) {
                join = p.join(INNER, repeated, distinct);
            }
            else {
                join = p.join(INNER, distinct, repeated);
            }

            for (Symbol reassigned : ImmutableList.of(input, second)) {
                Constant replacement = new Constant(BIGINT, 9L);
                ProjectNode project = p.project(Assignments.of(reassigned, replacement, output, firstAlias.toSymbolReference()), join);
                ProjectNode optimized = (ProjectNode) new UnaliasSymbolReferences().optimize(project, context);
                assertThat(optimized.getAssignments()).isEqualTo(Assignments.of(reassigned, replacement, output, first.toSymbolReference()));
            }
        });
    }

    @Test
    public void testDeduplicateRewrittenAssignments()
    {
        withPlanBuilder((p, context) -> {
            Symbol input = p.symbol("input", BIGINT);
            Symbol alias = p.symbol("alias", BIGINT);
            Symbol first = p.symbol("first", BOOLEAN);
            Symbol second = p.symbol("second", BOOLEAN);
            ProjectNode project = p.project(
                    Assignments.of(first, new IsNull(input.toSymbolReference()), second, new IsNull(alias.toSymbolReference())),
                    p.project(Assignments.of(input, input.toSymbolReference(), alias, input.toSymbolReference()), p.values(input)));
            OutputNode output = p.output(ImmutableList.of("first", "second"), ImmutableList.of(first, second), project);

            OutputNode optimized = (OutputNode) new UnaliasSymbolReferences().optimize(output, context);
            assertThat(optimized.getOutputSymbols()).containsExactly(first, first);
            assertThat(((ProjectNode) optimized.getSource()).getAssignments()).isEqualTo(Assignments.of(first, new IsNull(input.toSymbolReference())));
        });
    }

    @Test
    public void testExchangeDeduplicatesOnlyIdenticalInputColumns()
    {
        withPlanBuilder((p, context) -> {
            Symbol a = p.symbol("a", BIGINT);
            Symbol b = p.symbol("b", BIGINT);
            Symbol c = p.symbol("c", BIGINT);
            Symbol d = p.symbol("d", BIGINT);
            Symbol first = p.symbol("first", BIGINT);
            Symbol second = p.symbol("second", BIGINT);
            Symbol third = p.symbol("third", BIGINT);
            Symbol fourth = p.symbol("fourth", BIGINT);

            ExchangeNode exchange = p.exchange(builder -> builder
                    .type(ExchangeNode.Type.GATHER)
                    .scope(ExchangeNode.Scope.LOCAL)
                    .singleDistributionPartitioningScheme(first, second, third, fourth)
                    .addSource(p.values(a, b))
                    .addInputsSet(a, a, b, a)
                    .addSource(p.values(c, d))
                    .addInputsSet(c, d, d, c));
            OutputNode output = p.output(ImmutableList.of("first", "second", "third", "fourth"), exchange.getOutputSymbols(), exchange);

            OutputNode optimized = (OutputNode) new UnaliasSymbolReferences().optimize(output, context);
            ExchangeNode optimizedExchange = (ExchangeNode) optimized.getSource();
            assertThat(optimized.getOutputSymbols()).containsExactly(first, second, third, first);
            assertThat(optimizedExchange.getOutputSymbols()).containsExactly(first, second, third);
            assertThat(optimizedExchange.getInputs()).containsExactly(ImmutableList.of(a, a, b), ImmutableList.of(c, d, d));
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSetOperationsPreserveInputOrderAndDistinctness(boolean distinct)
    {
        withPlanBuilder((p, context) -> {
            Symbol left = p.symbol("left", BIGINT);
            Symbol alias = p.symbol("alias", BIGINT);
            Symbol right = p.symbol("right", BIGINT);
            Symbol output = p.symbol("output", BIGINT);
            List<PlanNode> sources = ImmutableList.of(p.project(Assignments.of(alias, left.toSymbolReference()), p.values(left)), p.values(right));
            var mapping = ImmutableListMultimap.of(output, alias, output, right);
            var expected = ImmutableListMultimap.of(output, left, output, right);
            UnaliasSymbolReferences optimizer = new UnaliasSymbolReferences();

            IntersectNode intersect = (IntersectNode) optimizer.optimize(p.intersect(mapping, sources, distinct), context);
            assertThat(intersect.isDistinct()).isEqualTo(distinct);
            assertThat(intersect.getSymbolMapping()).isEqualTo(expected);
            ExceptNode except = (ExceptNode) optimizer.optimize(p.except(mapping, sources, distinct), context);
            assertThat(except.isDistinct()).isEqualTo(distinct);
            assertThat(except.getSymbolMapping()).isEqualTo(expected);

            UnionNode union = p.union(mapping, sources);
            NodeAndMappings copy = copyPlan(union, ImmutableList.of(output), new SymbolAllocator(SymbolsExtractor.extractOutputSymbols(union)), context.idAllocator());
            UnionNode copiedUnion = (UnionNode) copy.getNode();
            Symbol copiedOutput = getOnlyElement(copy.getFields());
            assertThat(copiedOutput).isNotEqualTo(output);
            assertThat(copiedUnion.getSymbolMapping().get(copiedOutput)).containsExactly(
                    getOnlyElement(copiedUnion.getSources().getFirst().getOutputSymbols()),
                    getOnlyElement(copiedUnion.getSources().getLast().getOutputSymbols()));
        });
    }

    private void assertOptimizedPlan(PlanOptimizer optimizer, PlanCreator planCreator, PlanMatchPattern pattern)
    {
        withPlanBuilder((p, context) -> {
            PlanTester planTester = getPlanTester();
            Metadata metadata = planTester.getPlannerContext().getMetadata();
            PlanNode plan = planCreator.create(p, context.session(), metadata);
            Plan actual = new Plan(optimizer.optimize(plan, context), StatsAndCosts.empty());
            PlanAssert.assertPlan(context.session(), metadata, planTester.getPlannerContext().getFunctionManager(), planTester.getStatsCalculator(), actual, pattern);
        });
    }

    private void withPlanBuilder(BiConsumer<PlanBuilder, PlanOptimizer.Context> test)
    {
        PlanTester planTester = getPlanTester();
        planTester.inTransaction(session -> {
            Metadata metadata = planTester.getPlannerContext().getMetadata();
            session.getCatalog().ifPresent(catalog -> metadata.getCatalogHandle(session, catalog));
            PlanNodeIdAllocator idAllocator = new PlanNodeIdAllocator();
            PlanBuilder planBuilder = new PlanBuilder(idAllocator, planTester.getPlannerContext(), session);
            test.accept(
                    planBuilder,
                    new PlanOptimizer.Context(
                            session,
                            emptySymbolAllocator(),
                            idAllocator,
                            WarningCollector.NOOP,
                            createPlanOptimizersStatsCollector(),
                            new CachingTableStatsProvider(metadata, session, () -> false),
                            RuntimeInfoProvider.noImplementation()));
            return null;
        });
    }

    private Expression dynamicFilterExpression(Metadata metadata, Symbol symbol, DynamicFilterId id)
    {
        return createDynamicFilterExpression(metadata, getCharVarcharCoercion(TEST_SESSION), id, BigintType.BIGINT, symbol.toSymbolReference());
    }

    private TableHandle tableHandle(String tableName)
    {
        return getPlanTester().getTableHandle(TEST_CATALOG_NAME, TINY_SCHEMA_NAME, tableName);
    }

    interface PlanCreator
    {
        PlanNode create(PlanBuilder planBuilder, Session session, Metadata metadata);
    }
}
