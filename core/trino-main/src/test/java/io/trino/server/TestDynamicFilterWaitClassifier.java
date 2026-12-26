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
package io.trino.server;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.airlift.units.DataSize;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.cost.StatsAndCosts;
import io.trino.cost.SymbolStatsEstimate;
import io.trino.execution.DynamicFilterConfig;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.server.DynamicFilterWaitClassifier.Benefit;
import io.trino.server.DynamicFilterWaitClassifier.BenefitParameters;
import io.trino.server.DynamicFilterWaitClassifier.ConditionalBenefit;
import io.trino.server.DynamicFilterWaitClassifier.FilterEstimate;
import io.trino.server.DynamicFilterWaitClassifier.GateEstimate;
import io.trino.server.DynamicFilterWaitClassifier.PathClass;
import io.trino.server.DynamicFilterWaitClassifier.ScanPath;
import io.trino.spi.predicate.Domain;
import io.trino.spi.predicate.Range;
import io.trino.spi.predicate.ValueSet;
import io.trino.sql.ir.ComparisonOperator;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.Plan;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.assertions.BasePlanTest;
import io.trino.sql.planner.iterative.rule.test.PlanBuilder;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.AggregationNode.Aggregation;
import io.trino.sql.planner.plan.AggregationNode.Step;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.DynamicFilterId;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanNodeId;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.UnionNode;
import org.intellij.lang.annotations.Language;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.slice.Slices.utf8Slice;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.server.DynamicFilterWaitClassifier.PathClass.BREAKER;
import static io.trino.server.DynamicFilterWaitClassifier.PathClass.STREAMING;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.DoubleType.DOUBLE;
import static io.trino.spi.type.VarcharType.VARCHAR;
import static io.trino.sql.DynamicFilters.collapseConsecutiveValues;
import static io.trino.sql.DynamicFilters.createDynamicFilterExpression;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypes;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.ComparisonOperator.GREATER_THAN;
import static io.trino.sql.ir.ComparisonOperator.LESS_THAN;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrUtils.and;
import static io.trino.sql.planner.LogicalPlanner.Stage.OPTIMIZED_AND_VALIDATED;
import static io.trino.sql.planner.TestingPlannerContext.PLANNER_CONTEXT;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.AggregationNode.Step.FINAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.PARTIAL;
import static io.trino.sql.planner.plan.AggregationNode.Step.SINGLE;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.LOCAL;
import static io.trino.sql.planner.plan.ExchangeNode.Scope.REMOTE;
import static io.trino.sql.planner.plan.JoinType.FULL;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static java.util.function.Function.identity;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.offset;

public class TestDynamicFilterWaitClassifier
        extends BasePlanTest
{
    private static final TestingFunctionResolution FUNCTION_RESOLUTION = new TestingFunctionResolution();
    private static final DynamicFilterId FILTER = new DynamicFilterId("df");
    private static final DynamicFilterId CHEAP_FILTER = new DynamicFilterId("cheap");
    private static final DynamicFilterId HEAVY_FILTER = new DynamicFilterId("heavy");
    private static final DynamicFilterId ITEM_FILTER = new DynamicFilterId("item");
    private static final DynamicFilterId CUSTOMER_FILTER = new DynamicFilterId("customer");
    private static final DynamicFilterId DATE_FILTER = new DynamicFilterId("date");
    private static final BenefitParameters PARAMETERS = benefitParameters(0.25, DataSize.of(100, MEGABYTE).toBytes(), new DynamicFilterConfig().getPartitionedMaxDistinctValuesPerDriver());
    // lineitem aggregated per part and supplier, so the filtered part side of the join is the build
    @Language("SQL")
    private static final String SUPPLIED_PARTS = "SELECT partkey, suppkey, sum(quantity) quantity FROM lineitem GROUP BY partkey, suppkey";

    @Test
    public void testPathClasses()
    {
        PlanBuilder planBuilder = planBuilder();

        // scan -> exchange -> probe
        TableScanNode probe = scan(planBuilder, "probe");
        JoinNode root = join(planBuilder, planBuilder.gatheringExchange(REMOTE, consume(planBuilder, probe)), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), STREAMING));
        assertThat(DynamicFilterWaitClassifier.classify(root, StatsAndCosts.empty(), ImmutableSet.of(), PARAMETERS).tier(probe.getId(), FILTER)).isEqualTo(DynamicFilterWaitTier.STREAMING);

        // through a partial aggregation and the probe side of another join
        probe = scan(planBuilder, "probe");
        root = join(planBuilder, join(planBuilder, aggregation(planBuilder, PARTIAL, consume(planBuilder, probe)), scan(planBuilder, "other"), Optional.empty()), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), STREAMING));

        // under a final aggregation
        probe = scan(planBuilder, "probe");
        root = join(planBuilder, aggregation(planBuilder, FINAL, planBuilder.gatheringExchange(REMOTE, aggregation(planBuilder, PARTIAL, consume(planBuilder, probe)))), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), BREAKER));
        assertThat(DynamicFilterWaitClassifier.classify(root, StatsAndCosts.empty(), ImmutableSet.of(), PARAMETERS).tier(probe.getId(), FILTER)).isEqualTo(DynamicFilterWaitTier.BREAKER);

        // under the build side of another join, as in TPC-DS q04
        TableScanNode customer = scan(planBuilder, "customer");
        JoinNode factJoin = join(planBuilder, scan(planBuilder, "fact"), consume(planBuilder, customer), Optional.empty());
        assertThat(pathClasses(join(planBuilder, planBuilder.gatheringExchange(REMOTE, factJoin), scan(planBuilder, "build")))).isEqualTo(ImmutableMap.of(customer.getId(), BREAKER));

        // a union with a streaming branch and a branch under a final aggregation
        TableScanNode streamingBranch = scan(planBuilder, "streaming");
        TableScanNode breakerBranch = scan(planBuilder, "breaker");
        PlanNode streamingSource = consume(planBuilder, streamingBranch);
        PlanNode breakerSource = aggregation(planBuilder, FINAL, consume(planBuilder, breakerBranch));
        root = join(planBuilder, union(planBuilder, streamingSource, breakerSource), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(streamingBranch.getId(), STREAMING, breakerBranch.getId(), BREAKER));

        // an operator the classifier does not know
        probe = scan(planBuilder, "probe");
        root = join(planBuilder, planBuilder.distinctLimit(10, ImmutableList.of(probe.getOutputSymbols().getFirst()), consume(planBuilder, probe)), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), BREAKER));
    }

    @Test
    public void testBenefit()
    {
        // a selective filter on the build, as in TPC-H q17
        Plan plan = plan(
                "SELECT l.quantity FROM (" + SUPPLIED_PARTS + ") l JOIN part p ON l.partkey = p.partkey WHERE p.brand = 'Brand#23' AND p.container = 'MED BOX'",
                OPTIMIZED_AND_VALIDATED,
                false);
        ScanPath path = onlyPath(plan, PARAMETERS);
        assertThat(path.pathClass()).isEqualTo(BREAKER);
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.BENEFICIAL_BREAKER);
        Benefit benefit = path.benefit().orElseThrow();
        assertThat(benefit.kept()).isBetween(0.0, 0.1);
        assertThat(benefit.buildWork()).isPositive();
        assertThat(benefit.probeWork()).isGreaterThan(benefit.buildWork());

        // a cost ratio that is not a number, or a negative streaming probe to build ratio, which the session properties also reject
        assertThatThrownBy(() -> benefitParameters(Double.NaN, PARAMETERS.streamingMinProbeWorkBytes(), 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BenefitParameters(0.5, 0.25, PARAMETERS.streamingMinProbeWorkBytes(), -0.01, PARAMETERS.gatedMinProbeWorkBytes(), 3, 32, 0, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);

        // a build with more distinct values than the filter collects
        assertThat(onlyPath(plan, benefitParameters(0.25, PARAMETERS.streamingMinProbeWorkBytes(), 0)).tier()).isEqualTo(DynamicFilterWaitTier.BREAKER);

        // every part joins, so the filter removes nothing
        plan = plan("SELECT l.quantity FROM (" + SUPPLIED_PARTS + ") l JOIN part p ON l.partkey = p.partkey", OPTIMIZED_AND_VALIDATED, false);
        path = onlyPath(plan, PARAMETERS);
        assertThat(path.benefit().orElseThrow().kept()).isCloseTo(1.0, offset(0.01));
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.BREAKER);

        // a range filter keeps an unknown fraction of rows, so it has no estimate
        plan = plan(
                "SELECT l.quantity FROM (" + SUPPLIED_PARTS + ") l, part p WHERE l.partkey < p.partkey AND p.brand = 'Brand#23' AND p.container = 'MED BOX'",
                OPTIMIZED_AND_VALIDATED,
                false);
        path = onlyPath(plan, PARAMETERS);
        assertThat(path.benefit().orElseThrow().filters()).singleElement()
                .satisfies(filter -> assertThat(filter.probeDistinctValues()).isEmpty());
        assertThat(path.benefit().orElseThrow().kept()).isNaN();
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.BREAKER);

        // a semi join collects its filter with a single driver in each task
        PlanBuilder planBuilder = planBuilder();
        PlanNode probeAggregation = aggregation(planBuilder, FINAL, consume(planBuilder, scan(planBuilder, "probe")));
        TableScanNode filteringSource = scan(planBuilder, "build");
        SemiJoinNode semiJoin = planBuilder.semiJoin(
                probeAggregation,
                filteringSource,
                probeAggregation.getOutputSymbols().getFirst(),
                filteringSource.getOutputSymbols().getFirst(),
                planBuilder.symbol("match", BOOLEAN),
                Optional.empty(),
                Optional.of(FILTER));
        assertThat(distinctValuesLimit(semiJoin, ImmutableSet.of())).isEqualTo(3.0 * PARAMETERS.partitionedMaxDistinctValuesPerDriver());
        // in a stage with a single task, as when the build has no remote exchange, only that task collects the filter
        assertThat(distinctValuesLimit(semiJoin, ImmutableSet.of(FILTER))).isEqualTo(1.0 * PARAMETERS.partitionedMaxDistinctValuesPerDriver());

        // a build scan with no statistics and no output symbols, as for a count(*) of a table with no statistics
        TableScanNode countScan = planBuilder.tableScan(ImmutableList.of(), false);
        TableScanNode keyScan = scan(planBuilder, "build");
        JoinNode countBuild = join(planBuilder, INNER, keyScan, countScan, ImmutableList.of(), Optional.empty());
        JoinNode countJoin = join(planBuilder, aggregation(planBuilder, FINAL, consume(planBuilder, scan(planBuilder, "probe"))), countBuild);
        path = onlyPath(new Plan(countJoin, statistics(ImmutableMap.of(keyScan, rows(100), countBuild, rows(100)))), PARAMETERS);
        assertThat(path.benefit().orElseThrow().buildWork()).isNaN();
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.BREAKER);

        // the join compares its build symbol with a symbol from each side of a cross join, and the filter reaches both scans
        TableScanNode left = scan(planBuilder, "left");
        TableScanNode right = scan(planBuilder, "right");
        Symbol leftKey = left.getOutputSymbols().getFirst();
        Symbol rightKey = right.getOutputSymbols().getFirst();
        JoinNode crossJoin = join(planBuilder, INNER, consume(planBuilder, left), consume(planBuilder, right), ImmutableList.of(), Optional.empty());
        TableScanNode build = scan(planBuilder, "build");
        Symbol buildKey = build.getOutputSymbols().getFirst();
        JoinNode root = join(planBuilder, INNER, crossJoin, build, ImmutableList.of(new EquiJoinClause(leftKey, buildKey), new EquiJoinClause(rightKey, buildKey)), Optional.of(FILTER));
        StatsAndCosts statistics = statistics(ImmutableMap.of(
                crossJoin, nodeStatistics(1e8, ImmutableMap.of(leftKey, 1e6, rightKey, 100.0)),
                build, keyStatistics(build, 100)));
        // every value of the right key matches, however few of the left key do
        assertThat(scanPath(root, statistics, right).benefit().orElseThrow().kept()).isEqualTo(1.0);

        // a filter with several predicates on one scan keeps no more than its most selective equality,
        // while a range or an equality that matches nulls, as for IS NOT DISTINCT FROM, has no estimate
        Symbol x = planBuilder.symbol("x", BIGINT);
        Symbol y = planBuilder.symbol("y", BIGINT);
        Symbol z = planBuilder.symbol("z", BIGINT);
        Symbol w = planBuilder.symbol("w", BIGINT);
        TableScanNode multiColumn = planBuilder.tableScan(ImmutableList.of(x, y, z, w), false);
        FilterNode multiColumnConsumer = planBuilder.filter(
                and(
                        dynamicFilter(z, EQUAL, false),
                        dynamicFilter(x, EQUAL, false),
                        dynamicFilter(y, EQUAL, true),
                        dynamicFilter(w, LESS_THAN, false)),
                multiColumn);
        PlanNode multiColumnKeys = planBuilder.aggregation(builder -> builder
                .step(FINAL)
                .singleGroupingSet(x, y, z, w)
                .source(multiColumnConsumer));
        root = join(planBuilder, INNER, multiColumnKeys, build, ImmutableList.of(new EquiJoinClause(z, buildKey), new EquiJoinClause(x, buildKey)), Optional.of(FILTER));
        statistics = statistics(ImmutableMap.of(
                multiColumnKeys, nodeStatistics(1e9, ImmutableMap.of(x, 1e6, y, 1e8, z, 100.0, w, 1e9)),
                build, keyStatistics(build, 100)));
        assertThat(scanPath(root, statistics, multiColumn).benefit().orElseThrow().kept()).isEqualTo(1e-4);

        // a scan under a union: the distinct values of the probe symbol come from the scan's branch, not from every branch
        TableScanNode fewScan = scan(planBuilder, "few");
        PlanNode fewKeys = aggregation(planBuilder, FINAL, consume(planBuilder, fewScan));
        PlanNode manyKeys = aggregation(planBuilder, FINAL, consume(planBuilder, scan(planBuilder, "many")));
        UnionNode keys = union(planBuilder, fewKeys, manyKeys);
        root = join(planBuilder, keys, build);
        statistics = statistics(ImmutableMap.of(
                fewKeys, keyStatistics(fewKeys, 100),
                manyKeys, keyStatistics(manyKeys, 1e7),
                keys, keyStatistics(keys, 1e7 + 100),
                build, keyStatistics(build, 100)));
        assertThat(scanPath(root, statistics, fewScan).benefit().orElseThrow().kept()).isEqualTo(1.0);

        // a scan on the build side of an outer join: the distinct values of the probe symbol come from the join's other side,
        // so the scan's own symbol, which the join compares with it, supplies them
        TableScanNode outer = scan(planBuilder, "outer");
        Symbol outerKey = outer.getOutputSymbols().getFirst();
        TableScanNode inner = scan(planBuilder, "inner");
        FilterNode innerConsumer = consume(planBuilder, inner);
        JoinNode outerJoin = join(planBuilder, LEFT, outer, innerConsumer, ImmutableList.of(new EquiJoinClause(outerKey, inner.getOutputSymbols().getFirst())), Optional.empty());
        root = join(planBuilder, outerJoin, build);
        statistics = statistics(ImmutableMap.of(
                inner, keyStatistics(inner, 100),
                innerConsumer, keyStatistics(innerConsumer, 100),
                outerJoin, keyStatistics(outerJoin, 1e6),
                build, keyStatistics(build, 100)));
        path = scanPath(root, statistics, inner);
        assertThat(path.benefit().orElseThrow().kept()).isEqualTo(1.0);
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.BREAKER);
        // the outer join equates the probe symbol with two inner columns, so the distinct values of the one the scan's filter
        // applies to are unknown, and the many values of the other do not count
        Symbol firstInner = planBuilder.symbol("first_inner", BIGINT);
        Symbol secondInner = planBuilder.symbol("second_inner", BIGINT);
        TableScanNode twoColumnInner = planBuilder.tableScan(ImmutableList.of(firstInner, secondInner), false);
        FilterNode twoColumnConsumer = planBuilder.filter(dynamicFilter(secondInner, EQUAL, false), twoColumnInner);
        outerJoin = join(planBuilder, LEFT, outer, twoColumnConsumer, ImmutableList.of(new EquiJoinClause(outerKey, firstInner), new EquiJoinClause(outerKey, secondInner)), Optional.empty());
        root = join(planBuilder, outerJoin, build);
        statistics = statistics(ImmutableMap.of(
                twoColumnInner, nodeStatistics(100, ImmutableMap.of(firstInner, 1e6, secondInner, 100.0)),
                twoColumnConsumer, nodeStatistics(100, ImmutableMap.of(firstInner, 1e6, secondInner, 100.0)),
                outerJoin, keyStatistics(outerJoin, 1e6),
                build, keyStatistics(build, 100)));
        path = scanPath(root, statistics, twoColumnInner);
        assertThat(path.benefit().orElseThrow().kept()).isNaN();
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.BREAKER);

        // a cheap build and a heavy build, as of another subquery in TPC-DS q64, filter the same scan column: the heavy
        // filter removes few of the rows the cheap one keeps
        assertThat(twoFilterTiers(true, false, 0.012)).isEqualTo(ImmutableMap.of(
                CHEAP_FILTER, DynamicFilterWaitTier.BENEFICIAL_BREAKER,
                HEAVY_FILTER, DynamicFilterWaitTier.BREAKER));
        // the filter of a waiting streaming path counts as judged before every breaker path
        assertThat(twoFilterTiers(true, true, 0.012)).isEqualTo(ImmutableMap.of(
                CHEAP_FILTER, DynamicFilterWaitTier.STREAMING,
                HEAVY_FILTER, DynamicFilterWaitTier.BREAKER));
        // while the filter of a streaming path that removes too few rows to wait for does not count
        assertThat(twoFilterTiers(true, true, 0.6)).isEqualTo(ImmutableMap.of(
                CHEAP_FILTER, DynamicFilterWaitTier.BREAKER,
                HEAVY_FILTER, DynamicFilterWaitTier.BENEFICIAL_BREAKER));
        // filters on different scan columns are independent
        assertThat(twoFilterTiers(false, false, 0.012)).isEqualTo(ImmutableMap.of(
                CHEAP_FILTER, DynamicFilterWaitTier.BENEFICIAL_BREAKER,
                HEAVY_FILTER, DynamicFilterWaitTier.BENEFICIAL_BREAKER));
    }

    /**
     * The tiers of two filters on a scan below an aggregation: one from a 10MB build that keeps the given fraction of the
     * probe rows, and one from a 1TB build that keeps 15%, on the column of the first or on another column. The
     * aggregation lies below both joins, or between them, so the path to the cheap build streams.
     */
    private static Map<DynamicFilterId, DynamicFilterWaitTier> twoFilterTiers(boolean sameColumn, boolean cheapStreaming, double cheapKept)
    {
        PlanBuilder planBuilder = planBuilder();
        Symbol first = planBuilder.symbol("first", BIGINT);
        Symbol second = planBuilder.symbol("second", BIGINT);
        Symbol heavyColumn = sameColumn ? first : second;
        TableScanNode probe = planBuilder.tableScan(ImmutableList.of(first, second), false);
        FilterNode consumer = planBuilder.filter(and(dynamicFilter(HEAVY_FILTER, heavyColumn, EQUAL, false), dynamicFilter(CHEAP_FILTER, first, EQUAL, false)), probe);
        Function<PlanNode, PlanNode> groupByColumns = source -> planBuilder.aggregation(builder -> builder
                .step(FINAL)
                .singleGroupingSet(first, second)
                .source(source));
        TableScanNode cheapBuild = scan(planBuilder, "cheap");
        List<EquiJoinClause> cheapCriteria = ImmutableList.of(new EquiJoinClause(first, cheapBuild.getOutputSymbols().getFirst()));
        PlanNode keys;
        PlanNode heavyProbe;
        if (cheapStreaming) {
            keys = groupByColumns.apply(join(planBuilder, INNER, consumer, cheapBuild, cheapCriteria, Optional.of(CHEAP_FILTER)));
            heavyProbe = keys;
        }
        else {
            keys = groupByColumns.apply(consumer);
            heavyProbe = join(planBuilder, INNER, keys, cheapBuild, cheapCriteria, Optional.of(CHEAP_FILTER));
        }
        TableScanNode heavyBuild = scan(planBuilder, "heavy");
        JoinNode root = join(planBuilder, INNER, heavyProbe, heavyBuild, ImmutableList.of(new EquiJoinClause(heavyColumn, heavyBuild.getOutputSymbols().getFirst())), Optional.of(HEAVY_FILTER));
        Map<Symbol, Double> probeDistinctValues = ImmutableMap.of(first, 200_000.0, second, 200_000.0);
        StatsAndCosts statistics = statistics(ImmutableMap.of(
                probe, nodeStatistics(1e10, probeDistinctValues),
                consumer, nodeStatistics(1e10, probeDistinctValues),
                keys, nodeStatistics(1e9, probeDistinctValues),
                cheapBuild, nodeStatistics(1.1e6, ImmutableMap.of(cheapBuild.getOutputSymbols().getFirst(), cheapKept * 200_000)),
                heavyBuild, nodeStatistics(1.1e11, ImmutableMap.of(heavyBuild.getOutputSymbols().getFirst(), 30_000.0))));
        return filterTiers(DynamicFilterWaitClassifier.analyze(root, statistics, ImmutableSet.of(), PARAMETERS));
    }

    @ParameterizedTest
    @CsvSource({
            // a build larger than the probe: the join waits for the build anyway, so the wait costs only the probe work the filter keeps,
            // which the cost ratio of 0.25 allows up to keeping a fifth of the probe rows
            "0.2, 10e9, 1e9, 0.25, true",
            "0.2, 10e9, 1e9, 0, false",
            "0.3, 10e9, 1e9, 0.25, false",
            // however much larger the build is than the probe
            "0.4, 1e25, 1e8, 0.25, false",
            // a probe with no work has nothing to save
            "0.1, 1e11, 0, 0.25, false",
            // a build with no statistics
            "0.1, NaN, 1e9, 0.25, false",
    })
    public void testIsBeneficial(double kept, double buildWork, double probeWork, double costRatio, boolean beneficial)
    {
        Benefit benefit = new Benefit(ImmutableList.of(new FilterEstimate(FILTER, kept, ImmutableMap.of(new Symbol(BIGINT, "key"), 1.0), Double.POSITIVE_INFINITY)), buildWork, probeWork);
        assertThat(benefit.isBeneficial(ImmutableMap.of(), 0.5, costRatio)).isEqualTo(beneficial);
    }

    @Test
    public void testStreamingWait()
    {
        PlanBuilder planBuilder = planBuilder();
        TableScanNode build = scan(planBuilder, "build");
        // the filter removes half of the probe rows
        assertThat(streamingWait(planBuilder, build, 10_000, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.STREAMING));
        // the filter removes less than half of the probe rows
        assertThat(streamingWait(planBuilder, build, 12_000, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));
        // every probe row matches, so the filter removes none
        assertThat(streamingWait(planBuilder, build, 20_000, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));
        // a build with no statistics
        assertThat(streamingWait(planBuilder, build, Double.NaN, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.STREAMING));

        // The build keys are the order keys with a large total quantity, as in TPC-H q18. The statistics cannot estimate
        // the HAVING clause, so the build has more distinct values than the filter collects, and the filter keeps every
        // probe row by the estimate.
        FilterNode largeOrders = having(planBuilder, "orderkey", "quantity");
        assertThat(streamingWait(planBuilder, largeOrders, 1e9, 1e10)).isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        // a filter on the grouping key alone, which the statistics estimate
        Symbol orderKey = largeOrders.getOutputSymbols().getFirst();
        PlanNode largeKeys = planBuilder.filter(
                comparison(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), GREATER_THAN, orderKey.toSymbolReference(), new Constant(BIGINT, 300L)),
                largeOrders.getSource());
        assertThat(streamingWait(planBuilder, largeKeys, 1e9, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));
        // the build key is the total, not a grouping key
        PlanNode totals = planBuilder.project(Assignments.identity(largeOrders.getOutputSymbols().getLast()), largeOrders);
        assertThat(streamingWait(planBuilder, totals, 1e9, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));

        // through a join, only from a source that restricts every row the join outputs
        TableScanNode orders = scan(planBuilder, "orders");
        Symbol ordersKey = orders.getOutputSymbols().getFirst();
        List<EquiJoinClause> ordersCriteria = ImmutableList.of(new EquiJoinClause(ordersKey, orderKey));
        List<EquiJoinClause> largeOrdersCriteria = ImmutableList.of(new EquiJoinClause(orderKey, ordersKey));
        assertThat(streamingWait(planBuilder, join(planBuilder, INNER, orders, largeOrders, ordersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        // an outer join outputs every row of its preserved side, whatever its quantity
        assertThat(streamingWait(planBuilder, join(planBuilder, LEFT, orders, largeOrders, ordersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));
        assertThat(streamingWait(planBuilder, join(planBuilder, LEFT, largeOrders, orders, largeOrdersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        PlanNode rightJoin = join(planBuilder, RIGHT, orders, largeOrders, ordersCriteria, Optional.empty());
        assertThat(streamingWait(planBuilder, planBuilder.project(Assignments.identity(orderKey), rightJoin), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        assertThat(streamingWait(planBuilder, join(planBuilder, RIGHT, largeOrders, orders, largeOrdersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));
        assertThat(streamingWait(planBuilder, join(planBuilder, FULL, largeOrders, orders, largeOrdersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));
        // a semi join outputs every row of its source, marking those that match the filtering source
        Symbol match = planBuilder.symbol("match", BOOLEAN);
        assertThat(streamingWait(planBuilder, planBuilder.semiJoin(orderKey, ordersKey, match, largeOrders, orders), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        assertThat(streamingWait(planBuilder, planBuilder.semiJoin(ordersKey, orderKey, match, orders, largeOrders), 1e9, 1e10))
                .isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));
        // a union also outputs the rows of its other branch
        assertThat(streamingWait(planBuilder, union(planBuilder, largeOrders, orders), 1e9, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));
        // an inner join that equates the build key with both grouping keys, as in a.k = b.k1 AND a.k = b.k2
        FilterNode largePairs = having(planBuilder, "first_key", "second_key", "quantity");
        List<EquiJoinClause> pairCriteria = ImmutableList.of(
                new EquiJoinClause(ordersKey, largePairs.getOutputSymbols().get(0)),
                new EquiJoinClause(ordersKey, largePairs.getOutputSymbols().get(1)));
        assertThat(streamingWait(planBuilder, join(planBuilder, INNER, orders, largePairs, pairCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));

        // grouped by brand and joined to the items of the brands, as in TPC-DS q14b, so the build key is the item key
        Symbol itemKey = planBuilder.symbol("item_key", BIGINT);
        Symbol itemBrand = planBuilder.symbol("item_brand", BIGINT);
        FilterNode largeBrands = having(planBuilder, "brand", "quantity");
        PlanNode items = join(
                planBuilder,
                INNER,
                planBuilder.tableScan(ImmutableList.of(itemKey, itemBrand), false),
                largeBrands,
                ImmutableList.of(new EquiJoinClause(itemBrand, largeBrands.getOutputSymbols().getFirst())),
                Optional.empty());
        assertThat(streamingWait(planBuilder, items, 1e9, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.BREAKER));
        // grouped by customer and ticket, as in TPC-DS q34 and q73, with a probe much smaller than the build
        assertThat(streamingWait(planBuilder, having(planBuilder, "customer", "ticket", "quantity"), 1e9, 1e8)).isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.BREAKER));

        // the IN predicate of TPC-H q18, planned with the projections, exchanges and aggregation steps of a distributed plan
        assertThat(streamingWait("SELECT quantity FROM sf3000.lineitem WHERE orderkey IN (SELECT orderkey FROM sf3000.lineitem GROUP BY orderkey HAVING sum(quantity) > 300)"))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        // grouped by more than the build key, as in TPC-DS q23a, under the distinct aggregation that turns the IN predicate into an inner join
        assertThat(streamingWait("SELECT quantity FROM sf3000.lineitem WHERE orderkey IN (SELECT orderkey FROM sf3000.lineitem GROUP BY orderkey, suppkey HAVING sum(quantity) > 300)"))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
    }

    /**
     * Whether a HAVING clause restricts the build keys, and the tier of a probe scan of the given rows below a join with
     * the build. The first output symbol of the build, the build key, has the given distinct values, the probe key has
     * 20,000, and every table of the build has 10 billion rows. Every aggregation of the build has a billion groups,
     * and, as the statistics estimate an aggregation, known distinct values of its grouping keys and unknown ones of
     * its aggregates.
     */
    private static StreamingWait streamingWait(PlanBuilder planBuilder, PlanNode build, double buildDistinctValues, double probeRows)
    {
        TableScanNode probe = scan(planBuilder, "probe");
        FilterNode consumer = consume(planBuilder, probe);
        JoinNode root = join(planBuilder, consumer, build);
        Map<PlanNode, PlanNodeStatsEstimate> estimates = new HashMap<>();
        searchFrom(build).whereIsInstanceOfAny(TableScanNode.class).findAll()
                .forEach(scan -> estimates.put(scan, rows(1e10)));
        for (PlanNode aggregation : searchFrom(build).whereIsInstanceOfAny(AggregationNode.class).findAll()) {
            List<Symbol> groupingKeys = ((AggregationNode) aggregation).getGroupingKeys();
            estimates.put(aggregation, nodeStatistics(1e9, groupingKeys.stream().collect(toImmutableMap(identity(), _ -> 1e9))));
        }
        estimates.put(build, nodeStatistics(1e10, ImmutableMap.of(build.getOutputSymbols().getFirst(), buildDistinctValues)));
        Map<Symbol, Double> probeDistinctValues = ImmutableMap.of(probe.getOutputSymbols().getFirst(), 20_000.0);
        estimates.put(probe, nodeStatistics(probeRows, probeDistinctValues));
        estimates.put(consumer, nodeStatistics(probeRows, probeDistinctValues));
        StatsAndCosts statistics = statistics(estimates);
        return new StreamingWait(
                DynamicFilterWaitClassifier.isHavingOnBuildKey(root, ImmutableSet.of(FILTER), statistics),
                scanPath(root, statistics, probe).tier());
    }

    /**
     * Whether a HAVING clause restricts the build keys, and the tier of the only probe scan of the query, whose filter
     * the statistics predict to keep more than half of the probe rows.
     */
    private StreamingWait streamingWait(@Language("SQL") String sql)
    {
        Plan plan = plan(sql, OPTIMIZED_AND_VALIDATED, false);
        ScanPath path = onlyPath(plan, PARAMETERS);
        assertThat(path.benefit().orElseThrow().kept()).isGreaterThan(0.5);
        PlanNode producer = searchFrom(plan.getRoot()).where(node -> node.getId().equals(path.producer())).findOnlyElement();
        return new StreamingWait(DynamicFilterWaitClassifier.isHavingOnBuildKey(producer, path.dynamicFilters(), plan.getStatsAndCosts()), path.tier());
    }

    private record StreamingWait(boolean havingOnBuildKey, DynamicFilterWaitTier tier) {}

    @Test
    public void testSmallStreamingProbe()
    {
        // the lineitem scan feeds the probe side of the join through streaming operators only
        Plan plan = plan("SELECT l.quantity FROM lineitem l JOIN part p ON l.partkey = p.partkey WHERE p.brand = 'Brand#23'", OPTIMIZED_AND_VALIDATED, false);
        ScanPath path = onlyPath(plan, PARAMETERS);
        assertThat(path.pathClass()).isEqualTo(STREAMING);
        assertThat(path.probeWork()).isLessThan(PARAMETERS.streamingMinProbeWorkBytes());
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.BREAKER);
        BenefitParameters noFloor = benefitParameters(0.25, 0, PARAMETERS.partitionedMaxDistinctValuesPerDriver());
        assertThat(onlyPath(plan, noFloor).tier()).isEqualTo(DynamicFilterWaitTier.STREAMING);

        // a probe scan with no statistics
        Map<PlanNodeId, PlanNodeStatsEstimate> stats = new HashMap<>(plan.getStatsAndCosts().getStats());
        stats.remove(path.scan());
        Plan noProbeStatistics = new Plan(plan.getRoot(), new StatsAndCosts(stats, plan.getStatsAndCosts().getCosts()));
        ScanPath unknownProbe = onlyPath(noProbeStatistics, PARAMETERS);
        assertThat(unknownProbe.probeWork()).isNaN();
        assertThat(unknownProbe.tier()).isEqualTo(DynamicFilterWaitTier.STREAMING);

        // a small scan below a join with no estimate, as for a build table with no statistics, which can output any number of rows
        PlanBuilder planBuilder = planBuilder();
        TableScanNode probe = scan(planBuilder, "probe");
        FilterNode consumer = consume(planBuilder, probe);
        JoinNode root = join(planBuilder, join(planBuilder, consumer, scan(planBuilder, "unknown"), Optional.empty()), scan(planBuilder, "build"));
        assertThat(tiers(root, statistics(ImmutableMap.of(probe, rows(1000), consumer, rows(1000)))))
                .isEqualTo(ImmutableMap.of(probe.getId(), DynamicFilterWaitTier.STREAMING));

        // a small scan in a union with a large one, where an operator above the union, as above the exchange that
        // replaces it, counts only the small scan's share of its work
        TableScanNode smallScan = scan(planBuilder, "small");
        TableScanNode largeScan = scan(planBuilder, "large");
        FilterNode smallInput = consume(planBuilder, smallScan);
        FilterNode largeInput = consume(planBuilder, largeScan);
        Symbol exchangeKey = planBuilder.symbol("exchange_key", BIGINT);
        ExchangeNode exchange = planBuilder.exchange(builder -> builder
                .scope(LOCAL)
                .singleDistributionPartitioningScheme(exchangeKey)
                .addSource(smallInput)
                .addInputsSet(smallInput.getOutputSymbols().getFirst())
                .addSource(largeInput)
                .addInputsSet(largeInput.getOutputSymbols().getFirst()));
        ProjectNode project = planBuilder.project(Assignments.identity(exchangeKey), exchange);
        root = join(planBuilder, project, scan(planBuilder, "build"));
        StatsAndCosts statistics = statistics(ImmutableMap.of(
                smallScan, rows(1000),
                smallInput, rows(1000),
                largeScan, rows(1e9),
                largeInput, rows(1e9),
                exchange, rows(1e9 + 1000),
                project, rows(1e9 + 1000)));
        assertThat(tiers(root, statistics)).isEqualTo(ImmutableMap.of(
                smallScan.getId(), DynamicFilterWaitTier.BREAKER,
                largeScan.getId(), DynamicFilterWaitTier.STREAMING));
    }

    @ParameterizedTest
    @CsvSource({
            // TPC-DS q23: the customer filter, which the statistics cannot estimate, gates the build of the item join
            "true, false, false, NaN, NaN, 1GB, CONDITIONAL_BREAKER, GATING_BREAKER",
            // TPC-DS q04: the statistics predict that the gate keeps every row
            "true, false, false, 1e6, NaN, 1GB, BREAKER, BREAKER",
            // the gate keeps a fraction of the customers of the catalog sales, not of the fewer ones the item join outputs
            "true, false, false, 1e4, 1e4, 1GB, CONDITIONAL_BREAKER, GATING_BREAKER",
            // TPC-DS q14b: the store sales scan streams into the item join, whose filter the statistics predict to remove
            // no rows, so it keeps the connector's wait and is not judged again
            "false, false, false, NaN, NaN, 1GB, BREAKER, BREAKER",
            // a gate below an aggregation in the build does not scale the build rows
            "true, true, false, NaN, NaN, 1GB, BREAKER, BREAKER",
            // the statistics of the build include the join with the dates inside it, so its filter is no gate
            "true, false, true, NaN, NaN, 1GB, BREAKER, BREAKER",
            // a probe below the floor for gated paths
            "true, false, false, NaN, NaN, 1TB, BREAKER, BREAKER",
    })
    public void testGatedBreakers(
            boolean itemAggregation,
            boolean catalogAggregation,
            boolean dateGate,
            double bestCustomers,
            double itemJoinRows,
            String gatedMinProbeWork,
            DynamicFilterWaitTier itemTier,
            DynamicFilterWaitTier gateTier)
    {
        BenefitParameters parameters = benefitParameters(0.25, PARAMETERS.streamingMinProbeWorkBytes(), DataSize.valueOf(gatedMinProbeWork).toBytes(), PARAMETERS.partitionedMaxDistinctValuesPerDriver());
        Plan plan = storeSalesPlan(itemAggregation, catalogAggregation, dateGate, bestCustomers, itemJoinRows);
        List<ScanPath> paths = DynamicFilterWaitClassifier.analyze(plan.getRoot(), plan.getStatsAndCosts(), ImmutableSet.of(), parameters);
        assertThat(filterTiers(paths)).isEqualTo(ImmutableMap.of(
                ITEM_FILTER, itemTier,
                dateGate ? DATE_FILTER : CUSTOMER_FILTER, gateTier));
        if (itemTier == DynamicFilterWaitTier.CONDITIONAL_BREAKER) {
            ConditionalBenefit benefit = paths.stream()
                    .flatMap(path -> path.conditionalBenefit().stream())
                    .collect(onlyElement());
            assertThat(benefit.buildRows()).isEqualTo(1.5e6);
            assertThat(benefit.gates()).isEqualTo(ImmutableMap.of(CUSTOMER_FILTER, new GateEstimate(new Symbol(BIGINT, "catalog_customer"), 1e6)));
        }
    }

    @Test
    public void testGatedDecision()
    {
        Plan plan = storeSalesPlan();
        ConditionalBenefit benefit = DynamicFilterWaitClassifier.analyze(plan.getRoot(), plan.getStatsAndCosts(), ImmutableSet.of(), PARAMETERS).stream()
                .flatMap(path -> path.conditionalBenefit().stream())
                .collect(onlyElement());

        // the best customers of q23 are 0.15% of the customers, so few items remain in the build
        List<Long> customers = LongStream.range(0, 1500).map(customer -> 2 * customer).boxed().toList();
        assertThat(decide(benefit, Domain.multipleValues(BIGINT, customers))).isEqualTo(DynamicFilterWaitTier.BENEFICIAL_BREAKER);
        assertThat(decide(benefit, Domain.none(BIGINT))).isEqualTo(DynamicFilterWaitTier.BENEFICIAL_BREAKER);
        // a gate that keeps all values, as one that was unblocked or abandoned, cuts nothing
        assertThat(decide(benefit, Domain.all(BIGINT))).isEqualTo(DynamicFilterWaitTier.BREAKER);
        // the collected domain of consecutive integers is a range, whose values are counted
        Domain consecutiveCustomers = collapseConsecutiveValues(Domain.multipleValues(BIGINT, LongStream.range(0, 1500).boxed().toList()));
        assertThat(consecutiveCustomers.getValues().getRanges().getRangeCount()).isEqualTo(1);
        assertThat(decide(benefit, consecutiveCustomers)).isEqualTo(DynamicFilterWaitTier.BENEFICIAL_BREAKER);
        // also beyond the integers a double holds exactly
        Domain largeCustomers = collapseConsecutiveValues(Domain.multipleValues(BIGINT, LongStream.range(1L << 62, (1L << 62) + 1500).boxed().toList()));
        assertThat(DynamicFilterWaitClassifier.distinctValues(largeCustomers)).isEqualTo(1500);
        // floating point values are counted
        assertThat(decide(benefit, Domain.multipleValues(DOUBLE, customers.stream().map(Long::doubleValue).toList()))).isEqualTo(DynamicFilterWaitTier.BENEFICIAL_BREAKER);
        // the values of a range of another type are unknown
        assertThat(decide(benefit, Domain.create(ValueSet.ofRanges(Range.range(VARCHAR, utf8Slice("a"), true, utf8Slice("z"), true)), false))).isEqualTo(DynamicFilterWaitTier.BREAKER);
        // so is the fraction a gate keeps when the distinct values of its scan column are unknown
        GateEstimate customerGate = benefit.gates().get(CUSTOMER_FILTER);
        ConditionalBenefit unknownGateProbe = withGates(benefit, ImmutableMap.of(CUSTOMER_FILTER, new GateEstimate(customerGate.column(), Double.NaN)));
        assertThat(decide(unknownGateProbe, Domain.multipleValues(BIGINT, customers))).isEqualTo(DynamicFilterWaitTier.BREAKER);

        // two gates on the customer column keep no more than either one
        DynamicFilterId otherCustomerFilter = new DynamicFilterId("other_customer");
        ConditionalBenefit twoGates = withGates(benefit, ImmutableMap.of(CUSTOMER_FILTER, customerGate, otherCustomerFilter, customerGate));
        assertThat(twoGates.decide(ImmutableMap.of(CUSTOMER_FILTER, 250_000.0, otherCustomerFilter, 250_000.0), PARAMETERS.minBenefit(), PARAMETERS.costRatio()).tier())
                .isEqualTo(DynamicFilterWaitTier.BREAKER);

        // a gate that keeps almost all of a build with unique items keeps almost all of its items
        Benefit uniqueItems = new Benefit(ImmutableList.of(new FilterEstimate(ITEM_FILTER, 550, ImmutableMap.of(new Symbol(BIGINT, "store_item"), 1000.0), Double.POSITIVE_INFINITY)), 1e7, 1e10);
        ConditionalBenefit uniqueItemsBenefit = new ConditionalBenefit(benefit.scan(), benefit.producer(), uniqueItems, 550, ImmutableMap.of(), benefit.gates());
        Domain almostAllCustomers = Domain.create(ValueSet.ofRanges(Range.range(BIGINT, 0L, true, 999_998L, true)), false);
        assertThat(decide(uniqueItemsBenefit, almostAllCustomers)).isEqualTo(DynamicFilterWaitTier.BREAKER);
    }

    private static ConditionalBenefit withGates(ConditionalBenefit benefit, Map<DynamicFilterId, GateEstimate> gates)
    {
        return new ConditionalBenefit(benefit.scan(), benefit.producer(), benefit.benefit(), benefit.buildRows(), benefit.otherKept(), gates);
    }

    private static DynamicFilterWaitTier decide(ConditionalBenefit benefit, Domain gateDomain)
    {
        return benefit.decide(ImmutableMap.of(CUSTOMER_FILTER, DynamicFilterWaitClassifier.distinctValues(gateDomain)), PARAMETERS.minBenefit(), PARAMETERS.costRatio()).tier();
    }

    /**
     * The plan of {@link #storeSalesPlan(boolean, boolean, boolean, double, double)} shaped like q23.
     */
    static Plan storeSalesPlan()
    {
        return storeSalesPlan(true, false, false, Double.NaN, Double.NaN);
    }

    /**
     * A plan shaped like a branch of TPC-DS q23: store sales grouped by item probe a join with 1.5M catalog
     * sales on the item, which produces the item filter, and its output probes a join with the best customers, which
     * produces the customer filter that the catalog sales scan consumes. The statistics see each of the 200k items in
     * the catalog sales, so the item filter looks useless, while the customer filter keeps few catalog sales.
     *
     * @param itemAggregation whether the store sales reach the item join through an aggregation, as in q23, or stream into it
     * @param catalogAggregation whether the catalog sales reach the item join through an aggregation
     * @param dateGate whether the catalog sales consume a filter from a join with the dates inside the build of the item join
     *         instead of the customer filter
     * @param bestCustomers the distinct customers among the best customers, unknown in q23
     * @param itemJoinRows the output rows of the item join, each with its own customer, unknown in q23
     */
    static Plan storeSalesPlan(boolean itemAggregation, boolean catalogAggregation, boolean dateGate, double bestCustomers, double itemJoinRows)
    {
        PlanBuilder planBuilder = planBuilder();
        Symbol storeItem = planBuilder.symbol("store_item", BIGINT);
        TableScanNode storeSales = planBuilder.tableScan(ImmutableList.of(storeItem), false);
        FilterNode storeSalesConsumer = planBuilder.filter(dynamicFilter(ITEM_FILTER, storeItem, EQUAL, false), storeSales);
        PlanNode items = itemAggregation ? aggregation(planBuilder, FINAL, storeSalesConsumer) : storeSalesConsumer;

        Symbol catalogItem = planBuilder.symbol("catalog_item", BIGINT);
        Symbol catalogCustomer = planBuilder.symbol("catalog_customer", BIGINT);
        Symbol catalogDate = planBuilder.symbol("catalog_date", BIGINT);
        TableScanNode catalogSales = planBuilder.tableScan(ImmutableList.of(catalogItem, catalogCustomer, catalogDate), false);
        FilterNode catalogSalesConsumer = planBuilder.filter(dynamicFilter(dateGate ? DATE_FILTER : CUSTOMER_FILTER, dateGate ? catalogDate : catalogCustomer, EQUAL, false), catalogSales);
        TableScanNode dates = scan(planBuilder, "date");
        PlanNode catalogBuild = catalogSalesConsumer;
        if (dateGate) {
            catalogBuild = join(planBuilder, INNER, catalogSalesConsumer, dates, ImmutableList.of(new EquiJoinClause(catalogDate, dates.getOutputSymbols().getFirst())), Optional.of(DATE_FILTER));
        }
        else if (catalogAggregation) {
            catalogBuild = planBuilder.aggregation(builder -> builder
                    .step(FINAL)
                    .singleGroupingSet(catalogItem, catalogCustomer)
                    .source(catalogSalesConsumer));
        }
        JoinNode itemJoin = join(planBuilder, INNER, items, catalogBuild, ImmutableList.of(new EquiJoinClause(storeItem, catalogItem)), Optional.of(ITEM_FILTER));

        TableScanNode bestCustomerSales = scan(planBuilder, "best_customer");
        PlanNode best = aggregation(planBuilder, FINAL, bestCustomerSales);
        Symbol bestCustomer = best.getOutputSymbols().getFirst();
        JoinNode root = join(planBuilder, INNER, itemJoin, best, ImmutableList.of(new EquiJoinClause(catalogCustomer, bestCustomer)), Optional.of(CUSTOMER_FILTER));

        Map<Symbol, Double> storeDistinctValues = ImmutableMap.of(storeItem, 2e5);
        Map<Symbol, Double> catalogDistinctValues = ImmutableMap.of(catalogItem, 2e5, catalogCustomer, 1e6, catalogDate, 1800.0);
        StatsAndCosts statistics = statistics(ImmutableMap.<PlanNode, PlanNodeStatsEstimate>builder()
                .put(storeSales, nodeStatistics(1e10, storeDistinctValues))
                .put(storeSalesConsumer, nodeStatistics(1e10, storeDistinctValues))
                .put(items, nodeStatistics(itemAggregation ? 2e5 : 1e10, storeDistinctValues))
                .put(catalogSales, nodeStatistics(1.5e6, catalogDistinctValues))
                .put(catalogSalesConsumer, nodeStatistics(1.5e6, catalogDistinctValues))
                .put(catalogBuild, nodeStatistics(1.5e6, catalogDistinctValues))
                .put(itemJoin, nodeStatistics(itemJoinRows, ImmutableMap.of(catalogCustomer, itemJoinRows)))
                .put(dates, keyStatistics(dates, 60))
                .put(bestCustomerSales, rows(1e9))
                .put(best, nodeStatistics(Double.NaN, ImmutableMap.of(bestCustomer, bestCustomers)))
                .buildKeepingLast());
        return new Plan(root, statistics);
    }

    private static Map<DynamicFilterId, DynamicFilterWaitTier> filterTiers(List<ScanPath> paths)
    {
        return paths.stream()
                .collect(toImmutableMap(path -> getOnlyElement(path.dynamicFilters()), ScanPath::tier));
    }

    private static ScanPath onlyPath(Plan plan, BenefitParameters parameters)
    {
        return DynamicFilterWaitClassifier.analyze(plan.getRoot(), plan.getStatsAndCosts(), ImmutableSet.of(), parameters).stream()
                .collect(onlyElement());
    }

    private static ScanPath scanPath(PlanNode root, StatsAndCosts statistics, TableScanNode scan)
    {
        return DynamicFilterWaitClassifier.analyze(root, statistics, ImmutableSet.of(), PARAMETERS).stream()
                .filter(path -> path.scan().equals(scan.getId()))
                .collect(onlyElement());
    }

    private static double distinctValuesLimit(PlanNode root, Set<DynamicFilterId> singleTaskDynamicFilters)
    {
        return DynamicFilterWaitClassifier.analyze(root, StatsAndCosts.empty(), singleTaskDynamicFilters, PARAMETERS).stream()
                .collect(onlyElement())
                .benefit().orElseThrow()
                .filters().stream()
                .collect(onlyElement())
                .distinctValuesLimit();
    }

    private static Map<PlanNodeId, PathClass> pathClasses(PlanNode root)
    {
        return DynamicFilterWaitClassifier.analyze(root, StatsAndCosts.empty(), ImmutableSet.of(), PARAMETERS).stream()
                .collect(toImmutableMap(ScanPath::scan, ScanPath::pathClass));
    }

    private static Map<PlanNodeId, DynamicFilterWaitTier> tiers(PlanNode root, StatsAndCosts statistics)
    {
        return DynamicFilterWaitClassifier.analyze(root, statistics, ImmutableSet.of(), PARAMETERS).stream()
                .collect(toImmutableMap(ScanPath::scan, ScanPath::tier));
    }

    /**
     * The default minimum benefit, streaming probe to build ratio, gated probe work floor and filter size, with 3 tasks
     * of 32 drivers that each collect up to the given number of distinct values, for both replicated and partitioned
     * builds.
     */
    private static BenefitParameters benefitParameters(double costRatio, long streamingMinProbeWorkBytes, long distinctValuesPerDriver)
    {
        return benefitParameters(costRatio, streamingMinProbeWorkBytes, DataSize.of(1, GIGABYTE).toBytes(), distinctValuesPerDriver);
    }

    private static BenefitParameters benefitParameters(double costRatio, long streamingMinProbeWorkBytes, long gatedMinProbeWorkBytes, long distinctValuesPerDriver)
    {
        return new BenefitParameters(0.5, costRatio, streamingMinProbeWorkBytes, 0.05, gatedMinProbeWorkBytes, 3, 32, distinctValuesPerDriver, distinctValuesPerDriver, DataSize.of(10, MEGABYTE).toBytes());
    }

    private static StatsAndCosts statistics(Map<PlanNode, PlanNodeStatsEstimate> statistics)
    {
        return new StatsAndCosts(
                statistics.entrySet().stream()
                        .collect(toImmutableMap(entry -> entry.getKey().getId(), Map.Entry::getValue)),
                ImmutableMap.of());
    }

    private static PlanNodeStatsEstimate rows(double rowCount)
    {
        return PlanNodeStatsEstimate.builder()
                .setOutputRowCount(rowCount)
                .build();
    }

    /**
     * Statistics of a node with as many rows as distinct values of its first output symbol.
     */
    private static PlanNodeStatsEstimate keyStatistics(PlanNode node, double distinctValues)
    {
        return nodeStatistics(distinctValues, ImmutableMap.of(node.getOutputSymbols().getFirst(), distinctValues));
    }

    private static PlanNodeStatsEstimate nodeStatistics(double rowCount, Map<Symbol, Double> distinctValues)
    {
        PlanNodeStatsEstimate.Builder statistics = PlanNodeStatsEstimate.builder().setOutputRowCount(rowCount);
        distinctValues.forEach((symbol, count) -> statistics.addSymbolStatistics(symbol, SymbolStatsEstimate.builder().setDistinctValuesCount(count).build()));
        return statistics.build();
    }

    private static PlanBuilder planBuilder()
    {
        return new PlanBuilder(new PlanNodeIdAllocator(), PLANNER_CONTEXT, TEST_SESSION);
    }

    private static TableScanNode scan(PlanBuilder planBuilder, String name)
    {
        return planBuilder.tableScan(ImmutableList.of(planBuilder.symbol(name + "_key", BIGINT)), false);
    }

    private static FilterNode consume(PlanBuilder planBuilder, TableScanNode scan)
    {
        return planBuilder.filter(dynamicFilter(scan.getOutputSymbols().getFirst(), EQUAL, false), scan);
    }

    private static Expression dynamicFilter(Symbol input, ComparisonOperator operator, boolean nullAllowed)
    {
        return dynamicFilter(FILTER, input, operator, nullAllowed);
    }

    private static Expression dynamicFilter(DynamicFilterId filterId, Symbol input, ComparisonOperator operator, boolean nullAllowed)
    {
        return createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), filterId, BIGINT, input.toSymbolReference(), operator, nullAllowed);
    }

    /**
     * A HAVING clause on the sum of the last column of a table, grouped by its other columns.
     */
    private static FilterNode having(PlanBuilder planBuilder, String... columns)
    {
        List<Symbol> symbols = Stream.of(columns)
                .map(column -> planBuilder.symbol(column, BIGINT))
                .collect(toImmutableList());
        Symbol total = planBuilder.symbol("total", BIGINT);
        AggregationNode totals = planBuilder.aggregation(builder -> builder
                .step(SINGLE)
                .singleGroupingSet(symbols.subList(0, symbols.size() - 1).toArray(Symbol[]::new))
                .addAggregation(total, new Aggregation(
                        FUNCTION_RESOLUTION.resolveFunction("sum", fromTypes(BIGINT)),
                        ImmutableList.of(symbols.getLast().toSymbolReference()),
                        false,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty()))
                .source(planBuilder.tableScan(symbols, false)));
        return planBuilder.filter(comparison(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), GREATER_THAN, total.toSymbolReference(), new Constant(BIGINT, 300L)), totals);
    }

    private static PlanNode aggregation(PlanBuilder planBuilder, Step step, PlanNode source)
    {
        return planBuilder.aggregation(builder -> builder
                .step(step)
                .singleGroupingSet(source.getOutputSymbols().getFirst())
                .source(source));
    }

    private static UnionNode union(PlanBuilder planBuilder, PlanNode first, PlanNode second)
    {
        Symbol unionKey = planBuilder.symbol("union_key", BIGINT);
        return planBuilder.union(
                ImmutableListMultimap.of(unionKey, first.getOutputSymbols().getFirst(), unionKey, second.getOutputSymbols().getFirst()),
                ImmutableList.of(first, second));
    }

    /**
     * Joins on the first output symbols of both sides, producing {@link #FILTER} from the build side.
     */
    private static JoinNode join(PlanBuilder planBuilder, PlanNode probe, PlanNode build)
    {
        return join(planBuilder, probe, build, Optional.of(FILTER));
    }

    private static JoinNode join(PlanBuilder planBuilder, PlanNode probe, PlanNode build, Optional<DynamicFilterId> dynamicFilter)
    {
        return join(planBuilder, INNER, probe, build, ImmutableList.of(new EquiJoinClause(probe.getOutputSymbols().getFirst(), build.getOutputSymbols().getFirst())), dynamicFilter);
    }

    /**
     * Joins on the criteria, producing the dynamic filter, if any, from the first output symbol of the build side.
     */
    private static JoinNode join(PlanBuilder planBuilder, JoinType type, PlanNode probe, PlanNode build, List<EquiJoinClause> criteria, Optional<DynamicFilterId> dynamicFilter)
    {
        return planBuilder.join(
                type,
                probe,
                build,
                criteria,
                probe.getOutputSymbols(),
                build.getOutputSymbols(),
                Optional.empty(),
                dynamicFilter.map(filterId -> ImmutableMap.of(filterId, build.getOutputSymbols().getFirst())).orElse(ImmutableMap.of()));
    }
}
