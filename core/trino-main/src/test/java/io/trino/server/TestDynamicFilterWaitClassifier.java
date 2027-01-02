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
import io.trino.execution.DynamicFilterLimits;
import io.trino.metadata.TestingFunctionResolution;
import io.trino.server.DynamicFilterBenefitEstimator.Benefit;
import io.trino.server.DynamicFilterBenefitEstimator.BenefitParameters;
import io.trino.server.DynamicFilterBenefitEstimator.ConditionalBenefit;
import io.trino.server.DynamicFilterBenefitEstimator.FilterEstimate;
import io.trino.server.DynamicFilterBenefitEstimator.GateEstimate;
import io.trino.server.DynamicFilterWaitClassifier.Classification;
import io.trino.server.DynamicFilterWaitClassifier.PathClass;
import io.trino.server.DynamicFilterWaitClassifier.ScanPath;
import io.trino.split.DynamicFilterWaitTier;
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
import java.util.OptionalDouble;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.MoreCollectors.onlyElement;
import static io.airlift.units.DataSize.Unit.GIGABYTE;
import static io.airlift.units.DataSize.Unit.MEGABYTE;
import static io.trino.SessionTestUtils.TEST_SESSION;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.server.DynamicFilterWaitClassifier.PathClass.BLOCKING;
import static io.trino.server.DynamicFilterWaitClassifier.PathClass.STREAMING;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.spi.type.BooleanType.BOOLEAN;
import static io.trino.spi.type.VarcharType.VARCHAR;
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
import static io.trino.sql.planner.plan.ExchangeNode.replicatedExchange;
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
    private static final DynamicFilterId PROMOTED_ITEM_FILTER = new DynamicFilterId("promoted_item");
    private static final DynamicFilterId PREFERRED_CUSTOMER_FILTER = new DynamicFilterId("preferred_customer");
    private static final BenefitParameters PARAMETERS = benefitParameters(0.25, DataSize.of(100, MEGABYTE).toBytes(), new DynamicFilterConfig());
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
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), BLOCKING));
        assertThat(DynamicFilterWaitClassifier.classify(root, StatsAndCosts.empty(), ImmutableSet.of(), PARAMETERS).tier(probe.getId(), FILTER)).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);

        // under the build side of another join, as in TPC-DS q04
        TableScanNode customer = scan(planBuilder, "customer");
        JoinNode factJoin = join(planBuilder, scan(planBuilder, "fact"), consume(planBuilder, customer), Optional.empty());
        assertThat(pathClasses(join(planBuilder, planBuilder.gatheringExchange(REMOTE, factJoin), scan(planBuilder, "build")))).isEqualTo(ImmutableMap.of(customer.getId(), BLOCKING));

        // a union with a streaming branch and a branch under a final aggregation
        TableScanNode streamingBranch = scan(planBuilder, "streaming");
        TableScanNode blockingBranch = scan(planBuilder, "blocking");
        PlanNode streamingSource = consume(planBuilder, streamingBranch);
        PlanNode blockingSource = aggregation(planBuilder, FINAL, consume(planBuilder, blockingBranch));
        root = join(planBuilder, union(planBuilder, streamingSource, blockingSource), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(streamingBranch.getId(), STREAMING, blockingBranch.getId(), BLOCKING));

        // an operator the classifier does not know
        probe = scan(planBuilder, "probe");
        root = join(planBuilder, planBuilder.distinctLimit(10, ImmutableList.of(probe.getOutputSymbols().getFirst()), consume(planBuilder, probe)), scan(planBuilder, "build"));
        assertThat(pathClasses(root)).isEqualTo(ImmutableMap.of(probe.getId(), BLOCKING));
    }

    @Test
    public void testSelectiveBuildFilter()
    {
        // a selective filter on the build, as in TPC-H q17
        Plan plan = plan(
                "SELECT l.quantity FROM (" + SUPPLIED_PARTS + ") l JOIN part p ON l.partkey = p.partkey WHERE p.brand = 'Brand#23' AND p.container = 'MED BOX'",
                OPTIMIZED_AND_VALIDATED,
                false);
        ScanPath path = onlyPath(plan, PARAMETERS);
        assertThat(path.pathClass()).isEqualTo(BLOCKING);
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.BENEFICIAL);
        Benefit benefit = path.benefit().orElseThrow();
        assertThat(benefit.kept()).isBetween(0.0, 0.1);
        assertThat(benefit.buildWork()).isPositive();
        assertThat(benefit.probeWork()).isGreaterThan(benefit.buildWork());

        // a build with more distinct values than the filter collects
        DynamicFilterConfig noDistinctValues = new DynamicFilterConfig()
                .setMaxDistinctValuesPerDriver(0)
                .setPartitionedMaxDistinctValuesPerDriver(0);
        assertThat(onlyPath(plan, benefitParameters(0.25, PARAMETERS.streamingMinProbeWorkBytes(), noDistinctValues)).tier()).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    @Test
    public void testInvalidBenefitParameters()
    {
        // a cost ratio that is not a number, or a negative streaming probe to build ratio
        assertThatThrownBy(() -> benefitParameters(Double.NaN, PARAMETERS.streamingMinProbeWorkBytes(), new DynamicFilterConfig()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BenefitParameters(0.5, 0.25, PARAMETERS.streamingMinProbeWorkBytes(), -0.01, PARAMETERS.gatedMinProbeWorkBytes(), 3, 32, PARAMETERS.limits(), PARAMETERS.partitionedLimits(), PARAMETERS.maxSizePerFilter()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testFilterRemovesNothing()
    {
        // every part joins, so the filter removes nothing
        Plan plan = plan("SELECT l.quantity FROM (" + SUPPLIED_PARTS + ") l JOIN part p ON l.partkey = p.partkey", OPTIMIZED_AND_VALIDATED, false);
        ScanPath path = onlyPath(plan, PARAMETERS);
        assertThat(path.benefit().orElseThrow().kept()).isCloseTo(1.0, offset(0.01));
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    @Test
    public void testRangeFilter()
    {
        // a range filter keeps an unknown fraction of rows, so it has no estimate
        Plan plan = plan(
                "SELECT l.quantity FROM (" + SUPPLIED_PARTS + ") l, part p WHERE l.partkey < p.partkey AND p.brand = 'Brand#23' AND p.container = 'MED BOX'",
                OPTIMIZED_AND_VALIDATED,
                false);
        ScanPath path = onlyPath(plan, PARAMETERS);
        assertThat(path.benefit().orElseThrow().filters()).singleElement()
                .satisfies(filter -> assertThat(filter.probeDistinctValues()).isEmpty());
        assertThat(path.benefit().orElseThrow().kept()).isNaN();
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    @Test
    public void testDistinctValuesLimit()
    {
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
        // 200kB per driver holds a hash table of 16,384 slots of a value and a control byte, which is at most 15/16 full
        assertThat(distinctValuesLimit(semiJoin, ImmutableSet.of(), PARAMETERS)).isEqualTo(3 * 15_360);
        // in a stage with a single task, as when the build has no remote exchange, only that task collects the filter
        assertThat(distinctValuesLimit(semiJoin, ImmutableSet.of(FILTER), PARAMETERS)).isEqualTo(15_360);
        // only the slots of the table, each with the offset, pointer and control byte of a varchar value, have a power of two
        // capacity: 131,072 of them leave the rest of the 5MB for the bytes of the values, by default 50 each
        Symbol name = planBuilder.symbol("name", VARCHAR);
        Symbol filteringName = planBuilder.symbol("filtering_name", VARCHAR);
        SemiJoinNode varcharSemiJoin = planBuilder.semiJoin(
                aggregation(planBuilder, FINAL, consume(planBuilder, planBuilder.tableScan(ImmutableList.of(name), false))),
                planBuilder.tableScan(ImmutableList.of(filteringName), false),
                name,
                filteringName,
                planBuilder.symbol("varchar_match", BOOLEAN),
                Optional.empty(),
                Optional.of(FILTER));
        BenefitParameters varcharLimits = benefitParameters(0.25, PARAMETERS.streamingMinProbeWorkBytes(), new DynamicFilterConfig()
                .setPartitionedMaxDistinctValuesPerDriver(100_000)
                .setPartitionedMaxSizePerDriver(DataSize.of(5, MEGABYTE))
                .setPartitionedMaxSizePerOperator(DataSize.of(10, MEGABYTE)));
        assertThat(distinctValuesLimit(varcharSemiJoin, ImmutableSet.of(FILTER), varcharLimits)).isEqualTo((DataSize.of(5, MEGABYTE).toBytes() - 131_072 * 13) / 50.0);

        // a join collects its filter with every driver of the task, in a single task for a replicated build and in each
        // task for a partitioned one, with the limit per driver of each, which binds here before the size limits
        BenefitParameters joinLimits = benefitParameters(0.25, PARAMETERS.streamingMinProbeWorkBytes(), new DynamicFilterConfig()
                .setMaxDistinctValuesPerDriver(1000)
                .setPartitionedMaxDistinctValuesPerDriver(100));
        JoinNode replicatedJoin = join(planBuilder, consume(planBuilder, scan(planBuilder, "probe")), replicatedExchange(new PlanNodeId("replicated"), REMOTE, scan(planBuilder, "build")));
        assertThat(distinctValuesLimit(replicatedJoin, ImmutableSet.of(), joinLimits)).isEqualTo(32.0 * 1000);
        JoinNode partitionedJoin = join(planBuilder, consume(planBuilder, scan(planBuilder, "probe")), scan(planBuilder, "build"));
        assertThat(distinctValuesLimit(partitionedJoin, ImmutableSet.of(), joinLimits)).isEqualTo(3.0 * 32 * 100);
        // by default the 5MB limit of the task binds for a replicated build, and the 10MB limit of the coordinator for a
        // partitioned one, over a list that can retain 1.5 times the size of its values
        assertThat(distinctValuesLimit(replicatedJoin, ImmutableSet.of(), PARAMETERS)).isEqualTo(DataSize.of(5, MEGABYTE).toBytes() / (1.5 * Long.BYTES));
        assertThat(distinctValuesLimit(partitionedJoin, ImmutableSet.of(), PARAMETERS)).isEqualTo(DataSize.of(10, MEGABYTE).toBytes() / (1.5 * Long.BYTES));

        // a build of long varchar values, of which the filter collects fewer than the drivers could before it reaches its size limit
        TableScanNode probe = planBuilder.tableScan(ImmutableList.of(planBuilder.symbol("probe_name", VARCHAR)), false);
        FilterNode consumer = consume(planBuilder, probe);
        TableScanNode build = planBuilder.tableScan(ImmutableList.of(planBuilder.symbol("build_name", VARCHAR)), false);
        Symbol buildKey = build.getOutputSymbols().getFirst();
        JoinNode root = join(planBuilder, aggregation(planBuilder, FINAL, consumer), build);
        Map<Symbol, Double> probeDistinctValues = ImmutableMap.of(probe.getOutputSymbols().getFirst(), 1e7);
        StatsAndCosts statistics = statistics(ImmutableMap.of(
                probe, nodeStatistics(1e9, probeDistinctValues),
                consumer, nodeStatistics(1e9, probeDistinctValues),
                build, PlanNodeStatsEstimate.builder()
                        .setOutputRowCount(1e5)
                        .addSymbolStatistics(buildKey, SymbolStatsEstimate.builder().setDistinctValuesCount(1e5).setAverageRowSize(1000).build())
                        .build()));
        Benefit benefit = scanPath(root, statistics, probe).benefit().orElseThrow();
        // each value takes its bytes and an offset
        assertThat(getOnlyElement(benefit.filters()).distinctValuesLimit()).isEqualTo(DataSize.of(10, MEGABYTE).toBytes() / (1.5 * (1000 + Integer.BYTES)));
        // the collected filter degrades to a range, which keeps every probe row by the estimate
        assertThat(benefit.kept()).isEqualTo(1.0);
    }

    @Test
    public void testBuildWithNoStatistics()
    {
        // a build scan with no statistics and no output symbols, as for a count(*) of a table with no statistics
        PlanBuilder planBuilder = planBuilder();
        TableScanNode countScan = planBuilder.tableScan(ImmutableList.of(), false);
        TableScanNode keyScan = scan(planBuilder, "build");
        JoinNode countBuild = join(planBuilder, INNER, keyScan, countScan, ImmutableList.of(), Optional.empty());
        JoinNode countJoin = join(planBuilder, aggregation(planBuilder, FINAL, consume(planBuilder, scan(planBuilder, "probe"))), countBuild);
        ScanPath path = onlyPath(new Plan(countJoin, statistics(ImmutableMap.of(keyScan, rows(100), countBuild, rows(100)))), PARAMETERS);
        assertThat(path.benefit().orElseThrow().buildWork()).isNaN();
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    @Test
    public void testProbeSymbolsOfBothSidesOfCrossJoin()
    {
        // the join compares its build symbol with a symbol from each side of a cross join, and the filter reaches both scans
        PlanBuilder planBuilder = planBuilder();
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
    }

    @Test
    public void testSeveralPredicatesOnOneScan()
    {
        // a filter with several predicates on one scan keeps no more than its most selective equality,
        // while a range or an equality that matches nulls, as for IS NOT DISTINCT FROM, has no estimate
        PlanBuilder planBuilder = planBuilder();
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
        TableScanNode build = scan(planBuilder, "build");
        Symbol buildKey = build.getOutputSymbols().getFirst();
        JoinNode root = join(planBuilder, INNER, multiColumnKeys, build, ImmutableList.of(new EquiJoinClause(z, buildKey), new EquiJoinClause(x, buildKey)), Optional.of(FILTER));
        StatsAndCosts statistics = statistics(ImmutableMap.of(
                multiColumnKeys, nodeStatistics(1e9, ImmutableMap.of(x, 1e6, y, 1e8, z, 100.0, w, 1e9)),
                build, keyStatistics(build, 100)));
        assertThat(scanPath(root, statistics, multiColumn).benefit().orElseThrow().kept()).isEqualTo(1e-4);
    }

    @Test
    public void testScanUnderUnion()
    {
        // a scan under a union: the distinct values of the probe symbol come from the scan's branch, not from every branch
        PlanBuilder planBuilder = planBuilder();
        TableScanNode fewScan = scan(planBuilder, "few");
        PlanNode fewKeys = aggregation(planBuilder, FINAL, consume(planBuilder, fewScan));
        PlanNode manyKeys = aggregation(planBuilder, FINAL, consume(planBuilder, scan(planBuilder, "many")));
        UnionNode keys = union(planBuilder, fewKeys, manyKeys);
        TableScanNode build = scan(planBuilder, "build");
        JoinNode root = join(planBuilder, keys, build);
        StatsAndCosts statistics = statistics(ImmutableMap.of(
                fewKeys, keyStatistics(fewKeys, 100),
                manyKeys, keyStatistics(manyKeys, 1e7),
                keys, keyStatistics(keys, 1e7 + 100),
                build, keyStatistics(build, 100)));
        assertThat(scanPath(root, statistics, fewScan).benefit().orElseThrow().kept()).isEqualTo(1.0);
        // also when a projection above the union renames the probe symbol
        Symbol renamedKey = planBuilder.symbol("renamed_key", BIGINT);
        ProjectNode renamedKeys = planBuilder.project(Assignments.of(renamedKey, keys.getOutputSymbols().getFirst().toSymbolReference()), keys);
        root = join(planBuilder, renamedKeys, build);
        statistics = statistics(ImmutableMap.of(
                fewKeys, keyStatistics(fewKeys, 100),
                manyKeys, keyStatistics(manyKeys, 1e7),
                keys, keyStatistics(keys, 1e7 + 100),
                renamedKeys, keyStatistics(renamedKeys, 1e7 + 100),
                build, keyStatistics(build, 100)));
        assertThat(scanPath(root, statistics, fewScan).benefit().orElseThrow().kept()).isEqualTo(1.0);

        // an empty branch adds no work above the union, even when the other branch has no statistics
        TableScanNode emptyScan = scan(planBuilder, "empty");
        FilterNode emptyInput = consume(planBuilder, emptyScan);
        UnionNode union = union(planBuilder, emptyInput, scan(planBuilder, "unknown"));
        PlanNode unionKeys = aggregation(planBuilder, FINAL, union);
        root = join(planBuilder, unionKeys, build);
        statistics = statistics(ImmutableMap.of(
                emptyScan, rows(0),
                emptyInput, rows(0),
                unionKeys, rows(1e6),
                build, keyStatistics(build, 100)));
        ScanPath path = scanPath(root, statistics, emptyScan);
        assertThat(path.benefit().orElseThrow().probeWork()).isEqualTo(0.0);
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    @Test
    public void testScanOnBuildSideOfOuterJoin()
    {
        // a scan on the build side of an outer join: the distinct values of the probe symbol come from the join's other side,
        // so the scan's own symbol, which the join compares with it, supplies them
        PlanBuilder planBuilder = planBuilder();
        TableScanNode build = scan(planBuilder, "build");
        TableScanNode outer = scan(planBuilder, "outer");
        Symbol outerKey = outer.getOutputSymbols().getFirst();
        TableScanNode inner = scan(planBuilder, "inner");
        FilterNode innerConsumer = consume(planBuilder, inner);
        JoinNode outerJoin = join(planBuilder, LEFT, outer, innerConsumer, ImmutableList.of(new EquiJoinClause(outerKey, inner.getOutputSymbols().getFirst())), Optional.empty());
        JoinNode root = join(planBuilder, outerJoin, build);
        StatsAndCosts statistics = statistics(ImmutableMap.of(
                inner, keyStatistics(inner, 100),
                innerConsumer, keyStatistics(innerConsumer, 100),
                outerJoin, keyStatistics(outerJoin, 1e6),
                build, keyStatistics(build, 100)));
        ScanPath path = scanPath(root, statistics, inner);
        assertThat(path.benefit().orElseThrow().kept()).isEqualTo(1.0);
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);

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
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    @Test
    public void testFiltersOnOneScanColumn()
    {
        // a cheap build and a heavy build, as of another subquery in TPC-DS q64, filter the same scan column: the heavy
        // filter removes few of the rows the cheap one keeps
        assertThat(twoFilterTiers(true, false, 0.012)).isEqualTo(ImmutableMap.of(
                CHEAP_FILTER, DynamicFilterWaitTier.BENEFICIAL,
                HEAVY_FILTER, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        // the filter of a waiting streaming path counts as judged before every blocking path
        assertThat(twoFilterTiers(true, true, 0.012)).isEqualTo(ImmutableMap.of(
                CHEAP_FILTER, DynamicFilterWaitTier.STREAMING,
                HEAVY_FILTER, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        // while the filter of a streaming path that removes too few rows to wait for does not count
        assertThat(twoFilterTiers(true, true, 0.6)).isEqualTo(ImmutableMap.of(
                CHEAP_FILTER, DynamicFilterWaitTier.CONNECTOR_BUDGET,
                HEAVY_FILTER, DynamicFilterWaitTier.BENEFICIAL));
        // filters on different scan columns are independent
        assertThat(twoFilterTiers(false, false, 0.012)).isEqualTo(ImmutableMap.of(
                CHEAP_FILTER, DynamicFilterWaitTier.BENEFICIAL,
                HEAVY_FILTER, DynamicFilterWaitTier.BENEFICIAL));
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
            // a build smaller than the probe: the wait costs the build work past the probe work the filter removes
            "0.5, 6e9, 10e9, 0.25, true",
            "0.5, 8e9, 10e9, 0.25, false",
            // the filter removes less than the minimum benefit of half the probe rows
            "0.6, 1e9, 10e9, 0.25, false",
            // a probe with no work has nothing to save
            "0.1, 1e11, 0, 0.25, false",
            // a build or a probe with no statistics
            "0.1, NaN, 1e9, 0.25, false",
            "0.1, 1e9, NaN, 0.25, false",
    })
    public void testIsBeneficial(double kept, double buildWork, double probeWork, double costRatio, boolean beneficial)
    {
        Benefit benefit = new Benefit(ImmutableList.of(new FilterEstimate(FILTER, kept, ImmutableMap.of(new Symbol(BIGINT, "key"), 1.0), ImmutableMap.of(new Symbol(BIGINT, "key"), 1.0), Double.POSITIVE_INFINITY)), buildWork, probeWork);
        assertThat(benefit.isBeneficial(ImmutableMap.of(), 0.5, costRatio)).isEqualTo(beneficial);
    }

    @Test
    public void testKept()
    {
        Symbol key = new Symbol(BIGINT, "key");
        Benefit benefit = new Benefit(ImmutableList.of(new FilterEstimate(FILTER, 10, ImmutableMap.of(key, 100.0), ImmutableMap.of(key, 100.0), Double.POSITIVE_INFINITY)), 1e9, 1e10);
        assertThat(benefit.kept()).isEqualTo(0.1);
        // other filters on the column that keep no rows leave this one none to remove
        assertThat(benefit.kept(ImmutableMap.of(key, 0.0))).isEqualTo(1.0);

        // a probe column with no distinct values holds only nulls, which the filter removes whatever the build holds
        assertThat(new FilterEstimate(FILTER, 0, ImmutableMap.of(key, 0.0), ImmutableMap.of(key, 0.0), Double.POSITIVE_INFINITY).kept(key)).isEqualTo(0.0);
        assertThat(new FilterEstimate(FILTER, 10, ImmutableMap.of(key, 0.0), ImmutableMap.of(key, 0.0), Double.POSITIVE_INFINITY).kept(key)).isEqualTo(0.0);
        assertThat(new FilterEstimate(FILTER, 10, ImmutableMap.of(key, 0.0), ImmutableMap.of(key, 0.0), 5).kept(key)).isEqualTo(0.0);
    }

    @Test
    public void testStreamingWaitForRemovedRows()
    {
        PlanBuilder planBuilder = planBuilder();
        TableScanNode build = scan(planBuilder, "build");
        // the filter removes half of the probe rows
        assertThat(streamingWait(planBuilder, build, 10_000, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.STREAMING));
        // the filter removes less than half of the probe rows
        assertThat(streamingWait(planBuilder, build, 12_000, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        // every probe row matches, so the filter removes none
        assertThat(streamingWait(planBuilder, build, 20_000, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        // a build with no statistics
        assertThat(streamingWait(planBuilder, build, Double.NaN, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.STREAMING));
    }

    @Test
    public void testHavingOnBuildKey()
    {
        // The build keys are the order keys with a large total quantity, as in TPC-H q18. The statistics cannot estimate
        // the HAVING clause, so the build has more distinct values than the filter collects, and the filter keeps every
        // probe row by the estimate.
        PlanBuilder planBuilder = planBuilder();
        FilterNode largeOrders = having(planBuilder, "orderkey", "quantity");
        assertThat(streamingWait(planBuilder, largeOrders, 1e9, 1e10)).isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        // a filter on the grouping key alone, which the statistics estimate
        Symbol orderKey = largeOrders.getOutputSymbols().getFirst();
        PlanNode largeKeys = planBuilder.filter(
                comparison(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), GREATER_THAN, orderKey.toSymbolReference(), new Constant(BIGINT, 300L)),
                largeOrders.getSource());
        assertThat(streamingWait(planBuilder, largeKeys, 1e9, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        // the build key is the total, not a grouping key
        PlanNode totals = planBuilder.project(Assignments.identity(largeOrders.getOutputSymbols().getLast()), largeOrders);
        assertThat(streamingWait(planBuilder, totals, 1e9, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
    }

    @Test
    public void testHavingOnBuildKeyThroughJoins()
    {
        // through a join, only from a source that restricts every row the join outputs
        PlanBuilder planBuilder = planBuilder();
        FilterNode largeOrders = having(planBuilder, "orderkey", "quantity");
        Symbol orderKey = largeOrders.getOutputSymbols().getFirst();
        TableScanNode orders = scan(planBuilder, "orders");
        Symbol ordersKey = orders.getOutputSymbols().getFirst();
        List<EquiJoinClause> ordersCriteria = ImmutableList.of(new EquiJoinClause(ordersKey, orderKey));
        List<EquiJoinClause> largeOrdersCriteria = ImmutableList.of(new EquiJoinClause(orderKey, ordersKey));
        assertThat(streamingWait(planBuilder, join(planBuilder, INNER, orders, largeOrders, ordersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        // an outer join outputs every row of its preserved side, whatever its quantity
        assertThat(streamingWait(planBuilder, join(planBuilder, LEFT, orders, largeOrders, ordersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        assertThat(streamingWait(planBuilder, join(planBuilder, LEFT, largeOrders, orders, largeOrdersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        PlanNode rightJoin = join(planBuilder, RIGHT, orders, largeOrders, ordersCriteria, Optional.empty());
        assertThat(streamingWait(planBuilder, planBuilder.project(Assignments.identity(orderKey), rightJoin), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        assertThat(streamingWait(planBuilder, join(planBuilder, RIGHT, largeOrders, orders, largeOrdersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        assertThat(streamingWait(planBuilder, join(planBuilder, FULL, largeOrders, orders, largeOrdersCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        // a semi join outputs every row of its source, marking those that match the filtering source
        Symbol match = planBuilder.symbol("match", BOOLEAN);
        assertThat(streamingWait(planBuilder, planBuilder.semiJoin(orderKey, ordersKey, match, largeOrders, orders), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
        assertThat(streamingWait(planBuilder, planBuilder.semiJoin(ordersKey, orderKey, match, orders, largeOrders), 1e9, 1e10))
                .isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        // a union also outputs the rows of its other branch
        assertThat(streamingWait(planBuilder, union(planBuilder, largeOrders, orders), 1e9, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        // an inner join that equates the build key with both grouping keys, as in a.k = b.k1 AND a.k = b.k2
        FilterNode largePairs = having(planBuilder, "first_key", "second_key", "quantity");
        List<EquiJoinClause> pairCriteria = ImmutableList.of(
                new EquiJoinClause(ordersKey, largePairs.getOutputSymbols().get(0)),
                new EquiJoinClause(ordersKey, largePairs.getOutputSymbols().get(1)));
        assertThat(streamingWait(planBuilder, join(planBuilder, INNER, orders, largePairs, pairCriteria, Optional.empty()), 1e9, 1e10))
                .isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.STREAMING));
    }

    @Test
    public void testHavingOnOtherGroupingKeys()
    {
        // grouped by brand and joined to the items of the brands, as in TPC-DS q14b, so the build key is the item key
        PlanBuilder planBuilder = planBuilder();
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
        assertThat(streamingWait(planBuilder, items, 1e9, 1e10)).isEqualTo(new StreamingWait(false, DynamicFilterWaitTier.CONNECTOR_BUDGET));
        // grouped by customer and ticket, as in TPC-DS q34 and q73, with a probe much smaller than the build
        assertThat(streamingWait(planBuilder, having(planBuilder, "customer", "ticket", "quantity"), 1e9, 1e8)).isEqualTo(new StreamingWait(true, DynamicFilterWaitTier.CONNECTOR_BUDGET));
    }

    @Test
    public void testHavingOnBuildKeyInDistributedPlan()
    {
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
                BuildKeyHavingDetector.isHavingOnBuildKey(root, ImmutableSet.of(FILTER), statistics),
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
        return new StreamingWait(BuildKeyHavingDetector.isHavingOnBuildKey(producer, path.dynamicFilters(), plan.getStatsAndCosts()), path.tier());
    }

    private record StreamingWait(boolean havingOnBuildKey, DynamicFilterWaitTier tier) {}

    @Test
    public void testSmallStreamingProbe()
    {
        // the lineitem scan feeds the probe side of the join through streaming operators only
        Plan plan = plan("SELECT l.quantity FROM lineitem l JOIN part p ON l.partkey = p.partkey WHERE p.brand = 'Brand#23'", OPTIMIZED_AND_VALIDATED, false);
        ScanPath path = onlyPath(plan, PARAMETERS);
        assertThat(path.pathClass()).isEqualTo(STREAMING);
        assertThat(path.benefit().orElseThrow().probeWork()).isLessThan(PARAMETERS.streamingMinProbeWorkBytes());
        assertThat(path.tier()).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
        BenefitParameters noFloor = benefitParameters(0.25, 0, new DynamicFilterConfig());
        assertThat(onlyPath(plan, noFloor).tier()).isEqualTo(DynamicFilterWaitTier.STREAMING);

        // a probe scan with no statistics
        Map<PlanNodeId, PlanNodeStatsEstimate> stats = new HashMap<>(plan.getStatsAndCosts().getStats());
        stats.remove(path.scan());
        Plan noProbeStatistics = new Plan(plan.getRoot(), new StatsAndCosts(stats, plan.getStatsAndCosts().getCosts()));
        ScanPath unknownProbe = onlyPath(noProbeStatistics, PARAMETERS);
        assertThat(unknownProbe.benefit().orElseThrow().probeWork()).isNaN();
        assertThat(unknownProbe.tier()).isEqualTo(DynamicFilterWaitTier.STREAMING);

        // a small scan below a join with no estimate, as for a build table with no statistics, which can output any number of rows
        PlanBuilder planBuilder = planBuilder();
        TableScanNode probe = scan(planBuilder, "probe");
        FilterNode consumer = consume(planBuilder, probe);
        JoinNode root = join(planBuilder, join(planBuilder, consumer, scan(planBuilder, "unknown"), Optional.empty()), scan(planBuilder, "build"));
        assertThat(tiers(root, statistics(ImmutableMap.of(probe, rows(1000), consumer, rows(1000)))))
                .isEqualTo(ImmutableMap.of(probe.getId(), DynamicFilterWaitTier.STREAMING));
        // while a partial aggregation with no estimate outputs no more rows than its input
        root = join(planBuilder, aggregation(planBuilder, PARTIAL, consumer), scan(planBuilder, "build"));
        assertThat(tiers(root, statistics(ImmutableMap.of(probe, rows(1000), consumer, rows(1000)))))
                .isEqualTo(ImmutableMap.of(probe.getId(), DynamicFilterWaitTier.CONNECTOR_BUDGET));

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
                smallScan.getId(), DynamicFilterWaitTier.CONNECTOR_BUDGET,
                largeScan.getId(), DynamicFilterWaitTier.STREAMING));
    }

    @ParameterizedTest
    @CsvSource({
            // TPC-DS q23: the customer filter, which the statistics cannot estimate, gates the build of the item join
            "true, SCAN, false, NaN, NaN, 1GB, CONDITIONAL, GATING",
            // TPC-DS q04: the statistics predict that the gate keeps every row
            "true, SCAN, false, 1e6, NaN, 1GB, CONNECTOR_BUDGET, CONNECTOR_BUDGET",
            // the gate keeps a fraction of the customers of the catalog sales, not of the fewer ones the item join outputs
            "true, SCAN, false, 1e4, 1e4, 1GB, CONDITIONAL, GATING",
            // TPC-DS q14b: the store sales scan streams into the item join, whose filter the statistics predict to remove
            // no rows, so it keeps the connector's wait and is not judged again
            "false, SCAN, false, NaN, NaN, 1GB, CONNECTOR_BUDGET, CONNECTOR_BUDGET",
            // a gate below an aggregation in the build does not scale the build rows, also when the aggregation is partial
            "true, FINAL_AGGREGATION, false, NaN, NaN, 1GB, CONNECTOR_BUDGET, CONNECTOR_BUDGET",
            "true, PARTIAL_AGGREGATION, false, NaN, NaN, 1GB, CONNECTOR_BUDGET, CONNECTOR_BUDGET",
            // nor does a gate below a right join, which outputs the build rows it does not match, or below a union, whose
            // other branch the gate does not reduce
            "true, RIGHT_JOIN, false, NaN, NaN, 1GB, CONNECTOR_BUDGET, CONNECTOR_BUDGET",
            "true, UNION, false, NaN, NaN, 1GB, CONNECTOR_BUDGET, CONNECTOR_BUDGET",
            // the statistics of the build include the join with the dates inside it, so its filter is no gate
            "true, DATE_JOIN, false, NaN, NaN, 1GB, CONNECTOR_BUDGET, CONNECTOR_BUDGET",
            // a gate that matches nulls keeps the rows with nulls, which distinct values do not count
            "true, SCAN, true, NaN, NaN, 1GB, CONNECTOR_BUDGET, CONNECTOR_BUDGET",
            // a probe below the floor for gated paths
            "true, SCAN, false, NaN, NaN, 1TB, CONNECTOR_BUDGET, CONNECTOR_BUDGET",
    })
    public void testGatedBlockingPaths(
            boolean itemAggregation,
            CatalogBuild catalogBuild,
            boolean nullMatchingGate,
            double bestCustomers,
            double itemJoinRows,
            String gatedMinProbeWork,
            DynamicFilterWaitTier itemTier,
            DynamicFilterWaitTier gateTier)
    {
        BenefitParameters parameters = benefitParameters(0.25, PARAMETERS.streamingMinProbeWorkBytes(), DataSize.valueOf(gatedMinProbeWork).toBytes(), new DynamicFilterConfig());
        Plan plan = storeSalesPlan(itemAggregation, catalogBuild, nullMatchingGate, bestCustomers, itemJoinRows, false, false);
        List<ScanPath> paths = DynamicFilterWaitClassifier.analyze(plan.getRoot(), plan.getStatsAndCosts(), ImmutableSet.of(), parameters);
        assertThat(filterTiers(paths)).isEqualTo(ImmutableMap.of(
                ITEM_FILTER, itemTier,
                catalogBuild == CatalogBuild.DATE_JOIN ? DATE_FILTER : CUSTOMER_FILTER, gateTier));
        if (itemTier == DynamicFilterWaitTier.CONDITIONAL) {
            ConditionalBenefit benefit = paths.stream()
                    .flatMap(path -> path.conditionalBenefit().stream())
                    .collect(onlyElement());
            assertThat(benefit.buildRows()).isEqualTo(1.5e6);
            assertThat(benefit.gates()).isEqualTo(ImmutableMap.of(CUSTOMER_FILTER, new GateEstimate(new Symbol(BIGINT, "catalog_customer"), 1e6)));
        }
    }

    @Test
    public void testConditionalGate()
    {
        // The best customers come from a scan that the preferred customers, which the statistics cannot estimate, filter
        // from above, so the customer filter, which the statistics predict to remove no catalog sales, is judged again once
        // the preferred customer filter resolves. The catalog sales probe is below the default floor for gated paths.
        BenefitParameters noGatedFloor = benefitParameters(0.25, PARAMETERS.streamingMinProbeWorkBytes(), 0, new DynamicFilterConfig());
        Plan plan = storeSalesPlan(false, CatalogBuild.SCAN, false, 1e4, 1e4, false, true);
        assertThat(filterTiers(DynamicFilterWaitClassifier.analyze(plan.getRoot(), plan.getStatsAndCosts(), ImmutableSet.of(), noGatedFloor))).isEqualTo(ImmutableMap.of(
                ITEM_FILTER, DynamicFilterWaitTier.CONNECTOR_BUDGET,
                CUSTOMER_FILTER, DynamicFilterWaitTier.CONDITIONAL,
                PREFERRED_CUSTOMER_FILTER, DynamicFilterWaitTier.GATING));

        // when the customer filter also gates the build of the item join, the catalog sales wait until it resolves, not
        // only until the coordinator judges it again, so that it reduces the build
        plan = storeSalesPlan(true, CatalogBuild.SCAN, false, 1e4, 1e4, false, true);
        assertThat(filterTiers(DynamicFilterWaitClassifier.analyze(plan.getRoot(), plan.getStatsAndCosts(), ImmutableSet.of(), noGatedFloor))).isEqualTo(ImmutableMap.of(
                ITEM_FILTER, DynamicFilterWaitTier.CONDITIONAL,
                CUSTOMER_FILTER, DynamicFilterWaitTier.GATING,
                PREFERRED_CUSTOMER_FILTER, DynamicFilterWaitTier.GATING));
    }

    @Test
    public void testGatedDecision()
    {
        ConditionalBenefit benefit = conditionalBenefit(storeSalesPlan());

        // the best customers of q23 are 0.15% of the customers, so few items remain in the build
        assertThat(decide(benefit, 1500)).isEqualTo(DynamicFilterWaitTier.BENEFICIAL);
        assertThat(decide(benefit, 0)).isEqualTo(DynamicFilterWaitTier.BENEFICIAL);
        // a gate whose values are unknown, as one that was unblocked or abandoned, reduces nothing
        assertThat(decide(benefit, Double.NaN)).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
        // so does a gate whose scan column has unknown distinct values
        GateEstimate customerGate = benefit.gates().get(CUSTOMER_FILTER);
        ConditionalBenefit unknownGateProbe = withGates(benefit, ImmutableMap.of(CUSTOMER_FILTER, new GateEstimate(customerGate.column(), Double.NaN)));
        assertThat(decide(unknownGateProbe, 1500)).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);

        // two gates on the customer column keep no more than either one, while gates on different columns multiply
        DynamicFilterId otherCustomerFilter = new DynamicFilterId("other_customer");
        Map<DynamicFilterId, Double> quarterOfCustomers = ImmutableMap.of(CUSTOMER_FILTER, 250_000.0, otherCustomerFilter, 250_000.0);
        ConditionalBenefit sameColumn = withGates(benefit, ImmutableMap.of(CUSTOMER_FILTER, customerGate, otherCustomerFilter, customerGate));
        assertThat(sameColumn.gatedFraction(quarterOfCustomers)).isEqualTo(0.25);
        assertThat(sameColumn.decide(quarterOfCustomers)).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
        ConditionalBenefit otherColumn = withGates(benefit, ImmutableMap.of(CUSTOMER_FILTER, customerGate, otherCustomerFilter, new GateEstimate(new Symbol(BIGINT, "other_customer"), 1e6)));
        assertThat(otherColumn.gatedFraction(quarterOfCustomers)).isEqualTo(0.0625);

        // a gate that keeps almost all of a build with unique items keeps almost all of its items
        Benefit uniqueItems = new Benefit(ImmutableList.of(new FilterEstimate(ITEM_FILTER, 550, ImmutableMap.of(new Symbol(BIGINT, "store_item"), 1000.0), ImmutableMap.of(new Symbol(BIGINT, "store_item"), 1000.0), Double.POSITIVE_INFINITY)), 1e7, 1e10);
        ConditionalBenefit uniqueItemsBenefit = new ConditionalBenefit(benefit.scan(), benefit.producer(), uniqueItems, 550, 1e7, ImmutableMap.of(), benefit.gates(), benefit.minBenefit(), benefit.costRatio());
        assertThat(decide(uniqueItemsBenefit, 999_999)).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);

        // store sales that already wait for the filter of the 200 promoted items keep fewer items than the best customers
        // leave in the build, so the item filter has no rows left to remove
        ConditionalBenefit promotedItemsBenefit = conditionalBenefit(storeSalesPlan(true, CatalogBuild.SCAN, false, Double.NaN, Double.NaN, true, false));
        assertThat(decide(promotedItemsBenefit, 1500)).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);

        // 5% of the customers keep about a third of the items, so the store sales wait for the item filter only when the
        // build costs little next to the probe, as it does when the gate reduces all of it, but not when the build has a
        // join with catalog returns as large as the probe, whose build the gate does not reduce
        assertThat(decide(benefit, 50_000)).isEqualTo(DynamicFilterWaitTier.BENEFICIAL);
        ConditionalBenefit returnsBenefit = conditionalBenefit(storeSalesPlan(true, CatalogBuild.RETURNS_JOIN, false, Double.NaN, Double.NaN, false, false));
        assertThat(decide(returnsBenefit, 50_000)).isEqualTo(DynamicFilterWaitTier.CONNECTOR_BUDGET);
    }

    @Test
    public void testBuildCutDownAlongChainedJoins()
    {
        // the 700k orders of a few dates filter the sales of the same orders, and the join of both filters the returns of
        // those orders; the aggregation of the sales leaves 2M of their 600M orders
        PlanBuilder planBuilder = planBuilder();
        DynamicFilterId orderFilter = new DynamicFilterId("order");
        DynamicFilterId returnFilter = new DynamicFilterId("return");
        Symbol order = planBuilder.symbol("order", BIGINT);
        Symbol date = planBuilder.symbol("order_date", BIGINT);
        TableScanNode orders = planBuilder.tableScan(ImmutableList.of(order, date), false);
        FilterNode ordersConsumer = planBuilder.filter(dynamicFilter(DATE_FILTER, date, EQUAL, false), orders);
        TableScanNode dates = scan(planBuilder, "date");
        JoinNode datedOrders = join(planBuilder, INNER, ordersConsumer, dates, ImmutableList.of(new EquiJoinClause(date, dates.getOutputSymbols().getFirst())), Optional.of(DATE_FILTER));
        TableScanNode sales = scan(planBuilder, "sales");
        Symbol salesOrder = sales.getOutputSymbols().getFirst();
        FilterNode salesConsumer = planBuilder.filter(dynamicFilter(orderFilter, salesOrder, EQUAL, false), sales);
        PlanNode soldOrders = aggregation(planBuilder, FINAL, salesConsumer);
        JoinNode orderJoin = join(planBuilder, INNER, soldOrders, datedOrders, ImmutableList.of(new EquiJoinClause(salesOrder, order)), Optional.of(orderFilter));
        TableScanNode returns = scan(planBuilder, "returns");
        Symbol returnsOrder = returns.getOutputSymbols().getFirst();
        PlanNode returnedOrders = aggregation(planBuilder, FINAL, planBuilder.filter(dynamicFilter(returnFilter, returnsOrder, EQUAL, false), returns));
        JoinNode root = join(planBuilder, INNER, returnedOrders, orderJoin, ImmutableList.of(new EquiJoinClause(returnsOrder, salesOrder)), Optional.of(returnFilter));
        StatsAndCosts statistics = statistics(ImmutableMap.<PlanNode, PlanNodeStatsEstimate>builder()
                .put(orders, nodeStatistics(7e9, ImmutableMap.of(order, 6e8, date, 1800.0)))
                .put(ordersConsumer, nodeStatistics(7e9, ImmutableMap.of(order, 6e8, date, 1800.0)))
                .put(dates, keyStatistics(dates, 60))
                .put(datedOrders, nodeStatistics(7e5, ImmutableMap.of(order, 7e5)))
                .put(sales, nodeStatistics(7e10, ImmutableMap.of(salesOrder, 6e8)))
                .put(salesConsumer, nodeStatistics(7e10, ImmutableMap.of(salesOrder, 6e8)))
                .put(soldOrders, keyStatistics(soldOrders, 2e6))
                .put(orderJoin, nodeStatistics(7e5, ImmutableMap.of(salesOrder, 7e5)))
                .put(returns, nodeStatistics(7e11, ImmutableMap.of(returnsOrder, 4e8)))
                .put(returnedOrders, keyStatistics(returnedOrders, 4e8))
                .buildOrThrow());
        Classification classification = DynamicFilterWaitClassifier.classify(root, statistics, ImmutableSet.of(), PARAMETERS);
        assertThat(classification.tier(orders.getId(), DATE_FILTER)).isEqualTo(DynamicFilterWaitTier.STREAMING);
        assertThat(classification.tier(sales.getId(), orderFilter)).isEqualTo(DynamicFilterWaitTier.BENEFICIAL);
        assertThat(classification.tier(returns.getId(), returnFilter)).isEqualTo(DynamicFilterWaitTier.BENEFICIAL);

        // the build is cut down while the filters before it are pending, and once they turned out selective
        assertThat(isBuildCutDown(classification, returnFilter, ImmutableMap.of())).isTrue();
        assertThat(isBuildCutDown(classification, returnFilter, ImmutableMap.of(DATE_FILTER, 60.0))).isTrue();
        assertThat(isBuildCutDown(classification, returnFilter, ImmutableMap.of(DATE_FILTER, 60.0, orderFilter, 7e5))).isTrue();
        // the 1.5M orders are few of the orders of the sales, though most of those that reach the join
        assertThat(isBuildCutDown(classification, returnFilter, ImmutableMap.of(DATE_FILTER, 60.0, orderFilter, 1.5e6))).isTrue();
        // any filter that keeps most rows, or has unknown values as when it collected too many, breaks the chain
        assertThat(isBuildCutDown(classification, returnFilter, ImmutableMap.of(DATE_FILTER, 1800.0))).isFalse();
        assertThat(isBuildCutDown(classification, returnFilter, ImmutableMap.of(DATE_FILTER, Double.NaN))).isFalse();
        assertThat(isBuildCutDown(classification, returnFilter, ImmutableMap.of(DATE_FILTER, 60.0, orderFilter, Double.NaN))).isFalse();
        // the build of the dates waits for no filter
        assertThat(isBuildCutDown(classification, DATE_FILTER, ImmutableMap.of())).isFalse();

        // a pending filter of a conditional path, here the sales with the decision given, counts once it is decided beneficial
        List<ScanPath> paths = DynamicFilterWaitClassifier.analyze(root, statistics, ImmutableSet.of(), PARAMETERS).stream()
                .map(path -> path.scan().equals(sales.getId()) ? path.withConditionalBenefit(conditionalBenefit(storeSalesPlan())) : path)
                .collect(toImmutableList());
        Map<PlanNodeId, Set<PlanNodeId>> buildScans = ImmutableMap.of(orderJoin.getId(), ImmutableSet.of(orders.getId()), root.getId(), ImmutableSet.of(sales.getId(), orders.getId()));
        Classification conditional = new Classification(paths, buildScans, PARAMETERS.minBenefit());
        assertThat(conditional.isBuildCutDown(returnFilter, _ -> OptionalDouble.empty(), _ -> Optional.empty())).isFalse();
        assertThat(conditional.isBuildCutDown(returnFilter, _ -> OptionalDouble.empty(), _ -> Optional.of(DynamicFilterWaitTier.BENEFICIAL))).isTrue();
        assertThat(conditional.isBuildCutDown(returnFilter, _ -> OptionalDouble.empty(), _ -> Optional.of(DynamicFilterWaitTier.CONNECTOR_BUDGET))).isFalse();
    }

    private static boolean isBuildCutDown(Classification classification, DynamicFilterId filterId, Map<DynamicFilterId, Double> collectedDistinctValues)
    {
        return classification.isBuildCutDown(
                filterId,
                id -> collectedDistinctValues.containsKey(id) ? OptionalDouble.of(collectedDistinctValues.get(id)) : OptionalDouble.empty(),
                _ -> Optional.empty());
    }

    private static ConditionalBenefit conditionalBenefit(Plan plan)
    {
        return DynamicFilterWaitClassifier.analyze(plan.getRoot(), plan.getStatsAndCosts(), ImmutableSet.of(), PARAMETERS).stream()
                .flatMap(path -> path.conditionalBenefit().stream())
                .collect(onlyElement());
    }

    private static ConditionalBenefit withGates(ConditionalBenefit benefit, Map<DynamicFilterId, GateEstimate> gates)
    {
        return new ConditionalBenefit(benefit.scan(), benefit.producer(), benefit.benefit(), benefit.buildRows(), benefit.gatedWork(), benefit.otherKept(), gates, benefit.minBenefit(), benefit.costRatio());
    }

    /**
     * Decides the path once the customer gate collected the given number of distinct values.
     */
    private static DynamicFilterWaitTier decide(ConditionalBenefit benefit, double customers)
    {
        return benefit.decide(ImmutableMap.of(CUSTOMER_FILTER, customers));
    }

    /**
     * The plan of {@link #storeSalesPlan(boolean, CatalogBuild, boolean, double, double, boolean, boolean)} shaped like q23.
     */
    static Plan storeSalesPlan()
    {
        return storeSalesPlan(true, CatalogBuild.SCAN, false, Double.NaN, Double.NaN, false, false);
    }

    /**
     * What the catalog sales scan reaches the item join through in {@link #storeSalesPlan}.
     */
    enum CatalogBuild
    {
        SCAN,
        FINAL_AGGREGATION,
        PARTIAL_AGGREGATION,
        /**
         * A join with the dates, which produces the dynamic filter the catalog sales consume instead of the customer filter.
         */
        DATE_JOIN,
        /**
         * A right join with the dates, which produces no dynamic filter.
         */
        RIGHT_JOIN,
        /**
         * A union with the web sales.
         */
        UNION,
        /**
         * A join with the catalog returns on the item, which produces no dynamic filter.
         */
        RETURNS_JOIN,
    }

    /**
     * A plan shaped like a branch of TPC-DS q23: store sales grouped by item probe a join with 1.5M catalog
     * sales on the item, which produces the item filter, and its output probes a join with the best customers, which
     * produces the customer filter that the catalog sales scan consumes. The statistics see each of the 200k items in
     * the catalog sales, so the item filter looks useless, while the customer filter keeps few catalog sales.
     *
     * @param itemAggregation whether the store sales reach the item join through an aggregation, as in q23, or stream into it
     * @param catalogBuild what the catalog sales reach the item join through
     * @param nullMatchingGate whether the customer filter also matches nulls, as for {@code IS NOT DISTINCT FROM}
     * @param bestCustomers the distinct customers among the best customers, unknown in q23
     * @param itemJoinRows the output rows of the item join, each with its own customer, unknown in q23
     * @param promotedItems whether the store sales stream into a join with 200 promoted items below the item join
     * @param preferredCustomers whether the best customers come from their scan, which consumes the filter of a join with
     *         the preferred customers above the customer join, instead of from an aggregation
     */
    static Plan storeSalesPlan(boolean itemAggregation, CatalogBuild catalogBuild, boolean nullMatchingGate, double bestCustomers, double itemJoinRows, boolean promotedItems, boolean preferredCustomers)
    {
        PlanBuilder planBuilder = planBuilder();
        Symbol storeItem = planBuilder.symbol("store_item", BIGINT);
        TableScanNode storeSales = planBuilder.tableScan(ImmutableList.of(storeItem), false);
        Expression itemFilter = dynamicFilter(ITEM_FILTER, storeItem, EQUAL, false);
        FilterNode storeSalesConsumer = planBuilder.filter(promotedItems ? and(itemFilter, dynamicFilter(PROMOTED_ITEM_FILTER, storeItem, EQUAL, false)) : itemFilter, storeSales);
        TableScanNode promotedItemScan = scan(planBuilder, "promoted_item");
        PlanNode storeSalesSource = promotedItems ? join(planBuilder, storeSalesConsumer, promotedItemScan, Optional.of(PROMOTED_ITEM_FILTER)) : storeSalesConsumer;
        PlanNode items = itemAggregation ? aggregation(planBuilder, FINAL, storeSalesSource) : storeSalesSource;

        Symbol catalogItem = planBuilder.symbol("catalog_item", BIGINT);
        Symbol catalogCustomer = planBuilder.symbol("catalog_customer", BIGINT);
        Symbol catalogDate = planBuilder.symbol("catalog_date", BIGINT);
        TableScanNode catalogSales = planBuilder.tableScan(ImmutableList.of(catalogItem, catalogCustomer, catalogDate), false);
        boolean dateGate = catalogBuild == CatalogBuild.DATE_JOIN;
        FilterNode catalogSalesConsumer = planBuilder.filter(dynamicFilter(dateGate ? DATE_FILTER : CUSTOMER_FILTER, dateGate ? catalogDate : catalogCustomer, EQUAL, nullMatchingGate), catalogSales);
        TableScanNode dates = scan(planBuilder, "date");
        Symbol webItem = planBuilder.symbol("web_item", BIGINT);
        Symbol webCustomer = planBuilder.symbol("web_customer", BIGINT);
        TableScanNode webSales = planBuilder.tableScan(ImmutableList.of(webItem, webCustomer), false);
        TableScanNode catalogReturns = scan(planBuilder, "catalog_returns");
        Symbol unionItem = planBuilder.symbol("union_item", BIGINT);
        Symbol unionCustomer = planBuilder.symbol("union_customer", BIGINT);
        PlanNode catalogBuildNode = switch (catalogBuild) {
            case SCAN -> catalogSalesConsumer;
            case FINAL_AGGREGATION, PARTIAL_AGGREGATION -> planBuilder.aggregation(builder -> builder
                    .step(catalogBuild == CatalogBuild.FINAL_AGGREGATION ? FINAL : PARTIAL)
                    .singleGroupingSet(catalogItem, catalogCustomer)
                    .source(catalogSalesConsumer));
            case DATE_JOIN -> join(planBuilder, INNER, catalogSalesConsumer, dates, ImmutableList.of(new EquiJoinClause(catalogDate, dates.getOutputSymbols().getFirst())), Optional.of(DATE_FILTER));
            case RIGHT_JOIN -> join(planBuilder, RIGHT, catalogSalesConsumer, dates, ImmutableList.of(new EquiJoinClause(catalogDate, dates.getOutputSymbols().getFirst())), Optional.empty());
            case UNION -> planBuilder.union(
                    ImmutableListMultimap.of(unionItem, catalogItem, unionItem, webItem, unionCustomer, catalogCustomer, unionCustomer, webCustomer),
                    ImmutableList.of(catalogSalesConsumer, webSales));
            case RETURNS_JOIN -> join(planBuilder, INNER, catalogSalesConsumer, catalogReturns, ImmutableList.of(new EquiJoinClause(catalogItem, catalogReturns.getOutputSymbols().getFirst())), Optional.empty());
        };
        boolean union = catalogBuild == CatalogBuild.UNION;
        Symbol buildItem = union ? unionItem : catalogItem;
        Symbol buildCustomer = union ? unionCustomer : catalogCustomer;
        JoinNode itemJoin = join(planBuilder, INNER, items, catalogBuildNode, ImmutableList.of(new EquiJoinClause(storeItem, buildItem)), Optional.of(ITEM_FILTER));

        TableScanNode bestCustomerSales = scan(planBuilder, "best_customer");
        Symbol bestCustomer = bestCustomerSales.getOutputSymbols().getFirst();
        PlanNode best = preferredCustomers
                ? planBuilder.filter(dynamicFilter(PREFERRED_CUSTOMER_FILTER, bestCustomer, EQUAL, false), bestCustomerSales)
                : aggregation(planBuilder, FINAL, bestCustomerSales);
        JoinNode customerJoin = join(planBuilder, INNER, itemJoin, best, ImmutableList.of(new EquiJoinClause(buildCustomer, bestCustomer)), Optional.of(CUSTOMER_FILTER));
        TableScanNode preferredCustomerScan = scan(planBuilder, "preferred_customer");
        PlanNode root = preferredCustomers
                ? join(planBuilder, INNER, customerJoin, preferredCustomerScan, ImmutableList.of(new EquiJoinClause(bestCustomer, preferredCustomerScan.getOutputSymbols().getFirst())), Optional.of(PREFERRED_CUSTOMER_FILTER))
                : customerJoin;

        Map<Symbol, Double> storeDistinctValues = ImmutableMap.of(storeItem, 2e5);
        Map<Symbol, Double> catalogDistinctValues = ImmutableMap.of(catalogItem, 2e5, catalogCustomer, 1e6, catalogDate, 1800.0);
        StatsAndCosts statistics = statistics(ImmutableMap.<PlanNode, PlanNodeStatsEstimate>builder()
                .put(storeSales, nodeStatistics(1e10, storeDistinctValues))
                .put(storeSalesConsumer, nodeStatistics(1e10, storeDistinctValues))
                .put(promotedItemScan, keyStatistics(promotedItemScan, 200))
                .put(items, nodeStatistics(itemAggregation ? 2e5 : 1e10, storeDistinctValues))
                .put(catalogSales, nodeStatistics(1.5e6, catalogDistinctValues))
                .put(catalogSalesConsumer, nodeStatistics(1.5e6, catalogDistinctValues))
                .put(webSales, nodeStatistics(1000, ImmutableMap.of(webItem, 1000.0, webCustomer, 1000.0)))
                .put(catalogReturns, rows(2e10))
                .put(catalogBuildNode, nodeStatistics(1.5e6, union ? ImmutableMap.of(unionItem, 2e5, unionCustomer, 1e6) : catalogDistinctValues))
                .put(itemJoin, nodeStatistics(itemJoinRows, ImmutableMap.of(buildCustomer, itemJoinRows)))
                .put(dates, keyStatistics(dates, 60))
                .put(bestCustomerSales, rows(1e9))
                .put(best, nodeStatistics(preferredCustomers ? 1e9 : Double.NaN, ImmutableMap.of(bestCustomer, bestCustomers)))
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

    private static double distinctValuesLimit(PlanNode root, Set<DynamicFilterId> singleTaskDynamicFilters, BenefitParameters parameters)
    {
        return DynamicFilterWaitClassifier.analyze(root, StatsAndCosts.empty(), singleTaskDynamicFilters, parameters).stream()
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
     * The default minimum benefit, streaming probe to build ratio and gated probe work floor, with 3 tasks of 32 drivers
     * that collect up to the configured limits.
     */
    private static BenefitParameters benefitParameters(double costRatio, long streamingMinProbeWorkBytes, DynamicFilterConfig config)
    {
        return benefitParameters(costRatio, streamingMinProbeWorkBytes, DataSize.of(1, GIGABYTE).toBytes(), config);
    }

    private static BenefitParameters benefitParameters(double costRatio, long streamingMinProbeWorkBytes, long gatedMinProbeWorkBytes, DynamicFilterConfig config)
    {
        return new BenefitParameters(0.5, costRatio, streamingMinProbeWorkBytes, 0.05, gatedMinProbeWorkBytes, 3, 32, DynamicFilterLimits.create(config, false), DynamicFilterLimits.create(config, true), config.getMaxSizePerFilter());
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
        return createDynamicFilterExpression(PLANNER_CONTEXT.getMetadata(), getCharVarcharCoercion(TEST_SESSION), filterId, input.type(), input.toSymbolReference(), operator, nullAllowed);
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
