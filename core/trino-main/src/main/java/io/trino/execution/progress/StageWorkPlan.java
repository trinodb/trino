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
package io.trino.execution.progress;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.cost.PlanNodeStatsEstimate;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.planner.PlanFragment;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RemoteSourceNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.SpatialJoinNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.TopNRankingNode;
import io.trino.sql.planner.plan.WindowNode;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.cost.FilterStatsCalculator.UNKNOWN_FILTER_COEFFICIENT;
import static io.trino.metadata.OperatorNameUtil.isOperatorName;
import static io.trino.sql.planner.plan.ExchangeNode.Type.REPLICATE;
import static java.lang.Double.NaN;
import static java.lang.Double.isFinite;
import static java.lang.Double.isNaN;
import static java.lang.Integer.parseInt;
import static java.lang.Math.abs;
import static java.lang.Math.max;
import static java.lang.Math.sqrt;
import static java.util.Objects.requireNonNull;

/**
 * What the optimizer expects a stage to do, before it runs. Work is in rough CPU nanoseconds: only the ratio between stages
 * matters, because {@link QueryProgressEstimator} corrects the scale with the CPU time of the running query.
 *
 * @param sources what the stage reads, with the work that its rows cause until an operator keeps them
 * @param outputWork the work after the first operator that reads its whole input before it returns rows, such as a final aggregation or a sort
 * @param outputRows the rows that the stage returns, NaN if unknown
 * @param outputUncertainty how wrong {@code outputRows} can be if the input is as expected, as a standard deviation of its logarithm
 * @param blocking whether the stage reads all input before it returns the first row
 */
public record StageWorkPlan(List<Source> sources, double outputWork, double outputRows, double outputUncertainty, boolean blocking)
{
    /// Uncertainty of a row count that the optimizer does not know at all
    static final double UNKNOWN_UNCERTAINTY = 1.5;

    private static final double FILTER_UNCERTAINTY = 0.4;
    private static final double UNKNOWN_FILTER_FACTOR = 0.4;
    private static final double UNKNOWN_FILTER_UNCERTAINTY = 1.2;
    private static final double JOIN_UNCERTAINTY = 0.5;
    private static final double AGGREGATION_FACTOR = 0.2;
    private static final double AGGREGATION_UNCERTAINTY = 0.5;

    /// Row count to plan with when the optimizer does not know any
    private static final double DEFAULT_ROWS = 1_000_000;
    private static final double DEFAULT_ROW_SIZE = 50;
    /// The optimizer multiplies row counts of joins, which can become absurd
    private static final double MAX_ROWS = 1e18;

    // CPU nanoseconds
    private static final double SCAN_COST_PER_BYTE = 0.3;
    private static final double EXCHANGE_COST_PER_BYTE = 0.5;
    private static final double EXCHANGE_COST = 10;
    private static final double ROW_COST = 2;
    private static final double FUNCTION_COST = 50;
    private static final double BUILD_COST = 40;
    private static final double PROBE_COST = 20;
    private static final double AGGREGATION_COST = 15;
    private static final double SORT_INPUT_COST = 20;
    private static final double SORT_COST = 200;
    private static final double WINDOW_COST = 300;
    private static final double WRITE_COST_PER_BYTE = 10;

    public StageWorkPlan
    {
        sources = ImmutableList.copyOf(sources);
    }

    /**
     * @param stageIds the stages that the rows come from, empty for tables
     * @param rows the expected rows, NaN if unknown
     * @param streaming whether the stage returns rows while it reads this source
     * @param replicated whether every task reads all rows
     */
    public record Source(Set<Integer> stageIds, double rows, double work, boolean streaming, boolean replicated)
    {
        public Source
        {
            stageIds = ImmutableSet.copyOf(stageIds);
        }

        boolean isTable()
        {
            return stageIds.isEmpty();
        }
    }

    public static StageWorkPlan create(PlanFragment fragment)
    {
        return new Builder(fragment).build();
    }

    private static class Builder
    {
        private final PlanFragment fragment;
        private final List<MutableSource> sources = new ArrayList<>();
        private double outputWork;
        private double outputFactor = 1;
        private double outputVariance;

        private Builder(PlanFragment fragment)
        {
            this.fragment = requireNonNull(fragment, "fragment is null");
        }

        public StageWorkPlan build()
        {
            Set<MutableSource> outputSources = visit(fragment.getRoot());
            double outputRows = rows(fragment.getRoot());
            double exchangeCost = knownRows(outputRows) * (EXCHANGE_COST + rowSize(fragment.getRoot()) * EXCHANGE_COST_PER_BYTE);
            charge(outputSources, exchangeCost);
            if (isNaN(outputRows)) {
                outputVariance += UNKNOWN_UNCERTAINTY * UNKNOWN_UNCERTAINTY;
            }
            return new StageWorkPlan(
                    sources.stream()
                            .map(source -> new Source(source.stageIds, source.rows, source.work, outputSources.contains(source), source.replicated))
                            .collect(toImmutableList()),
                    outputWork,
                    outputRows * outputFactor,
                    sqrt(outputVariance),
                    outputSources.isEmpty());
        }

        /**
         * Returns the sources that the node returns rows of while it reads them, which is nothing above an operator that keeps
         * all rows first.
         */
        private Set<MutableSource> visit(PlanNode node)
        {
            return switch (node) {
                case RemoteSourceNode remoteSource -> {
                    Set<Integer> stageIds = remoteSource.getSourceFragmentIds().stream()
                            .map(fragmentId -> parseInt(fragmentId.toString()))
                            .collect(toImmutableSet());
                    yield addSource(new MutableSource(stageIds, rows(node), remoteSource.getExchangeType() == REPLICATE), EXCHANGE_COST_PER_BYTE * rowSize(node));
                }
                case TableScanNode _ -> addSource(new MutableSource(ImmutableSet.of(), rows(node), false), SCAN_COST_PER_BYTE * rowSize(node) + ROW_COST);
                case JoinNode join -> {
                    visitBuild(join.getRight());
                    Set<MutableSource> probe = visit(join.getLeft());
                    charge(probe, knownRows(rows(join.getLeft())) * PROBE_COST + knownRows(rows(join)) * ROW_COST);
                    outputVariance += JOIN_UNCERTAINTY * JOIN_UNCERTAINTY;
                    yield probe;
                }
                case SemiJoinNode join -> {
                    visitBuild(join.getFilteringSource());
                    Set<MutableSource> probe = visit(join.getSource());
                    charge(probe, knownRows(rows(join.getSource())) * PROBE_COST);
                    yield probe;
                }
                case SpatialJoinNode join -> {
                    visitBuild(join.getRight());
                    Set<MutableSource> probe = visit(join.getLeft());
                    charge(probe, knownRows(rows(join.getLeft())) * PROBE_COST);
                    outputVariance += JOIN_UNCERTAINTY * JOIN_UNCERTAINTY;
                    yield probe;
                }
                case AggregationNode aggregation -> {
                    Set<MutableSource> source = visit(aggregation.getSource());
                    charge(source, knownRows(rows(aggregation.getSource())) * AGGREGATION_COST);
                    if (!aggregation.getGroupingKeys().isEmpty()) {
                        outputVariance += AGGREGATION_UNCERTAINTY * AGGREGATION_UNCERTAINTY;
                    }
                    if (aggregation.getStep().isOutputPartial() || aggregation.isStreamable()) {
                        yield source;
                    }
                    yield startOutput(knownRows(rows(aggregation)) * AGGREGATION_COST);
                }
                case SortNode sort -> visitSort(sort.getSource(), SORT_COST);
                case WindowNode window -> visitSort(window.getSource(), WINDOW_COST);
                case PatternRecognitionNode pattern -> visitSort(pattern.getSource(), WINDOW_COST);
                case TopNRankingNode ranking -> visitSort(ranking.getSource(), WINDOW_COST);
                case RowNumberNode rowNumber -> passThrough(rowNumber, AGGREGATION_COST);
                case TopNNode topN -> {
                    charge(visit(topN.getSource()), knownRows(rows(topN.getSource())) * ROW_COST);
                    yield startOutput(knownRows(rows(topN)) * ROW_COST);
                }
                case FilterNode filter -> {
                    if (abs(rows(filter) / rows(filter.getSource()) - UNKNOWN_FILTER_COEFFICIENT) < 1e-6) {
                        // the optimizer does not know the filter, and assumes that it keeps nearly all rows
                        outputFactor *= UNKNOWN_FILTER_FACTOR;
                        outputVariance += UNKNOWN_FILTER_UNCERTAINTY * UNKNOWN_FILTER_UNCERTAINTY;
                    }
                    else {
                        outputVariance += FILTER_UNCERTAINTY * FILTER_UNCERTAINTY;
                    }
                    yield passThrough(node, ROW_COST + functionCost(Stream.of(filter.getPredicate())));
                }
                case ProjectNode project -> passThrough(node, ROW_COST + functionCost(project.getAssignments().expressions().stream()));
                case TableWriterNode writer -> passThrough(writer, rowSize(writer.getSource()) * WRITE_COST_PER_BYTE);
                // for example a table function without input
                case PlanNode leaf when leaf.getSources().isEmpty() -> addSource(new MutableSource(ImmutableSet.of(), rows(node), false), ROW_COST);
                default -> passThrough(node, ROW_COST);
            };
        }

        private Set<MutableSource> passThrough(PlanNode node, double costPerRow)
        {
            // the order matters, because sums of doubles depend on it, and equal fragments must have equal plans
            Set<MutableSource> result = new LinkedHashSet<>();
            for (PlanNode source : node.getSources()) {
                Set<MutableSource> streaming = visit(source);
                charge(streaming, knownRows(rows(source)) * costPerRow);
                result.addAll(streaming);
            }
            return result;
        }

        private static double functionCost(Stream<Expression> expressions)
        {
            return FUNCTION_COST * expressions
                    .flatMap(IrUtils::preOrder)
                    .filter(expression -> expression instanceof Call call && !isOperatorName(call.function().name().functionName()))
                    .count();
        }

        private Set<MutableSource> visitSort(PlanNode source, double costPerRow)
        {
            charge(visit(source), knownRows(rows(source)) * SORT_INPUT_COST);
            return startOutput(knownRows(rows(source)) * costPerRow);
        }

        private void visitBuild(PlanNode build)
        {
            charge(visit(build), knownRows(rows(build)) * BUILD_COST);
        }

        private Set<MutableSource> startOutput(double work)
        {
            outputWork += work;
            return ImmutableSet.of();
        }

        private Set<MutableSource> addSource(MutableSource source, double costPerRow)
        {
            sources.add(source);
            source.work = knownRows(source.rows) * costPerRow;
            return ImmutableSet.of(source);
        }

        private void charge(Set<MutableSource> streaming, double work)
        {
            if (streaming.isEmpty()) {
                outputWork += work;
                return;
            }
            double totalRows = streaming.stream().mapToDouble(source -> knownRows(source.rows)).sum();
            for (MutableSource source : streaming) {
                source.work += work * knownRows(source.rows) / totalRows;
            }
        }

        private double rows(PlanNode node)
        {
            // V2 does not estimate nodes that it adds after the search, and some of them do not change the number of rows
            PlanNode current = node;
            while (true) {
                PlanNodeStatsEstimate stats = fragment.getStatsAndCosts().getStats().get(current.getId());
                if (stats != null && !stats.isOutputRowCountUnknown()) {
                    return stats.getOutputRowCount() > MAX_ROWS ? NaN : stats.getOutputRowCount();
                }
                if (current instanceof AggregationNode aggregation) {
                    return aggregation.getGroupingKeys().isEmpty() ? 1 : rows(aggregation.getSource()) * AGGREGATION_FACTOR;
                }
                if (current.getSources().size() != 1) {
                    return NaN;
                }
                current = current.getSources().getFirst();
            }
        }

        private double rowSize(PlanNode node)
        {
            double rows = rows(node);
            PlanNodeStatsEstimate stats = fragment.getStatsAndCosts().getStats().get(node.getId());
            if (stats == null || stats.isOutputRowCountUnknown() || !(rows > 0)) {
                return DEFAULT_ROW_SIZE;
            }
            double rowSize = stats.getOutputSizeInBytes(node.getOutputSymbols()) / rows;
            return isFinite(rowSize) ? rowSize : DEFAULT_ROW_SIZE;
        }
    }

    static double knownRows(double rows)
    {
        if (isNaN(rows)) {
            return DEFAULT_ROWS;
        }
        return max(1, rows);
    }

    private static class MutableSource
    {
        private final Set<Integer> stageIds;
        private final double rows;
        private final boolean replicated;
        private double work;

        private MutableSource(Set<Integer> stageIds, double rows, boolean replicated)
        {
            this.stageIds = requireNonNull(stageIds, "stageIds is null");
            this.rows = rows;
            this.replicated = replicated;
        }
    }
}
