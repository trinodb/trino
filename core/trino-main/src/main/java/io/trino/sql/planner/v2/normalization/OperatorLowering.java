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
package io.trino.sql.planner.v2.normalization;

import com.google.common.collect.ImmutableList;
import io.airlift.units.DataSize;
import io.trino.Session;
import io.trino.cost.TaskCountEstimator;
import io.trino.split.PageSourceManager;
import io.trino.split.SplitManager;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.PatternRecognitionNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.TableFinishNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TableScanNode;
import io.trino.sql.planner.plan.TableWriterNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.rewrite.AggregationFilterPushdown;
import io.trino.sql.planner.rewrite.DirectSemiJoinRewrites;
import io.trino.sql.planner.rewrite.LimitOverAggregation;
import io.trino.sql.planner.rewrite.MetadataQueries;
import io.trino.sql.planner.rewrite.PatternRecognitionRewrites;
import io.trino.sql.planner.rewrite.SpatialJoinExtraction;
import io.trino.sql.planner.rewrite.TableFunctionRewrites;
import io.trino.sql.planner.rewrite.TableScanRedirection;
import io.trino.sql.planner.rewrite.TableScans;
import io.trino.sql.planner.rewrite.TopNLateMaterialization;
import io.trino.sql.planner.rewrite.TopNPushdown;
import io.trino.sql.planner.rewrite.WindowMerging;

import java.util.IdentityHashMap;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.SystemSessionProperties.isEnableDynamicFiltering;
import static io.trino.SystemSessionProperties.isUsePartialTopN;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.SampleNode.Type.SYSTEM;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.isLimitAggregationInput;
import static io.trino.sql.planner.v2.V2OptimizerSessionProperties.isTopNLateMaterializationEnabled;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static java.util.Collections.newSetFromMap;
import static java.util.Objects.requireNonNull;

/**
 * Moves work into the table scans, and replaces the operators that remain with the ones that the search can cost.
 * <p>
 * This is one walk from the tables to the root. Each node is first offered to the connector, because the connector knows
 * only the operators of the query and not the ones they are replaced with.
 */
final class OperatorLowering
{
    private final PlanSimplifier simplifier;
    private final Settings settings;
    private final NormalizationContext context;
    private final Session session;
    private final ConnectorPushdown connector;
    private final AggregationLowering aggregations;
    private final boolean directSemiJoins;
    private final boolean limitAggregationInput;
    private final boolean materializeLate;
    private final Set<PlanNode> lowered = newSetFromMap(new IdentityHashMap<>());

    private OperatorLowering(PlanSimplifier simplifier, Settings settings, NormalizationContext context)
    {
        this.simplifier = requireNonNull(simplifier, "simplifier is null");
        this.settings = requireNonNull(settings, "settings is null");
        this.context = requireNonNull(context, "context is null");
        this.session = context.session();
        this.directSemiJoins = settings.isDirectSemiJoinsEnabled().test(session);
        this.connector = new ConnectorPushdown(context);
        this.aggregations = new AggregationLowering(simplifier, settings.taskCountEstimator(), directSemiJoins, context);
        this.limitAggregationInput = isLimitAggregationInput(session) && settings.isV2Execution().test(session);
        this.materializeLate = isTopNLateMaterializationEnabled(session) && isEnableDynamicFiltering(session);
    }

    static PlanNode lower(PlanNode plan, PlanSimplifier simplifier, Settings settings, NormalizationContext context)
    {
        return new OperatorLowering(simplifier, settings, context).lower(plan);
    }

    private PlanNode lower(PlanNode node)
    {
        PlanNode current = node;
        while (!lowered.contains(current)) {
            current = simplifier.simplify(lowerSources(current));
            if (lowered.contains(current)) {
                break;
            }
            Optional<PlanNode> replacement = lowerNode(current);
            if (replacement.isEmpty()) {
                lowered.add(current);
                break;
            }
            current = replacement.get();
        }
        return current;
    }

    private PlanNode lowerSources(PlanNode node)
    {
        return replaceChildren(node, node.getSources().stream()
                // The filter on a table is offered to the connector before the table is redirected
                .map(source -> node instanceof FilterNode && !isSecurityBarrier(node) && source instanceof TableScanNode ? source : lower(source))
                .collect(toImmutableList()));
    }

    private Optional<PlanNode> lowerNode(PlanNode node)
    {
        return switch (node) {
            case TableScanNode tableScan -> redirectTable(tableScan);
            case FilterNode filter when isSecurityBarrier(filter) -> Optional.empty();
            case FilterNode filter -> lowerFilter(filter);
            case ProjectNode project -> lowerProject(project);
            case AggregationNode aggregation -> lowerAggregation(aggregation);
            case DistinctLimitNode distinctLimit -> lowerDistinctLimit(distinctLimit);
            case LimitNode limit -> lowerLimit(limit);
            case TopNNode topN -> lowerTopN(topN);
            case SampleNode sample -> lowerSample(sample);
            case WindowNode window -> RankingPushdown.replaceWithRowNumber(window)
                    .or(() -> WindowMerging.mergeOrSwap(window, context.idAllocator()));
            case PatternRecognitionNode patternRecognition -> PatternRecognitionRewrites.projectArguments(patternRecognition, context.symbolAllocator(), context.idAllocator())
                    .or(() -> PatternRecognitionRewrites.mergeAdjacent(patternRecognition, UnaryOperator.identity(), context.idAllocator()));
            case JoinNode join -> lowerJoin(join);
            case TableFunctionProcessorNode tableFunction when tableFunction.getSource().isEmpty() -> TableFunctionRewrites.pushIntoTableScan(tableFunction, context.metadata(), session);
            case TableWriterNode writer -> WriteLowering.pushThroughUnion(writer, context);
            case TableFinishNode finish -> WriteLowering.replaceWrite(finish, context);
            default -> Optional.empty();
        };
    }

    /**
     * Keeps the walk from offering the same work to the connector again
     */
    private PlanNode markPushed(PlanNode plan)
    {
        plan.getSources().forEach(this::markPushed);
        lowered.add(plan);
        return simplifier.simplify(plan);
    }

    private Optional<PlanNode> lowerProject(ProjectNode project)
    {
        if (!(project.getSource() instanceof TableScanNode tableScan)) {
            return Optional.empty();
        }
        // A column that only the pushed filter used is not needed anymore, and the connector may redirect the table without it
        TableScanNode narrowed = TableScans.pruneColumns(tableScan, SymbolsExtractor.extractUnique(project.getAssignments().expressions()), context.metadata(), context.session());
        if (narrowed != tableScan) {
            PlanNode narrowedProject = project.replaceChildren(ImmutableList.of(narrowed));
            Optional<PlanNode> redirected = redirectTable(narrowedProject);
            if (redirected.isPresent()) {
                return redirected;
            }
            // A projection that only dropped these columns goes away, and the node above it is next to the table
            lowered.add(narrowed);
            return Optional.of(narrowedProject);
        }
        return connector.pushProjection(project, tableScan).map(this::markPushed);
    }

    private Optional<PlanNode> lowerFilter(FilterNode filter)
    {
        if (filter.getSource() instanceof TableScanNode tableScan) {
            return lowerTableFilter(filter, tableScan);
        }
        // The table scan can now return what the projection computed before, such as a field of a row
        if (filter.getSource() instanceof ProjectNode project
                && project.getSource() instanceof TableScanNode
                && extractConjuncts(filter.getPredicate()).stream().anyMatch(conjunct -> PredicatePlacement.canMoveBelow(conjunct, project))) {
            return Optional.of(PredicatePlacement.placePredicates(filter, simplifier, context));
        }
        // The window below the filter can have been swapped with one that has other partitions
        if (extractConjuncts(filter.getPredicate()).stream().anyMatch(conjunct -> PredicatePlacement.canMoveBelowWindow(conjunct, filter.getSource()))) {
            return Optional.of(PredicatePlacement.placePredicates(filter, simplifier, context));
        }
        Optional<PlanNode> replacement = RankingPushdown.pushFilter(filter, context)
                // The subquery of an IN predicate also counts its nulls, until the walk that placed the predicates leaves them unused
                .or(() -> AggregationFilterPushdown.pushFilter(filter, context.plannerContext(), session, context.idAllocator())
                        .map(pushed -> PredicatePlacement.placePredicates(simplifier.simplify(pushed), simplifier, context)))
                .or(() -> SpatialJoinExtraction.replaceCrossJoin(
                        filter,
                        UnaryOperator.identity(),
                        context.plannerContext(),
                        settings.splitManager(),
                        settings.pageSourceManager(),
                        session,
                        context.statsProvider(),
                        context.symbolAllocator(),
                        context.idAllocator()))
                .or(() -> connector.deriveConstraint(filter));
        if (replacement.isEmpty() && directSemiJoins) {
            replacement = DirectSemiJoinRewrites.outerJoinToAntiJoin(filter, UnaryOperator.identity(), context.idAllocator())
                    .or(() -> DirectSemiJoinRewrites.boolOrToAntiJoin(filter, UnaryOperator.identity(), context.idAllocator()));
        }
        return replacement;
    }

    private Optional<PlanNode> lowerTableFilter(FilterNode filter, TableScanNode tableScan)
    {
        Optional<PlanNode> pushed = connector.pushFilter(filter, tableScan);
        // The table that replaces this one is offered the filter in turn
        Optional<PlanNode> redirected = redirectTable(pushed.orElse(filter));
        if (redirected.isPresent()) {
            return redirected;
        }
        lowered.add(tableScan);
        return pushed.map(this::markPushed);
    }

    private Optional<PlanNode> redirectTable(PlanNode plan)
    {
        return redirectTableScan(plan)
                // The columns of the other table can have other types, and the filters use the columns that are cast back
                .map(redirected -> PredicatePlacement.placePredicates(simplifier.simplify(redirected), simplifier, context));
    }

    private Optional<PlanNode> redirectTableScan(PlanNode plan)
    {
        if (plan instanceof TableScanNode tableScan) {
            return TableScanRedirection.redirect(tableScan, context.plannerContext(), session, context.symbolAllocator(), context.idAllocator());
        }
        if (plan.getSources().isEmpty()) {
            return Optional.empty();
        }
        return redirectTableScan(getOnlyElement(plan.getSources()))
                .map(source -> plan.replaceChildren(ImmutableList.of(source)));
    }

    private Optional<PlanNode> lowerAggregation(AggregationNode aggregation)
    {
        return connector.pushAggregation(aggregation).map(this::markPushed)
                .or(() -> aggregations.lower(aggregation));
    }

    private Optional<PlanNode> lowerDistinctLimit(DistinctLimitNode distinctLimit)
    {
        return connector.pushDistinctLimit(distinctLimit).map(this::markPushed)
                .or(() -> MetadataQueries.replaceTableScan(distinctLimit, context.metadata(), session, context.idAllocator(), context::tableProperties));
    }

    private Optional<PlanNode> lowerLimit(LimitNode limit)
    {
        if (limit.isWithTies()) {
            return Optional.empty();
        }
        return connector.pushLimit(limit)
                .or(() -> RankingPushdown.pushLimit(limit, context))
                .or(() -> limitAggregationInput ? chooseLimitedGroups(limit) : Optional.empty());
    }

    private Optional<PlanNode> chooseLimitedGroups(LimitNode limit)
    {
        return LimitOverAggregation.replaceWithTopN(
                limit,
                UnaryOperator.identity(),
                aggregation -> StreamingAggregations.isStreaming(aggregation, context),
                context.plannerContext().getTypeOperators(),
                context.statsProvider(),
                context.idAllocator());
    }

    private Optional<PlanNode> lowerTopN(TopNNode topN)
    {
        Optional<PlanNode> pushedIntoTable = connector.pushTopN(topN);
        if (pushedIntoTable.isPresent()) {
            return pushedIntoTable;
        }
        if (topN.getStep() == TopNNode.Step.SINGLE && materializeLate) {
            Optional<PlanNode> materializedLate = TopNLateMaterialization.materializeLate(
                    topN,
                    settings.topNMinDeferredSizePerRow(),
                    UnaryOperator.identity(),
                    context.metadata(),
                    session,
                    context.symbolAllocator(),
                    context.idAllocator(),
                    context.statsProvider());
            if (materializedLate.isPresent()) {
                return materializedLate;
            }
        }
        if (topN.getSource() instanceof ProjectNode project) {
            Optional<PlanNode> pushed = TopNPushdown.pushThroughProject(topN, project, context.idAllocator());
            if (pushed.isPresent()) {
                return pushed;
            }
        }
        return switch (topN.getStep()) {
            case SINGLE -> isUsePartialTopN(session) ? Optional.of(splitTopN(topN)) : Optional.empty();
            case PARTIAL -> switch (topN.getSource()) {
                case JoinNode join -> TopNPushdown.pushThroughOuterJoin(topN, join, LimitCleanup::isAlreadyLimited);
                case UnionNode union -> Optional.of(TopNPushdown.pushThroughUnion(topN, union, context.idAllocator()));
                default -> Optional.empty();
            };
            case FINAL -> Optional.empty();
        };
    }

    private PlanNode splitTopN(TopNNode topN)
    {
        return new TopNNode(
                context.nextId(),
                new TopNNode(context.nextId(), topN.getSource(), topN.getCount(), topN.getOrderingScheme(), TopNNode.Step.PARTIAL),
                topN.getCount(),
                topN.getOrderingScheme(),
                TopNNode.Step.FINAL);
    }

    private Optional<PlanNode> lowerSample(SampleNode sample)
    {
        if (sample.getSampleType() == SYSTEM) {
            return connector.pushSample(sample);
        }
        return Optional.of(LimitLowering.implementBernoulliSample(sample, context));
    }

    private Optional<PlanNode> lowerJoin(JoinNode join)
    {
        return connector.pushJoin(join).map(this::markPushed)
                .or(() -> SpatialJoinExtraction.replaceLeftJoin(
                        join,
                        context.plannerContext(),
                        settings.splitManager(),
                        settings.pageSourceManager(),
                        session,
                        context.symbolAllocator(),
                        context.idAllocator()));
    }

    record Settings(
            TaskCountEstimator taskCountEstimator,
            SplitManager splitManager,
            PageSourceManager pageSourceManager,
            Predicate<Session> isDirectSemiJoinsEnabled,
            Predicate<Session> isV2Execution,
            DataSize topNMinDeferredSizePerRow)
    {
        Settings
        {
            requireNonNull(taskCountEstimator, "taskCountEstimator is null");
            requireNonNull(splitManager, "splitManager is null");
            requireNonNull(pageSourceManager, "pageSourceManager is null");
            requireNonNull(isDirectSemiJoinsEnabled, "isDirectSemiJoinsEnabled is null");
            requireNonNull(isV2Execution, "isV2Execution is null");
            requireNonNull(topNMinDeferredSizePerRow, "topNMinDeferredSizePerRow is null");
        }
    }
}
