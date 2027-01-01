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
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.optimizations.QueryCardinalityUtil;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.DistinctLimitNode;
import io.trino.sql.planner.plan.EnforceSingleRowNode;
import io.trino.sql.planner.plan.ExceptNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.IntersectNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.LimitNode;
import io.trino.sql.planner.plan.OffsetNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.SampleNode;
import io.trino.sql.planner.plan.SemiJoinNode;
import io.trino.sql.planner.plan.SortNode;
import io.trino.sql.planner.plan.TableFunctionNode;
import io.trino.sql.planner.plan.TableFunctionProcessorNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.plan.UnnestNode;
import io.trino.sql.planner.plan.ValuesNode;
import io.trino.sql.planner.plan.WindowNode;
import io.trino.sql.planner.rewrite.AggregationRewrites;
import io.trino.sql.planner.rewrite.ApplyRewrites;
import io.trino.sql.planner.rewrite.CaseAggregations;
import io.trino.sql.planner.rewrite.FilterRewrites;
import io.trino.sql.planner.rewrite.JoinSimplifications;
import io.trino.sql.planner.rewrite.ProjectionRewrites;
import io.trino.sql.planner.rewrite.SetOperationRewrites;
import io.trino.sql.planner.rewrite.SpatialPartitioningAggregation;
import io.trino.sql.planner.rewrite.TableFunctionRewrites;
import io.trino.sql.planner.rewrite.UnnestOverValues;
import io.trino.sql.planner.rewrite.WindowOrderByPruning;

import java.util.IdentityHashMap;
import java.util.Optional;
import java.util.Set;
import java.util.function.UnaryOperator;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.isMergeProjectWithValues;
import static io.trino.SystemSessionProperties.isPreAggregateCaseAggregationsEnabled;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.v2.analysis.SecurityBarriers.isSecurityBarrier;
import static io.trino.sql.planner.v2.normalization.PlanSimplifier.Phase.AFTER_UNNESTING;
import static io.trino.sql.planner.v2.normalization.PlanSimplifier.Phase.BEFORE_UNNESTING;
import static java.util.Collections.newSetFromMap;
import static java.util.Objects.requireNonNull;

/**
 * Simplifies a plan from the bottom up, one node at a time.
 * <p>
 * A node is simplified once, after its inputs. When that replaces the node, only the nodes that the replacement adds
 * are simplified in turn. The steps of the normalizer that move predicates, columns and limits hand every node they
 * build to the same simplifier, so none of them leaves clutter for a later walk.
 */
final class PlanSimplifier
{
    private final NormalizationContext context;
    private final Phase phase;
    private final Set<PlanNode> simplified = newSetFromMap(new IdentityHashMap<>());

    PlanSimplifier(NormalizationContext context, Phase phase)
    {
        this.context = requireNonNull(context, "context is null");
        this.phase = requireNonNull(phase, "phase is null");
    }

    /**
     * What a plan looks like when it is simplified.
     */
    enum Phase
    {
        /**
         * The plan has the shape of the query, in which an aggregation can still be recognized by what it computes. The
         * expressions of a subquery can use the columns of the query around it, which rules some rewrites out.
         */
        BEFORE_UNNESTING,
        /**
         * The plan has no subqueries, so every expression only uses the columns of the node below it.
         */
        AFTER_UNNESTING,
    }

    PlanNode simplify(PlanNode node)
    {
        if (simplified.contains(node)) {
            return node;
        }
        PlanNode current = simplifySources(node);
        while (true) {
            current = NodeExpressions.simplify(current, context.expressions());
            Optional<PlanNode> replacement = simplifyNode(current);
            if (replacement.isEmpty()) {
                simplified.add(current);
                return current;
            }
            if (simplified.contains(replacement.get())) {
                return replacement.get();
            }
            current = simplifySources(replacement.get());
        }
    }

    private PlanNode simplifySources(PlanNode node)
    {
        return replaceChildren(node, node.getSources().stream()
                .map(this::simplify)
                .collect(toImmutableList()));
    }

    private Optional<PlanNode> simplifyNode(PlanNode node)
    {
        return switch (node) {
            case ProjectNode project -> simplifyProject(project);
            case FilterNode filter -> simplifyFilter(filter);
            case JoinNode join -> JoinSimplifications.replaceWithSource(join, QueryCardinalityUtil::extractTotalCardinality, context.idAllocator())
                    .or(() -> JoinSimplifications.removeJoin(join, QueryCardinalityUtil::extractTotalCardinality, context.idAllocator()))
                    .or(() -> JoinSimplifications.replaceWithProject(join, QueryCardinalityUtil::extractTotalCardinality, context.idAllocator()))
                    .or(() -> phase == AFTER_UNNESTING ? JoinSimplifications.replaceConstantWithProject(join, QueryCardinalityUtil::extractTotalCardinality, UnaryOperator.identity(), context.idAllocator()) : Optional.empty());
            case AggregationNode aggregation -> simplifyAggregation(aggregation);
            case SemiJoinNode semiJoin when phase == AFTER_UNNESTING -> removeDistinctFilteringSource(semiJoin);
            case LimitNode limit -> LimitCleanup.simplify(limit, context)
                    .or(() -> implementLimitWithTies(limit));
            case OffsetNode offset -> LimitCleanup.simplify(offset);
            case SortNode sort -> LimitCleanup.removeSort(sort);
            // The partial step of a TopN does not limit the rows of all its instances together
            case TopNNode topN when topN.getStep() == TopNNode.Step.SINGLE -> LimitCleanup.removeTopN(topN, context);
            case DistinctLimitNode distinctLimit -> LimitCleanup.removeDistinctLimit(distinctLimit);
            case SampleNode sample -> LimitCleanup.simplify(sample);
            case UnionNode union -> SetOperationRewrites.removeEmptyUnionBranches(union, QueryCardinalityUtil::extractTotalCardinality)
                    // A limit that moved in between would keep them apart
                    .or(() -> SetOperationRewrites.mergeUnion(union, UnaryOperator.identity()));
            case IntersectNode intersect -> SetOperationRewrites.evaluateEmptyIntersect(intersect, QueryCardinalityUtil::extractTotalCardinality);
            case ExceptNode except -> SetOperationRewrites.removeEmptyExceptBranches(except, QueryCardinalityUtil::extractTotalCardinality, context.idAllocator());
            case EnforceSingleRowNode enforceSingleRow -> MiscCleanup.removeEnforceSingleRow(enforceSingleRow);
            case ApplyNode apply -> ApplyRewrites.evaluateExists(apply, QueryCardinalityUtil::extractTotalCardinality, context.idAllocator())
                    .or(() -> ApplyRewrites.unwrapSingleColumnRow(apply, true, context.symbolAllocator(), context.idAllocator()));
            case WindowNode window -> MiscCleanup.removeWindow(window)
                    .or(() -> WindowOrderByPruning.prune(window, context.metadata(), context.session()));
            case UnnestNode unnest when phase == AFTER_UNNESTING && unnest.getSource() instanceof ValuesNode values -> UnnestOverValues.evaluate(unnest, values, context.session());
            case TableFunctionNode tableFunction -> TableFunctionRewrites.implement(tableFunction, context.metadata(), context.session(), context.symbolAllocator(), context.idAllocator());
            case TableFunctionProcessorNode tableFunction -> TableFunctionRewrites.excludeColumns(tableFunction)
                    .or(() -> MiscCleanup.removeTableFunction(tableFunction));
            default -> Optional.empty();
        };
    }

    private Optional<PlanNode> implementLimitWithTies(LimitNode limit)
    {
        if (phase == BEFORE_UNNESTING || !limit.isWithTies() || limit.requiresPreSortedInputs()) {
            return Optional.empty();
        }
        return Optional.of(LimitLowering.implementLimitWithTies(limit, context));
    }

    /**
     * A semi join only looks for a match, so equal rows of its filtering source make no difference.
     */
    private static Optional<PlanNode> removeDistinctFilteringSource(SemiJoinNode semiJoin)
    {
        if (!(semiJoin.getFilteringSource() instanceof AggregationNode filteringSource) || !filteringSource.producesDistinctRows()) {
            return Optional.empty();
        }
        return Optional.of(semiJoin.replaceChildren(ImmutableList.of(semiJoin.getSource(), filteringSource.getSource())));
    }

    private Optional<PlanNode> simplifyProject(ProjectNode project)
    {
        if (ProjectionCleanup.isRedundant(project)) {
            return Optional.of(project.getSource());
        }
        return switch (project.getSource()) {
            case ProjectNode child -> ProjectionRewrites.inlineProjections(project, child)
                    .map(PlanNode.class::cast);
            case UnionNode union -> ProjectionRewrites.pushThroughUnion(project, union, true, context.symbolAllocator(), context.idAllocator());
            case ValuesNode values when phase == AFTER_UNNESTING && isMergeProjectWithValues(context.session()) -> ProjectionRewrites.mergeWithValues(project, values);
            default -> Optional.empty();
        };
    }

    private Optional<PlanNode> simplifyAggregation(AggregationNode aggregation)
    {
        if (aggregation.getAggregations().isEmpty()) {
            return AggregationCleanup.simplify(aggregation, context);
        }
        if (phase == BEFORE_UNNESTING) {
            return SpatialPartitioningAggregation.rewrite(aggregation, context.plannerContext(), context.session(), context.symbolAllocator(), context.idAllocator())
                    .or(() -> preAggregateCases(aggregation))
                    .or(() -> AggregationCleanup.simplify(aggregation, context));
        }
        if (AggregationRewrites.hasFilters(aggregation)) {
            return AggregationRewrites.implementFilters(aggregation, context.symbolAllocator(), context.idAllocator());
        }
        return AggregationCleanup.limitExistsSource(aggregation, context)
                .or(() -> AggregationCleanup.simplify(aggregation, context));
    }

    private Optional<PlanNode> preAggregateCases(AggregationNode aggregation)
    {
        if (!isPreAggregateCaseAggregationsEnabled(context.session())) {
            return Optional.empty();
        }
        return CaseAggregations.preAggregate(
                aggregation,
                UnaryOperator.identity(),
                context.plannerContext(),
                context.session(),
                context.symbolAllocator(),
                context.idAllocator());
    }

    private Optional<PlanNode> simplifyFilter(FilterNode filter)
    {
        Expression predicate = filter.getPredicate();
        if (predicate instanceof Constant constant) {
            return Optional.of(TRUE.equals(constant) ?
                    filter.getSource() :
                    new ValuesNode(filter.getId(), filter.getOutputSymbols()));
        }
        return switch (filter.getSource()) {
            // What can move through a security barrier has done so already
            case FilterNode source when isSecurityBarrier(filter) || isSecurityBarrier(source) -> Optional.empty();
            case FilterNode source -> Optional.of(new FilterNode(filter.getId(), source.getSource(), combineConjuncts(source.getPredicate(), predicate)));
            case ValuesNode values when values.getRowCount() == 0 -> Optional.of(values);
            case ValuesNode values when phase == AFTER_UNNESTING -> FilterRewrites.pushIntoValues(filter, values, context.plannerContext(), context.session(), context.symbolAllocator());
            default -> Optional.empty();
        };
    }
}
