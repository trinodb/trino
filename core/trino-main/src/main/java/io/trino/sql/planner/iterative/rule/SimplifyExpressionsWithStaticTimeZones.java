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

import com.google.common.collect.ImmutableSet;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionRewriter;
import io.trino.sql.ir.ExpressionTreeRewriter;
import io.trino.sql.ir.IrUtils;
import io.trino.sql.ir.NodeRef;
import io.trino.sql.ir.optimizer.rule.RemoveRedundantAtTimeZone;
import io.trino.sql.planner.StaticTimeZoneProvider;
import io.trino.sql.planner.StaticTimeZones;
import io.trino.sql.planner.StaticTimeZones.Zone;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.sql.planner.plan.Patterns.filter;
import static io.trino.sql.planner.plan.Patterns.join;
import static io.trino.sql.planner.plan.Patterns.project;

/// Simplifies expressions in projections, filters and join conditions using the zones of the
/// `timestamp with time zone` values they take from their sources (see [StaticTimeZones]). Removes
/// `at_timezone(x, zone)` when `x` is already in `zone`, as [RemoveRedundantAtTimeZone] does within an
/// expression, also when `x` is in `zone` because of where the symbols it references come from, such
/// as a column a connector reads in that zone.
///
/// The zones of the sources are derived only for an expression that has something to simplify, and
/// only for the symbols it references.
public class SimplifyExpressionsWithStaticTimeZones
{
    public Set<Rule<?>> rules()
    {
        return ImmutableSet.of(new ProjectRule(), new FilterRule(), new JoinRule());
    }

    private Optional<Expression> simplify(Expression expression, List<PlanNode> sources, Rule.Context context)
    {
        if (IrUtils.preOrder(expression).noneMatch(SimplifyExpressionsWithStaticTimeZones::isCandidate)) {
            return Optional.empty();
        }
        StaticTimeZoneProvider sourceZones = context.getStaticTimeZoneProvider();
        Map<NodeRef<Expression>, Zone> zones = StaticTimeZones.derive(context.getSession(), expression, symbol -> {
            PlanNode source = sources.stream()
                    .filter(candidate -> candidate.getOutputSymbols().contains(symbol))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("Symbol %s is not an output of the sources".formatted(symbol)));
            return sourceZones.getZone(source, symbol);
        });
        Expression simplified = ExpressionTreeRewriter.rewriteWith(new ExpressionRewriter<>()
        {
            @Override
            public Expression rewriteCall(Call node, Void treeContext, ExpressionTreeRewriter<Void> treeRewriter)
            {
                if (RemoveRedundantAtTimeZone.isRedundant(node, zones)) {
                    return treeRewriter.rewrite(node.arguments().getFirst(), treeContext);
                }
                return treeRewriter.defaultRewrite(node, treeContext);
            }
        }, expression);
        if (simplified.equals(expression)) {
            return Optional.empty();
        }
        return Optional.of(simplified);
    }

    /// Whether `expression` is one this class can simplify, given the zones of its arguments
    private static boolean isCandidate(Expression expression)
    {
        return expression instanceof Call call && RemoveRedundantAtTimeZone.isAtTimeZone(call);
    }

    private final class ProjectRule
            implements Rule<ProjectNode>
    {
        @Override
        public Pattern<ProjectNode> getPattern()
        {
            return project();
        }

        @Override
        public Result apply(ProjectNode node, Captures captures, Context context)
        {
            Assignments.Builder assignments = Assignments.builder();
            boolean changed = false;
            for (Map.Entry<Symbol, Expression> assignment : node.getAssignments().entrySet()) {
                Optional<Expression> simplified = simplify(assignment.getValue(), List.of(node.getSource()), context);
                changed |= simplified.isPresent();
                assignments.put(assignment.getKey(), simplified.orElse(assignment.getValue()));
            }
            if (!changed) {
                return Result.empty();
            }
            return Result.ofPlanNode(new ProjectNode(node.getId(), node.getSource(), assignments.build()));
        }
    }

    private final class FilterRule
            implements Rule<FilterNode>
    {
        @Override
        public Pattern<FilterNode> getPattern()
        {
            return filter();
        }

        @Override
        public Result apply(FilterNode node, Captures captures, Context context)
        {
            return simplify(node.getPredicate(), List.of(node.getSource()), context)
                    .map(predicate -> Result.ofPlanNode(new FilterNode(node.getId(), node.getSource(), predicate)))
                    .orElse(Result.empty());
        }
    }

    private final class JoinRule
            implements Rule<JoinNode>
    {
        @Override
        public Pattern<JoinNode> getPattern()
        {
            return join();
        }

        @Override
        public Result apply(JoinNode node, Captures captures, Context context)
        {
            if (node.getFilter().isEmpty()) {
                return Result.empty();
            }
            return simplify(node.getFilter().get(), List.of(node.getLeft(), node.getRight()), context)
                    .map(filter -> Result.ofPlanNode(new JoinNode(
                            node.getId(),
                            node.getType(),
                            node.getLeft(),
                            node.getRight(),
                            node.getCriteria(),
                            node.getLeftOutputSymbols(),
                            node.getRightOutputSymbols(),
                            node.isMaySkipOutputDuplicates(),
                            Optional.of(filter),
                            node.getDistributionType(),
                            node.isSpillable(),
                            node.getDynamicFilters(),
                            node.getReorderJoinStatsAndCost())))
                    .orElse(Result.empty());
        }
    }
}
