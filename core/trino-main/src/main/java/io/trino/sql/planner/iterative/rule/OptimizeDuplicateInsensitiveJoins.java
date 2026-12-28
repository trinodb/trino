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
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.EqualityInference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.iterative.GroupReference;
import io.trino.sql.planner.iterative.Lookup;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.PlanVisitor;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.isOptimizeDuplicateInsensitiveJoins;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.EqualityInference.extractDistinguishingSymbols;
import static io.trino.sql.planner.plan.Patterns.aggregation;
import static java.util.Objects.requireNonNull;

/**
 * For empty aggregations duplicate input rows can be skipped.
 * This rule takes advantage of this fact and sets
 * {@link JoinNode#withMaySkipOutputDuplicates(boolean)} for joins below
 * such aggregation, unless a node above reads a join key in a way that
 * tells equal values apart, as a cast tells 0.0 and -0.0 apart.
 */
public class OptimizeDuplicateInsensitiveJoins
        implements Rule<AggregationNode>
{
    private static final Pattern<AggregationNode> PATTERN = aggregation()
            .matching(aggregation -> aggregation.getAggregations().isEmpty());

    @Override
    public Pattern<AggregationNode> getPattern()
    {
        return PATTERN;
    }

    @Override
    public boolean isEnabled(Session session)
    {
        return isOptimizeDuplicateInsensitiveJoins(session);
    }

    @Override
    public Result apply(AggregationNode aggregation, Captures captures, Context context)
    {
        // grouping keys are only compared
        return aggregation.getSource().accept(new Rewriter(context.getLookup()), ImmutableSet.of())
                .map(rewrittenSource -> Result.ofPlanNode(aggregation.replaceChildren(ImmutableList.of(rewrittenSource))))
                .orElse(Result.empty());
    }

    private static class Rewriter
            extends PlanVisitor<Optional<PlanNode>, Set<Symbol>>
    {
        private final Lookup lookup;

        private Rewriter(Lookup lookup)
        {
            this.lookup = requireNonNull(lookup, "lookup is null");
        }

        @Override
        protected Optional<PlanNode> visitPlan(PlanNode node, Set<Symbol> distinguishingSymbols)
        {
            return Optional.empty();
        }

        @Override
        public Optional<PlanNode> visitFilter(FilterNode node, Set<Symbol> distinguishingSymbols)
        {
            if (!isDeterministic(node.getPredicate())) {
                // non-deterministic expressions could filter duplicate rows probabilistically
                return Optional.empty();
            }

            return node.getSource().accept(this, Sets.union(distinguishingSymbols, extractDistinguishingSymbols(node.getPredicate())))
                    .map(source -> node.replaceChildren(ImmutableList.of(source)));
        }

        @Override
        public Optional<PlanNode> visitProject(ProjectNode node, Set<Symbol> distinguishingSymbols)
        {
            boolean isDeterministic = node.getAssignments().expressions().stream()
                    .allMatch(DeterminismEvaluator::isDeterministic);
            if (!isDeterministic) {
                // non-deterministic projections could be used in downstream filters which could
                // filter duplicate rows probabilistically
                return Optional.empty();
            }

            ImmutableSet.Builder<Symbol> sourceDistinguishingSymbols = ImmutableSet.builder();
            node.getAssignments().forEach((output, expression) -> {
                // a projected symbol is read the way the nodes above read its output; any other expression counts as read uncompared
                if (!(expression instanceof Reference) || distinguishingSymbols.contains(output)) {
                    sourceDistinguishingSymbols.addAll(extractDistinguishingSymbols(expression));
                }
            });

            return node.getSource().accept(this, sourceDistinguishingSymbols.build())
                    .map(source -> node.replaceChildren(ImmutableList.of(source)));
        }

        @Override
        public Optional<PlanNode> visitUnion(UnionNode node, Set<Symbol> distinguishingSymbols)
        {
            ImmutableList.Builder<PlanNode> rewrittenSources = ImmutableList.builder();
            for (int i = 0; i < node.getSources().size(); i++) {
                Map<Symbol, Reference> sourceSymbols = node.sourceSymbolMap(i);
                Set<Symbol> sourceDistinguishingSymbols = distinguishingSymbols.stream()
                        .filter(sourceSymbols::containsKey)
                        .map(output -> Symbol.from(sourceSymbols.get(output)))
                        .collect(toImmutableSet());
                PlanNode source = node.getSources().get(i);
                rewrittenSources.add(source.accept(this, sourceDistinguishingSymbols).orElse(source));
            }
            List<PlanNode> newSources = rewrittenSources.build();

            if (newSources.equals(node.getSources())) {
                return Optional.empty();
            }

            return Optional.of(node.replaceChildren(newSources));
        }

        @Override
        public Optional<PlanNode> visitJoin(JoinNode node, Set<Symbol> distinguishingSymbols)
        {
            // A join that skips output duplicates emits one of the matching build rows, so no node above may
            // tell the keys of matching rows apart. Either side may become the build side after this rule, and
            // later rewrites may replace a key with another output equal to it, which has the key's type.
            Set<Type> keyTypes = node.getCriteria().stream()
                    .flatMap(clause -> Stream.of(clause.getLeft(), clause.getRight()))
                    .map(Symbol::type)
                    .collect(toImmutableSet());
            boolean maySkipOutputDuplicates = node.getOutputSymbols().stream()
                    .filter(distinguishingSymbols::contains)
                    .noneMatch(symbol -> keyTypes.contains(symbol.type()));

            // LookupJoinOperator will evaluate non-deterministic condition on output rows until one of the
            // rows matches. Therefore it's safe to set maySkipOutputDuplicates for joins with non-deterministic
            // filters.
            if (!isDeterministic(node.getFilter().orElse(TRUE))) {
                if (node.isMaySkipOutputDuplicates() == maySkipOutputDuplicates) {
                    // join node is already set, return empty to prevent rule from looping forever
                    return Optional.empty();
                }

                return Optional.of(node.withMaySkipOutputDuplicates(maySkipOutputDuplicates));
            }

            // the join filter is evaluated on each matching row before one of them is emitted
            Set<Symbol> sourceDistinguishingSymbols = Sets.union(
                    distinguishingSymbols,
                    node.getFilter().map(EqualityInference::extractDistinguishingSymbols).orElse(ImmutableSet.of()));
            Optional<PlanNode> rewrittenLeft = node.getLeft().accept(this, sourceDistinguishingSymbols);
            Optional<PlanNode> rewrittenRight = node.getRight().accept(this, sourceDistinguishingSymbols);

            if (node.isMaySkipOutputDuplicates() == maySkipOutputDuplicates && rewrittenLeft.isEmpty() && rewrittenRight.isEmpty()) {
                // join node is already set and children were not modified, return empty
                // to prevent rule from looping forever
                return Optional.empty();
            }

            return Optional.of(node.withMaySkipOutputDuplicates(maySkipOutputDuplicates).replaceChildren(ImmutableList.of(
                    rewrittenLeft.orElse(node.getLeft()),
                    rewrittenRight.orElse(node.getRight()))));
        }

        @Override
        public Optional<PlanNode> visitGroupReference(GroupReference node, Set<Symbol> distinguishingSymbols)
        {
            return lookup.resolve(node).accept(this, distinguishingSymbols);
        }
    }
}
