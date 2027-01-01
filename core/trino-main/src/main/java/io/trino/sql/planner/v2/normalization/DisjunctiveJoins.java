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
import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Coalesce;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.In;
import io.trino.sql.ir.IrExpressions.Comparison;
import io.trino.sql.planner.NodeAndMappings;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.plan.UnionNode;
import io.trino.sql.planner.rewrite.SymbolUnaliasing;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.matchComparison;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.ir.IrUtils.extractDisjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.PlanCopier.copyWithNewIds;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.optimizations.PlanNodeSearcher.searchFrom;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.v2.analysis.RepeatablePlans.findUnrepeatable;
import static java.util.Objects.requireNonNull;

/**
 * Joins two inputs once for each way that their rows can match, instead of comparing each row with all rows of the other input:
 * <pre> {@code
 * - Filter: a = c OR b = d
 *   - CrossJoin
 *     - x
 *     - y
 * }
 * </pre>
 * becomes:
 * <pre> {@code
 * - Union
 *   - InnerJoin: a = c
 *     - x
 *     - y
 *   - InnerJoin: b = d, filter: NOT coalesce(a = c, false)
 *     - x
 *     - y
 * }
 * </pre>
 * The filter leaves out the pairs that an earlier join has, so that each pair is in the output once. An earlier condition
 * that is null did not match, which is why the filter takes it as false.
 * <p>
 * This reads the inputs several times, so it only pays off if there are many more pairs than rows.
 */
final class DisjunctiveJoins
{
    // Each condition adds another copy of the inputs
    private static final int MAX_CONDITIONS = 8;
    // Reading a row and joining it costs as much as comparing about this many pairs
    private static final double MIN_PAIRS_PER_ROW = 100;

    private DisjunctiveJoins() {}

    static PlanNode split(PlanNode plan, PlanSimplifier simplifier, NormalizationContext context)
    {
        PlanNode result = SimplePlanRewriter.rewriteWith(new Rewriter(context), plan);
        if (result == plan) {
            return plan;
        }
        result = PredicatePlacement.placePredicates(result, simplifier, context);
        return ColumnPruner.pruneColumns(result, context);
    }

    private static class Rewriter
            extends SimplePlanRewriter<Void>
    {
        private final NormalizationContext context;
        private final CharVarcharCoercion charVarcharCoercion;

        private Rewriter(NormalizationContext context)
        {
            this.context = requireNonNull(context, "context is null");
            this.charVarcharCoercion = getCharVarcharCoercion(context.session());
        }

        @Override
        public PlanNode visitFilter(FilterNode node, RewriteContext<Void> context)
        {
            PlanNode result = context.defaultRewrite(node);
            // Copies of an input that is split already would have copies of its inputs
            if (result != node || !(node.getSource() instanceof JoinNode join) || !isPlainCrossJoin(join)) {
                return result;
            }
            return split(node, join).orElse(node);
        }

        private static boolean isPlainCrossJoin(JoinNode join)
        {
            return join.getType() == INNER && join.getCriteria().isEmpty() && join.getFilter().isEmpty() && !join.isMaySkipOutputDuplicates();
        }

        private Optional<PlanNode> split(FilterNode filter, JoinNode join)
        {
            // Some pairs would be compared with other conditions than before
            if (!isDeterministic(filter.getPredicate()) || context.mayFail(filter.getPredicate())) {
                return Optional.empty();
            }
            List<Expression> conjuncts = extractConjuncts(filter.getPredicate());
            for (Expression conjunct : conjuncts) {
                List<Expression> conditions = extractConditions(conjunct);
                if (conditions.size() < 2 || conditions.size() > MAX_CONDITIONS || !conditions.stream().allMatch(condition -> hasEquality(condition, join))) {
                    continue;
                }
                if (!hasManyPairs(join, conditions.size()) || findUnrepeatable(join, ImmutableSet.copyOf(join.getOutputSymbols())).isPresent()) {
                    return Optional.empty();
                }
                List<Expression> otherConjuncts = conjuncts.stream()
                        .filter(other -> !other.equals(conjunct))
                        .collect(toImmutableList());
                return Optional.of(joinForEach(conditions, otherConjuncts, join));
            }
            return Optional.empty();
        }

        private List<Expression> extractConditions(Expression conjunct)
        {
            ImmutableList.Builder<Expression> conditions = ImmutableList.builder();
            for (Expression disjunct : extractDisjuncts(conjunct)) {
                if (disjunct instanceof In(Expression value, List<Expression> valueList)) {
                    valueList.forEach(element -> conditions.add(comparison(context.metadata(), charVarcharCoercion, EQUAL, value, element)));
                }
                else {
                    conditions.add(disjunct);
                }
            }
            return conditions.build();
        }

        private static boolean hasEquality(Expression condition, JoinNode join)
        {
            return extractConjuncts(condition).stream()
                    .anyMatch(conjunct -> matchComparison(conjunct) instanceof Comparison comparison &&
                            comparison.operator() == EQUAL &&
                            ((areColumnsOf(comparison.left(), join.getLeft()) && areColumnsOf(comparison.right(), join.getRight())) ||
                                    (areColumnsOf(comparison.left(), join.getRight()) && areColumnsOf(comparison.right(), join.getLeft()))));
        }

        private static boolean areColumnsOf(Expression expression, PlanNode input)
        {
            Set<Symbol> symbols = extractUnique(expression);
            return !symbols.isEmpty() && input.getOutputSymbols().containsAll(symbols);
        }

        /**
         * Whether comparing all pairs costs more than reading the inputs again for each condition. The estimates are not a
         * number if they are unknown.
         */
        private boolean hasManyPairs(JoinNode join, int conditions)
        {
            double leftRows = rowCount(join.getLeft());
            double rightRows = rowCount(join.getRight());
            double inputRows = leftRows + rightRows + searchFrom(join)
                    .where(node -> node.getSources().isEmpty())
                    .findAll().stream()
                    .mapToDouble(this::rowCount)
                    .sum();
            return leftRows * rightRows > inputRows * conditions * MIN_PAIRS_PER_ROW;
        }

        private double rowCount(PlanNode node)
        {
            return context.statsProvider().getStats(node).getOutputRowCount();
        }

        private PlanNode joinForEach(List<Expression> conditions, List<Expression> otherConjuncts, JoinNode join)
        {
            ImmutableList.Builder<PlanNode> branches = ImmutableList.builder();
            ImmutableListMultimap.Builder<Symbol, Symbol> outputs = ImmutableListMultimap.builder();
            List<Expression> earlierMisses = new ArrayList<>();
            for (Expression condition : conditions) {
                Expression predicate = combineConjuncts(ImmutableList.<Expression>builder()
                        .addAll(otherConjuncts)
                        .add(condition)
                        .addAll(earlierMisses)
                        .build());
                NodeAndMappings branch = SymbolUnaliasing.reallocateSymbols(
                        copyWithNewIds(new FilterNode(context.nextId(), join, predicate), context.idAllocator()),
                        join.getOutputSymbols(),
                        context.symbolAllocator());
                branches.add(branch.getNode());
                for (int i = 0; i < join.getOutputSymbols().size(); i++) {
                    outputs.put(join.getOutputSymbols().get(i), branch.getFields().get(i));
                }
                earlierMisses.add(not(context.metadata(), charVarcharCoercion, new Coalesce(condition, FALSE)));
            }
            return new UnionNode(context.nextId(), branches.build(), outputs.build(), join.getOutputSymbols());
        }
    }
}
