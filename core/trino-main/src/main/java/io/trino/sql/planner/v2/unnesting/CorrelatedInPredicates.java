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
package io.trino.sql.planner.v2.unnesting;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.CorrelatedJoinNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static com.google.common.collect.Sets.difference;
import static io.trino.sql.ir.ComparisonOperator.EQUAL;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.v2.analysis.Correlations.findCorrelation;
import static java.util.Objects.requireNonNull;

/**
 * Turns {@code x IN (SELECT y FROM ...)} into {@code EXISTS (SELECT 1 FROM ... WHERE y = x)} if the subquery is correlated
 * and the query only keeps the rows that the predicate is true for. The comparison then becomes one more key of the join
 * with the subquery. Otherwise, every row of the subquery with the other keys has to be compared, because a null among
 * them makes the predicate null instead of false.
 */
final class CorrelatedInPredicates
{
    private final UnnestingContext context;

    private CorrelatedInPredicates(UnnestingContext context)
    {
        this.context = requireNonNull(context, "context is null");
    }

    static PlanNode replaceByExists(PlanNode plan, UnnestingContext context)
    {
        return new CorrelatedInPredicates(context).rewrite(plan, ImmutableSet.of(), ImmutableSet.of());
    }

    /**
     * @param requiredMatches columns that are true in all rows that the nodes above keep, and that the nodes above do not
     *         read in any other way. A row that is dropped later can still make an expression above fail, so it must not
     *         have false instead of null if an expression can tell.
     * @param outerColumns the columns of all queries around the node
     */
    private PlanNode rewrite(PlanNode node, Set<Symbol> requiredMatches, Set<Symbol> outerColumns)
    {
        return switch (node) {
            case FilterNode filter -> replaceChildren(filter, ImmutableList.of(rewrite(filter.getSource(), withConjuncts(requiredMatches, filter.getPredicate()), outerColumns)));
            case ProjectNode project -> replaceChildren(project, ImmutableList.of(rewrite(project.getSource(), throughProject(requiredMatches, project), outerColumns)));
            case JoinNode join when join.getType() == INNER -> {
                Set<Symbol> criteria = join.getCriteria().stream()
                        .flatMap(clause -> Stream.of(clause.getLeft(), clause.getRight()))
                        .collect(toImmutableSet());
                Set<Symbol> matches = without(requiredMatches, criteria);
                Set<Symbol> inputMatches = join.getFilter()
                        .map(filter -> withConjuncts(matches, filter))
                        .orElse(matches);
                yield replaceChildren(join, ImmutableList.of(rewrite(join.getLeft(), inputMatches, outerColumns), rewrite(join.getRight(), inputMatches, outerColumns)));
            }
            case CorrelatedJoinNode join when join.getType() == INNER || join.getType() == LEFT -> replaceChildren(join, ImmutableList.of(
                    rewrite(join.getInput(), without(without(requiredMatches, findCorrelation(join.getSubquery(), requiredMatches)), extractUnique(join.getFilter())), outerColumns),
                    rewrite(join.getSubquery(), ImmutableSet.of(), withColumns(outerColumns, join.getInput()))));
            case ApplyNode apply -> {
                Set<Symbol> comparedValues = apply.getSubqueryAssignments().values().stream()
                        .flatMap(expression -> expression.inputs().stream())
                        .collect(toImmutableSet());
                Set<Symbol> subqueryOuterColumns = withColumns(outerColumns, apply.getInput());
                ApplyNode rewritten = (ApplyNode) replaceChildren(apply, ImmutableList.of(
                        rewrite(apply.getInput(), without(without(requiredMatches, findCorrelation(apply.getSubquery(), requiredMatches)), comparedValues), outerColumns),
                        rewrite(apply.getSubquery(), ImmutableSet.of(), subqueryOuterColumns)));
                yield replaceByExists(rewritten, requiredMatches, subqueryOuterColumns);
            }
            default -> replaceChildren(node, node.getSources().stream()
                    .map(source -> rewrite(source, ImmutableSet.of(), outerColumns))
                    .collect(toImmutableList()));
        };
    }

    private static Set<Symbol> withConjuncts(Set<Symbol> requiredMatches, Expression predicate)
    {
        ImmutableSet.Builder<Symbol> matches = ImmutableSet.<Symbol>builder().addAll(requiredMatches);
        ImmutableSet.Builder<Symbol> read = ImmutableSet.builder();
        for (Expression conjunct : extractConjuncts(predicate)) {
            if (conjunct instanceof Reference reference) {
                matches.add(Symbol.from(reference));
            }
            else {
                read.addAll(extractUnique(conjunct));
            }
        }
        return without(matches.build(), read.build());
    }

    private static Set<Symbol> throughProject(Set<Symbol> requiredMatches, ProjectNode project)
    {
        ImmutableSet.Builder<Symbol> matches = ImmutableSet.builder();
        ImmutableSet.Builder<Symbol> read = ImmutableSet.builder();
        project.getAssignments().forEach((output, expression) -> {
            if (expression instanceof Reference reference && requiredMatches.contains(output)) {
                matches.add(Symbol.from(reference));
            }
            else {
                read.addAll(extractUnique(expression));
            }
        });
        return without(matches.build(), read.build());
    }

    private static Set<Symbol> withColumns(Set<Symbol> outerColumns, PlanNode input)
    {
        return ImmutableSet.<Symbol>builder()
                .addAll(outerColumns)
                .addAll(input.getOutputSymbols())
                .build();
    }

    private static Set<Symbol> without(Set<Symbol> matches, Collection<Symbol> read)
    {
        return difference(matches, ImmutableSet.copyOf(read)).immutableCopy();
    }

    private ApplyNode replaceByExists(ApplyNode apply, Set<Symbol> requiredMatches, Set<Symbol> outerColumns)
    {
        // Without a correlation, a semi join already has the values as its keys
        if (apply.getSubqueryAssignments().size() != 1 || findCorrelation(apply.getSubquery(), outerColumns).isEmpty()) {
            return apply;
        }
        Map.Entry<Symbol, ApplyNode.SetExpression> assignment = getOnlyElement(apply.getSubqueryAssignments().entrySet());
        if (!requiredMatches.contains(assignment.getKey()) || !(assignment.getValue() instanceof ApplyNode.In(Symbol value, Symbol reference))) {
            return apply;
        }
        return new ApplyNode(
                apply.getId(),
                apply.getInput(),
                context.filter(apply.getSubquery(), context.comparison(EQUAL, reference.toSymbolReference(), value.toSymbolReference())),
                ImmutableMap.of(assignment.getKey(), new ApplyNode.Exists()),
                ImmutableSet.<Symbol>builder().addAll(apply.getCorrelation()).add(value).build().asList(),
                apply.getOriginSubquery());
    }
}
