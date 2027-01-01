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
package io.trino.sql.planner.v2.finalization;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.EqualityInference;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.plan.AggregationNode;
import io.trino.sql.planner.plan.ExchangeNode;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.IntFunction;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.EqualityInference.extractDistinguishingSymbols;
import static io.trino.sql.planner.plan.ChildReplacer.replaceChildren;

/**
 * Lets a join return only one of the matches of a row if an aggregation above it only looks for distinct rows. The matches
 * have equal keys, but equal values can still be told apart, as a cast tells 0.0 and -0.0 apart. A join returns all matches
 * if an expression above it does that with a key.
 */
final class DuplicateInsensitiveJoins
{
    private DuplicateInsensitiveJoins() {}

    static PlanNode skipDuplicates(PlanNode plan)
    {
        return rewrite(plan, Optional.empty());
    }

    /**
     * @param distinguishingSymbols the symbols whose equal values the plan above can tell apart, or empty if the plan above
     *         returns other rows when this node leaves out duplicates
     */
    private static PlanNode rewrite(PlanNode node, Optional<Set<Symbol>> distinguishingSymbols)
    {
        return switch (node) {
            // Grouping keys are only compared
            case AggregationNode aggregation -> rewriteSources(aggregation, aggregation.getAggregations().isEmpty() ? Optional.of(ImmutableSet.of()) : Optional.empty());
            // An expression that is not deterministic can treat two equal rows differently
            case FilterNode filter -> rewriteSources(filter, distinguishingSymbols
                    .filter(_ -> isDeterministic(filter.getPredicate()))
                    .map(symbols -> Sets.union(symbols, extractDistinguishingSymbols(filter.getPredicate()))));
            case ProjectNode project -> rewriteSources(project, distinguishingSymbols
                    .filter(_ -> project.getAssignments().expressions().stream().allMatch(DeterminismEvaluator::isDeterministic))
                    .map(symbols -> distinguishedInputs(project, symbols)));
            case UnionNode union -> rewriteSources(union, source -> distinguishingSymbols
                    .map(symbols -> inputs(union.getOutputSymbols(), union.sourceOutputLayout(source), symbols)));
            // The other readers of a shared read may need the duplicates
            case ExchangeNode exchange -> rewriteSources(exchange, source -> distinguishingSymbols
                    .filter(_ -> !exchange.isSharedRead())
                    .map(symbols -> inputs(exchange.getOutputSymbols(), exchange.getInputs().get(source), symbols)));
            case JoinNode join when distinguishingSymbols.isPresent() -> rewriteJoin(join, distinguishingSymbols.get());
            default -> rewriteSources(node, Optional.empty());
        };
    }

    private static PlanNode rewriteJoin(JoinNode join, Set<Symbol> distinguishingSymbols)
    {
        // Later steps can swap the sides, or replace a key with another output that is equal to it and has its type
        Set<Type> keyTypes = join.getCriteria().stream()
                .flatMap(clause -> Stream.of(clause.getLeft(), clause.getRight()))
                .map(Symbol::type)
                .collect(toImmutableSet());
        boolean keysOnlyCompared = join.getOutputSymbols().stream()
                .filter(distinguishingSymbols::contains)
                .noneMatch(symbol -> keyTypes.contains(symbol.type()));
        return rewriteSources(
                join.withMaySkipOutputDuplicates(keysOnlyCompared),
                // The join evaluates its filter for each match until one passes, so only the sources need this filter to be deterministic
                Optional.of(distinguishingSymbols)
                        .filter(_ -> join.getFilter().map(DeterminismEvaluator::isDeterministic).orElse(true))
                        .map(symbols -> Sets.union(symbols, join.getFilter().map(EqualityInference::extractDistinguishingSymbols).orElse(ImmutableSet.of()))));
    }

    private static Set<Symbol> distinguishedInputs(ProjectNode project, Set<Symbol> distinguishingSymbols)
    {
        ImmutableSet.Builder<Symbol> inputs = ImmutableSet.builder();
        project.getAssignments().forEach((output, expression) -> {
            // A column that is only passed on is read the way the plan above reads it
            if (!(expression instanceof Reference) || distinguishingSymbols.contains(output)) {
                inputs.addAll(extractDistinguishingSymbols(expression));
            }
        });
        return inputs.build();
    }

    private static Set<Symbol> inputs(List<Symbol> outputs, List<Symbol> sourceSymbols, Set<Symbol> symbols)
    {
        return IntStream.range(0, outputs.size())
                .filter(column -> symbols.contains(outputs.get(column)))
                .mapToObj(sourceSymbols::get)
                .collect(toImmutableSet());
    }

    private static PlanNode rewriteSources(PlanNode node, Optional<Set<Symbol>> distinguishingSymbols)
    {
        return rewriteSources(node, _ -> distinguishingSymbols);
    }

    private static PlanNode rewriteSources(PlanNode node, IntFunction<Optional<Set<Symbol>>> distinguishingSymbols)
    {
        return replaceChildren(node, IntStream.range(0, node.getSources().size())
                .mapToObj(source -> rewrite(node.getSources().get(source), distinguishingSymbols.apply(source)))
                .collect(toImmutableList()));
    }
}
