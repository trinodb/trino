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
package io.trino.sql.planner.v2.cascades.join;

import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.planner.DeterminismEvaluator;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinNode.EquiJoinClause;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.List;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.v2.normalization.ProjectionCleanup.mergeProjections;
import static java.util.Objects.requireNonNull;

/**
 * Moves the projection above an inner join into the inputs of the join, so that it does not separate the join from
 * the joins above it.
 */
final class ProjectionPushDown
{
    private final PlanNodeIdAllocator idAllocator;

    ProjectionPushDown(PlanNodeIdAllocator idAllocator)
    {
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
    }

    /**
     * Returns the join with the projected inputs, or empty if an expression is random or reads both sides of the join.
     */
    Optional<PlanNode> pushThroughJoin(Assignments assignments, PlanNode source)
    {
        if (!(source instanceof JoinNode join) || join.getType() != INNER || !assignments.expressions().stream().allMatch(DeterminismEvaluator::isDeterministic)) {
            return Optional.empty();
        }

        Set<Symbol> leftSymbols = ImmutableSet.copyOf(join.getLeft().getOutputSymbols());
        Set<Symbol> rightSymbols = ImmutableSet.copyOf(join.getRight().getOutputSymbols());
        Assignments.Builder left = Assignments.builder();
        Assignments.Builder right = Assignments.builder();
        for (Entry<Symbol, Expression> assignment : assignments.entrySet()) {
            Set<Symbol> inputs = SymbolsExtractor.extractUnique(assignment.getValue());
            if (leftSymbols.containsAll(inputs)) {
                left.put(assignment);
            }
            else if (rightSymbols.containsAll(inputs)) {
                right.put(assignment);
            }
            else {
                return Optional.empty();
            }
        }
        for (Symbol symbol : joinInputs(join)) {
            if (leftSymbols.contains(symbol)) {
                left.putIdentity(symbol);
            }
            else {
                right.putIdentity(symbol);
            }
        }

        PlanNode projectedLeft = mergeProjections(new ProjectNode(idAllocator.getNextId(), join.getLeft(), left.build()));
        PlanNode projectedRight = mergeProjections(new ProjectNode(idAllocator.getNextId(), join.getRight(), right.build()));
        return Optional.of(new JoinNode(
                join.getId(),
                join.getType(),
                projectedLeft,
                projectedRight,
                join.getCriteria(),
                outputs(projectedLeft, assignments),
                outputs(projectedRight, assignments),
                join.isMaySkipOutputDuplicates(),
                join.getFilter(),
                join.getDistributionType(),
                join.isSpillable(),
                join.getDynamicFilters(),
                join.getReorderJoinStatsAndCost()));
    }

    /**
     * Returns the columns that the join itself reads
     */
    private static Set<Symbol> joinInputs(JoinNode join)
    {
        ImmutableSet.Builder<Symbol> inputs = ImmutableSet.builder();
        for (EquiJoinClause clause : join.getCriteria()) {
            inputs.add(clause.getLeft());
            inputs.add(clause.getRight());
        }
        join.getFilter().map(SymbolsExtractor::extractUnique).ifPresent(inputs::addAll);
        return inputs.build();
    }

    private static List<Symbol> outputs(PlanNode input, Assignments assignments)
    {
        return input.getOutputSymbols().stream()
                .filter(assignments.outputs()::contains)
                .collect(toImmutableList());
    }
}
