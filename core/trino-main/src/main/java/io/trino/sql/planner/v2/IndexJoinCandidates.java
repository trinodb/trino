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
package io.trino.sql.planner.v2;

import com.google.common.base.Suppliers;
import io.trino.sql.ir.Constant;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.optimizations.IndexJoinOptimizer;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.RowNumberNode;
import io.trino.sql.planner.plan.SimplePlanRewriter;
import io.trino.sql.planner.v2.analysis.ExpressionFailure;

import java.util.Set;
import java.util.function.Supplier;

import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.spi.type.BigintType.BIGINT;
import static io.trino.sql.planner.ExpressionExtractor.extractExpressions;
import static io.trino.sql.planner.plan.JoinType.INNER;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static java.util.Objects.requireNonNull;

/**
 * Replaces the nodes of a normalized plan that {@link IndexJoinOptimizer} does not look through, and that the default
 * optimizer does not have in its plan when it looks for indexes. The result only shows which joins could use an index.
 * It does not return the rows of the query.
 */
final class IndexJoinCandidates
        extends SimplePlanRewriter<Void>
{
    private final PlanNodeIdAllocator idAllocator;
    private final Supplier<Set<Symbol>> checkedSymbols;

    private IndexJoinCandidates(PlanNodeIdAllocator idAllocator, Supplier<Set<Symbol>> checkedSymbols)
    {
        this.idAllocator = requireNonNull(idAllocator, "idAllocator is null");
        this.checkedSymbols = requireNonNull(checkedSymbols, "checkedSymbols is null");
    }

    static PlanNode prepare(PlanNode plan, PlanNodeIdAllocator idAllocator)
    {
        // Only a query that numbers rows needs these
        Supplier<Set<Symbol>> checkedSymbols = Suppliers.memoize(() -> extractExpressions(plan).stream()
                .filter(ExpressionFailure::isCheck)
                .map(SymbolsExtractor::extractUnique)
                .flatMap(Set::stream)
                .collect(toImmutableSet()));
        return rewriteWith(new IndexJoinCandidates(idAllocator, checkedSymbols), plan);
    }

    @Override
    public PlanNode visitJoin(JoinNode node, RewriteContext<Void> context)
    {
        JoinNode join = (JoinNode) context.defaultRewrite(node);
        // The default optimizer has other joins here, and turns them into semi and anti joins later
        return switch (join.getType()) {
            case INNER, LEFT, RIGHT, FULL -> join;
            case LEFT_SEMI, RIGHT_SEMI -> withType(join, INNER);
            case LEFT_ANTI, LEFT_MARK -> withType(join, LEFT);
            case RIGHT_ANTI, RIGHT_MARK -> withType(join, RIGHT);
        };
    }

    @Override
    public PlanNode visitRowNumber(RowNumberNode node, RewriteContext<Void> context)
    {
        // The default optimizer checks above the join that a scalar subquery returns a single row. It often cannot plan the
        // other correlated subqueries that number their rows, like one with a limit, so those must not be left to it.
        if (!checkedSymbols.get().contains(node.getRowNumberSymbol())) {
            return context.defaultRewrite(node);
        }
        PlanNode source = context.rewrite(node.getSource());
        return new ProjectNode(
                idAllocator.getNextId(),
                source,
                Assignments.builder()
                        .putIdentities(source.getOutputSymbols())
                        .put(node.getRowNumberSymbol(), new Constant(BIGINT, 1L))
                        .build());
    }

    private static JoinNode withType(JoinNode join, JoinType type)
    {
        return new JoinNode(
                join.getId(),
                type,
                join.getLeft(),
                join.getRight(),
                join.getCriteria(),
                join.getLeftOutputSymbols(),
                join.getRightOutputSymbols(),
                join.isMaySkipOutputDuplicates(),
                join.getFilter(),
                join.getDistributionType(),
                join.isSpillable(),
                join.getDynamicFilters(),
                join.getReorderJoinStatsAndCost());
    }
}
