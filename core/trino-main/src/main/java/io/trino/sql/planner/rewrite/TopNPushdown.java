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
package io.trino.sql.planner.rewrite;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Reference;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.SymbolMapper;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.JoinType;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.TopNNode;
import io.trino.sql.planner.plan.UnionNode;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiPredicate;

import static com.google.common.collect.Iterables.getLast;
import static com.google.common.collect.Sets.intersection;
import static io.trino.sql.planner.plan.JoinType.LEFT;
import static io.trino.sql.planner.plan.JoinType.RIGHT;
import static io.trino.sql.planner.rewrite.Dereferences.exclusiveDereferences;
import static io.trino.sql.planner.rewrite.Dereferences.extractRowSubscripts;

/**
 * Moves a TopN closer to the rows that it reads.
 */
public final class TopNPushdown
{
    private TopNPushdown() {}

    /**
     * Transforms:
     * <pre>
     * - TopN
     *    - Project (non-identity)
     *       - Source
     * </pre>
     * Into:
     * <pre>
     * - Project
     *    - TopN
     *       - Source
     * </pre>
     *
     * @param projectNode the source of the TopN
     */
    public static Optional<PlanNode> pushThroughProject(TopNNode parent, ProjectNode projectNode, PlanNodeIdAllocator idAllocator)
    {
        // do not push topN through identity projection which could be there for column pruning purposes
        if (projectNode.isIdentity()) {
            return Optional.empty();
        }

        // Do not push down if the projection is made up of symbol references and exclusive dereferences, which are
        // cheaper to carry through the TopN than the rows that they come from. Pushing it down would also undo the
        // pushdown of dereferences through the TopN. The TopN is still pushed in the case of overlapping dereferences,
        // since that enables the pushdown of the optimal dereferences.
        Set<Expression> projections = ImmutableSet.copyOf(projectNode.getAssignments().expressions());
        if (!extractRowSubscripts(projections, false).isEmpty()
                && exclusiveDereferences(projections)) {
            return Optional.empty();
        }

        Optional<SymbolMapper> symbolMapper = symbolMapper(parent.getOrderingScheme().orderBy(), projectNode.getAssignments());
        if (symbolMapper.isEmpty()) {
            return Optional.empty();
        }

        TopNNode mappedTopN = symbolMapper.get().map(parent, projectNode.getSource(), idAllocator.getNextId());
        return Optional.of(projectNode.replaceChildren(ImmutableList.of(mappedTopN)));
    }

    private static Optional<SymbolMapper> symbolMapper(List<Symbol> symbols, Assignments assignments)
    {
        SymbolMapper.Builder mapper = SymbolMapper.builder();
        for (Symbol symbol : symbols) {
            Expression expression = assignments.get(symbol);
            if (!(expression instanceof Reference reference)) {
                return Optional.empty();
            }
            mapper.put(symbol, Symbol.from(reference));
        }
        return Optional.of(mapper.build());
    }

    /**
     * Transforms:
     * <pre>
     * - TopN (partial)
     *    - Join (left, right)
     *       - left source
     *       - right source
     * </pre>
     * Into:
     * <pre>
     * - Join
     *    - TopN (present if Join is left, not already limited, and orderBy symbols come from left source)
     *       - left source
     *    - TopN (present if Join is right, not already limited, and orderBy symbols come from right source)
     *       - right source
     * </pre>
     * <p>
     * This does not return the same rows. It works only because it is a PARTIAL TopN, so there is a FINAL TopN above it.
     *
     * @param joinNode the source of the TopN
     * @param isAlreadyLimited returns whether a source of the join already returns at most the given number of rows, so that
     *         another partial TopN above it would have no effect
     */
    public static Optional<PlanNode> pushThroughOuterJoin(TopNNode parent, JoinNode joinNode, BiPredicate<PlanNode, Long> isAlreadyLimited)
    {
        List<Symbol> orderBySymbols = parent.getOrderingScheme().orderBy();

        PlanNode left = joinNode.getLeft();
        PlanNode right = joinNode.getRight();
        JoinType type = joinNode.getType();

        if ((type == LEFT)
                && ImmutableSet.copyOf(left.getOutputSymbols()).containsAll(orderBySymbols)
                && !isAlreadyLimited.test(left, parent.getCount())) {
            return Optional.of(
                    joinNode.replaceChildren(ImmutableList.of(
                            parent.replaceChildren(ImmutableList.of(left)),
                            right)));
        }

        if ((type == RIGHT)
                && ImmutableSet.copyOf(right.getOutputSymbols()).containsAll(orderBySymbols)
                && !isAlreadyLimited.test(right, parent.getCount())) {
            return Optional.of(
                    joinNode.replaceChildren(ImmutableList.of(
                            left,
                            parent.replaceChildren(ImmutableList.of(right)))));
        }

        return Optional.empty();
    }

    /**
     * Limits every source of a union. This does not return the same rows, so the TopN must be PARTIAL.
     *
     * @param unionNode the source of the TopN
     */
    public static PlanNode pushThroughUnion(TopNNode topNNode, UnionNode unionNode, PlanNodeIdAllocator idAllocator)
    {
        ImmutableList.Builder<PlanNode> sources = ImmutableList.builder();

        for (PlanNode source : unionNode.getSources()) {
            SymbolMapper.Builder symbolMapper = SymbolMapper.builder();
            Set<Symbol> sourceOutputSymbols = ImmutableSet.copyOf(source.getOutputSymbols());

            for (Symbol unionOutput : unionNode.getOutputSymbols()) {
                Set<Symbol> inputSymbols = ImmutableSet.copyOf(unionNode.getSymbolMapping().get(unionOutput));
                Symbol unionInput = getLast(intersection(inputSymbols, sourceOutputSymbols));
                symbolMapper.put(unionOutput, unionInput);
            }
            sources.add(symbolMapper.build().map(topNNode, source, idAllocator.getNextId()));
        }

        return new UnionNode(
                unionNode.getId(),
                sources.build(),
                unionNode.getSymbolMapping(),
                unionNode.getOutputSymbols());
    }
}
