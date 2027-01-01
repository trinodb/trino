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

import com.google.common.collect.ImmutableSet;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.Row;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.optimizations.Cardinality;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.JoinNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.rewrite.PlanNodeRewrites.restrictOutputs;

/**
 * Removes joins with an input of at most one constant row, or of no rows.
 */
public final class JoinSimplifications
{
    private JoinSimplifications() {}

    /**
     * Transforms plans with joins, where:
     * - one of the sources is scalar and produces no output symbols.
     * In case of LEFT or RIGHT join, it has to be the inner source.
     * In case of FULL or INNER join, it can be either source.
     * - the other join source is at least scalar (not known to be empty).
     * <p>
     * The join is replaced with the other source and an optional
     * pruning projection.
     * A FULL join of two scalar sources with no output symbols and a constant
     * filter is replaced with one row for TRUE, or two rows for FALSE or NULL.
     * <p>
     * Note: Plans where either join source is empty are transformed
     * by {@link #removeJoin} and {@link #replaceWithProject}.
     */
    public static Optional<PlanNode> replaceWithSource(JoinNode node, Function<PlanNode, Cardinality> cardinality, PlanNodeIdAllocator idAllocator)
    {
        Cardinality leftCardinality = cardinality.apply(node.getLeft());
        if (leftCardinality.isEmpty()) {
            return Optional.empty();
        }
        Cardinality rightCardinality = cardinality.apply(node.getRight());
        if (rightCardinality.isEmpty()) {
            return Optional.empty();
        }

        boolean leftSourceScalarWithNoOutputs = node.getLeft().getOutputSymbols().isEmpty() && leftCardinality.isScalar();
        boolean rightSourceScalarWithNoOutputs = node.getRight().getOutputSymbols().isEmpty() && rightCardinality.isScalar();

        return switch (node.getType()) {
            case INNER -> {
                PlanNode source;
                List<Symbol> sourceOutputs;
                if (leftSourceScalarWithNoOutputs) {
                    source = node.getRight();
                    sourceOutputs = node.getRightOutputSymbols();
                }
                else if (rightSourceScalarWithNoOutputs) {
                    source = node.getLeft();
                    sourceOutputs = node.getLeftOutputSymbols();
                }
                else {
                    yield Optional.empty();
                }
                if (node.getFilter().isPresent()) {
                    source = new FilterNode(idAllocator.getNextId(), source, node.getFilter().get());
                }
                yield Optional.of(restrictOutputs(idAllocator, source, ImmutableSet.copyOf(sourceOutputs)).orElse(source));
            }
            case LEFT -> rightSourceScalarWithNoOutputs ?
                    Optional.of(restrictOutputs(idAllocator, node.getLeft(), ImmutableSet.copyOf(node.getLeftOutputSymbols()))
                                .orElse(node.getLeft())) :
                    Optional.empty();
            case RIGHT -> leftSourceScalarWithNoOutputs ?
                    Optional.of(restrictOutputs(idAllocator, node.getRight(), ImmutableSet.copyOf(node.getRightOutputSymbols()))
                                .orElse(node.getRight())) :
                    Optional.empty();
            case FULL -> {
                if (node.getFilter().isPresent() && leftSourceScalarWithNoOutputs && rightSourceScalarWithNoOutputs && node.getFilter().get() instanceof Constant filter) {
                    yield Optional.of(new ValuesNode(node.getId(), filter.equals(TRUE) ? 1 : 2));
                }
                if (node.getFilter().isPresent()) {
                    // A filter can leave the scalar source unmatched, adding a null row to the result.
                    yield Optional.empty();
                }
                if (leftSourceScalarWithNoOutputs && rightCardinality.isAtLeastScalar()) {
                    yield Optional.of(restrictOutputs(idAllocator, node.getRight(), ImmutableSet.copyOf(node.getRightOutputSymbols()))
                            .orElse(node.getRight()));
                }
                if (rightSourceScalarWithNoOutputs && leftCardinality.isAtLeastScalar()) {
                    yield Optional.of(restrictOutputs(idAllocator, node.getLeft(), ImmutableSet.copyOf(node.getLeftOutputSymbols()))
                            .orElse(node.getLeft()));
                }
                yield Optional.empty();
            }
            // These joins always have a criterion, so both sources have outputs
            case LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> Optional.empty();
        };
    }

    public static Optional<PlanNode> removeJoin(JoinNode node, Function<PlanNode, Cardinality> cardinality, PlanNodeIdAllocator idAllocator)
    {
        if (canRemoveJoin(node, cardinality)) {
            return Optional.of(new ValuesNode(idAllocator.getNextId(), node.getOutputSymbols()));
        }

        return Optional.empty();
    }

    private static boolean canRemoveJoin(JoinNode joinNode, Function<PlanNode, Cardinality> cardinality)
    {
        PlanNode left = joinNode.getLeft();
        PlanNode right = joinNode.getRight();
        return switch (joinNode.getType()) {
            case INNER -> cardinality.apply(left).isEmpty() || cardinality.apply(right).isEmpty();
            case LEFT, LEFT_MARK -> cardinality.apply(left).isEmpty();
            case RIGHT, RIGHT_MARK -> cardinality.apply(right).isEmpty();
            case FULL -> cardinality.apply(left).isEmpty() && cardinality.apply(right).isEmpty();
            case LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI -> false;
        };
    }

    /**
     * This is complementary to {@link #removeJoin}.
     * It transforms plans with outer join where outer source of the join is not empty,
     * and the other source is empty. Outer join is replaced with the outer source and
     * a project which appends nulls as the empty source's outputs.
     */
    public static Optional<PlanNode> replaceWithProject(JoinNode node, Function<PlanNode, Cardinality> cardinality, PlanNodeIdAllocator idAllocator)
    {
        PlanNode left = node.getLeft();
        PlanNode right = node.getRight();

        return switch (node.getType()) {
            case INNER, LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI -> Optional.empty();
            case LEFT, LEFT_MARK -> !cardinality.apply(left).isEmpty() && cardinality.apply(right).isEmpty() ?
                    Optional.of(appendNulls(
                            left,
                            node.getLeftOutputSymbols(),
                            node.getRightOutputSymbols(),
                            idAllocator)) :
                    Optional.empty();
            case RIGHT, RIGHT_MARK -> cardinality.apply(left).isEmpty() && !cardinality.apply(right).isEmpty() ?
                    Optional.of(appendNulls(
                            right,
                            node.getRightOutputSymbols(),
                            node.getLeftOutputSymbols(),
                            idAllocator)) :
                    Optional.empty();
            case FULL -> {
                if (cardinality.apply(left).isEmpty() && !cardinality.apply(right).isEmpty()) {
                    yield Optional.of(appendNulls(
                            right,
                            node.getRightOutputSymbols(),
                            node.getLeftOutputSymbols(),
                            idAllocator));
                }
                if (!cardinality.apply(left).isEmpty() && cardinality.apply(right).isEmpty()) {
                    yield Optional.of(appendNulls(
                            left,
                            node.getLeftOutputSymbols(),
                            node.getRightOutputSymbols(),
                            idAllocator));
                }
                yield Optional.empty();
            }
        };
    }

    private static ProjectNode appendNulls(PlanNode source, List<Symbol> sourceOutputs, List<Symbol> nullSymbols, PlanNodeIdAllocator idAllocator)
    {
        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(sourceOutputs);
        nullSymbols
                .forEach(symbol -> assignments.put(symbol, new Constant(symbol.type(), null)));

        return new ProjectNode(idAllocator.getNextId(), source, assignments.build());
    }

    /**
     * Transforms plans with join where one of the sources is
     * a single-row ValuesNode, and the join condition is `on true`.
     * The JoinNode is replaced with the other join source and a projection
     * which appends constant values from the ValuesNode.
     * This is similar to {@link #replaceWithSource}.
     * <p>
     * Note 1: When transforming an outer join (LEFT, RIGHT or FULL), and an
     * outer source is a single row ValuesNode, it is checked that the other
     * source is not empty. If it is possibly empty, the transformation cannot
     * be done, because the result of the transformation would be possibly
     * empty, while the single constant row should be preserved on output.
     * <p>
     * Note 2: The transformation is not valid when the ValuesNode contains
     * a non-deterministic expression. According to the semantics of the
     * original plan, such expression should be evaluated once, and the value
     * should be appended to each row of the other join source. Inlining the
     * expression would result in evaluating it for each row to a potentially
     * different value.
     * <p>
     * Note 3: The transformation is valid when the ValuesNode contains
     * expressions using correlation symbols. They are constant from the
     * perspective of the transformed plan.
     * <p>
     * Transforms:
     * <pre>{@code
     * - join (on true), layout: (a, b, c)
     *    - source (a)
     *    - values
     *      b <- expr1
     *      c <- expr2
     * }</pre>
     * into:
     * <pre>{@code
     * - project (a <- a, b <- expr1, c <- expr2)
     *     - source (a)
     * }</pre>
     */
    public static Optional<PlanNode> replaceConstantWithProject(
            JoinNode node,
            Function<PlanNode, Cardinality> cardinality,
            UnaryOperator<PlanNode> resolver,
            PlanNodeIdAllocator idAllocator)
    {
        if (!isUnconditional(node)) {
            return Optional.empty();
        }

        Cardinality leftCardinality = cardinality.apply(node.getLeft());
        if (leftCardinality.isEmpty()) {
            return Optional.empty();
        }
        Cardinality rightCardinality = cardinality.apply(node.getRight());
        if (rightCardinality.isEmpty()) {
            return Optional.empty();
        }

        PlanNode left = resolver.apply(node.getLeft());
        PlanNode right = resolver.apply(node.getRight());
        boolean canInlineLeftSource = canInlineJoinSource(left);
        boolean canInlineRightSource = canInlineJoinSource(right);

        return switch (node.getType()) {
            case INNER -> {
                if (canInlineLeftSource) {
                    yield Optional.of(appendProjection(right, node.getRightOutputSymbols(), left, node.getLeftOutputSymbols(), idAllocator));
                }
                if (canInlineRightSource) {
                    yield Optional.of(appendProjection(left, node.getLeftOutputSymbols(), right, node.getRightOutputSymbols(), idAllocator));
                }
                yield Optional.empty();
            }
            case LEFT -> {
                if (canInlineLeftSource && rightCardinality.isAtLeastScalar()) {
                    yield Optional.of(appendProjection(right, node.getRightOutputSymbols(), left, node.getLeftOutputSymbols(), idAllocator));
                }
                if (canInlineRightSource) {
                    yield Optional.of(appendProjection(left, node.getLeftOutputSymbols(), right, node.getRightOutputSymbols(), idAllocator));
                }
                yield Optional.empty();
            }
            case RIGHT -> {
                if (canInlineLeftSource) {
                    yield Optional.of(appendProjection(right, node.getRightOutputSymbols(), left, node.getLeftOutputSymbols(), idAllocator));
                }
                if (canInlineRightSource && leftCardinality.isAtLeastScalar()) {
                    yield Optional.of(appendProjection(left, node.getLeftOutputSymbols(), right, node.getRightOutputSymbols(), idAllocator));
                }
                yield Optional.empty();
            }
            case FULL -> {
                if (canInlineLeftSource && rightCardinality.isAtLeastScalar()) {
                    yield Optional.of(appendProjection(right, node.getRightOutputSymbols(), left, node.getLeftOutputSymbols(), idAllocator));
                }
                if (canInlineRightSource && leftCardinality.isAtLeastScalar()) {
                    yield Optional.of(appendProjection(left, node.getLeftOutputSymbols(), right, node.getRightOutputSymbols(), idAllocator));
                }
                yield Optional.empty();
            }
            // These joins always have a criterion, so they are never unconditional
            case LEFT_SEMI, LEFT_ANTI, RIGHT_SEMI, RIGHT_ANTI, LEFT_MARK, RIGHT_MARK -> Optional.empty();
        };
    }

    public static boolean isUnconditional(JoinNode joinNode)
    {
        return joinNode.getCriteria().isEmpty() &&
                (joinNode.getFilter().isEmpty() || joinNode.getFilter().get().equals(TRUE));
    }

    private static boolean canInlineJoinSource(PlanNode source)
    {
        // the case of a source producing no outputs is handled by replaceWithSource
        return isSingleConstantRow(source) && !source.getOutputSymbols().isEmpty();
    }

    private static boolean isSingleConstantRow(PlanNode node)
    {
        if (!(node instanceof ValuesNode values)) {
            return false;
        }

        if (values.getRowCount() != 1) {
            return false;
        }

        if (values.getRows().isEmpty()) {
            return true;
        }

        Expression row = getOnlyElement(values.getRows().get());

        if (!isDeterministic(row)) {
            return false;
        }

        return row instanceof Row;
    }

    private static ProjectNode appendProjection(PlanNode source, List<Symbol> sourceOutputs, PlanNode constantSource, List<Symbol> constantOutputs, PlanNodeIdAllocator idAllocator)
    {
        ValuesNode values = (ValuesNode) constantSource;
        Row row = (Row) getOnlyElement(values.getRows().get());

        Map<Symbol, Expression> mapping = new HashMap<>();
        for (int i = 0; i < values.getOutputSymbols().size(); i++) {
            mapping.put(values.getOutputSymbols().get(i), row.items().get(i));
        }

        Assignments.Builder assignments = Assignments.builder()
                .putIdentities(sourceOutputs);

        constantOutputs.forEach(symbol -> assignments.put(symbol, mapping.get(symbol)));

        return new ProjectNode(idAllocator.getNextId(), source, assignments.build());
    }
}
