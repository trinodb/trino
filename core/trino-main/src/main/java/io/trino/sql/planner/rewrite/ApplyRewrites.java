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

import com.google.common.collect.ImmutableMap;
import io.trino.spi.type.RowType;
import io.trino.spi.type.Type;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.FieldReference;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.optimizations.Cardinality;
import io.trino.sql.planner.plan.ApplyNode;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.Assignments.Assignment;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;

import java.util.Map.Entry;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;

import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static java.util.Objects.requireNonNull;

/**
 * Simplifies the assignments of subqueries.
 */
public final class ApplyRewrites
{
    private ApplyRewrites() {}

    /**
     * Given:
     *
     * <pre>
     * - Apply [X.*, e = EXISTS (true)]
     *   - X
     *   - S with cardinality >= 1
     * </pre>
     * <p>
     * Produces:
     *
     * <pre>
     * - Project [X.*, e = true]
     *   - X
     * </pre>
     * <p>
     * Given:
     *
     * <pre>
     * - Apply [X.*, e = EXISTS (true)]
     *   - X
     *   - S with cardinality = 0
     * </pre>
     * <p>
     * Produces:
     *
     * <pre>
     * - Project [X.*, e = false]
     *   - X
     * </pre>
     *
     * @param cardinality returns the number of rows that the subquery can have
     */
    public static Optional<PlanNode> evaluateExists(ApplyNode node, Function<PlanNode, Cardinality> cardinality, PlanNodeIdAllocator idAllocator)
    {
        if (!node.getSubqueryAssignments().values().stream().allMatch(ApplyNode.Exists.class::isInstance)) {
            return Optional.empty();
        }

        Assignments.Builder assignments = Assignments.builder();
        assignments.putIdentities(node.getInput().getOutputSymbols());

        Cardinality subqueryCardinality = cardinality.apply(node.getSubquery());
        Expression result;
        if (subqueryCardinality.isEmpty()) {
            result = FALSE;
        }
        else if (subqueryCardinality.isAtLeastScalar()) {
            result = TRUE;
        }
        else {
            return Optional.empty();
        }

        for (Symbol output : node.getSubqueryAssignments().keySet()) {
            assignments.put(output, result);
        }

        return Optional.of(new ProjectNode(
                idAllocator.getNextId(),
                node.getInput(),
                assignments.build()));
    }

    /**
     * Given x::row(t) and y::row(t), converts assignments of the form
     *
     * <p>{@code x IN (y...) => x[1] IN (y[1]...)}
     *
     * <p>and</p>
     *
     * <p>{@code x <comparison> <quantifier> (y...) => x[1] <comparison> <quantifier> (y[1]...)}
     *
     * <p>In particular, it transforms a plan with the following shape:</p>
     *
     * <pre>{@code
     * - Apply x IN y
     *   - S [x :: row(T)]
     *   - Q [y :: row(T)]
     * }</pre>
     * <p>
     * into
     *
     * <pre>{@code
     * - Project (to preserve the outputs of Apply)
     *   - Apply x' IN y'
     *     - Project [x' :: T]
     *         x' = x[1]
     *       - S [x :: row(T)]
     *     - Project [y' :: T]
     *         y' = y[1]
     *       - Q [y :: row(T)]
     * }</pre>
     *
     * @param pruneSubqueryColumns whether to drop the columns of the subquery that the assignments do not use,
     *         such as the rows that are unwrapped
     */
    public static Optional<PlanNode> unwrapSingleColumnRow(ApplyNode node, boolean pruneSubqueryColumns, SymbolAllocator symbolAllocator, PlanNodeIdAllocator idAllocator)
    {
        Assignments.Builder inputAssignments = Assignments.builder()
                .putIdentities(node.getInput().getOutputSymbols());

        Assignments.Builder nestedPlanAssignments = Assignments.builder();
        if (!pruneSubqueryColumns) {
            nestedPlanAssignments.putIdentities(node.getSubquery().getOutputSymbols());
        }

        boolean applied = false;
        ImmutableMap.Builder<Symbol, ApplyNode.SetExpression> applyAssignments = ImmutableMap.builder();
        for (Entry<Symbol, ApplyNode.SetExpression> assignment : node.getSubqueryAssignments().entrySet()) {
            Symbol output = assignment.getKey();
            ApplyNode.SetExpression expression = assignment.getValue();

            Optional<Unwrapping> unwrapped = Optional.empty();
            if (expression instanceof ApplyNode.In predicate) {
                unwrapped = unwrapSingleColumnRow(
                        symbolAllocator,
                        predicate.value().toSymbolReference(),
                        predicate.reference().toSymbolReference(),
                        ApplyNode.In::new);
            }
            else if (expression instanceof ApplyNode.QuantifiedComparison comparison) {
                unwrapped = unwrapSingleColumnRow(
                        symbolAllocator,
                        comparison.value().toSymbolReference(),
                        comparison.reference().toSymbolReference(),
                        (value, list) -> new ApplyNode.QuantifiedComparison(comparison.operator(), comparison.quantifier(), value, list));
            }

            if (unwrapped.isPresent()) {
                applied = true;

                Unwrapping unwrapping = unwrapped.get();
                inputAssignments.add(unwrapping.inputAssignment());
                nestedPlanAssignments.add(unwrapping.nestedPlanAssignment());
                applyAssignments.put(output, unwrapping.expression());
            }
            else {
                applyAssignments.put(assignment);
                if (pruneSubqueryColumns) {
                    switch (expression) {
                        case ApplyNode.In predicate -> nestedPlanAssignments.putIdentity(predicate.reference());
                        case ApplyNode.QuantifiedComparison comparison -> nestedPlanAssignments.putIdentity(comparison.reference());
                        case ApplyNode.Exists _ -> {}
                    }
                }
            }
        }

        if (!applied) {
            return Optional.empty();
        }

        return Optional.of(
                new ProjectNode(
                        idAllocator.getNextId(),
                        new ApplyNode(
                                node.getId(),
                                new ProjectNode(idAllocator.getNextId(), node.getInput(), inputAssignments.build()),
                                new ProjectNode(idAllocator.getNextId(), node.getSubquery(), nestedPlanAssignments.build()),
                                applyAssignments.buildOrThrow(),
                                node.getCorrelation(),
                                node.getOriginSubquery()),
                        Assignments.identity(node.getOutputSymbols())));
    }

    private static Optional<Unwrapping> unwrapSingleColumnRow(SymbolAllocator symbolAllocator, Expression value, Expression list, BiFunction<Symbol, Symbol, ApplyNode.SetExpression> function)
    {
        Type type = value.type();
        if (type instanceof RowType rowType) {
            if (rowType.getFields().size() == 1) {
                Type elementType = rowType.getFields().getFirst().getType();

                Symbol valueSymbol = symbolAllocator.newSymbol("input", elementType);
                Symbol listSymbol = symbolAllocator.newSymbol("subquery", elementType);

                Assignment inputAssignment = new Assignment(valueSymbol, new FieldReference(value, 0));
                Assignment nestedPlanAssignment = new Assignment(listSymbol, new FieldReference(list, 0));
                ApplyNode.SetExpression comparison = function.apply(valueSymbol, listSymbol);

                return Optional.of(new Unwrapping(comparison, inputAssignment, nestedPlanAssignment));
            }
        }

        return Optional.empty();
    }

    private record Unwrapping(ApplyNode.SetExpression expression, Assignment inputAssignment, Assignment nestedPlanAssignment)
    {
        private Unwrapping
        {
            requireNonNull(expression, "expression is null");
            requireNonNull(inputAssignment, "inputAssignment is null");
            requireNonNull(nestedPlanAssignment, "nestedPlanAssignment is null");
        }
    }
}
