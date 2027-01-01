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
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.spi.block.SqlRow;
import io.trino.spi.type.RowType;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.Row;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.PlanNodeIdAllocator;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.plan.Assignments;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.sql.planner.plan.PlanNode;
import io.trino.sql.planner.plan.ProjectNode;
import io.trino.sql.planner.plan.ValuesNode;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.SystemSessionProperties.getPushFilterIntoValuesMaxRowCount;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.NULL_BOOLEAN;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.SymbolsExtractor.extractUnique;
import static io.trino.sql.planner.rewrite.PlanNodeRewrites.fieldConstants;
import static java.util.function.Function.identity;
import static java.util.stream.Collectors.counting;
import static java.util.stream.Collectors.partitioningBy;

/**
 * Evaluates filters over constant rows and simplifies filters over projections.
 */
public final class FilterRewrites
{
    private FilterRewrites() {}

    /**
     * Removes the rows of the values that the filter does not keep, and the filter when the predicate can be evaluated for all rows.
     *
     * @param valuesNode the source of the filter
     */
    public static Optional<PlanNode> pushIntoValues(FilterNode node, ValuesNode valuesNode, PlannerContext plannerContext, Session session, SymbolAllocator symbolAllocator)
    {
        if (!isSupportedValues(valuesNode)) {
            return Optional.empty();
        }

        if (valuesNode.getRows().orElseThrow().size() > getPushFilterIntoValuesMaxRowCount(session)) {
            return Optional.empty();
        }

        Expression predicate = node.getPredicate();
        if (!isDeterministic(predicate)) {
            return Optional.empty();
        }

        if (valuesNode.getRows().orElseThrow().isEmpty()) {
            // empty values node, filter is redundant
            return Optional.of(valuesNode);
        }

        if (valuesNode.getRows().orElseThrow().stream()
                .anyMatch(row -> !isDeterministic(row))) {
            return Optional.empty();
        }

        Set<Symbol> valuesExpressionsSymbols = valuesNode.getRows().orElseThrow().stream()
                .map(SymbolsExtractor::extractUnique)
                .flatMap(Set::stream)
                .collect(toImmutableSet());
        if (!valuesExpressionsSymbols.isEmpty()) {
            // unresolved correlation
            return Optional.empty();
        }

        Set<Symbol> valuesOutputSymbols = ImmutableSet.copyOf(valuesNode.getOutputSymbols());
        Set<Symbol> predicateSymbols = extractUnique(predicate);
        if (!valuesOutputSymbols.containsAll(predicateSymbols)) {
            // filter is correlated
            return Optional.empty();
        }

        ImmutableList.Builder<Expression> filteredRows = ImmutableList.builder();
        boolean optimized = false;
        boolean keepFilter = false;
        for (Expression expression : valuesNode.getRows().orElseThrow()) {
            Map<Symbol, Expression> mapping = switch (expression) {
                case Row row -> buildMappings(valuesNode.getOutputSymbols(), row);
                case Constant constant -> buildMappings(valuesNode.getOutputSymbols(), constant);
                default -> throw new IllegalStateException("Unexpected expression type in ValuesNode: " + expression.getClass().getName());
            };

            Expression rewrittenPredicate = inlineSymbols(mapping, predicate);
            Optional<Expression> optimizedPredicate = plannerContext.getExpressionOptimizer().process(rewrittenPredicate, session, symbolAllocator, ImmutableMap.of());

            if (optimizedPredicate.isPresent() && optimizedPredicate.get().equals(TRUE)) {
                filteredRows.add(expression);
            }
            else if (optimizedPredicate.isPresent() && (optimizedPredicate.get().equals(FALSE) || optimizedPredicate.get().equals(NULL_BOOLEAN))) {
                // skip row
                optimized = true;
            }
            else {
                // could not evaluate the predicate for the row
                filteredRows.add(expression);
                keepFilter = true;
            }
        }

        if (!optimized && keepFilter) {
            return Optional.empty();
        }

        PlanNode optimizedValues = new ValuesNode(
                valuesNode.getId(),
                valuesNode.getOutputSymbols(),
                filteredRows.build());

        if (keepFilter) {
            return Optional.of(node.replaceChildren(ImmutableList.of(optimizedValues)));
        }

        return Optional.of(optimizedValues);
    }

    public static boolean isSupportedValues(ValuesNode valuesNode)
    {
        // If valuesNode.getRows().isEmpty() then values has no outputs. Filter predicate should be evaluated
        // to a constant true or false literal, and plan should be optimized by removing the trivial filter,
        // so we don't need to handle this case here.
        // Also, do not optimize if any values row is not a Row instance, because we cannot easily inline
        // the columns of non-row expressions in the filter predicate.
        return valuesNode.getRows().isPresent() &&
                valuesNode.getRows().get().stream().allMatch(row -> row instanceof Row || row instanceof Constant);
    }

    private static Map<Symbol, Expression> buildMappings(List<Symbol> symbols, Row row)
    {
        ImmutableMap.Builder<Symbol, Expression> mappingBuilder = ImmutableMap.builder();
        for (int i = 0; i < row.items().size(); i++) {
            mappingBuilder.put(symbols.get(i), row.items().get(i));
        }
        return mappingBuilder.buildOrThrow();
    }

    private static Map<Symbol, Expression> buildMappings(List<Symbol> symbols, Constant row)
    {
        List<Constant> fields = fieldConstants((RowType) row.type(), (SqlRow) row.value());
        ImmutableMap.Builder<Symbol, Expression> mappingBuilder = ImmutableMap.builder();
        for (int field = 0; field < fields.size(); field++) {
            mappingBuilder.put(symbols.get(field), fields.get(field));
        }
        return mappingBuilder.buildOrThrow();
    }

    /**
     * Replace filter predicate conjuncts with underlying project expressions.
     * <p>
     * Transforms:
     * <pre>{@code
     * - Filter (a AND b > c)
     *     - Project
     *       a <- d IS NULL
     *       b <- b
     *       c <- c
     *         - source (b, c, d)
     * }</pre>
     * into:
     * <pre>{@code
     * - Project
     *   a <- TRUE
     *   b <- b
     *   c <- c
     *     - Filter (d IS NULL AND b > c)
     *         - Project
     *           b <- b
     *           c <- c
     *           d <- d
     *         - source (b, c, d)
     * }</pre>
     * In the preceding example, filter predicate conjunct {@code a} is replaced with
     * project expression {@code d IS NULL}.
     * Additionally:
     * - an identity assignment {@code d <- d} is added to the underlying projection in order
     * to expose the symbol {@code d} used by the rewritten filter predicate,
     * - the inlined assignment {@code a <- d IS NULL} is removed from the underlying projection.
     * - another projection is added above the rewritten FilterNode, assigning
     * {@code TRUE} to the replaced symbol {@code a}. It is needed to restore the original
     * output of the FilterNode. If the symbol {@code a} is not referenced in the upstream plan,
     * the projection should be subsequently removed by other rules.
     * <p>
     * Note: project expressions are inlined only in case when the resulting symbols
     * are referenced exactly once in the filter predicate. Otherwise, the resulting
     * plan could be less efficient due to duplicated computation. Also, inlining the
     * expression multiple times is not correct in case of non-deterministic expressions.
     *
     * @param projectNode the source of the filter
     */
    public static Optional<PlanNode> inlineProject(FilterNode node, ProjectNode projectNode, PlanNodeIdAllocator idAllocator)
    {
        List<Expression> filterConjuncts = extractConjuncts(node.getPredicate());

        Map<Boolean, List<Expression>> conjuncts = filterConjuncts.stream()
                .collect(partitioningBy(Reference.class::isInstance));
        List<Expression> simpleConjuncts = conjuncts.get(true);
        List<Expression> complexConjuncts = conjuncts.get(false);

        // Do not inline expression if the symbol is used multiple times in simple conjuncts.
        Set<Expression> simpleUniqueConjuncts = simpleConjuncts.stream()
                .collect(Collectors.groupingBy(identity(), counting()))
                .entrySet().stream()
                .filter(entry -> entry.getValue() == 1)
                .map(Map.Entry::getKey)
                .collect(toImmutableSet());

        Set<Expression> complexConjunctSymbols = SymbolsExtractor.extractUnique(complexConjuncts).stream()
                .map(Symbol::toSymbolReference)
                .collect(toImmutableSet());

        // Do not inline expression if the symbol is used in complex conjuncts.
        Set<Expression> simpleConjunctsToInline = Sets.difference(simpleUniqueConjuncts, complexConjunctSymbols);

        if (simpleConjunctsToInline.isEmpty()) {
            return Optional.empty();
        }

        ImmutableList.Builder<Expression> newConjuncts = ImmutableList.builder();
        Assignments.Builder newAssignments = Assignments.builder();
        Assignments.Builder postFilterAssignmentsBuilder = Assignments.builder();

        for (Expression conjunct : filterConjuncts) {
            if (simpleConjunctsToInline.contains(conjunct)) {
                Expression expression = projectNode.getAssignments().get(Symbol.from(conjunct));
                if (expression == null || expression instanceof Reference) {
                    // expression == null -> The symbol is not produced by the underlying projection (i.e. it is a correlation symbol).
                    // expression instanceof Reference -> Do not inline trivial projections.
                    newConjuncts.add(conjunct);
                }
                else {
                    newConjuncts.add(expression);
                    newAssignments.putIdentities(SymbolsExtractor.extractUnique(expression));
                    postFilterAssignmentsBuilder.put(Symbol.from(conjunct), TRUE);
                }
            }
            else {
                newConjuncts.add(conjunct);
            }
        }

        Assignments postFilterAssignments = postFilterAssignmentsBuilder.build();
        if (postFilterAssignments.isEmpty()) {
            return Optional.empty();
        }

        Set<Symbol> postFilterSymbols = postFilterAssignments.outputs();
        // Remove inlined expressions from the underlying projection.
        newAssignments.putAll(projectNode.getAssignments().filter(symbol -> !postFilterSymbols.contains(symbol)));

        Map<Symbol, Expression> outputAssignments = new HashMap<>();
        outputAssignments.putAll(Assignments.identity(node.getOutputSymbols()).assignments());
        // Restore inlined symbols.
        outputAssignments.putAll(postFilterAssignments.assignments());

        return Optional.of(new ProjectNode(
                idAllocator.getNextId(),
                new FilterNode(
                        node.getId(),
                        new ProjectNode(
                                projectNode.getId(),
                                projectNode.getSource(),
                                newAssignments.build()),
                        combineConjuncts(newConjuncts.build())),
                Assignments.builder()
                        .putAll(outputAssignments)
                        .build()));
    }

    /**
     * Simplify conditional expressions in filter predicate.
     * <p>
     * Replaces conditional expression with an expression evaluating to TRUE
     * if and only if the original expression evaluates to TRUE.
     * The rewritten expression might not be equivalent to the original
     * expression.
     *
     * @return the simplified predicate, or empty if there is nothing to simplify
     */
    public static Optional<Expression> simplifyPredicate(Expression filterPredicate, Metadata metadata, Session session)
    {
        List<Expression> conjuncts = extractConjuncts(filterPredicate);
        ImmutableList.Builder<Expression> newConjuncts = ImmutableList.builder();

        boolean simplified = false;
        for (Expression conjunct : conjuncts) {
            IrExpressions.NullIf nullIf = IrExpressions.matchNullIf(conjunct);
            Optional<Expression> simplifiedConjunct = nullIf != null ?
                    Optional.of((Expression) Logical.and(nullIf.first(), isFalseOrNullPredicate(metadata, session, nullIf.second()))) :
                    switch (conjunct) {
                        case Case expression -> simplify(metadata, session, expression);
                        case Match expression -> simplify(expression);
                        case null, default -> Optional.empty();
                    };

            if (simplifiedConjunct.isPresent()) {
                simplified = true;
                newConjuncts.add(simplifiedConjunct.get());
            }
            else {
                newConjuncts.add(conjunct);
            }
        }
        if (!simplified) {
            return Optional.empty();
        }

        Expression predicate = combineConjuncts(newConjuncts.build());
        if (predicate instanceof Constant constant && constant.value() == null) {
            predicate = FALSE;
        }
        return Optional.of(predicate);
    }

    private static Optional<Expression> simplify(Metadata metadata, Session session, Expression condition, Expression trueValue, Expression falseValue)
    {
        if (trueValue.equals(TRUE) && isNotTrue(falseValue)) {
            return Optional.of(condition);
        }
        if (isNotTrue(trueValue) && falseValue.equals(TRUE)) {
            return Optional.of(isFalseOrNullPredicate(metadata, session, condition));
        }
        if (falseValue.equals(trueValue) && isDeterministic(trueValue)) {
            return Optional.of(trueValue);
        }
        if (isNotTrue(trueValue) && isNotTrue(falseValue)) {
            return Optional.of(FALSE);
        }
        if (condition.equals(TRUE)) {
            return Optional.of(trueValue);
        }
        if (isNotTrue(condition)) {
            return Optional.of(falseValue);
        }
        return Optional.empty();
    }

    private static Optional<Expression> simplify(Metadata metadata, Session session, Case caseExpression)
    {
        if (caseExpression.whenClauses().size() == 1) {
            // if-like expression
            return simplify(
                    metadata,
                    session,
                    caseExpression.whenClauses().getFirst().operand(),
                    caseExpression.whenClauses().getFirst().result(),
                    caseExpression.defaultValue());
        }

        List<Expression> operands = caseExpression.whenClauses().stream()
                .map(WhenClause::operand)
                .collect(toImmutableList());

        List<Expression> results = caseExpression.whenClauses().stream()
                .map(WhenClause::result)
                .collect(toImmutableList());
        long trueResultsCount = results.stream()
                .filter(result -> result.equals(TRUE))
                .count();
        long notTrueResultsCount = results.stream()
                .filter(FilterRewrites::isNotTrue)
                .count();
        // all results true
        if (trueResultsCount == results.size() && caseExpression.defaultValue().equals(TRUE)) {
            return Optional.of(TRUE);
        }
        // all results not true
        if (notTrueResultsCount == results.size() && isNotTrue(caseExpression.defaultValue())) {
            return Optional.of(FALSE);
        }
        // one result true, and remaining results not true
        if (trueResultsCount == 1 && notTrueResultsCount == results.size() - 1 && isNotTrue(caseExpression.defaultValue())) {
            ImmutableList.Builder<Expression> builder = ImmutableList.builder();
            for (WhenClause whenClause : caseExpression.whenClauses()) {
                Expression operand = whenClause.operand();
                Expression result = whenClause.result();
                if (isNotTrue(result)) {
                    builder.add(isFalseOrNullPredicate(metadata, session, operand));
                }
                else {
                    builder.add(operand);
                    return Optional.of(combineConjuncts(builder.build()));
                }
            }
        }
        // all results not true, and default true
        if (notTrueResultsCount == results.size() && caseExpression.defaultValue().equals(TRUE)) {
            ImmutableList.Builder<Expression> builder = ImmutableList.builder();
            operands.forEach(operand -> builder.add(isFalseOrNullPredicate(metadata, session, operand)));
            return Optional.of(combineConjuncts(builder.build()));
        }
        // skip clauses with not true conditions
        List<WhenClause> whenClauses = new ArrayList<>();
        for (WhenClause whenClause : caseExpression.whenClauses()) {
            Expression operand = whenClause.operand();
            if (operand.equals(TRUE)) {
                if (whenClauses.isEmpty()) {
                    return Optional.of(whenClause.result());
                }
                return Optional.of(new Case(whenClauses, whenClause.result()));
            }
            if (!isNotTrue(operand)) {
                whenClauses.add(whenClause);
            }
        }
        if (whenClauses.isEmpty()) {
            return Optional.of(caseExpression.defaultValue());
        }
        if (whenClauses.size() < caseExpression.whenClauses().size()) {
            return Optional.of(new Case(whenClauses, caseExpression.defaultValue()));
        }
        return Optional.empty();
    }

    private static Optional<Expression> simplify(Match caseExpression)
    {
        List<Expression> results = caseExpression.clauses().stream()
                .map(MatchClause::result)
                .collect(toImmutableList());
        if (results.stream().allMatch(result -> result.equals(TRUE)) && caseExpression.defaultValue().equals(TRUE)) {
            return Optional.of(TRUE);
        }
        if (results.stream().allMatch(FilterRewrites::isNotTrue) && isNotTrue(caseExpression.defaultValue())) {
            return Optional.of(FALSE);
        }
        return Optional.empty();
    }

    private static boolean isNotTrue(Expression expression)
    {
        return expression.equals(FALSE) ||
                (expression instanceof Constant literal && literal.value() == null);
    }

    private static Expression isFalseOrNullPredicate(Metadata metadata, Session session, Expression expression)
    {
        return not(metadata, getCharVarcharCoercion(session), comparison(metadata, getCharVarcharCoercion(session), IDENTICAL, expression, TRUE));
    }
}
