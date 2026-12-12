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
import io.trino.Session;
import io.trino.matching.Captures;
import io.trino.matching.Pattern;
import io.trino.metadata.Metadata;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.Lambda;
import io.trino.sql.ir.Let;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.Reference;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolsExtractor;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.FilterNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.ExpressionSymbolInliner.inlineSymbols;
import static io.trino.sql.planner.plan.Patterns.filter;

/**
 * Simplify conditional expressions in filter predicate.
 * <p>
 * Replaces conditional expression with an expression evaluating to TRUE
 * if and only if the original expression evaluates to TRUE.
 * The rewritten expression might not be equivalent to the original
 * expression.
 */
public class SimplifyFilterPredicate
        implements Rule<FilterNode>
{
    private static final Pattern<FilterNode> PATTERN = filter();
    private final Metadata metadata;

    @Override
    public Pattern<FilterNode> getPattern()
    {
        return PATTERN;
    }

    public SimplifyFilterPredicate(Metadata metadata)
    {
        this.metadata = metadata;
    }

    @Override
    public Result apply(FilterNode node, Captures captures, Context context)
    {
        List<Expression> conjuncts = extractConjuncts(node.getPredicate());
        ImmutableList.Builder<Expression> newConjuncts = ImmutableList.builder();

        boolean simplified = false;
        for (Expression conjunct : conjuncts) {
            Optional<Expression> simplifiedConjunct = simplifyFilterConjunct(metadata, context.getSession(), conjunct);

            if (simplifiedConjunct.isPresent()) {
                simplified = true;
                newConjuncts.add(simplifiedConjunct.get());
            }
            else {
                newConjuncts.add(conjunct);
            }
        }
        if (!simplified) {
            return Result.empty();
        }

        Expression predicate = combineConjuncts(newConjuncts.build());
        if (predicate instanceof Constant constant && constant.value() == null) {
            predicate = FALSE;
        }
        return Result.ofPlanNode(new FilterNode(
                node.getId(),
                node.getSource(),
                predicate));
    }

    /// Simplifies a single top-level filter conjunct (`Case`, `Match`, `NullIf`, or `Let`),
    /// preserving `TRUE` equivalence while allowing `FALSE` and `NULL` to interchange.
    /// Returns an empty optional when the conjunct cannot be simplified.
    public static Optional<Expression> simplifyFilterConjunct(Metadata metadata, Session session, Expression conjunct)
    {
        IrExpressions.NullIf nullIf = IrExpressions.matchNullIf(conjunct);
        if (nullIf != null) {
            return Optional.of(Logical.and(nullIf.first(), isFalseOrNullPredicate(metadata, session, nullIf.second())));
        }
        return switch (conjunct) {
            case Case expression -> simplify(metadata, session, expression);
            case Match expression -> simplify(expression);
            case Let expression -> simplify(metadata, session, expression);
            case null, default -> Optional.empty();
        };
    }

    private static Optional<Expression> simplify(Metadata metadata, Session session, Let letExpression)
    {
        return simplifyFilterConjunct(metadata, session, letExpression.body())
                .map(body -> {
                    if (countInlineableReferences(body, letExpression.name(), SymbolsExtractor.extractUnique(letExpression.value())) == 1) {
                        return inlineSymbols(symbol -> symbol.equals(letExpression.name()) ? letExpression.value() : symbol.toSymbolReference(), body);
                    }
                    return new Let(letExpression.name(), letExpression.value(), body);
                });
    }

    private static int countInlineableReferences(Expression expression, Symbol target, Set<Symbol> valueSymbols)
    {
        if (expression instanceof Reference reference) {
            return Symbol.from(reference).equals(target) ? 1 : 0;
        }
        if (expression instanceof Lambda lambda) {
            if (lambda.arguments().contains(target)) {
                return 0;
            }
            // Do not inline an outer Let value into a lambda body where it could run multiple times.
            return SymbolsExtractor.extractAll(lambda.body()).contains(target) ? 2 : 0;
        }
        if (expression instanceof Let let) {
            int count = countInlineableReferences(let.value(), target, valueSymbols);
            if (let.name().equals(target)) {
                return count;
            }
            if (valueSymbols.contains(let.name())) {
                // Avoid capturing an inner binding of a symbol referenced by the inlined value.
                return SymbolsExtractor.extractAll(let.body()).contains(target) ? 2 : count;
            }
            return count + countInlineableReferences(let.body(), target, valueSymbols);
        }
        int count = 0;
        for (Expression child : expression.children()) {
            count += countInlineableReferences(child, target, valueSymbols);
            if (count > 1) {
                return count;
            }
        }
        return count;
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
                .filter(SimplifyFilterPredicate::isNotTrue)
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
        if (results.stream().allMatch(SimplifyFilterPredicate::isNotTrue) && isNotTrue(caseExpression.defaultValue())) {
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
