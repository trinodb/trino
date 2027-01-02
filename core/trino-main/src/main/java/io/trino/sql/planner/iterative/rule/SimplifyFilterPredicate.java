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
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Case;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IrExpressions;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.Match;
import io.trino.sql.ir.MatchClause;
import io.trino.sql.ir.WhenClause;
import io.trino.sql.planner.iterative.Rule;
import io.trino.sql.planner.plan.FilterNode;
import io.trino.type.CharVarcharCoercion;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.sql.ir.Booleans.FALSE;
import static io.trino.sql.ir.Booleans.TRUE;
import static io.trino.sql.ir.ComparisonOperator.IDENTICAL;
import static io.trino.sql.ir.IrExpressions.comparison;
import static io.trino.sql.ir.IrExpressions.mayFail;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.IrUtils.combineConjuncts;
import static io.trino.sql.ir.IrUtils.extractConjuncts;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.sql.planner.plan.Patterns.filter;
import static java.util.Objects.requireNonNull;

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
    private final PlannerContext plannerContext;
    private final Metadata metadata;

    @Override
    public Pattern<FilterNode> getPattern()
    {
        return PATTERN;
    }

    public SimplifyFilterPredicate(PlannerContext plannerContext)
    {
        this.plannerContext = requireNonNull(plannerContext, "plannerContext is null");
        this.metadata = plannerContext.getMetadata();
    }

    @Override
    public Result apply(FilterNode node, Captures captures, Context context)
    {
        List<Expression> conjuncts = extractConjuncts(node.getPredicate());
        ImmutableList.Builder<Expression> newConjuncts = ImmutableList.builder();

        boolean simplified = false;
        for (Expression conjunct : conjuncts) {
            IrExpressions.NullIf nullIf = IrExpressions.matchNullIf(conjunct);
            Optional<Expression> simplifiedConjunct = nullIf != null && !mayFail(plannerContext, getCharVarcharCoercion(context.getSession()), nullIf.second()) ?
                    Optional.of((Expression) Logical.and(nullIf.first(), isFalseOrNullPredicate(context.getSession(), nullIf.second()))) :
                    switch (conjunct) {
                        case Case expression -> simplify(context.getSession(), expression);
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

    private Optional<Expression> simplify(Session session, Expression condition, Expression trueValue, Expression falseValue)
    {
        if (trueValue.equals(TRUE) && isNotTrue(falseValue)) {
            return Optional.of(condition);
        }
        if (isNotTrue(trueValue) && falseValue.equals(TRUE)) {
            return Optional.of(isFalseOrNullPredicate(session, condition));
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

    private Optional<Expression> simplify(Session session, Case caseExpression)
    {
        if (caseExpression.whenClauses().size() == 1) {
            // if-like expression
            return simplify(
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
        // Converting a multi-clause CASE into an unordered AND loses short-circuiting, so
        // operands guarded by earlier clauses (index > 0) must not fail.
        if (trueResultsCount == 1 && notTrueResultsCount == results.size() - 1 && isNotTrue(caseExpression.defaultValue())) {
            CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(session);
            ImmutableList.Builder<Expression> builder = ImmutableList.builder();
            boolean canConvertToAnd = true;
            for (int i = 0; i < caseExpression.whenClauses().size(); i++) {
                WhenClause whenClause = caseExpression.whenClauses().get(i);
                Expression operand = whenClause.operand();
                if (i > 0 && mayFail(plannerContext, charVarcharCoercion, operand)) {
                    canConvertToAnd = false;
                    break;
                }
                if (isNotTrue(whenClause.result())) {
                    builder.add(isFalseOrNullPredicate(session, operand));
                }
                else {
                    builder.add(operand);
                    break;
                }
            }
            if (canConvertToAnd) {
                return Optional.of(combineConjuncts(builder.build()));
            }
        }
        // all results not true, and default true
        if (notTrueResultsCount == results.size() && caseExpression.defaultValue().equals(TRUE)) {
            CharVarcharCoercion charVarcharCoercion = getCharVarcharCoercion(session);
            if (operands.subList(1, operands.size()).stream().noneMatch(operand -> mayFail(plannerContext, charVarcharCoercion, operand))) {
                ImmutableList.Builder<Expression> builder = ImmutableList.builder();
                operands.forEach(operand -> builder.add(isFalseOrNullPredicate(session, operand)));
                return Optional.of(combineConjuncts(builder.build()));
            }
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

    private Expression isFalseOrNullPredicate(Session session, Expression expression)
    {
        return not(metadata, getCharVarcharCoercion(session), comparison(metadata, getCharVarcharCoercion(session), IDENTICAL, expression, TRUE));
    }
}
