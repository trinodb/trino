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
package io.trino.sql.ir.optimizer.rule;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.Session;
import io.trino.metadata.Metadata;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.ExpressionSet;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;
import jakarta.annotation.Nullable;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.SystemSessionProperties.getCharVarcharCoercion;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.ir.IrExpressions.not;
import static io.trino.sql.ir.Logical.Operator.AND;
import static io.trino.sql.ir.Logical.Operator.OR;
import static io.trino.sql.planner.DeterminismEvaluator.isDeterministic;
import static io.trino.type.BooleanOperators.NOT_FUNCTION_NAME;

/**
 * Simplifies logical expression containing terms and negations of those terms.
 * E.g.,
 * <ul>
 *     <li>{@code And(x, $not(x), ...) -> And(x, $is_null(x), ...)}
 *     <li>{@code Or(x, $not(x), ...) -> Or(x, $not($is_null(x)), ...)}
 * </ul>
 */
public class SimplifyComplementaryLogicalTerms
        implements IrOptimizerRule
{
    private static final CatalogSchemaFunctionName NOT_NAME = builtinFunctionName(NOT_FUNCTION_NAME);

    private final Metadata metadata;

    public SimplifyComplementaryLogicalTerms(PlannerContext context)
    {
        this.metadata = context.getMetadata();
    }

    @Override
    public Set<Class<? extends Expression>> expressionTypes()
    {
        return ImmutableSet.of(Logical.class);
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Logical(Logical.Operator operator, List<Expression> terms))) {
            return Optional.empty();
        }

        // Binary AND/OR is the common case in nested boolean trees; check directly without allocating sets.
        if (terms.size() == 2) {
            Expression first = terms.get(0);
            Expression second = terms.get(1);
            Expression firstNegated = unwrapNot(first);
            Expression secondNegated = unwrapNot(second);
            Expression negated;
            Expression positive;
            if (firstNegated != null && secondNegated == null) {
                negated = firstNegated;
                positive = second;
            }
            else if (secondNegated != null && firstNegated == null) {
                negated = secondNegated;
                positive = first;
            }
            else {
                return Optional.empty();
            }

            if (!negated.equals(positive) || !isDeterministic(positive)) {
                return Optional.empty();
            }

            return Optional.of(complementaryTerm(operator, session, positive));
        }

        int firstNegativeIndex = -1;
        boolean hasPositive = false;
        for (int i = 0; i < terms.size(); i++) {
            if (unwrapNot(terms.get(i)) != null) {
                if (firstNegativeIndex == -1) {
                    firstNegativeIndex = i;
                }
            }
            else {
                hasPositive = true;
            }
            if (firstNegativeIndex != -1 && hasPositive) {
                break;
            }
        }
        if (firstNegativeIndex == -1 || !hasPositive) {
            return Optional.empty();
        }

        Expression[] negatedTerms = new Expression[terms.size()];
        ExpressionSet negatives = new ExpressionSet();
        for (int i = firstNegativeIndex; i < terms.size(); i++) {
            Expression negated = unwrapNot(terms.get(i));
            if (negated != null) {
                negatedTerms[i] = negated;
                negatives.add(negated);
            }
        }

        ExpressionSet matched = null;
        for (int i = 0; i < terms.size(); i++) {
            if (negatedTerms[i] == null) {
                Expression term = terms.get(i);
                if (negatives.contains(term) && isDeterministic(term)) {
                    if (matched == null) {
                        matched = new ExpressionSet();
                    }
                    matched.add(term);
                }
            }
        }

        if (matched == null) {
            return Optional.empty();
        }

        List<Expression> newTerms = new ArrayList<>(terms.size());
        Set<Expression> seen = new HashSet<>();
        for (int i = 0; i < terms.size(); i++) {
            Expression term = terms.get(i);
            Expression unwrapped = negatedTerms[i] != null ? negatedTerms[i] : term;
            if (matched.contains(unwrapped)) {
                if (seen.add(unwrapped)) {
                    newTerms.add(complementaryTerm(operator, session, unwrapped));
                }
            }
            else {
                newTerms.add(term);
            }
        }

        if (newTerms.size() == 1) {
            return Optional.of(newTerms.getFirst());
        }

        return Optional.of(new Logical(operator, newTerms));
    }

    private Expression complementaryTerm(Logical.Operator operator, Session session, Expression unwrapped)
    {
        return switch (operator) {
            case AND -> new Logical(AND, ImmutableList.of(unwrapped, new IsNull(unwrapped)));
            case OR -> new Logical(OR, ImmutableList.of(unwrapped, not(metadata, getCharVarcharCoercion(session), new IsNull(unwrapped))));
        };
    }

    @Nullable
    private static Expression unwrapNot(Expression term)
    {
        if (term instanceof Call(ResolvedFunction function, List<Expression> arguments) && function.name().equals(NOT_NAME)) {
            return arguments.getFirst();
        }
        return null;
    }
}
