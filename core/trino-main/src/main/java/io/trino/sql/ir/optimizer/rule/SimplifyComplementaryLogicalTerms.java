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
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.IsNull;
import io.trino.sql.ir.Logical;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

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

        Set<Expression> positives = new HashSet<>();
        Set<Expression> negatives = new HashSet<>();
        for (Expression term : terms) {
            if (isDeterministic(term)) {
                if (term instanceof Call(ResolvedFunction function, List<Expression> arguments) && function.name().equals(builtinFunctionName(NOT_FUNCTION_NAME))) {
                    negatives.add(arguments.getFirst());
                }
                else {
                    positives.add(term);
                }
            }
        }

        if (negatives.isEmpty() || positives.isEmpty()) {
            return Optional.empty();
        }

        List<Expression> newTerms = new ArrayList<>();
        Set<Expression> seen = new HashSet<>();
        boolean changed = false;
        for (Expression term : terms) {
            if (isDeterministic(term)) {
                Expression unwrapped = term;
                if (term instanceof Call(ResolvedFunction function, List<Expression> arguments) && function.name().equals(builtinFunctionName(NOT_FUNCTION_NAME))) {
                    unwrapped = arguments.getFirst();
                }

                if (positives.contains(unwrapped) && negatives.contains(unwrapped)) {
                    if (!seen.contains(unwrapped)) {
                        changed = true;
                        newTerms.add(switch (operator) {
                            case AND -> new Logical(AND, ImmutableList.of(unwrapped, new IsNull(unwrapped)));
                            case OR -> new Logical(OR, ImmutableList.of(unwrapped, not(metadata, getCharVarcharCoercion(session), new IsNull(unwrapped))));
                        });
                        seen.add(unwrapped);
                    }
                }
                else {
                    newTerms.add(term);
                }
            }
            else {
                newTerms.add(term);
            }
        }

        if (!changed) {
            return Optional.empty();
        }

        if (newTerms.size() == 1) {
            return Optional.of(newTerms.getFirst());
        }

        return Optional.of(new Logical(operator, newTerms));
    }
}
