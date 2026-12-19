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
import com.google.common.collect.ImmutableSortedMap;
import io.trino.Session;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.sql.PlannerContext;
import io.trino.sql.ir.Call;
import io.trino.sql.ir.Constant;
import io.trino.sql.ir.Expression;
import io.trino.sql.ir.optimizer.IrOptimizerRule;
import io.trino.sql.planner.Symbol;
import io.trino.sql.planner.SymbolAllocator;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.sql.DynamicFilters.isDynamicFilter;

/**
 * Partially evaluates a {@link Call} when one or more of its arguments are constant.
 * <p>
 * Functions may reduce to an input argument (identity) or bind constant arguments into a
 * partially evaluated {@link ResolvedFunction} with its remaining signature and refined
 * {@link ResolvedFunction#neverFails()}.
 */
public class PartiallyEvaluateCall
        implements IrOptimizerRule
{
    private static final CatalogSchemaFunctionName FAIL_NAME = builtinFunctionName("fail");

    private final FunctionManager functionManager;

    public PartiallyEvaluateCall(PlannerContext context)
    {
        this.functionManager = context.getFunctionManager();
    }

    @Override
    public Optional<Expression> apply(Expression expression, Session session, SymbolAllocator symbolAllocator, Map<Symbol, Expression> bindings)
    {
        if (!(expression instanceof Call(ResolvedFunction function, List<Expression> arguments))) {
            return Optional.empty();
        }

        if (function.partialApplication().isPresent()
                || !function.deterministic()
                || isDynamicFilter(expression)
                || function.name().equals(FAIL_NAME)
                || !functionManager.supportsPartialEvaluation(function)) {
            return Optional.empty();
        }

        boolean hasConstant = false;
        for (int index = 0; index < arguments.size(); index++) {
            if (arguments.get(index) instanceof Constant constant) {
                if (constant.value() == null && !function.functionNullability().isArgumentNullable(index)) {
                    return Optional.empty();
                }
                hasConstant = true;
            }
        }
        if (!hasConstant) {
            return Optional.empty();
        }

        ImmutableList.Builder<Optional<io.trino.spi.expression.Constant>> constantArguments = ImmutableList.builderWithExpectedSize(arguments.size());
        for (Expression argument : arguments) {
            if (argument instanceof Constant constant) {
                constantArguments.add(Optional.of(new io.trino.spi.expression.Constant(constant.value(), constant.type())));
            }
            else {
                constantArguments.add(Optional.empty());
            }
        }

        List<Optional<io.trino.spi.expression.Constant>> spiConstants = constantArguments.build();
        Optional<PartialEvaluationResult> result = functionManager.partiallyEvaluate(function, spiConstants);
        if (result.isEmpty()) {
            return Optional.empty();
        }

        return switch (result.orElseThrow()) {
            case PartialEvaluationResult.Identity(int argumentIndex) -> Optional.of(arguments.get(argumentIndex));
            case PartialEvaluationResult.PartiallyEvaluated(Set<Integer> constantPositions, Object _, boolean neverFails) -> {
                ImmutableSortedMap.Builder<Integer, io.trino.spi.expression.Constant> boundArguments = ImmutableSortedMap.naturalOrder();
                ImmutableList.Builder<Expression> remainingArguments = ImmutableList.builderWithExpectedSize(arguments.size() - constantPositions.size());
                for (int index = 0; index < arguments.size(); index++) {
                    if (constantPositions.contains(index)) {
                        boundArguments.put(index, spiConstants.get(index).orElseThrow());
                    }
                    else {
                        remainingArguments.add(arguments.get(index));
                    }
                }
                yield Optional.of(new Call(
                        function.withPartialEvaluation(boundArguments.buildOrThrow(), neverFails),
                        remainingArguments.build()));
            }
        };
    }
}
