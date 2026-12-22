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
import com.google.common.collect.ImmutableSortedMap;
import io.trino.Session;
import io.trino.metadata.FunctionManager;
import io.trino.metadata.ResolvedFunction;
import io.trino.metadata.ResolvedFunction.PartialApplication;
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

        if (!function.deterministic()
                || isDynamicFilter(expression)
                || function.originalSignature().getName().equals(FAIL_NAME)
                || !functionManager.supportsPartialEvaluation(function)) {
            return Optional.empty();
        }

        ImmutableList.Builder<Optional<io.trino.spi.expression.Constant>> remainingConstants = ImmutableList.builderWithExpectedSize(arguments.size());
        for (int index = 0; index < arguments.size(); index++) {
            if (arguments.get(index) instanceof Constant constant) {
                if (constant.value() == null && !function.functionNullability().isArgumentNullable(index)) {
                    return Optional.empty();
                }
                remainingConstants.add(Optional.of(new io.trino.spi.expression.Constant(constant.value(), constant.type())));
            }
            else {
                remainingConstants.add(Optional.empty());
            }
        }

        List<Optional<io.trino.spi.expression.Constant>> spiConstants = function.interleaveArguments(
                remainingConstants.build(),
                Optional::of);

        Set<Integer> existingBound = function.partialApplication()
                .map(application -> application.boundArguments().keySet())
                .orElse(ImmutableSet.of());
        Set<Integer> existingDeclined = function.partialApplication()
                .map(PartialApplication::declinedPositions)
                .orElse(ImmutableSet.of());

        ImmutableSet.Builder<Integer> unboundConstantPositionsBuilder = ImmutableSet.builder();
        boolean hasNewConstant = false;
        for (int position = 0; position < spiConstants.size(); position++) {
            if (spiConstants.get(position).isPresent() && !existingBound.contains(position)) {
                unboundConstantPositionsBuilder.add(position);
                if (!existingDeclined.contains(position)) {
                    hasNewConstant = true;
                }
            }
        }
        if (!hasNewConstant) {
            return Optional.empty();
        }
        Set<Integer> unboundConstantPositions = unboundConstantPositionsBuilder.build();

        Optional<PartialEvaluationResult> result = functionManager.partiallyEvaluate(function, spiConstants);
        if (result.isEmpty()) {
            return recordDeclinedIfPartial(function, arguments, existingDeclined, unboundConstantPositions);
        }

        return switch (result.orElseThrow()) {
            case PartialEvaluationResult.Identity(int argumentIndex) -> {
                List<Expression> allArguments = function.interleaveArguments(
                        arguments,
                        bound -> new Constant(bound.getType(), bound.getValue()));
                yield Optional.of(allArguments.get(argumentIndex));
            }
            case PartialEvaluationResult.PartiallyEvaluated(Set<Integer> constantPositions, Object _, boolean refinedNeverFails) -> {
                if (function.partialApplication().isPresent()) {
                    if (!constantPositions.containsAll(existingBound) || constantPositions.size() == existingBound.size()) {
                        yield recordDeclinedIfPartial(function, arguments, existingDeclined, unboundConstantPositions);
                    }
                }
                ImmutableSortedMap.Builder<Integer, io.trino.spi.expression.Constant> boundArguments = ImmutableSortedMap.naturalOrder();
                for (int position : constantPositions) {
                    boundArguments.put(position, spiConstants.get(position).orElseThrow());
                }
                ImmutableSet.Builder<Integer> declinedPositions = ImmutableSet.builder();
                for (int position : existingDeclined) {
                    if (!constantPositions.contains(position)) {
                        declinedPositions.add(position);
                    }
                }
                for (int position : unboundConstantPositions) {
                    if (!constantPositions.contains(position)) {
                        declinedPositions.add(position);
                    }
                }
                List<Expression> allArguments = function.interleaveArguments(
                        arguments,
                        bound -> new Constant(bound.getType(), bound.getValue()));
                yield Optional.of(new Call(
                        function.withPartialEvaluation(boundArguments.buildOrThrow(), declinedPositions.build(), refinedNeverFails),
                        ResolvedFunction.remainingElements(allArguments, constantPositions)));
            }
        };
    }

    private static Optional<Expression> recordDeclinedIfPartial(
            ResolvedFunction function,
            List<Expression> arguments,
            Set<Integer> existingDeclined,
            Set<Integer> unboundConstantPositions)
    {
        if (function.partialApplication().isEmpty()) {
            return Optional.empty();
        }
        Set<Integer> allDeclined = ImmutableSet.<Integer>builder()
                .addAll(existingDeclined)
                .addAll(unboundConstantPositions)
                .build();
        return Optional.of(new Call(function.withDeclinedPositions(allDeclined), arguments));
    }
}
