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
package io.trino.spi.function;

import io.trino.spi.Unstable;
import io.trino.spi.function.table.ConnectorTableFunctionHandle;
import io.trino.spi.function.table.TableFunctionProcessorProvider;
import io.trino.spi.function.table.TableFunctionProcessorProviderFactory;

import java.util.Optional;
import java.util.Set;

public interface FunctionProvider
{
    default ScalarFunctionImplementation getScalarFunctionImplementation(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            InvocationConvention invocationConvention)
    {
        throw new UnsupportedOperationException("%s does not provide scalar functions".formatted(getClass().getName()));
    }

    /**
     * Returns whether the given scalar function supports partial evaluation.
     * <p>
     * Called as a cheap check before invoking {@link #partiallyEvaluate}. Providers that
     * override {@link #partiallyEvaluate} must return {@code true} for functions that can be
     * partially evaluated.
     */
    @Unstable
    default boolean supportsPartialEvaluation(FunctionId functionId)
    {
        return false;
    }

    /**
     * Attempts to partially evaluate a scalar function call given its known constant arguments.
     * <p>
     * Called during expression optimization (to simplify the call or bind constant arguments
     * into a partially evaluated function) and again when compiling or interpreting a partially
     * evaluated call to compute the runtime state for its evaluator. During planning, the state
     * returned in {@link PartialEvaluationResult.PartiallyEvaluated} is discarded. When
     * re-invoked for execution, only the previously consumed constant arguments are present in
     * {@code context}, and the provider must return the same {@code constantPositions}.
     * <p>
     * {@link PartialEvaluationResult.Identity} reductions must hold for all values of the
     * remaining arguments, including {@code null}.
     * <p>
     * The {@link PartialEvaluationResult.PartiallyEvaluated#state()} object may be any non-null
     * value. When the corresponding {@link ScalarFunctionImplementation} has no instance factory,
     * the state is stored in the compiled class data and passed directly as parameter 0 of the
     * method handle; because compiled classes are cached and reused across queries on a worker,
     * shared state must be immutable, thread-safe, and free of adaptive or query-specific state.
     * When an instance factory is present, the state is passed as the instance factory's single
     * argument to construct a per-instance object (created per page in projections, per
     * accumulator in aggregate lambdas, and per evaluation in the interpreter), which is passed
     * as parameter 0 of the method handle.
     * <p>
     * Throwing a {@link RuntimeException} (for example, on an invalid constant argument) is
     * treated as declining partial evaluation so that errors are raised only when a row is
     * evaluated, except for {@link io.trino.spi.StandardErrorCode#FUNCTION_IMPLEMENTATION_ERROR},
     * which is rethrown. Returning a malformed {@link PartialEvaluationResult} (such as an out-of-range
     * or non-constant position) fails planning with {@code FUNCTION_IMPLEMENTATION_ERROR}.
     */
    @Unstable
    default Optional<PartialEvaluationResult> partiallyEvaluate(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            PartialEvaluationContext context)
    {
        return Optional.empty();
    }

    /**
     * Returns the scalar function implementation for a partially evaluated call whose arguments
     * at {@code constantPositions} were consumed by {@link #partiallyEvaluate}.
     * <p>
     * Called during expression compilation or interpretation to obtain the method handle for the
     * remaining arguments described by {@code invocationConvention} (which corresponds to
     * {@link PartialEvaluationContext#remainingSignature(BoundSignature, Set)}).
     * <p>
     * Parameter 0 of the returned method handle receives either the
     * {@link PartialEvaluationResult.PartiallyEvaluated#state()} directly (when
     * {@link ScalarFunctionImplementation#getInstanceFactory()} is empty) or the object returned
     * by invoking {@code instanceFactory} with {@code state} as its single argument.
     */
    @Unstable
    default ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            Set<Integer> constantPositions,
            InvocationConvention invocationConvention)
    {
        throw new UnsupportedOperationException("%s does not support partially evaluated scalar functions".formatted(getClass().getName()));
    }

    @Unstable
    default Optional<ColumnarScalarFunction> getColumnarScalarFunction(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies)
    {
        return Optional.empty();
    }

    default AggregationImplementation getAggregationImplementation(FunctionId functionId, BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        throw new UnsupportedOperationException("%s does not provide aggregation functions".formatted(getClass().getName()));
    }

    default WindowFunctionSupplier getWindowFunctionSupplier(FunctionId functionId, BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        throw new UnsupportedOperationException("%s does not provide window functions".formatted(getClass().getName()));
    }

    default TableFunctionProcessorProvider getTableFunctionProcessorProvider(ConnectorTableFunctionHandle functionHandle)
    {
        throw new UnsupportedOperationException("%s does not provide table functions".formatted(getClass().getName()));
    }

    default TableFunctionProcessorProviderFactory getTableFunctionProcessorProviderFactory(ConnectorTableFunctionHandle functionHandle)
    {
        var tableFunctionProvider = getTableFunctionProcessorProvider(functionHandle);
        return () -> tableFunctionProvider;
    }
}
