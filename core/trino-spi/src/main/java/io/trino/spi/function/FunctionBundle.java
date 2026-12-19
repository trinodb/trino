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

import java.util.Collection;
import java.util.Optional;
import java.util.Set;

@Unstable
public interface FunctionBundle
{
    Collection<FunctionMetadata> getFunctions();

    AggregationFunctionMetadata getAggregationFunctionMetadata(FunctionId functionId);

    FunctionDependencyDeclaration getFunctionDependencies(FunctionId functionId, BoundSignature boundSignature);

    ScalarFunctionImplementation getScalarFunctionImplementation(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            InvocationConvention invocationConvention);

    /**
     * @see FunctionProvider#supportsPartialEvaluation(FunctionId)
     */
    default boolean supportsPartialEvaluation(FunctionId functionId)
    {
        return false;
    }

    /**
     * @see FunctionProvider#partiallyEvaluate(FunctionId, BoundSignature, FunctionDependencies, PartialEvaluationContext)
     */
    default Optional<PartialEvaluationResult> partiallyEvaluate(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            PartialEvaluationContext context)
    {
        return Optional.empty();
    }

    /**
     * @see FunctionProvider#getPartiallyEvaluatedScalarFunctionImplementation(FunctionId, BoundSignature, FunctionDependencies, Set, InvocationConvention)
     */
    default ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            Set<Integer> constantPositions,
            InvocationConvention invocationConvention)
    {
        throw new UnsupportedOperationException("%s does not support partially evaluated scalar functions".formatted(getClass().getName()));
    }

    default Optional<ColumnarScalarFunction> getColumnarScalarFunction(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies)
    {
        return Optional.empty();
    }

    AggregationImplementation getAggregationImplementation(FunctionId functionId, BoundSignature boundSignature, FunctionDependencies functionDependencies);

    WindowFunctionSupplier getWindowFunctionSupplier(FunctionId functionId, BoundSignature boundSignature, FunctionDependencies functionDependencies);

    default FunctionProvider toProvider()
    {
        return new FunctionBundleProvider(this);
    }
}
