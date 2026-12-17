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

import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;

class FunctionBundleProvider
        implements FunctionProvider
{
    private final FunctionBundle bundle;

    FunctionBundleProvider(FunctionBundle bundle)
    {
        this.bundle = requireNonNull(bundle, "bundle is null");
    }

    @Override
    public ScalarFunctionImplementation getScalarFunctionImplementation(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            InvocationConvention invocationConvention)
    {
        return bundle.getScalarFunctionImplementation(functionId, boundSignature, functionDependencies, invocationConvention);
    }

    @Override
    public boolean supportsPartialEvaluation(FunctionId functionId)
    {
        return bundle.supportsPartialEvaluation(functionId);
    }

    @Override
    public Optional<PartialEvaluationResult> partiallyEvaluate(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            PartialEvaluationContext context)
    {
        return bundle.partiallyEvaluate(functionId, boundSignature, functionDependencies, context);
    }

    @Override
    public ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies,
            Set<Integer> constantPositions,
            InvocationConvention invocationConvention)
    {
        return bundle.getPartiallyEvaluatedScalarFunctionImplementation(functionId, boundSignature, functionDependencies, constantPositions, invocationConvention);
    }

    @Override
    public Optional<ColumnarScalarFunction> getColumnarScalarFunction(
            FunctionId functionId,
            BoundSignature boundSignature,
            FunctionDependencies functionDependencies)
    {
        return bundle.getColumnarScalarFunction(functionId, boundSignature, functionDependencies);
    }

    @Override
    public AggregationImplementation getAggregationImplementation(FunctionId functionId, BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        return bundle.getAggregationImplementation(functionId, boundSignature, functionDependencies);
    }

    @Override
    public WindowFunctionSupplier getWindowFunctionSupplier(FunctionId functionId, BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        return bundle.getWindowFunctionSupplier(functionId, boundSignature, functionDependencies);
    }
}
