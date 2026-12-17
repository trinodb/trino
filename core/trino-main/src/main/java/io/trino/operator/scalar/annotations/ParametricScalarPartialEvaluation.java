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
package io.trino.operator.scalar.annotations;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import io.trino.metadata.FunctionBinding;
import io.trino.operator.ParametricImplementationsGroup;
import io.trino.operator.scalar.PartiallyEvaluatedSqlScalarFunction.Evaluator;
import io.trino.operator.scalar.PartiallyEvaluatedSqlScalarFunction.Specialization;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionDependencyDeclaration.FunctionDependencyDeclarationBuilder;
import io.trino.spi.function.FunctionNullability;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static io.trino.spi.StandardErrorCode.AMBIGUOUS_FUNCTION_IMPLEMENTATION;
import static io.trino.spi.function.PartialEvaluationContext.remainingSignature;
import static io.trino.util.Failures.checkCondition;
import static java.util.Objects.requireNonNull;

public final class ParametricScalarPartialEvaluation
{
    private final Set<Integer> constantPositions;
    private final boolean perInstance;
    private final boolean neverFails;
    private final ParametricImplementationsGroup<ParametricScalarImplementation> implementations;
    private final FunctionNullability canonicalNullability;

    public ParametricScalarPartialEvaluation(
            Set<Integer> constantPositions,
            boolean perInstance,
            boolean neverFails,
            ParametricImplementationsGroup<ParametricScalarImplementation> implementations,
            FunctionNullability canonicalNullability)
    {
        this.constantPositions = ImmutableSet.copyOf(requireNonNull(constantPositions, "constantPositions is null"));
        this.perInstance = perInstance;
        this.neverFails = neverFails;
        this.implementations = requireNonNull(implementations, "implementations is null");
        this.canonicalNullability = requireNonNull(canonicalNullability, "canonicalNullability is null");
    }

    public Set<Integer> getConstantPositions()
    {
        return constantPositions;
    }

    public void declareDependencies(FunctionDependencyDeclarationBuilder builder)
    {
        ParametricScalarImplementation.declareDependencies(builder, implementations);
    }

    public Optional<Specialization> specialize(FunctionBinding functionBinding, FunctionDependencies functionDependencies)
    {
        BoundSignature remainingBoundSignature = remainingSignature(functionBinding.getBoundSignature(), constantPositions);
        return selectImplementation(functionBinding, functionDependencies, remainingBoundSignature);
    }

    private Optional<Specialization> selectImplementation(FunctionBinding functionBinding, FunctionDependencies functionDependencies, BoundSignature remainingBoundSignature)
    {
        ParametricScalarImplementation exactImplementation = implementations.getExactImplementations().get(remainingBoundSignature.toSignature());
        if (exactImplementation != null) {
            return exactImplementation.specializePartialEvaluation(constantPositions, perInstance, neverFails, canonicalNullability, functionBinding, functionDependencies, remainingBoundSignature);
        }
        return selectImplementation(implementations.getSpecializedImplementations(), functionBinding, functionDependencies, remainingBoundSignature)
                .or(() -> selectImplementation(implementations.getGenericImplementations(), functionBinding, functionDependencies, remainingBoundSignature));
    }

    private Optional<Specialization> selectImplementation(
            List<ParametricScalarImplementation> implementations,
            FunctionBinding functionBinding,
            FunctionDependencies functionDependencies,
            BoundSignature remainingBoundSignature)
    {
        Optional<Specialization> selectedImplementation = Optional.empty();
        for (ParametricScalarImplementation implementation : implementations) {
            Optional<Specialization> candidate = implementation.specializePartialEvaluation(constantPositions, perInstance, neverFails, canonicalNullability, functionBinding, functionDependencies, remainingBoundSignature);
            if (candidate.isPresent()) {
                checkCondition(selectedImplementation.isEmpty(), AMBIGUOUS_FUNCTION_IMPLEMENTATION, "Ambiguous partial evaluation for %s", remainingBoundSignature);
                selectedImplementation = candidate;
            }
        }
        return selectedImplementation;
    }

    public record ParametricPartialEvaluator(
            Set<Integer> constantPositions,
            List<Integer> parameterConstantPositions,
            List<Boolean> parameterNullable,
            Optional<Integer> boundSignatureParameterIndex,
            MethodHandle methodHandle)
    {
        public ParametricPartialEvaluator
        {
            constantPositions = ImmutableSet.copyOf(requireNonNull(constantPositions, "constantPositions is null"));
            parameterConstantPositions = ImmutableList.copyOf(requireNonNull(parameterConstantPositions, "parameterConstantPositions is null"));
            parameterNullable = ImmutableList.copyOf(requireNonNull(parameterNullable, "parameterNullable is null"));
            requireNonNull(boundSignatureParameterIndex, "boundSignatureParameterIndex is null");
            requireNonNull(methodHandle, "methodHandle is null");
        }

        public Evaluator specialize(BoundSignature boundSignature)
        {
            MethodHandle handle = boundSignatureParameterIndex
                    .map(index -> MethodHandles.insertArguments(methodHandle, index, boundSignature))
                    .orElse(methodHandle);
            return new Evaluator(constantPositions, parameterConstantPositions, parameterNullable, handle);
        }
    }
}
