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
package io.trino.operator.scalar;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import io.trino.metadata.FunctionBinding;
import io.trino.metadata.SignatureBinder;
import io.trino.metadata.SqlScalarFunction;
import io.trino.operator.ParametricImplementationsGroup;
import io.trino.operator.scalar.annotations.ColumnarScalarParser.Implementations;
import io.trino.operator.scalar.annotations.ParametricScalarImplementation;
import io.trino.operator.scalar.annotations.ParametricScalarPartialEvaluation;
import io.trino.operator.scalar.annotations.ParametricScalarPartialEvaluation.ParametricPartialEvaluator;
import io.trino.spi.TrinoException;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ColumnarScalarFunction;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionDependencyDeclaration.FunctionDependencyDeclarationBuilder;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.function.Signature;

import java.util.List;
import java.util.Optional;

import static io.trino.spi.StandardErrorCode.AMBIGUOUS_FUNCTION_IMPLEMENTATION;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_MISSING;
import static io.trino.util.Failures.checkCondition;
import static java.lang.String.format;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

public class ParametricScalar
        extends SqlScalarFunction
{
    private final ParametricImplementationsGroup<ParametricScalarImplementation> implementations;
    private final Optional<Implementations> columnarImplementations;
    private final List<ParametricPartialEvaluator> partialEvaluators;
    private final List<ParametricScalarPartialEvaluation> partialEvaluations;

    public ParametricScalar(
            Signature signature,
            ScalarHeader details,
            ParametricImplementationsGroup<ParametricScalarImplementation> implementations,
            Optional<Implementations> columnarImplementations,
            List<ParametricPartialEvaluator> partialEvaluators,
            List<ParametricScalarPartialEvaluation> partialEvaluations,
            boolean deprecated)
    {
        super(createFunctionMetadata(signature, details, deprecated, implementations.getFunctionNullability()));
        this.implementations = requireNonNull(implementations);
        this.columnarImplementations = requireNonNull(columnarImplementations, "columnarImplementations is null");
        this.partialEvaluators = ImmutableList.copyOf(requireNonNull(partialEvaluators, "partialEvaluators is null"));
        this.partialEvaluations = ImmutableList.copyOf(requireNonNull(partialEvaluations, "partialEvaluations is null"));
    }

    @Override
    public boolean supportsPartialEvaluation()
    {
        return !partialEvaluations.isEmpty() || !partialEvaluators.isEmpty();
    }

    private static FunctionMetadata createFunctionMetadata(Signature signature, ScalarHeader details, boolean deprecated, FunctionNullability functionNullability)
    {
        FunctionMetadata.Builder functionMetadata = FunctionMetadata.scalarBuilder(details.getName())
                .signature(signature)
                .description(details.getDescription().orElse(""));

        details.getAliases().forEach(functionMetadata::alias);
        details.getDomainProjection().ifPresent(functionMetadata::domainProjection);

        if (details.isHidden()) {
            functionMetadata.hidden();
        }
        if (!details.isDeterministic()) {
            functionMetadata.nondeterministic();
        }
        if (details.neverFails()) {
            functionMetadata.neverFails();
        }
        if (deprecated) {
            functionMetadata.deprecated();
        }
        if (details.isInstanceMethod()) {
            checkCondition(!signature.getArgumentTypes().isEmpty(), FUNCTION_IMPLEMENTATION_ERROR, "Instance method %s must declare a self argument", details.getName());
            functionMetadata.receiverType(signature.getArgumentTypes().getFirst());
            functionMetadata.instanceMethod();
        }
        else {
            details.getReceiverType().ifPresent(functionMetadata::receiverType);
        }

        if (functionNullability.isReturnNullable()) {
            functionMetadata.nullable();
        }
        functionMetadata.argumentNullability(functionNullability.getArgumentNullable());

        return functionMetadata.build();
    }

    @VisibleForTesting
    public ParametricImplementationsGroup<ParametricScalarImplementation> getImplementations()
    {
        return implementations;
    }

    @Override
    public FunctionDependencyDeclaration getFunctionDependencies()
    {
        FunctionDependencyDeclarationBuilder builder = FunctionDependencyDeclaration.builder();
        ParametricScalarImplementation.declareDependencies(builder, implementations);
        columnarImplementations.ifPresent(implementations -> implementations.declareDependencies(builder));
        for (ParametricScalarPartialEvaluation partialEvaluation : partialEvaluations) {
            partialEvaluation.declareDependencies(builder);
        }
        return builder.build();
    }

    @Override
    public SpecializedSqlScalarFunction specialize(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        FunctionMetadata metadata = getFunctionMetadata();
        FunctionBinding functionBinding = SignatureBinder.bindFunction(metadata.getFunctionId(), metadata.getSignature(), boundSignature);

        ParametricScalarImplementation exactImplementation = implementations.getExactImplementations().get(boundSignature.toSignature());
        if (exactImplementation != null) {
            Optional<SpecializedSqlScalarFunction> scalarFunctionImplementation = exactImplementation.specialize(functionBinding, functionDependencies);
            if (scalarFunctionImplementation.isEmpty()) {
                String expectedTypes = boundSignature.getArgumentTypes().stream()
                        .map(type -> "@SqlType(%s) %s".formatted(type.getDisplayName().toUpperCase(ENGLISH), type.getJavaType().getSimpleName()))
                        .collect(joining(", "));
                throw new TrinoException(FUNCTION_IMPLEMENTATION_ERROR, "Expected implementation %s(%s):%s but java types do not match".formatted(
                        boundSignature.getName(), expectedTypes, boundSignature.getReturnType().getJavaType().getSimpleName()));
            }
            return withPartialEvaluations(scalarFunctionImplementation.get(), functionBinding, functionDependencies);
        }

        SpecializedSqlScalarFunction selectedImplementation = null;
        for (ParametricScalarImplementation implementation : implementations.getSpecializedImplementations()) {
            Optional<SpecializedSqlScalarFunction> scalarFunctionImplementation = implementation.specialize(functionBinding, functionDependencies);
            if (scalarFunctionImplementation.isPresent()) {
                checkCondition(selectedImplementation == null, AMBIGUOUS_FUNCTION_IMPLEMENTATION, "Ambiguous implementation for %s with bindings %s", metadata.getSignature(), boundSignature);
                selectedImplementation = scalarFunctionImplementation.get();
            }
        }
        if (selectedImplementation != null) {
            return withPartialEvaluations(selectedImplementation, functionBinding, functionDependencies);
        }
        for (ParametricScalarImplementation implementation : implementations.getGenericImplementations()) {
            Optional<SpecializedSqlScalarFunction> scalarFunctionImplementation = implementation.specialize(functionBinding, functionDependencies);
            if (scalarFunctionImplementation.isPresent()) {
                checkCondition(selectedImplementation == null, AMBIGUOUS_FUNCTION_IMPLEMENTATION, "Ambiguous implementation for %s with bindings %s", metadata.getSignature(), boundSignature);
                selectedImplementation = scalarFunctionImplementation.get();
            }
        }
        if (selectedImplementation != null) {
            return withPartialEvaluations(selectedImplementation, functionBinding, functionDependencies);
        }

        throw new TrinoException(FUNCTION_IMPLEMENTATION_MISSING, format("Unsupported binding %s for signature %s", boundSignature, getFunctionMetadata().getSignature()));
    }

    @Override
    public Optional<ColumnarScalarFunction> getColumnarScalarFunction(BoundSignature boundSignature, FunctionDependencies functionDependencies)
    {
        return columnarImplementations.flatMap(implementations -> implementations.specialize(boundSignature, functionDependencies));
    }

    private SpecializedSqlScalarFunction withPartialEvaluations(
            SpecializedSqlScalarFunction canonicalImplementation,
            FunctionBinding functionBinding,
            FunctionDependencies functionDependencies)
    {
        if (!supportsPartialEvaluation()) {
            return canonicalImplementation;
        }
        return new PartiallyEvaluatedSqlScalarFunction(
                functionBinding.getBoundSignature(),
                canonicalImplementation,
                partialEvaluators.stream()
                        .map(evaluator -> evaluator.specialize(functionBinding.getBoundSignature()))
                        .toList(),
                partialEvaluations.stream()
                        .map(partialEvaluation -> partialEvaluation.specialize(functionBinding, functionDependencies))
                        .flatMap(Optional::stream)
                        .toList());
    }
}
