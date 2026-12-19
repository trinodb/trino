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
package io.trino.metadata;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSortedMap;
import io.trino.connector.CatalogHandle;
import io.trino.spi.expression.Constant;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionKind;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;

import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

import static com.google.common.base.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

public record ResolvedFunction(
        BoundSignature signature,
        CatalogHandle catalogHandle,
        FunctionId functionId,
        FunctionKind functionKind,
        boolean deterministic,
        boolean neverFails,
        FunctionNullability functionNullability,
        Map<TypeDescriptor, Type> typeDependencies,
        Set<ResolvedFunction> functionDependencies,
        Optional<PartialApplication> partialApplication)
{
    public static final String PARTIAL_FUNCTION_PREFIX = "$partial$";

    public ResolvedFunction(
            BoundSignature signature,
            CatalogHandle catalogHandle,
            FunctionId functionId,
            FunctionKind functionKind,
            boolean deterministic,
            boolean neverFails,
            FunctionNullability functionNullability,
            Map<TypeDescriptor, Type> typeDependencies,
            Set<ResolvedFunction> functionDependencies)
    {
        this(signature, catalogHandle, functionId, functionKind, deterministic, neverFails, functionNullability, typeDependencies, functionDependencies, Optional.empty());
    }

    public ResolvedFunction
    {
        requireNonNull(signature, "signature is null");
        requireNonNull(catalogHandle, "catalogHandle is null");
        requireNonNull(functionId, "functionId is null");
        requireNonNull(functionKind, "functionKind is null");
        requireNonNull(functionNullability, "functionNullability is null");
        typeDependencies = ImmutableMap.copyOf(requireNonNull(typeDependencies, "typeDependencies is null"));
        functionDependencies = ImmutableSet.copyOf(requireNonNull(functionDependencies, "functionDependencies is null"));
        requireNonNull(partialApplication, "partialApplication is null");
        checkArgument(functionNullability.getArgumentNullable().size() == signature.getArgumentTypes().size(), "signature and functionNullability must have same argument count");
        if (partialApplication.isPresent()) {
            PartialApplication application = partialApplication.orElseThrow();
            BoundSignature expectedSignature = partialSignature(application.originalSignature(), application.boundArguments().keySet());
            checkArgument(signature.equals(expectedSignature), "Partially evaluated signature %s does not match expected %s", signature, expectedSignature);
        }
    }

    public ResolvedFunction withPartialEvaluation(Map<Integer, Constant> boundArguments, boolean neverFails)
    {
        checkArgument(partialApplication.isEmpty(), "Function is already partially evaluated: %s", this);
        PartialApplication application = new PartialApplication(signature, boundArguments);
        Set<Integer> constantPositions = application.boundArguments().keySet();
        BoundSignature partialSignature = partialSignature(signature, constantPositions);
        FunctionNullability partialNullability = new FunctionNullability(
                functionNullability.isReturnNullable(),
                remainingElements(functionNullability.getArgumentNullable(), constantPositions));
        return new ResolvedFunction(
                partialSignature,
                catalogHandle,
                functionId,
                functionKind,
                deterministic,
                this.neverFails || neverFails,
                partialNullability,
                typeDependencies,
                functionDependencies,
                Optional.of(application));
    }

    public ResolvedFunction withoutBoundValues()
    {
        if (partialApplication.isEmpty()) {
            return this;
        }
        PartialApplication application = partialApplication.orElseThrow();
        ImmutableSortedMap.Builder<Integer, Constant> stripped = ImmutableSortedMap.naturalOrder();
        for (Entry<Integer, Constant> entry : application.boundArguments().entrySet()) {
            stripped.put(entry.getKey(), new Constant(null, entry.getValue().getType()));
        }
        return new ResolvedFunction(
                signature,
                catalogHandle,
                functionId,
                functionKind,
                deterministic,
                neverFails,
                functionNullability,
                typeDependencies,
                functionDependencies,
                Optional.of(new PartialApplication(application.originalSignature(), stripped.buildOrThrow())));
    }

    public <T> List<T> interleaveArguments(List<T> remainingArguments, Function<Constant, T> boundArgumentConverter)
    {
        if (partialApplication.isEmpty()) {
            return remainingArguments;
        }
        PartialApplication application = partialApplication.orElseThrow();
        int originalArity = application.originalSignature().getArgumentTypes().size();
        checkArgument(
                remainingArguments.size() == signature.getArgumentTypes().size(),
                "Expected %s remaining arguments for %s, but got %s",
                signature.getArgumentTypes().size(),
                signature,
                remainingArguments.size());
        ImmutableList.Builder<T> arguments = ImmutableList.builderWithExpectedSize(originalArity);
        int remainingIndex = 0;
        for (int position = 0; position < originalArity; position++) {
            Constant bound = application.boundArguments().get(position);
            if (bound != null) {
                arguments.add(boundArgumentConverter.apply(bound));
            }
            else {
                arguments.add(remainingArguments.get(remainingIndex++));
            }
        }
        return arguments.build();
    }

    public CatalogSchemaFunctionName name()
    {
        return signature().getName();
    }

    @Override
    public int hashCode()
    {
        if (partialApplication.isEmpty()) {
            // equal instances share the function id, which is cheap to hash
            return functionId.hashCode();
        }
        return Objects.hash(functionId, partialApplication);
    }

    @Override
    public boolean equals(Object object)
    {
        if (this == object) {
            return true;
        }
        if (object == null || getClass() != object.getClass()) {
            return false;
        }
        ResolvedFunction other = (ResolvedFunction) object;
        return functionId.equals(other.functionId) &&
                deterministic == other.deterministic &&
                neverFails == other.neverFails &&
                functionKind == other.functionKind &&
                signature.equals(other.signature) &&
                catalogHandle.equals(other.catalogHandle) &&
                functionNullability.equals(other.functionNullability) &&
                typeDependencies.equals(other.typeDependencies) &&
                functionDependencies.equals(other.functionDependencies) &&
                partialApplication.equals(other.partialApplication);
    }

    @Override
    public String toString()
    {
        return signature.toString();
    }

    public static CatalogSchemaFunctionName partialFunctionName(CatalogSchemaFunctionName name)
    {
        return new CatalogSchemaFunctionName(name.catalogName(), name.schemaName(), PARTIAL_FUNCTION_PREFIX + name.functionName());
    }

    private static BoundSignature partialSignature(BoundSignature originalSignature, Set<Integer> constantPositions)
    {
        return new BoundSignature(
                partialFunctionName(originalSignature.getName()),
                originalSignature.getReturnType(),
                remainingElements(originalSignature.getArgumentTypes(), constantPositions));
    }

    private static <T> List<T> remainingElements(List<T> items, Set<Integer> excludedPositions)
    {
        ImmutableList.Builder<T> remaining = ImmutableList.builderWithExpectedSize(items.size() - excludedPositions.size());
        for (int index = 0; index < items.size(); index++) {
            if (!excludedPositions.contains(index)) {
                remaining.add(items.get(index));
            }
        }
        return remaining.build();
    }

    public record PartialApplication(
            BoundSignature originalSignature,
            Map<Integer, Constant> boundArguments)
    {
        public PartialApplication
        {
            requireNonNull(originalSignature, "originalSignature is null");
            requireNonNull(boundArguments, "boundArguments is null");
            checkArgument(!boundArguments.isEmpty(), "boundArguments is empty for %s", originalSignature);
            boundArguments = ImmutableSortedMap.copyOf(boundArguments);
            int arity = originalSignature.getArgumentTypes().size();
            for (Entry<Integer, Constant> entry : boundArguments.entrySet()) {
                int position = entry.getKey();
                Constant constant = entry.getValue();
                checkArgument(position >= 0 && position < arity, "Invalid bound argument position %s for %s", position, originalSignature);
                checkArgument(
                        constant.getType().equals(originalSignature.getArgumentType(position)),
                        "Bound argument %s type %s does not match %s",
                        position,
                        constant.getType(),
                        originalSignature);
            }
        }
    }
}
