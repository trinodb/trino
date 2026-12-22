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
import io.trino.spi.function.PartialEvaluationContext;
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
    private static final String PARTIAL_FUNCTION_PREFIX = "$partial$";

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
        checkArgument(functionNullability.getArgumentNullable().size() == signature.getArity(), "signature and functionNullability must have same argument count");
        if (partialApplication.isPresent()) {
            PartialApplication application = partialApplication.orElseThrow();
            BoundSignature expectedSignature = partialSignature(application.originalSignature(), application.boundArguments().keySet());
            checkArgument(signature.equals(expectedSignature), "Partially evaluated signature %s does not match expected %s", signature, expectedSignature);
        }
    }

    public BoundSignature originalSignature()
    {
        return partialApplication.map(PartialApplication::originalSignature).orElse(signature);
    }

    public ResolvedFunction withPartialEvaluation(Map<Integer, Constant> boundArguments, Set<Integer> declinedPositions, boolean refinedNeverFails)
    {
        BoundSignature originalSignature = originalSignature();
        PartialApplication application = new PartialApplication(originalSignature, boundArguments, declinedPositions);
        Set<Integer> constantPositions = application.boundArguments().keySet();
        List<Boolean> remainingNullable;
        if (partialApplication.isPresent()) {
            Set<Integer> existingPositions = partialApplication.orElseThrow().boundArguments().keySet();
            checkArgument(
                    constantPositions.containsAll(existingPositions) && constantPositions.size() > existingPositions.size(),
                    "Partial evaluation %s must bind additional arguments beyond %s",
                    constantPositions,
                    existingPositions);
            ImmutableList.Builder<Boolean> nullableBuilder = ImmutableList.builderWithExpectedSize(originalSignature.getArity() - constantPositions.size());
            int remainingIndex = 0;
            for (int position = 0; position < originalSignature.getArity(); position++) {
                if (!existingPositions.contains(position)) {
                    if (!constantPositions.contains(position)) {
                        nullableBuilder.add(functionNullability.isArgumentNullable(remainingIndex));
                    }
                    remainingIndex++;
                }
            }
            remainingNullable = nullableBuilder.build();
        }
        else {
            remainingNullable = remainingElements(functionNullability.getArgumentNullable(), constantPositions);
        }
        BoundSignature partialSignature = partialSignature(originalSignature, constantPositions);
        FunctionNullability partialNullability = new FunctionNullability(
                functionNullability.isReturnNullable(),
                remainingNullable);
        return new ResolvedFunction(
                partialSignature,
                catalogHandle,
                functionId,
                functionKind,
                deterministic,
                this.neverFails || refinedNeverFails,
                partialNullability,
                typeDependencies,
                functionDependencies,
                Optional.of(application));
    }

    public ResolvedFunction withDeclinedPositions(Set<Integer> declinedPositions)
    {
        checkArgument(partialApplication.isPresent(), "Function is not partially evaluated: %s", this);
        PartialApplication application = partialApplication.orElseThrow();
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
                Optional.of(new PartialApplication(application.originalSignature(), application.boundArguments(), declinedPositions)));
    }

    public ResolvedFunction withBoundArguments(Map<Integer, Constant> boundArguments)
    {
        checkArgument(partialApplication.isPresent(), "Function is not partially evaluated: %s", this);
        PartialApplication application = partialApplication.orElseThrow();
        checkArgument(
                boundArguments.keySet().equals(application.boundArguments().keySet()),
                "Bound argument positions %s do not match %s",
                boundArguments.keySet(),
                application.boundArguments().keySet());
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
                Optional.of(new PartialApplication(application.originalSignature(), boundArguments)));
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
        return withBoundArguments(stripped.buildOrThrow());
    }

    public <T> List<T> interleaveArguments(List<T> remainingArguments, Function<Constant, T> boundArgumentConverter)
    {
        if (partialApplication.isEmpty()) {
            return remainingArguments;
        }
        PartialApplication application = partialApplication.orElseThrow();
        int originalArity = application.originalSignature().getArity();
        checkArgument(
                remainingArguments.size() == signature.getArity(),
                "Expected %s remaining arguments for %s, but got %s",
                signature.getArity(),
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

    public static <T> List<T> remainingElements(List<T> items, Set<Integer> excludedPositions)
    {
        ImmutableList.Builder<T> remaining = ImmutableList.builderWithExpectedSize(items.size() - excludedPositions.size());
        for (int index = 0; index < items.size(); index++) {
            if (!excludedPositions.contains(index)) {
                remaining.add(items.get(index));
            }
        }
        return remaining.build();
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

    static CatalogSchemaFunctionName partialFunctionName(CatalogSchemaFunctionName name)
    {
        return new CatalogSchemaFunctionName(name.catalogName(), name.schemaName(), PARTIAL_FUNCTION_PREFIX + name.functionName());
    }

    private static BoundSignature partialSignature(BoundSignature originalSignature, Set<Integer> constantPositions)
    {
        BoundSignature remaining = PartialEvaluationContext.remainingSignature(originalSignature, constantPositions);
        return new BoundSignature(
                partialFunctionName(remaining.getName()),
                remaining.getReturnType(),
                remaining.getArgumentTypes());
    }

    public record PartialApplication(
            BoundSignature originalSignature,
            Map<Integer, Constant> boundArguments,
            Set<Integer> declinedPositions)
    {
        public PartialApplication(BoundSignature originalSignature, Map<Integer, Constant> boundArguments)
        {
            this(originalSignature, boundArguments, ImmutableSet.of());
        }

        public PartialApplication
        {
            requireNonNull(originalSignature, "originalSignature is null");
            requireNonNull(boundArguments, "boundArguments is null");
            requireNonNull(declinedPositions, "declinedPositions is null");
            checkArgument(!boundArguments.isEmpty(), "boundArguments is empty for %s", originalSignature);
            boundArguments = ImmutableSortedMap.copyOf(boundArguments);
            declinedPositions = ImmutableSet.copyOf(declinedPositions);
            int arity = originalSignature.getArity();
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
            for (int position : declinedPositions) {
                checkArgument(position >= 0 && position < arity, "Invalid declined argument position %s for %s", position, originalSignature);
                checkArgument(!boundArguments.containsKey(position), "Declined argument position %s is already bound for %s", position, originalSignature);
            }
        }

        @Override
        public boolean equals(Object object)
        {
            if (this == object) {
                return true;
            }
            if (!(object instanceof PartialApplication other)) {
                return false;
            }
            if (!originalSignature.equals(other.originalSignature)
                    || boundArguments.size() != other.boundArguments.size()
                    || !declinedPositions.equals(other.declinedPositions)) {
                return false;
            }
            for (Entry<Integer, Constant> entry : boundArguments.entrySet()) {
                Constant otherConstant = other.boundArguments.get(entry.getKey());
                if (otherConstant == null || !constantsEqual(entry.getValue(), otherConstant)) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public int hashCode()
        {
            int hash = originalSignature.hashCode();
            for (Entry<Integer, Constant> entry : boundArguments.entrySet()) {
                hash = 31 * hash + entry.getKey().hashCode();
                hash = 31 * hash + hashConstant(entry.getValue());
            }
            hash = 31 * hash + declinedPositions.hashCode();
            return hash;
        }

        private static boolean constantsEqual(Constant left, Constant right)
        {
            return left.getType().equals(right.getType()) &&
                    io.trino.sql.ir.Constant.constantValuesEqual(left.getType(), left.getValue(), right.getValue());
        }

        private static int hashConstant(Constant constant)
        {
            return 31 * constant.getType().hashCode() + io.trino.sql.ir.Constant.constantValueHashCode(constant.getType(), constant.getValue());
        }
    }
}
