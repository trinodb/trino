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

import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableList;
import io.trino.connector.CatalogHandle;
import io.trino.metadata.SignatureBinder.GroundSignature;
import io.trino.spi.TrinoException;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CatalogSchemaFunctionName;
import io.trino.spi.function.FunctionId;
import io.trino.spi.function.FunctionMetadata;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.function.Signature;
import io.trino.spi.function.TypeVariableConstraint;
import io.trino.spi.function.VariableDeclaration;
import io.trino.spi.type.Collation;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.TemplateParameter;
import io.trino.spi.type.Type;
import io.trino.spi.type.TypeDescriptor;
import io.trino.spi.type.TypeManager;
import io.trino.spi.type.TypeParameter;
import io.trino.spi.type.TypeSyntax;
import io.trino.spi.type.TypeTemplate;
import io.trino.spi.type.VarcharType;
import io.trino.sql.analyzer.TypeDescriptorProvider;
import io.trino.type.CharVarcharCoercion;
import io.trino.type.CodePointsType;
import io.trino.type.JoniRegexpType;
import io.trino.type.Re2JRegexpType;
import io.trino.type.collation.Collations;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static com.google.common.base.MoreObjects.toStringHelper;
import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.collect.Iterables.getOnlyElement;
import static io.trino.spi.StandardErrorCode.AMBIGUOUS_FUNCTION_CALL;
import static io.trino.spi.StandardErrorCode.COLLATION_MISMATCH;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_MISSING;
import static io.trino.spi.StandardErrorCode.FUNCTION_NOT_FOUND;
import static io.trino.spi.StandardErrorCode.NOT_SUPPORTED;
import static io.trino.spi.function.FunctionKind.SCALAR;
import static io.trino.sql.analyzer.TypeDescriptorProvider.fromTypeDescriptors;
import static io.trino.type.UnknownType.UNKNOWN;
import static java.lang.String.format;
import static java.util.Collections.nCopies;
import static java.util.Comparator.comparing;
import static java.util.Locale.ENGLISH;
import static java.util.Objects.requireNonNull;

/**
 * Binds an actual call site signature to a function.
 */
class FunctionBinder
{
    // the types a string coerces to that are matched by code point
    private static final Set<String> CODE_POINT_MATCHED = Set.of(
            CodePointsType.NAME.toLowerCase(ENGLISH),
            JoniRegexpType.NAME.toLowerCase(ENGLISH),
            Re2JRegexpType.NAME.toLowerCase(ENGLISH));

    private final Metadata metadata;
    private final TypeManager typeManager;

    public FunctionBinder(Metadata metadata, TypeManager typeManager)
    {
        this.metadata = requireNonNull(metadata, "metadata is null");
        this.typeManager = requireNonNull(typeManager, "typeManager is null");
    }

    CatalogFunctionBinding bindFunction(CharVarcharCoercion charVarcharCoercion, List<TypeDescriptorProvider> parameterTypes, Collection<CatalogFunctionMetadata> candidates, String displayName)
    {
        Optional<CatalogFunctionBinding> match = tryBindFunction(charVarcharCoercion, parameterTypes, candidates);
        if (match.isPresent()) {
            return match.get();
        }
        // the collations of the lambdas' results, which binding records as it analyzes them
        Set<String> lambdaCollations = new TreeSet<>();
        Optional<CatalogFunctionBinding> uncollated = withoutCollations(parameterTypes, lambdaCollations).flatMap(types -> tryBindFunction(charVarcharCoercion, types, candidates));
        if (uncollated.isPresent()) {
            // A character string declared without a collation variable has the default collation,
            // so a declaration that would accept the arguments in it compares them by code point
            if (declaresCollationOf(declaredSignature(uncollated.get(), candidates), parameterTypes)) {
                throw new TrinoException(NOT_SUPPORTED, format(
                        "Function %s does not support collation %s: it takes strings of the ucs_basic collation, which it compares by code point; use COLLATE ucs_basic",
                        displayName,
                        String.join(", ", collations(parameterTypes))));
            }
            // otherwise strings of different collations are bound to one variable, which may be
            // the default collation of a plain varchar argument, or a char argument, which has no
            // collation, is bound with collated strings
            Set<String> conflicting = new TreeSet<>(conflictingCollations(parameterTypes));
            conflicting.addAll(lambdaCollations);
            Optional<String> charArgument = parameterTypes.stream()
                    .filter(parameterType -> !parameterType.hasDependency())
                    .map(TypeDescriptorProvider::getTypeDescriptor)
                    .filter(descriptor -> descriptor.getBase().equals(StandardTypes.CHAR))
                    .map(TypeSyntax::toSql)
                    .findFirst();
            if (conflicting.size() < 2 && charArgument.isPresent()) {
                throw new TrinoException(COLLATION_MISMATCH, format(
                        "Function %s cannot combine a %s argument, which cannot take another collation, with strings of collation %s; cast the char to varchar",
                        displayName,
                        charArgument.get(),
                        String.join(", ", conflicting)));
            }
            throw new TrinoException(COLLATION_MISMATCH, format(
                    "Collations %s of the arguments of function %s conflict; use COLLATE to choose a collation",
                    conflicting,
                    displayName));
        }
        throw functionNotFound(displayName, parameterTypes, candidates);
    }

    /// Binds the arguments to a declaration that accepts their types. A character string declared
    /// without a collation variable has the default collation, so a collated string binds only to
    /// a declaration with a collation variable, or a type variable, at its position.
    Optional<CatalogFunctionBinding> tryBindFunction(CharVarcharCoercion charVarcharCoercion, List<TypeDescriptorProvider> parameterTypes, Collection<CatalogFunctionMetadata> candidates)
    {
        if (candidates.isEmpty()) {
            return Optional.empty();
        }

        List<CatalogFunctionMetadata> exactCandidates = candidates.stream()
                .filter(function -> !function.functionMetadata().getSignature().isGeneric())
                .collect(toImmutableList());

        Optional<CatalogFunctionBinding> match = matchFunctionExact(charVarcharCoercion, exactCandidates, parameterTypes);
        if (match.isPresent()) {
            return match;
        }

        List<CatalogFunctionMetadata> genericCandidates = candidates.stream()
                .filter(function -> function.functionMetadata().getSignature().isGeneric())
                .collect(toImmutableList());

        match = matchFunctionExact(charVarcharCoercion, genericCandidates, parameterTypes);
        if (match.isPresent()) {
            return match;
        }

        return matchFunctionWithCoercion(charVarcharCoercion, candidates, parameterTypes);
    }

    CatalogFunctionBinding bindCoercion(CharVarcharCoercion charVarcharCoercion, GroundSignature signature, Collection<CatalogFunctionMetadata> candidates)
    {
        // coercions are much more common and much simpler than function calls, so we use a custom algorithm
        List<CatalogFunctionMetadata> exactCandidates = candidates.stream()
                .filter(function -> possibleExactCastMatch(signature, function.functionMetadata().getSignature()))
                .collect(toImmutableList());
        for (CatalogFunctionMetadata candidate : exactCandidates) {
            if (canBindSignature(charVarcharCoercion, candidate.functionMetadata().getSignature(), signature)) {
                return toFunctionBinding(candidate, signature);
            }
        }

        // only consider generic genericCandidates
        List<CatalogFunctionMetadata> genericCandidates = candidates.stream()
                .filter(function -> function.functionMetadata().getSignature().isGeneric())
                .collect(toImmutableList());
        for (CatalogFunctionMetadata candidate : genericCandidates) {
            if (canBindSignature(charVarcharCoercion, candidate.functionMetadata().getSignature(), signature)) {
                return toFunctionBinding(candidate, signature);
            }
        }

        throw new TrinoException(FUNCTION_IMPLEMENTATION_MISSING, format("%s not found", signature));
    }

    private boolean canBindSignature(CharVarcharCoercion charVarcharCoercion, Signature declaredSignature, GroundSignature actualSignature)
    {
        // String casts are declared over default-collation types and do not depend on the collation,
        // so a cast to, from, or between collated types binds as the cast between the default types.
        // The bound signature keeps the actual, collated types.
        return new SignatureBinder(metadata, typeManager, declaredSignature, false, charVarcharCoercion)
                .canBind(fromTypeDescriptors(actualSignature.argumentTypes().stream()
                                .map(FunctionBinder::withoutCollation)
                                .collect(toImmutableList())),
                        withoutCollation(actualSignature.returnType()));
    }

    private static Signature declaredSignature(CatalogFunctionBinding binding, Collection<CatalogFunctionMetadata> candidates)
    {
        FunctionId functionId = binding.functionBinding().getFunctionId();
        return candidates.stream()
                .map(CatalogFunctionMetadata::functionMetadata)
                .filter(function -> function.getFunctionId().equals(functionId))
                .map(FunctionMetadata::getSignature)
                .findFirst()
                .orElseThrow();
    }

    // whether a collated string argument is at a position the signature declares in another collation
    private boolean declaresCollationOf(Signature declared, List<TypeDescriptorProvider> parameterTypes)
    {
        List<TypeTemplate> formals = declared.getArgumentTypes();
        for (int i = 0; i < parameterTypes.size() && !formals.isEmpty(); i++) {
            if (!parameterTypes.get(i).hasDependency()
                    && declaresCollationOf(declared, formals.get(Math.min(i, formals.size() - 1)), typeManager.getType(parameterTypes.get(i).getTypeDescriptor()))) {
                return true;
            }
        }
        return false;
    }

    // a collated string at a position that accepts only another collation: a plain varchar, or a
    // collation variable the function compares in a fixed collation
    private static boolean declaresCollationOf(Signature declared, TypeTemplate formal, Type type)
    {
        if (!(formal instanceof TypeTemplate.TypeApplication(String base, List<TemplateParameter> parameters))) {
            return false;
        }
        if (type instanceof VarcharType varchar && CODE_POINT_MATCHED.contains(base.toLowerCase(ENGLISH))) {
            // a pattern or the characters to trim are matched by code point
            return !varchar.getCollation().isDefault();
        }
        if (type instanceof VarcharType varchar) {
            return !varchar.getCollation().isDefault()
                    && parameters.stream().noneMatch(parameter -> (parameter instanceof TemplateParameter.TextVariable(String name) && comparedIn(declared, name).isEmpty())
                    || (parameter instanceof TemplateParameter.TextArgument(String value) && value.equals(varchar.getCollation().name())));
        }
        List<TypeTemplate> nested = parameters.stream()
                .filter(TemplateParameter.TypeArgument.class::isInstance)
                .map(parameter -> ((TemplateParameter.TypeArgument) parameter).type())
                .toList();
        List<Type> nestedTypes = type.getTypeParameters();
        if (!base.equalsIgnoreCase(type.getTypeDescriptor().getBase()) || nested.size() != nestedTypes.size()) {
            return false;
        }
        for (int i = 0; i < nested.size(); i++) {
            if (declaresCollationOf(declared, nested.get(i), nestedTypes.get(i))) {
                return true;
            }
        }
        return false;
    }

    private static Optional<String> comparedIn(Signature declared, String variable)
    {
        return declared.getVariables().stream()
                .filter(declaration -> declaration instanceof VariableDeclaration.CollationVariable(String name, boolean _, Optional<String> _) && name.equalsIgnoreCase(variable))
                .map(declaration -> ((VariableDeclaration.CollationVariable) declaration).comparedIn())
                .flatMap(Optional::stream)
                .findFirst();
    }

    // the collations of the collated strings in the arguments
    private Set<String> collations(List<TypeDescriptorProvider> parameterTypes)
    {
        Set<String> collations = new LinkedHashSet<>();
        for (TypeDescriptorProvider parameterType : parameterTypes) {
            if (!parameterType.hasDependency()) {
                addCollations(typeManager.getType(parameterType.getTypeDescriptor()), collations, false);
            }
        }
        return collations;
    }

    // the collations of the arguments' strings, sorted, including the default collation of a
    // plain varchar argument
    private Set<String> conflictingCollations(List<TypeDescriptorProvider> parameterTypes)
    {
        Set<String> collations = new TreeSet<>();
        for (TypeDescriptorProvider parameterType : parameterTypes) {
            if (!parameterType.hasDependency()) {
                addCollations(typeManager.getType(parameterType.getTypeDescriptor()), collations, true);
            }
        }
        return collations;
    }

    private static void addCollations(Type type, Set<String> collations, boolean includeDefault)
    {
        if (type instanceof VarcharType varchar && (includeDefault || !varchar.getCollation().isDefault())) {
            collations.add(varchar.getCollation().name());
        }
        type.getTypeParameters().forEach(parameter -> addCollations(parameter, collations, includeDefault));
    }

    /// The arguments with the collation removed from character string types, or empty when no argument
    /// is collated and none is a lambda. A lambda's result, which is known only when binding analyzes
    /// it, has its collations removed then, and they are added to `lambdaCollations`.
    private Optional<List<TypeDescriptorProvider>> withoutCollations(List<TypeDescriptorProvider> parameterTypes, Set<String> lambdaCollations)
    {
        boolean collated = false;
        ImmutableList.Builder<TypeDescriptorProvider> uncollated = ImmutableList.builder();
        for (TypeDescriptorProvider parameterType : parameterTypes) {
            if (parameterType.hasDependency()) {
                collated = true;
                uncollated.add(new TypeDescriptorProvider(lambdaParameters -> {
                    TypeDescriptor result = parameterType.getTypeDescriptor(lambdaParameters);
                    addCollations(typeManager.getType(result), lambdaCollations, false);
                    return Collations.withoutCollations(result);
                }));
                continue;
            }
            TypeDescriptor descriptor = parameterType.getTypeDescriptor();
            TypeDescriptor withoutCollation = Collations.withoutCollations(descriptor);
            if (!withoutCollation.equals(descriptor)) {
                collated = true;
                uncollated.add(new TypeDescriptorProvider(withoutCollation));
            }
            else {
                uncollated.add(parameterType);
            }
        }
        if (!collated) {
            return Optional.empty();
        }
        return Optional.of(uncollated.build());
    }

    /// The descriptor of a character string type with its collation removed, or the descriptor itself.
    static TypeDescriptor withoutCollation(TypeDescriptor descriptor)
    {
        if (descriptor.getBase().equals(StandardTypes.VARCHAR)
                && descriptor.getParameters().size() == 2
                && descriptor.getParameters().get(1) instanceof TypeParameter.Text) {
            return new TypeDescriptor(descriptor.getBase(), descriptor.getParameters().getFirst());
        }
        return descriptor;
    }

    private static boolean possibleExactCastMatch(GroundSignature signature, Signature declaredSignature)
    {
        if (declaredSignature.isGeneric()) {
            return false;
        }
        if (!declaredSignature.getReturnType().baseName().equalsIgnoreCase(signature.returnType().getBase())) {
            return false;
        }
        return declaredSignature.getArgumentTypes().getFirst().baseName().equalsIgnoreCase(signature.argumentTypes().getFirst().getBase());
    }

    private Optional<CatalogFunctionBinding> matchFunctionExact(CharVarcharCoercion charVarcharCoercion, List<CatalogFunctionMetadata> candidates, List<TypeDescriptorProvider> actualParameters)
    {
        return matchFunction(charVarcharCoercion, candidates, actualParameters, false);
    }

    private Optional<CatalogFunctionBinding> matchFunctionWithCoercion(CharVarcharCoercion charVarcharCoercion, Collection<CatalogFunctionMetadata> candidates, List<TypeDescriptorProvider> actualParameters)
    {
        return matchFunction(charVarcharCoercion, candidates, actualParameters, true);
    }

    private Optional<CatalogFunctionBinding> matchFunction(CharVarcharCoercion charVarcharCoercion, Collection<CatalogFunctionMetadata> candidates, List<TypeDescriptorProvider> parameters, boolean coercionAllowed)
    {
        List<ApplicableFunction> applicableFunctions = identifyApplicableFunctions(charVarcharCoercion, candidates, parameters, coercionAllowed);
        if (applicableFunctions.isEmpty()) {
            return Optional.empty();
        }

        if (coercionAllowed) {
            applicableFunctions = selectMostSpecificFunctions(charVarcharCoercion, applicableFunctions, parameters);
            checkState(!applicableFunctions.isEmpty(), "at least single function must be left");
        }
        else if (applicableFunctions.size() > 1) {
            // generic declarations can each bind the arguments exactly, as f(T) and f(array(E)) do
            // for an array: one strictly more specific than the others is chosen, and the call is
            // ambiguous without one, whatever the order of the candidates
            applicableFunctions = selectStrictlyMostSpecificFunctions(charVarcharCoercion, applicableFunctions);
        }

        if (applicableFunctions.size() == 1) {
            ApplicableFunction applicableFunction = getOnlyElement(applicableFunctions);
            return Optional.of(toFunctionBinding(applicableFunction.function(), applicableFunction.boundSignature()));
        }

        StringBuilder errorMessageBuilder = new StringBuilder();
        errorMessageBuilder.append("Could not choose a best candidate operator. Explicit type casts must be added.\n");
        errorMessageBuilder.append("Actual types: (");
        Joiner.on(", ").appendTo(errorMessageBuilder, parameters.stream()
                .map(parameter -> parameter.hasDependency() ? "<function>" : TypeSyntax.toSql(parameter.getTypeDescriptor()))
                .toList());
        errorMessageBuilder.append(")\n");
        errorMessageBuilder.append("Candidates are:\n");
        for (ApplicableFunction function : applicableFunctions) {
            errorMessageBuilder.append("\t * ");
            GroundSignature signature = function.boundSignature();
            errorMessageBuilder.append(signature.argumentTypes().stream()
                    .map(TypeSyntax::toSql)
                    .collect(Collectors.joining(",", "(", "):")));
            errorMessageBuilder.append(TypeSyntax.toSql(signature.returnType()));
            errorMessageBuilder.append("\n");
        }
        throw new TrinoException(AMBIGUOUS_FUNCTION_CALL, errorMessageBuilder.toString());
    }

    private List<ApplicableFunction> identifyApplicableFunctions(CharVarcharCoercion charVarcharCoercion, Collection<CatalogFunctionMetadata> candidates, List<TypeDescriptorProvider> actualParameters, boolean allowCoercion)
    {
        ImmutableList.Builder<ApplicableFunction> applicableFunctions = ImmutableList.builder();
        for (CatalogFunctionMetadata function : candidates) {
            new SignatureBinder(metadata, typeManager, function.functionMetadata().getSignature(), allowCoercion, charVarcharCoercion)
                    .bind(actualParameters)
                    .ifPresent(signature -> applicableFunctions.add(new ApplicableFunction(function, signature)));
        }
        return applicableFunctions.build();
    }

    private List<ApplicableFunction> selectMostSpecificFunctions(CharVarcharCoercion charVarcharCoercion, List<ApplicableFunction> applicableFunctions, List<TypeDescriptorProvider> parameters)
    {
        checkArgument(!applicableFunctions.isEmpty());

        List<ApplicableFunction> mostSpecificFunctions = selectMostSpecificFunctions(charVarcharCoercion, applicableFunctions);
        if (mostSpecificFunctions.size() <= 1) {
            return mostSpecificFunctions;
        }

        Optional<List<Type>> optionalParameterTypes = toTypes(parameters);
        if (optionalParameterTypes.isEmpty()) {
            // give up and return all remaining matches
            return mostSpecificFunctions;
        }

        List<Type> parameterTypes = optionalParameterTypes.get();
        if (!someParameterIsUnknown(parameterTypes)) {
            // give up and return all remaining matches
            return mostSpecificFunctions;
        }

        // look for functions that only cast the unknown arguments
        List<ApplicableFunction> unknownOnlyCastFunctions = getUnknownOnlyCastFunctions(applicableFunctions, parameterTypes);
        if (!unknownOnlyCastFunctions.isEmpty()) {
            mostSpecificFunctions = unknownOnlyCastFunctions;
            if (mostSpecificFunctions.size() == 1) {
                return mostSpecificFunctions;
            }
        }

        // If the return type for all the selected function is the same, and the parameters are declared as RETURN_NULL_ON_NULL, then
        // all the functions are semantically the same. We can return just any of those.
        if (returnTypeIsTheSame(mostSpecificFunctions) && allReturnNullOnGivenInputTypes(mostSpecificFunctions, parameterTypes)) {
            // make it deterministic
            ApplicableFunction selectedFunction = mostSpecificFunctions.stream()
                    .max(comparing(Object::toString))
                    .orElseThrow();
            return ImmutableList.of(selectedFunction);
        }

        return mostSpecificFunctions;
    }

    private List<ApplicableFunction> selectMostSpecificFunctions(CharVarcharCoercion charVarcharCoercion, List<ApplicableFunction> candidates)
    {
        // Provided `isMoreSpecificThan` is a partial order relation, this finds all the minimum values among candidates.
        // TODO Warning: `isMoreSpecificThan` compares bound signature of the left with declared signature of the right (asymmetric) and it is *not* proper partial order relation.
        //  the result depends on candidates order, and order in which `isMoreSpecificThan` is applied, except where
        //  two candidates bind each other and one declaration is more specific than the other.

        List<ApplicableFunction> representatives = new ArrayList<>();

        for (ApplicableFunction current : candidates) {
            if (representatives.removeIf(representative -> isMoreSpecificThan(charVarcharCoercion, current, representative))) {
                representatives.add(current);
                continue;
            }
            if (representatives.stream().anyMatch(representative -> isMoreSpecificThan(charVarcharCoercion, representative, current))) {
                // Current is less specific than one of the retained representatives.
                continue;
            }
            representatives.add(current);
        }

        return representatives;
    }

    // the candidates that no other candidate is strictly more specific than, which does not depend
    // on the order of the candidates
    private List<ApplicableFunction> selectStrictlyMostSpecificFunctions(CharVarcharCoercion charVarcharCoercion, List<ApplicableFunction> candidates)
    {
        return candidates.stream()
                .filter(candidate -> candidates.stream()
                        .noneMatch(other -> other != candidate && isStrictlyMoreSpecificThan(charVarcharCoercion, other, candidate)))
                .collect(toImmutableList());
    }

    private boolean isStrictlyMoreSpecificThan(CharVarcharCoercion charVarcharCoercion, ApplicableFunction left, ApplicableFunction right)
    {
        return isMoreSpecificThan(charVarcharCoercion, left, right) && !isMoreSpecificThan(charVarcharCoercion, right, left);
    }

    private static boolean someParameterIsUnknown(List<Type> parameters)
    {
        return parameters.stream().anyMatch(type -> type.equals(UNKNOWN));
    }

    private List<ApplicableFunction> getUnknownOnlyCastFunctions(List<ApplicableFunction> applicableFunction, List<Type> actualParameters)
    {
        return applicableFunction.stream()
                .filter(function -> onlyCastsUnknown(function, actualParameters))
                .collect(toImmutableList());
    }

    private boolean onlyCastsUnknown(ApplicableFunction applicableFunction, List<Type> actualParameters)
    {
        List<Type> boundTypes = applicableFunction.boundSignature().argumentTypes().stream()
                .map(typeManager::getType)
                .collect(toImmutableList());
        checkState(actualParameters.size() == boundTypes.size(), "type lists are of different lengths");
        for (int i = 0; i < actualParameters.size(); i++) {
            if (!boundTypes.get(i).equals(actualParameters.get(i)) && actualParameters.get(i) != UNKNOWN) {
                return false;
            }
        }
        return true;
    }

    private boolean returnTypeIsTheSame(List<ApplicableFunction> applicableFunctions)
    {
        Set<TypeDescriptor> returnTypes = applicableFunctions.stream()
                .map(function -> function.boundSignature().returnType())
                .collect(Collectors.toSet());
        return returnTypes.size() == 1;
    }

    private static boolean allReturnNullOnGivenInputTypes(List<ApplicableFunction> applicableFunctions, List<Type> parameters)
    {
        return applicableFunctions.stream().allMatch(x -> returnsNullOnGivenInputTypes(x, parameters));
    }

    private static boolean returnsNullOnGivenInputTypes(ApplicableFunction applicableFunction, List<Type> parameterTypes)
    {
        FunctionMetadata function = applicableFunction.functionMetadata();

        // Window and Aggregation functions have fixed semantic where NULL values are always skipped
        if (function.getKind() != SCALAR) {
            return true;
        }

        FunctionNullability functionNullability = function.getFunctionNullability();
        for (int i = 0; i < parameterTypes.size(); i++) {
            // if the argument value is always null and the function argument is not nullable, the function will always return null
            if (parameterTypes.get(i).equals(UNKNOWN) && !functionNullability.isArgumentNullable(i)) {
                return true;
            }
        }
        return false;
    }

    private Optional<List<Type>> toTypes(List<TypeDescriptorProvider> typeDescriptorProviders)
    {
        ImmutableList.Builder<Type> resultBuilder = ImmutableList.builder();
        for (TypeDescriptorProvider typeDescriptorProvider : typeDescriptorProviders) {
            if (typeDescriptorProvider.hasDependency()) {
                return Optional.empty();
            }
            resultBuilder.add(typeManager.getType(typeDescriptorProvider.getTypeDescriptor()));
        }
        return Optional.of(resultBuilder.build());
    }

    /**
     * One method is more specific than another if invocation handled by the first method could be passed on to the other one
     */
    private boolean isMoreSpecificThan(CharVarcharCoercion charVarcharCoercion, ApplicableFunction left, ApplicableFunction right)
    {
        if (!bindsDeclaredSignature(charVarcharCoercion, left, right)) {
            return false;
        }
        if (bindsDeclaredSignature(charVarcharCoercion, right, left)) {
            // each binds the other, as a declaration over a type variable and one over a type it
            // accepts do, such as f(T) and f(varchar) for a varchar argument: the declarations decide
            // when one is more specific, so that choice does not depend on the order of the
            // candidates; otherwise each counts as more specific than the other, as before, so this
            // comparison never makes a call ambiguous that was not
            return compareDeclarations(left.declaredSignature(), right.declaredSignature()) != Specificity.LESS_SPECIFIC;
        }
        return true;
    }

    private boolean bindsDeclaredSignature(CharVarcharCoercion charVarcharCoercion, ApplicableFunction left, ApplicableFunction right)
    {
        List<TypeDescriptorProvider> resolvedTypes = fromTypeDescriptors(left.boundSignature().argumentTypes());
        return new SignatureBinder(metadata, typeManager, right.declaredSignature(), true, charVarcharCoercion)
                .canBind(resolvedTypes);
    }

    private enum Specificity
    {
        MORE_SPECIFIC,
        LESS_SPECIFIC,
        EQUIVALENT,
        INCOMPARABLE;

        // a partial order: declarations that each are more specific in some respect are incomparable

        Specificity combine(Specificity other)
        {
            if (this == INCOMPARABLE || other == INCOMPARABLE) {
                return INCOMPARABLE;
            }
            if (this == EQUIVALENT) {
                return other;
            }
            if (other == EQUIVALENT || other == this) {
                return this;
            }
            return INCOMPARABLE;
        }
    }

    // Whether one declaration accepts a subset of the argument lists the other accepts, following
    // the type solver's structural specificity: a declaration is more specific where it names a type
    // that the other declares as a type variable. Arguments the other requires to agree, as
    // f(T, T) requires of its arguments, constrain it in a way that naming a type does not, so a
    // declaration that does not require them to agree, such as f(bigint, U), is incomparable to
    // it. Requiring agreement alone does not make a declaration more specific: f(T, T) and
    // f(T, U) remain ambiguous, as they are without this comparison.
    private static Specificity compareDeclarations(Signature left, Signature right)
    {
        List<TypeTemplate> leftTypes = left.getArgumentTypes();
        List<TypeTemplate> rightTypes = right.getArgumentTypes();
        if (leftTypes.size() != rightTypes.size()) {
            return Specificity.INCOMPARABLE;
        }
        Set<String> leftVariables = typeVariables(left);
        Set<String> rightVariables = typeVariables(right);
        if (constrained(left) || constrained(right)) {
            // a constraint on a variable, such as orderable, restricts it in a way that naming a type
            // elsewhere does not, so f(bigint, T) and f(U, V) with V orderable are not ordered;
            // the comparison decides only between unconstrained variables
            return Specificity.INCOMPARABLE;
        }
        Specificity result = Specificity.EQUIVALENT;
        for (int i = 0; i < leftTypes.size() && result != Specificity.INCOMPARABLE; i++) {
            result = result.combine(compareTypes(leftTypes.get(i), rightTypes.get(i), leftVariables, rightVariables));
        }
        if (result == Specificity.EQUIVALENT) {
            return Specificity.INCOMPARABLE;
        }
        // a declaration more specific in its types must also require every agreement the other does
        Specificity agreement = compareEqualityPatterns(equalityPatterns(leftTypes, leftVariables), equalityPatterns(rightTypes, rightVariables));
        if (agreement == Specificity.EQUIVALENT || agreement == result) {
            return result;
        }
        return Specificity.INCOMPARABLE;
    }

    private static Specificity compareTypes(TypeTemplate left, TypeTemplate right, Set<String> leftVariables, Set<String> rightVariables)
    {
        boolean leftVariable = left instanceof TypeTemplate.TypeVariable(String name) && leftVariables.contains(name);
        boolean rightVariable = right instanceof TypeTemplate.TypeVariable(String name) && rightVariables.contains(name);
        if (leftVariable && rightVariable) {
            return Specificity.EQUIVALENT;
        }
        if (leftVariable) {
            return Specificity.LESS_SPECIFIC;
        }
        if (rightVariable) {
            return Specificity.MORE_SPECIFIC;
        }
        if (!(left instanceof TypeTemplate.TypeApplication(String leftBase, List<TemplateParameter> declaredLeftParameters))
                || !(right instanceof TypeTemplate.TypeApplication(String rightBase, List<TemplateParameter> declaredRightParameters))
                || !leftBase.equalsIgnoreCase(rightBase)) {
            return left.equals(right) ? Specificity.EQUIVALENT : Specificity.INCOMPARABLE;
        }
        List<TemplateParameter> leftParameters = withDeclaredCollation(leftBase, declaredLeftParameters);
        List<TemplateParameter> rightParameters = withDeclaredCollation(rightBase, declaredRightParameters);
        if (leftParameters.size() != rightParameters.size()) {
            return left.equals(right) ? Specificity.EQUIVALENT : Specificity.INCOMPARABLE;
        }
        Specificity result = Specificity.EQUIVALENT;
        for (int i = 0; i < leftParameters.size() && result != Specificity.INCOMPARABLE; i++) {
            if (leftParameters.get(i) instanceof TemplateParameter.TypeArgument(_, TypeTemplate leftType)
                    && rightParameters.get(i) instanceof TemplateParameter.TypeArgument(_, TypeTemplate rightType)) {
                result = result.combine(compareTypes(leftType, rightType, leftVariables, rightVariables));
            }
            else if (leftParameters.get(i) instanceof TemplateParameter.TextArgument && rightParameters.get(i) instanceof TemplateParameter.TextVariable) {
                // a fixed collation accepts only the strings of that collation, which a collation
                // variable also accepts, as a named type is to a type variable: f(varchar(x)) is
                // more specific than f(varchar(x) COLLATE c)
                result = result.combine(Specificity.MORE_SPECIFIC);
            }
            else if (leftParameters.get(i) instanceof TemplateParameter.TextVariable && rightParameters.get(i) instanceof TemplateParameter.TextArgument) {
                result = result.combine(Specificity.LESS_SPECIFIC);
            }
            else if (!leftParameters.get(i).equals(rightParameters.get(i))) {
                // numeric parameters, and collation variables or collations that differ, are not
                // compared, so different ones leave the declarations undecided rather than ordered
                // by their type parameters alone
                result = Specificity.INCOMPARABLE;
            }
        }
        return result;
    }

    // a character string declared without a collation has the default one, which a declaration may
    // also spell, as varchar(x) COLLATE ucs_basic
    private static List<TemplateParameter> withDeclaredCollation(String base, List<TemplateParameter> parameters)
    {
        if (base.equalsIgnoreCase(StandardTypes.VARCHAR) && parameters.size() == 1) {
            return ImmutableList.<TemplateParameter>builder()
                    .addAll(parameters)
                    .add(new TemplateParameter.TextArgument(Collation.UCS_BASIC.name()))
                    .build();
        }
        return parameters;
    }

    // a declaration whose arguments must agree wherever the other's must, and somewhere else too,
    // accepts fewer argument lists
    private static Specificity compareEqualityPatterns(Set<Set<List<Integer>>> left, Set<Set<List<Integer>>> right)
    {
        boolean leftImpliesRight = implies(left, right);
        boolean rightImpliesLeft = implies(right, left);
        if (leftImpliesRight && rightImpliesLeft) {
            return Specificity.EQUIVALENT;
        }
        if (leftImpliesRight) {
            return Specificity.MORE_SPECIFIC;
        }
        if (rightImpliesLeft) {
            return Specificity.LESS_SPECIFIC;
        }
        return Specificity.INCOMPARABLE;
    }

    // whether the positions each of the other's variables ties together are also tied together
    private static boolean implies(Set<Set<List<Integer>>> patterns, Set<Set<List<Integer>>> other)
    {
        return other.stream().allMatch(positions -> patterns.stream().anyMatch(tied -> tied.containsAll(positions)));
    }

    // the sets of positions, as paths from an argument through nested type parameters, that each
    // type variable occurring more than once ties together
    private static Set<Set<List<Integer>>> equalityPatterns(List<TypeTemplate> types, Set<String> variables)
    {
        Map<String, Set<List<Integer>>> occurrences = new HashMap<>();
        for (int i = 0; i < types.size(); i++) {
            collectOccurrences(types.get(i), ImmutableList.of(i), variables, occurrences);
        }
        return occurrences.values().stream()
                .filter(positions -> positions.size() > 1)
                .collect(toImmutableSet());
    }

    private static void collectOccurrences(TypeTemplate type, List<Integer> path, Set<String> variables, Map<String, Set<List<Integer>>> occurrences)
    {
        switch (type) {
            case TypeTemplate.TypeVariable(String name) -> {
                if (variables.contains(name)) {
                    occurrences.computeIfAbsent(name, _ -> new HashSet<>()).add(path);
                }
            }
            case TypeTemplate.TypeApplication(String _, List<TemplateParameter> parameters) -> {
                for (int i = 0; i < parameters.size(); i++) {
                    if (parameters.get(i) instanceof TemplateParameter.TypeArgument(_, TypeTemplate nested)) {
                        collectOccurrences(nested, ImmutableList.<Integer>builder().addAll(path).add(i).build(), variables, occurrences);
                    }
                }
            }
        }
    }

    // whether a declaration constrains a type variable beyond binding it
    private static boolean constrained(Signature signature)
    {
        return signature.getTypeVariableConstraints().stream()
                .anyMatch(constraint -> constraint.isComparableRequired()
                        || constraint.isOrderableRequired()
                        || constraint.isRowType()
                        || !constraint.getCastableTo().isEmpty()
                        || !constraint.getCastableFrom().isEmpty());
    }

    private static Set<String> typeVariables(Signature signature)
    {
        return signature.getTypeVariableConstraints().stream()
                .map(TypeVariableConstraint::getName)
                .collect(toImmutableSet());
    }

    private CatalogFunctionBinding toFunctionBinding(CatalogFunctionMetadata functionMetadata, GroundSignature signature)
    {
        BoundSignature boundSignature = new BoundSignature(
                new CatalogSchemaFunctionName(
                        functionMetadata.catalogHandle().getCatalogName().toString(),
                        functionMetadata.schemaName(),
                        functionMetadata.functionMetadata().getCanonicalName()),
                typeManager.getType(signature.returnType()),
                signature.argumentTypes().stream()
                        .map(typeManager::getType)
                        .collect(toImmutableList()));
        return new CatalogFunctionBinding(
                functionMetadata.catalogHandle(),
                bindFunctionMetadata(boundSignature, functionMetadata.functionMetadata()),
                SignatureBinder.bindFunction(
                        functionMetadata.functionMetadata().getFunctionId(),
                        functionMetadata.functionMetadata().getSignature(),
                        boundSignature));
    }

    private static FunctionMetadata bindFunctionMetadata(BoundSignature signature, FunctionMetadata functionMetadata)
    {
        FunctionMetadata.Builder newMetadata = FunctionMetadata.builder(functionMetadata.getCanonicalName(), functionMetadata.getKind())
                .functionId(functionMetadata.getFunctionId())
                .signature(signature.toSignature())
                .description(functionMetadata.getDescription());

        functionMetadata.getNames().forEach(newMetadata::alias);

        if (functionMetadata.isHidden()) {
            newMetadata.hidden();
        }
        if (!functionMetadata.isDeterministic()) {
            newMetadata.nondeterministic();
        }
        newMetadata.neverFails(functionMetadata.getNeverFails());
        if (functionMetadata.isDeprecated()) {
            newMetadata.deprecated();
        }
        if (functionMetadata.getFunctionNullability().isReturnNullable()) {
            newMetadata.nullable();
        }

        // specialize function metadata to resolvedFunction
        List<Boolean> argumentNullability = functionMetadata.getFunctionNullability().getArgumentNullable();
        if (functionMetadata.getSignature().isVariableArity()) {
            List<Boolean> fixedArgumentNullability = argumentNullability.subList(0, argumentNullability.size() - 1);
            int variableArgumentCount = signature.getArgumentTypes().size() - fixedArgumentNullability.size();
            argumentNullability = ImmutableList.<Boolean>builder()
                    .addAll(fixedArgumentNullability)
                    .addAll(nCopies(variableArgumentCount, argumentNullability.getLast()))
                    .build();
        }
        newMetadata.argumentNullability(argumentNullability);

        return newMetadata.build();
    }

    static TrinoException functionNotFound(String name, List<TypeDescriptorProvider> parameterTypes, Collection<CatalogFunctionMetadata> candidates)
    {
        if (candidates.isEmpty()) {
            return new TrinoException(FUNCTION_NOT_FOUND, format("Function '%s' not registered", name));
        }

        Set<String> expectedParameters = new TreeSet<>();
        for (CatalogFunctionMetadata function : candidates) {
            String arguments = function.functionMetadata().getSignature().getArgumentTypes().stream()
                    .map(TypeSyntax::toSql)
                    .collect(Collectors.joining(", "));
            String constraints = function.functionMetadata().getSignature().getTypeVariableConstraints().stream()
                    .map(TypeVariableConstraint::toSql)
                    .collect(Collectors.joining(", "));
            expectedParameters.add(format("%s(%s) %s", name, arguments, constraints).stripTrailing());
        }

        String parameters = parameterTypes.stream()
                .map(parameter -> parameter.hasDependency() ? "<function>" : TypeSyntax.toSql(parameter.getTypeDescriptor()))
                .collect(Collectors.joining(", "));
        String expected = Joiner.on(", ").join(expectedParameters);
        String message = format("Unexpected parameters (%s) for function %s. Expected: %s", parameters, name, expected);
        return new TrinoException(FUNCTION_NOT_FOUND, message);
    }

    private record ApplicableFunction(CatalogFunctionMetadata function, GroundSignature boundSignature)
    {
        public FunctionMetadata functionMetadata()
        {
            return function.functionMetadata();
        }

        public Signature declaredSignature()
        {
            return function.functionMetadata().getSignature();
        }

        @Override
        public String toString()
        {
            return toStringHelper(this)
                    .add("declaredSignature", function.functionMetadata().getSignature())
                    .add("boundSignature", boundSignature)
                    .toString();
        }
    }

    /**
     * Represents a function that has been bound to actual types.
     *
     * @param catalogHandle handle to the catalog containing the function
     * @param boundFunctionMetadata metadata for the function with type parameters replaced with actual types
     * @param functionBinding function binding containing function id, signature, and bound type parameters
     */
    record CatalogFunctionBinding(CatalogHandle catalogHandle, FunctionMetadata boundFunctionMetadata, FunctionBinding functionBinding)
    {
        CatalogFunctionBinding
        {
            requireNonNull(catalogHandle, "catalogHandle is null");
            requireNonNull(boundFunctionMetadata, "boundFunctionMetadata is null");
            requireNonNull(functionBinding, "functionBinding is null");
        }
    }
}
