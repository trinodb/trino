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
import com.google.common.collect.Sets;
import io.trino.operator.ParametricImplementationsGroup;
import io.trino.operator.annotations.FunctionsParserHelper;
import io.trino.operator.annotations.ImplementationDependency;
import io.trino.operator.annotations.LiteralImplementationDependency;
import io.trino.operator.scalar.ScalarHeader;
import io.trino.operator.scalar.annotations.ParametricScalarImplementation.ParametricScalarImplementationChoice;
import io.trino.operator.scalar.annotations.ParametricScalarPartialEvaluation.ParametricPartialEvaluator;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.ConstantArgument;
import io.trino.spi.function.FunctionDependencyDeclaration;
import io.trino.spi.function.FunctionDependencyDeclaration.CastDependency;
import io.trino.spi.function.FunctionDependencyDeclaration.FunctionDependency;
import io.trino.spi.function.FunctionDependencyDeclaration.FunctionDependencyDeclarationBuilder;
import io.trino.spi.function.FunctionDependencyDeclaration.OperatorDependency;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.function.InvocationConvention.InvocationReturnConvention;
import io.trino.spi.function.PartialEvaluation;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.PartialEvaluator;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.ScalarFunctionAdapter;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeVariableConstraint;
import io.trino.spi.function.VariableDeclaration;
import io.trino.spi.type.NumericExpression;
import io.trino.spi.type.TemplateParameter;
import io.trino.spi.type.TypeTemplate;

import java.lang.invoke.MethodHandle;
import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.lang.reflect.ParameterizedType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.ImmutableMap.toImmutableMap;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static com.google.common.primitives.Primitives.wrap;
import static io.trino.operator.scalar.annotations.ParametricScalarImplementation.allImplementations;
import static io.trino.operator.scalar.annotations.ScalarFromAnnotationsParser.parseImplementations;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BOXED_NULLABLE;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.FUNCTION;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.NULLABLE_RETURN;
import static io.trino.util.Failures.checkCondition;
import static io.trino.util.Reflection.methodHandle;
import static java.lang.reflect.Modifier.isPublic;
import static java.lang.reflect.Modifier.isStatic;
import static java.util.Comparator.comparing;
import static java.util.function.Function.identity;

final class PartialEvaluationParser
{
    private PartialEvaluationParser() {}

    static List<Method> findPartialEvaluatorMethods(Class<?> clazz)
    {
        return FunctionsParserHelper.findPublicMethodsWithAnnotation(clazz, PartialEvaluator.class);
    }

    static List<Class<?>> findPartialEvaluationClasses(Class<?> clazz)
    {
        return Arrays.stream(clazz.getDeclaredClasses())
                .filter(nestedClass -> nestedClass.isAnnotationPresent(PartialEvaluation.class))
                .sorted(comparing(Class::getName))
                .collect(toImmutableList());
    }

    static void validateNestedImplementationClass(Class<?> implementationClass)
    {
        checkArgument(
                isPublic(implementationClass.getModifiers()) && isStatic(implementationClass.getModifiers()),
                "Nested implementation class [%s] must be public and static",
                implementationClass.getName());
    }

    static ParsedPartialEvaluation parsePartialEvaluationClass(
            Class<?> partialEvaluationClass,
            List<ScalarHeader> headers)
    {
        Constructor<?> constructor = findPartialEvaluationConstructor(partialEvaluationClass);
        Set<Integer> constantPositions = new LinkedHashSet<>();
        Map<Integer, Class<?>> constantParameterTypes = new LinkedHashMap<>();
        for (Parameter parameter : constructor.getParameters()) {
            ConstantArgument constantArgument = parameter.getAnnotation(ConstantArgument.class);
            if (constantArgument == null) {
                continue;
            }
            int position = constantArgument.value();
            checkArgument(position >= 0, "@ConstantArgument position %s is negative in class [%s]", position, partialEvaluationClass.getName());
            checkArgument(constantPositions.add(position), "@ConstantArgument position %s is declared more than once in class [%s]", position, partialEvaluationClass.getName());
            constantParameterTypes.put(position, parameter.getType());
        }
        checkArgument(!constantPositions.isEmpty(), "@PartialEvaluation class [%s] must declare a public constructor with at least one @ConstantArgument parameter", partialEvaluationClass.getName());

        List<Method> implementationMethods = findImplementationMethods(partialEvaluationClass);
        for (Method method : implementationMethods) {
            checkArgument(!isStatic(method.getModifiers()), "@PartialEvaluation implementation method [%s] must not be static", method);
        }

        PartialEvaluation annotation = partialEvaluationClass.getAnnotation(PartialEvaluation.class);
        ParametricImplementationsGroup<ParametricScalarImplementation> implementations = parseImplementations(
                implementationMethods,
                Optional.of(constructor),
                true);
        validateAdaptableChoices(partialEvaluationClass, implementations);
        List<Method> partialEvaluatorMethods = findPartialEvaluatorMethods(partialEvaluationClass);
        return new ParsedPartialEvaluation(
                partialEvaluationClass,
                headers,
                annotation.perInstance(),
                annotation.neverFails(),
                ImmutableSet.copyOf(constantPositions),
                constantParameterTypes,
                implementations,
                partialEvaluatorMethods);
    }

    static Optional<String> checkCanonicalCompatibility(
            ParsedPartialEvaluation partialEvaluation,
            Signature canonicalSignature,
            FunctionNullability canonicalNullability,
            ParametricImplementationsGroup<ParametricScalarImplementation> canonicalImplementations)
    {
        int argumentCount = canonicalSignature.getArgumentTypes().size();
        for (int position : partialEvaluation.constantPositions()) {
            if (position < 0 || position >= argumentCount) {
                return Optional.of("@ConstantArgument position %s is outside canonical signature %s".formatted(position, canonicalSignature));
            }
        }

        ImmutableList.Builder<TypeTemplate> expectedArguments = ImmutableList.builder();
        ImmutableList.Builder<Boolean> expectedNullability = ImmutableList.builder();
        for (int index = 0; index < argumentCount; index++) {
            if (!partialEvaluation.constantPositions().contains(index)) {
                expectedArguments.add(canonicalSignature.getArgumentTypes().get(index));
                expectedNullability.add(canonicalNullability.isArgumentNullable(index));
            }
        }

        Signature remainingSignature = partialEvaluation.implementations().getSignature();
        if (!remainingSignature.getReturnType().equals(canonicalSignature.getReturnType())
                || !remainingSignature.getArgumentTypes().equals(expectedArguments.build())) {
            return Optional.of("Partially evaluated signature %s must equal canonical signature %s with arguments %s removed".formatted(
                    remainingSignature,
                    canonicalSignature,
                    partialEvaluation.constantPositions()));
        }

        FunctionNullability remainingNullability = partialEvaluation.implementations().getFunctionNullability();
        if (remainingNullability.isReturnNullable() != canonicalNullability.isReturnNullable()
                || !remainingNullability.getArgumentNullable().equals(expectedNullability.build())) {
            return Optional.of("Partially evaluated nullability must equal canonical nullability with arguments %s removed".formatted(
                    partialEvaluation.constantPositions()));
        }

        for (Map.Entry<Integer, Class<?>> entry : partialEvaluation.constantParameterTypes().entrySet()) {
            int position = entry.getKey();
            Class<?> parameterType = entry.getValue();
            if (canonicalNullability.isArgumentNullable(position) && parameterType.isPrimitive()) {
                return Optional.of("@ConstantArgument(%s) constructor parameter on [%s] must not be primitive because canonical argument is nullable".formatted(
                        position,
                        partialEvaluation.partialEvaluationClass().getName()));
            }
            Optional<String> constantTypeMismatch = checkConstantParameterTypes(
                    partialEvaluation.partialEvaluationClass().getName(),
                    position,
                    parameterType,
                    canonicalNullability,
                    canonicalImplementations);
            if (constantTypeMismatch.isPresent()) {
                return constantTypeMismatch;
            }
        }

        return Optional.empty();
    }

    static boolean matchesHeader(List<ScalarHeader> partialEvaluationHeaders, ScalarHeader canonicalHeader)
    {
        return partialEvaluationHeaders.stream()
                .anyMatch(header -> header.getName().equals(canonicalHeader.getName())
                        && header.getOperatorType().equals(canonicalHeader.getOperatorType())
                        && header.isInstanceMethod() == canonicalHeader.isInstanceMethod()
                        && header.getReceiverType().equals(canonicalHeader.getReceiverType()));
    }

    static void validateConstraintsAndDependencies(
            ParsedPartialEvaluation parsed,
            Signature canonicalSignature,
            ParametricImplementationsGroup<ParametricScalarImplementation> canonicalImplementations)
    {
        Map<String, TypeVariableConstraint> canonicalConstraints = canonicalSignature.getTypeVariableConstraints().stream()
                .collect(toImmutableMap(TypeVariableConstraint::getName, identity()));
        for (TypeVariableConstraint partialConstraint : parsed.implementations().getSignature().getTypeVariableConstraints()) {
            TypeVariableConstraint canonicalConstraint = canonicalConstraints.get(partialConstraint.getName());
            checkArgument(
                    canonicalConstraint != null && isConstraintNoStrongerThan(partialConstraint, canonicalConstraint),
                    "@PartialEvaluation class [%s] declares stronger type constraint %s than canonical signature %s",
                    parsed.partialEvaluationClass().getName(),
                    partialConstraint,
                    canonicalSignature);
        }

        Set<String> canonicalNumericVariables = boundNumericVariables(canonicalSignature);
        for (ParametricScalarImplementation implementation : allImplementations(parsed.implementations()).toList()) {
            for (ParametricScalarImplementationChoice choice : implementation.getChoices()) {
                validateLiteralDependencies(parsed.partialEvaluationClass(), canonicalSignature, canonicalNumericVariables, choice.getDependencies());
                validateLiteralDependencies(parsed.partialEvaluationClass(), canonicalSignature, canonicalNumericVariables, choice.getConstructorDependencies());
            }
        }

        FunctionDependencyDeclaration canonicalDependencies = declareDependencies(canonicalImplementations);
        FunctionDependencyDeclaration partialDependencies = declareDependencies(parsed.implementations());

        Set<TypeTemplate> extraTypes = Sets.difference(partialDependencies.getTypeDependencies(), canonicalDependencies.getTypeDependencies());
        checkArgument(
                extraTypes.isEmpty(),
                "@PartialEvaluation class [%s] declares type dependencies not required by canonical signature: %s",
                parsed.partialEvaluationClass().getName(),
                extraTypes);

        Set<FunctionDependency> extraFunctions = Sets.difference(requiredFunctions(partialDependencies), requiredFunctions(canonicalDependencies));
        checkArgument(
                extraFunctions.isEmpty(),
                "@PartialEvaluation class [%s] declares function dependencies not required by canonical signature: %s",
                parsed.partialEvaluationClass().getName(),
                extraFunctions);

        Set<OperatorDependency> extraOperators = Sets.difference(requiredOperators(partialDependencies), requiredOperators(canonicalDependencies));
        checkArgument(
                extraOperators.isEmpty(),
                "@PartialEvaluation class [%s] declares operator dependencies not required by canonical signature: %s",
                parsed.partialEvaluationClass().getName(),
                extraOperators);

        Set<CastDependency> extraCasts = Sets.difference(requiredCasts(partialDependencies), requiredCasts(canonicalDependencies));
        checkArgument(
                extraCasts.isEmpty(),
                "@PartialEvaluation class [%s] declares cast dependencies not required by canonical signature: %s",
                parsed.partialEvaluationClass().getName(),
                extraCasts);
    }

    static ParametricPartialEvaluator parsePartialEvaluator(
            Method method,
            Signature canonicalSignature,
            FunctionNullability canonicalNullability,
            ParametricImplementationsGroup<ParametricScalarImplementation> canonicalImplementations)
    {
        checkArgument(
                isPublic(method.getModifiers()) && isStatic(method.getModifiers()),
                "@PartialEvaluator method [%s] must be public and static",
                method);
        checkArgument(
                returnsOptionalPartialEvaluationIdentity(method),
                "@PartialEvaluator method [%s] must return Optional<PartialEvaluationResult.Identity>",
                method);

        Set<Integer> constantPositions = new LinkedHashSet<>();
        List<Integer> parameterConstantPositions = new ArrayList<>();
        List<Boolean> parameterNullable = new ArrayList<>();
        Optional<Integer> boundSignatureIndex = Optional.empty();

        Parameter[] parameters = method.getParameters();
        for (int index = 0; index < parameters.length; index++) {
            Parameter parameter = parameters[index];
            ConstantArgument constantArgument = parameter.getAnnotation(ConstantArgument.class);
            if (constantArgument != null) {
                int position = constantArgument.value();
                checkArgument(
                        position >= 0 && position < canonicalSignature.getArgumentTypes().size(),
                        "@ConstantArgument position %s on @PartialEvaluator method [%s] is outside canonical signature %s",
                        position,
                        method,
                        canonicalSignature);
                checkArgument(
                        constantPositions.add(position),
                        "@ConstantArgument position %s is declared more than once on @PartialEvaluator method [%s]",
                        position,
                        method);
                boolean nullable = parameter.isAnnotationPresent(SqlNullable.class);
                if (nullable) {
                    checkArgument(
                            !parameter.getType().isPrimitive(),
                            "@SqlNullable @ConstantArgument(%s) parameter on [%s] must not be primitive",
                            position,
                            method);
                }
                Optional<String> mismatch = checkConstantParameterTypes(
                        method.toString(),
                        position,
                        parameter.getType(),
                        canonicalNullability,
                        canonicalImplementations);
                checkArgument(mismatch.isEmpty(), "%s", mismatch.orElse(""));
                parameterConstantPositions.add(position);
                parameterNullable.add(nullable);
            }
            else if (parameter.getType() == BoundSignature.class) {
                checkArgument(boundSignatureIndex.isEmpty(), "@PartialEvaluator method [%s] declares BoundSignature more than once", method);
                boundSignatureIndex = Optional.of(index);
            }
            else {
                throw new IllegalArgumentException(
                        "Unsupported parameter %s on @PartialEvaluator method [%s]: expected @ConstantArgument or BoundSignature".formatted(parameter, method));
            }
        }
        checkArgument(!constantPositions.isEmpty(), "@PartialEvaluator method [%s] must declare at least one @ConstantArgument parameter", method);

        MethodHandle handle = methodHandle(FUNCTION_IMPLEMENTATION_ERROR, method);
        return new ParametricPartialEvaluator(method.toString(), constantPositions, parameterConstantPositions, parameterNullable, boundSignatureIndex, handle);
    }

    private static boolean returnsOptionalPartialEvaluationIdentity(Method method)
    {
        return method.getReturnType() == Optional.class
                && method.getGenericReturnType() instanceof ParameterizedType parameterizedType
                && parameterizedType.getRawType() == Optional.class
                && parameterizedType.getActualTypeArguments().length == 1
                && parameterizedType.getActualTypeArguments()[0].equals(PartialEvaluationResult.Identity.class);
    }

    private static void validateLiteralDependencies(
            Class<?> partialEvaluationClass,
            Signature canonicalSignature,
            Set<String> canonicalNumericVariables,
            List<ImplementationDependency> dependencies)
    {
        for (ImplementationDependency dependency : dependencies) {
            if (dependency instanceof LiteralImplementationDependency literalDependency) {
                checkArgument(
                        canonicalNumericVariables.contains(literalDependency.getLiteralName()),
                        "@PartialEvaluation class [%s] declares @LiteralParameter(\"%s\") not bound by canonical signature %s",
                        partialEvaluationClass.getName(),
                        literalDependency.getLiteralName(),
                        canonicalSignature);
            }
        }
    }

    private static Set<String> boundNumericVariables(Signature signature)
    {
        Set<String> variables = new HashSet<>();
        for (VariableDeclaration variable : signature.getVariables()) {
            if (variable instanceof VariableDeclaration.NumericVariable numericVariable) {
                variables.add(numericVariable.name());
            }
        }
        collectNumericVariables(signature.getReturnType(), variables);
        for (TypeTemplate argumentType : signature.getArgumentTypes()) {
            collectNumericVariables(argumentType, variables);
        }
        return variables;
    }

    private static void collectNumericVariables(TypeTemplate template, Set<String> variables)
    {
        if (template instanceof TypeTemplate.TypeApplication(_, List<TemplateParameter> parameters)) {
            for (TemplateParameter parameter : parameters) {
                switch (parameter) {
                    case TemplateParameter.TypeArgument(_, TypeTemplate nested) -> collectNumericVariables(nested, variables);
                    case TemplateParameter.NumericArgument(NumericExpression value) -> collectNumericVariables(value, variables);
                }
            }
        }
    }

    private static void collectNumericVariables(NumericExpression expression, Set<String> variables)
    {
        switch (expression) {
            case NumericExpression.Literal _ -> {}
            case NumericExpression.Variable(String name) -> variables.add(name);
            case NumericExpression.Operation(_, NumericExpression left, NumericExpression right) -> {
                collectNumericVariables(left, variables);
                collectNumericVariables(right, variables);
            }
            case NumericExpression.Conditional(NumericExpression.Comparison condition, NumericExpression ifTrue, NumericExpression ifFalse) -> {
                collectNumericVariables(condition.left(), variables);
                collectNumericVariables(condition.right(), variables);
                collectNumericVariables(ifTrue, variables);
                collectNumericVariables(ifFalse, variables);
            }
        }
    }

    private static void validateAdaptableChoices(
            Class<?> partialEvaluationClass,
            ParametricImplementationsGroup<ParametricScalarImplementation> implementations)
    {
        FunctionNullability nullability = implementations.getFunctionNullability();
        InvocationReturnConvention returnConvention = nullability.isReturnNullable() ? NULLABLE_RETURN : FAIL_ON_NULL;
        for (ParametricScalarImplementation implementation : allImplementations(implementations).toList()) {
            ImmutableList.Builder<InvocationArgumentConvention> targetArguments = ImmutableList.builderWithExpectedSize(implementation.getArgumentNativeContainerTypes().size());
            for (int index = 0; index < implementation.getArgumentNativeContainerTypes().size(); index++) {
                if (implementation.getArgumentNativeContainerTypes().get(index).isEmpty()) {
                    targetArguments.add(FUNCTION);
                }
                else if (nullability.isArgumentNullable(index)) {
                    targetArguments.add(BOXED_NULLABLE);
                }
                else {
                    targetArguments.add(NEVER_NULL);
                }
            }
            InvocationConvention standardConvention = new InvocationConvention(targetArguments.build(), returnConvention, true, true);
            boolean hasStandardChoice = implementation.getChoices().stream()
                    .anyMatch(choice -> ScalarFunctionAdapter.canAdapt(choiceConvention(choice), standardConvention));
            checkArgument(
                    hasStandardChoice,
                    "@PartialEvaluation class [%s] must provide a choice adaptable to standard value calling convention %s",
                    partialEvaluationClass.getName(),
                    standardConvention);
        }
    }

    private static InvocationConvention choiceConvention(ParametricScalarImplementationChoice choice)
    {
        return new InvocationConvention(
                choice.getArgumentConventions(),
                choice.getReturnConvention(),
                choice.hasConnectorSession(),
                true);
    }

    private static Optional<String> checkConstantParameterTypes(
            String owner,
            int position,
            Class<?> parameterType,
            FunctionNullability canonicalNullability,
            ParametricImplementationsGroup<ParametricScalarImplementation> canonicalImplementations)
    {
        for (ParametricScalarImplementation implementation : allImplementations(canonicalImplementations).toList()) {
            Optional<Class<?>> containerType = implementation.getArgumentNativeContainerTypes().get(position);
            if (containerType.isEmpty()) {
                return Optional.of("@ConstantArgument(%s) on [%s] cannot target a function parameter".formatted(position, owner));
            }
            Class<?> expectedType = canonicalNullability.isArgumentNullable(position) ? wrap(containerType.get()) : containerType.get();
            if (expectedType == Object.class) {
                if (parameterType != Object.class) {
                    return Optional.of("@ConstantArgument(%s) parameter on [%s] must be Object for generic canonical argument, but is %s".formatted(
                            position,
                            owner,
                            parameterType.getName()));
                }
            }
            else if (!parameterType.isAssignableFrom(expectedType)
                    && !wrap(parameterType).isAssignableFrom(wrap(expectedType))) {
                return Optional.of("@ConstantArgument(%s) parameter on [%s] must accept %s, but is %s".formatted(
                        position,
                        owner,
                        expectedType.getName(),
                        parameterType.getName()));
            }
        }
        return Optional.empty();
    }

    private static Constructor<?> findPartialEvaluationConstructor(Class<?> partialEvaluationClass)
    {
        List<Constructor<?>> annotatedConstructors = Arrays.stream(partialEvaluationClass.getConstructors())
                .filter(constructor -> Arrays.stream(constructor.getParameters())
                        .anyMatch(parameter -> parameter.isAnnotationPresent(ConstantArgument.class)))
                .toList();
        checkArgument(
                !annotatedConstructors.isEmpty(),
                "@PartialEvaluation class [%s] must declare a public constructor with at least one @ConstantArgument parameter",
                partialEvaluationClass.getName());
        checkArgument(
                annotatedConstructors.size() == 1,
                "@PartialEvaluation class [%s] must have exactly one public constructor with @ConstantArgument parameters",
                partialEvaluationClass.getName());
        return annotatedConstructors.getFirst();
    }

    private static List<Method> findImplementationMethods(Class<?> implementationClass)
    {
        List<Method> methods = FunctionsParserHelper.findPublicMethodsWithAnnotation(implementationClass, SqlType.class, ScalarFunction.class, ScalarOperator.class);
        checkCondition(!methods.isEmpty(), FUNCTION_IMPLEMENTATION_ERROR, "Implementation class [%s] does not have any annotated methods", implementationClass.getName());
        for (Method method : methods) {
            checkArgument(method.getAnnotation(ScalarFunction.class) == null, "Nested implementation method [%s] is annotated with @ScalarFunction", method);
            checkArgument(method.getAnnotation(ScalarOperator.class) == null, "Nested implementation method [%s] is annotated with @ScalarOperator", method);
        }
        return methods;
    }

    private static boolean isConstraintNoStrongerThan(TypeVariableConstraint partial, TypeVariableConstraint canonical)
    {
        return (!partial.isComparableRequired() || canonical.isComparableRequired())
                && (!partial.isOrderableRequired() || canonical.isOrderableRequired())
                && (!partial.isRowType() || canonical.isRowType())
                && canonical.getCastableTo().containsAll(partial.getCastableTo())
                && canonical.getCastableFrom().containsAll(partial.getCastableFrom());
    }

    private static FunctionDependencyDeclaration declareDependencies(ParametricImplementationsGroup<ParametricScalarImplementation> implementations)
    {
        FunctionDependencyDeclarationBuilder builder = FunctionDependencyDeclaration.builder();
        ParametricScalarImplementation.declareDependencies(builder, implementations);
        return builder.build();
    }

    private static Set<FunctionDependency> requiredFunctions(FunctionDependencyDeclaration declaration)
    {
        return declaration.getFunctionDependencies().stream()
                .filter(dependency -> !dependency.isOptional())
                .collect(toImmutableSet());
    }

    private static Set<OperatorDependency> requiredOperators(FunctionDependencyDeclaration declaration)
    {
        return declaration.getOperatorDependencies().stream()
                .filter(dependency -> !dependency.isOptional())
                .collect(toImmutableSet());
    }

    private static Set<CastDependency> requiredCasts(FunctionDependencyDeclaration declaration)
    {
        return declaration.getCastDependencies().stream()
                .filter(dependency -> !dependency.isOptional())
                .collect(toImmutableSet());
    }

    record ParsedPartialEvaluation(
            Class<?> partialEvaluationClass,
            List<ScalarHeader> headers,
            boolean perInstance,
            boolean neverFails,
            Set<Integer> constantPositions,
            Map<Integer, Class<?>> constantParameterTypes,
            ParametricImplementationsGroup<ParametricScalarImplementation> implementations,
            List<Method> partialEvaluatorMethods) {}
}
