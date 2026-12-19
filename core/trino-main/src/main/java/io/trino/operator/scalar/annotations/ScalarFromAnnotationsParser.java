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
import io.trino.metadata.SqlScalarFunction;
import io.trino.operator.ParametricImplementationsGroup;
import io.trino.operator.annotations.FunctionsParserHelper;
import io.trino.operator.scalar.ParametricScalar;
import io.trino.operator.scalar.ScalarHeader;
import io.trino.operator.scalar.annotations.ParametricScalarImplementation.SpecializedSignature;
import io.trino.operator.scalar.annotations.ParametricScalarPartialEvaluation.ParametricPartialEvaluator;
import io.trino.operator.scalar.annotations.PartialEvaluationParser.ParsedPartialEvaluation;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.ColumnarScalarSpecializer;
import io.trino.spi.function.FunctionNullability;
import io.trino.spi.function.PartialEvaluator;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlType;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.Iterables.concat;
import static io.trino.operator.scalar.annotations.OperatorValidator.validateOperator;
import static io.trino.operator.scalar.annotations.PartialEvaluationParser.checkCanonicalCompatibility;
import static io.trino.operator.scalar.annotations.PartialEvaluationParser.findPartialEvaluationClasses;
import static io.trino.operator.scalar.annotations.PartialEvaluationParser.findPartialEvaluatorMethods;
import static io.trino.operator.scalar.annotations.PartialEvaluationParser.matchesHeader;
import static io.trino.operator.scalar.annotations.PartialEvaluationParser.parsePartialEvaluationClass;
import static io.trino.operator.scalar.annotations.PartialEvaluationParser.parsePartialEvaluator;
import static io.trino.operator.scalar.annotations.PartialEvaluationParser.validateConstraintsAndDependencies;
import static io.trino.operator.scalar.annotations.PartialEvaluationParser.validateNestedImplementationClass;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.util.Failures.checkCondition;
import static java.util.Objects.requireNonNull;

public final class ScalarFromAnnotationsParser
{
    private ScalarFromAnnotationsParser() {}

    public static List<SqlScalarFunction> parseFunctionDefinition(Class<?> clazz)
    {
        ImmutableList.Builder<SqlScalarFunction> builder = ImmutableList.builder();
        boolean deprecated = clazz.getAnnotationsByType(Deprecated.class).length > 0;
        List<Class<?>> partialEvaluations = findPartialEvaluationClasses(clazz);
        List<Method> partialEvaluatorMethods = findPartialEvaluatorMethods(clazz);
        for (Method partialEvaluatorMethod : partialEvaluatorMethods) {
            checkArgument(partialEvaluatorMethod.getAnnotation(ScalarFunction.class) == null,
                    "@PartialEvaluator method [%s] in a function definition class must not be annotated with @ScalarFunction",
                    partialEvaluatorMethod);
            checkArgument(partialEvaluatorMethod.getAnnotation(ScalarOperator.class) == null,
                    "@PartialEvaluator method [%s] in a function definition class must not be annotated with @ScalarOperator",
                    partialEvaluatorMethod);
        }
        for (Class<?> partialEvaluationClass : partialEvaluations) {
            validateNestedImplementationClass(partialEvaluationClass);
            checkArgument(partialEvaluationClass.getAnnotation(ScalarFunction.class) == null,
                    "Nested @PartialEvaluation class [%s] must not be annotated with @ScalarFunction",
                    partialEvaluationClass.getName());
            checkArgument(partialEvaluationClass.getAnnotation(ScalarOperator.class) == null,
                    "Nested @PartialEvaluation class [%s] must not be annotated with @ScalarOperator",
                    partialEvaluationClass.getName());
        }
        for (ScalarHeaderAndMethods scalar : findScalarsInFunctionDefinitionClass(clazz)) {
            Set<Method> matchedColumnarMethods = new HashSet<>();
            builder.add(parseParametricScalar(
                    scalar,
                    FunctionsParserHelper.findConstructor(clazz),
                    partialEvaluatorMethods,
                    partialEvaluations,
                    ImmutableList.of(),
                    Map.of(),
                    deprecated,
                    matchedColumnarMethods));
            for (Method method : scalar.columnarMethods()) {
                checkCondition(matchedColumnarMethods.contains(method),
                        FUNCTION_IMPLEMENTATION_ERROR,
                        "Columnar method [%s] does not match scalar signature",
                        method);
            }
        }
        return builder.build();
    }

    public static List<SqlScalarFunction> parseFunctionDefinitions(Class<?> clazz)
    {
        List<Method> topLevelPartialEvaluators = findPartialEvaluatorMethods(clazz);
        checkArgument(
                topLevelPartialEvaluators.isEmpty(),
                "@PartialEvaluator method [%s] in a function set must be declared inside a @PartialEvaluation class",
                topLevelPartialEvaluators.isEmpty() ? "" : topLevelPartialEvaluators.getFirst());

        List<ParsedPartialEvaluation> partialEvaluations = new ArrayList<>();
        for (Class<?> partialEvaluationClass : findPartialEvaluationClasses(clazz)) {
            validateNestedImplementationClass(partialEvaluationClass);
            checkCondition(partialEvaluationClass.getAnnotation(ScalarFunction.class) != null || partialEvaluationClass.getAnnotation(ScalarOperator.class) != null,
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "@PartialEvaluation class [%s] in a function set is missing @ScalarFunction or @ScalarOperator",
                    partialEvaluationClass.getName());
            List<ScalarHeader> headers = ScalarHeader.fromAnnotatedElement(partialEvaluationClass);
            partialEvaluations.add(parsePartialEvaluationClass(
                    partialEvaluationClass,
                    headers,
                    (methods, constructor) -> parseImplementations(methods, constructor, true)));
        }

        List<Method> columnarMethods = findColumnarMethods(clazz);
        Set<Method> matchedColumnarMethods = new HashSet<>();
        Map<Class<?>, Set<Method>> matchedPartialEvaluations = new HashMap<>();
        ImmutableList.Builder<SqlScalarFunction> builder = ImmutableList.builder();
        for (ScalarHeaderAndMethods methods : findScalarsInFunctionSetClass(clazz, columnarMethods)) {
            boolean deprecated = methods.methods().iterator().next().getAnnotationsByType(Deprecated.class).length > 0;
            // Non-static function only makes sense in classes annotated with @ScalarFunction or @ScalarOperator.
            builder.add(parseParametricScalar(
                    methods,
                    FunctionsParserHelper.findConstructor(clazz),
                    ImmutableList.of(),
                    ImmutableList.of(),
                    partialEvaluations,
                    matchedPartialEvaluations,
                    deprecated,
                    matchedColumnarMethods));
        }
        for (Method method : columnarMethods) {
            checkCondition(matchedColumnarMethods.contains(method),
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "Columnar method [%s] does not match a scalar overload",
                    method);
        }
        for (ParsedPartialEvaluation partialEvaluation : partialEvaluations) {
            Set<Method> matchedMethods = matchedPartialEvaluations.getOrDefault(partialEvaluation.partialEvaluationClass(), Set.of());
            checkCondition(!matchedMethods.isEmpty(),
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "@PartialEvaluation class [%s] does not match a scalar overload",
                    partialEvaluation.partialEvaluationClass().getName());
            checkCondition(matchedMethods.size() == 1,
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "@PartialEvaluation class [%s] matches multiple scalar overloads",
                    partialEvaluation.partialEvaluationClass().getName());
        }
        return builder.build();
    }

    private static List<ScalarHeaderAndMethods> findScalarsInFunctionDefinitionClass(Class<?> annotated)
    {
        ImmutableList.Builder<ScalarHeaderAndMethods> builder = ImmutableList.builder();
        List<ScalarHeader> classHeaders = ScalarHeader.fromAnnotatedElement(annotated);
        checkArgument(!classHeaders.isEmpty(), "Class [%s] that defines function must be annotated with @ScalarFunction or @ScalarOperator", annotated.getName());

        List<Method> methods = FunctionsParserHelper.findPublicMethodsWithAnnotation(annotated, SqlType.class, ScalarFunction.class, ScalarOperator.class).stream()
                .filter(method -> !isColumnarMethod(method) && !method.isAnnotationPresent(PartialEvaluator.class))
                .toList();
        List<Method> columnarMethods = findColumnarMethods(annotated);
        checkCondition(!methods.isEmpty(), FUNCTION_IMPLEMENTATION_ERROR, "Parametric class [%s] does not have any annotated methods", annotated.getName());
        for (Method method : concat(methods, columnarMethods)) {
            checkArgument(method.getAnnotation(ScalarFunction.class) == null, "Parametric class method [%s] is annotated with @ScalarFunction", method);
            checkArgument(method.getAnnotation(ScalarOperator.class) == null, "Parametric class method [%s] is annotated with @ScalarOperator", method);
        }
        for (ScalarHeader header : classHeaders) {
            builder.add(new ScalarHeaderAndMethods(header, methods, columnarMethods));
        }

        return builder.build();
    }

    private static List<ScalarHeaderAndMethods> findScalarsInFunctionSetClass(Class<?> annotated, List<Method> columnarMethods)
    {
        ImmutableList.Builder<ScalarHeaderAndMethods> builder = ImmutableList.builder();
        for (Method columnarMethod : columnarMethods) {
            checkCondition(columnarMethod.getAnnotation(ScalarFunction.class) != null || columnarMethod.getAnnotation(ScalarOperator.class) != null,
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "Columnar method [%s] in a function set is missing @ScalarFunction or @ScalarOperator",
                    columnarMethod);
        }
        for (Method method : FunctionsParserHelper.findPublicMethodsWithAnnotation(annotated, ScalarFunction.class, ScalarOperator.class, SqlType.class).stream()
                .filter(candidate -> !isColumnarMethod(candidate) && !candidate.isAnnotationPresent(PartialEvaluator.class))
                .toList()) {
            checkCondition((method.getAnnotation(ScalarFunction.class) != null) || (method.getAnnotation(ScalarOperator.class) != null),
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "Method [%s] annotated with @SqlType is missing @ScalarFunction or @ScalarOperator",
                    method);
            for (ScalarHeader header : ScalarHeader.fromAnnotatedElement(method)) {
                List<Method> matchingColumnarMethods = columnarMethods.stream()
                        .filter(columnarMethod -> ScalarHeader.fromAnnotatedElement(columnarMethod).stream()
                                .anyMatch(columnarHeader -> columnarHeader.getName().equals(header.getName()) && columnarHeader.getOperatorType().equals(header.getOperatorType())))
                        .toList();
                builder.add(new ScalarHeaderAndMethods(header, ImmutableList.of(method), matchingColumnarMethods));
            }
        }
        List<ScalarHeaderAndMethods> methods = builder.build();
        checkArgument(!methods.isEmpty(), "Class [%s] does not have any methods annotated with @ScalarFunction or @ScalarOperator", annotated.getName());
        return methods;
    }

    private static SqlScalarFunction parseParametricScalar(
            ScalarHeaderAndMethods scalar,
            Optional<Constructor<?>> constructor,
            List<Method> partialEvaluatorMethods,
            List<Class<?>> partialEvaluationClasses,
            List<ParsedPartialEvaluation> functionSetPartialEvaluations,
            Map<Class<?>, Set<Method>> matchedPartialEvaluations,
            boolean deprecated,
            Set<Method> matchedColumnarMethods)
    {
        ParametricImplementationsGroup<ParametricScalarImplementation> implementations = parseImplementations(scalar.methods(), constructor, false);
        Signature scalarSignature = implementations.getSignature();
        FunctionNullability canonicalNullability = implementations.getFunctionNullability();
        Optional<ColumnarScalarParser.Implementations> columnarImplementations =
                ColumnarScalarParser.parse(scalar.columnarMethods(), scalarSignature, matchedColumnarMethods);

        List<ParametricPartialEvaluator> partialEvaluators = new ArrayList<>();
        for (Method partialEvaluatorMethod : partialEvaluatorMethods) {
            partialEvaluators.add(parsePartialEvaluator(partialEvaluatorMethod, scalarSignature, canonicalNullability, implementations));
        }

        List<ParametricScalarPartialEvaluation> partialEvaluations = new ArrayList<>();
        for (Class<?> partialEvaluationClass : partialEvaluationClasses) {
            ParsedPartialEvaluation parsed = parsePartialEvaluationClass(
                    partialEvaluationClass,
                    ImmutableList.of(),
                    (methods, ctor) -> parseImplementations(methods, ctor, true));
            Optional<String> mismatch = checkCanonicalCompatibility(parsed, scalarSignature, canonicalNullability, implementations);
            checkArgument(mismatch.isEmpty(), "%s", mismatch.orElse(""));
            addPartialEvaluation(parsed, scalarSignature, canonicalNullability, implementations, partialEvaluations, partialEvaluators);
        }
        for (ParsedPartialEvaluation partialEvaluation : functionSetPartialEvaluations) {
            if (matchesHeader(partialEvaluation.headers(), scalar.header())
                    && checkCanonicalCompatibility(partialEvaluation, scalarSignature, canonicalNullability, implementations).isEmpty()) {
                matchedPartialEvaluations
                        .computeIfAbsent(partialEvaluation.partialEvaluationClass(), _ -> new HashSet<>())
                        .addAll(scalar.methods());
                addPartialEvaluation(partialEvaluation, scalarSignature, canonicalNullability, implementations, partialEvaluations, partialEvaluators);
            }
        }
        Set<Set<Integer>> distinctConstantPositions = new HashSet<>();
        for (ParametricScalarPartialEvaluation partialEvaluation : partialEvaluations) {
            checkArgument(distinctConstantPositions.add(partialEvaluation.getConstantPositions()),
                    "Function [%s] has multiple @PartialEvaluation classes for constant arguments %s",
                    scalar.header().getName(),
                    partialEvaluation.getConstantPositions());
        }

        scalar.header().getOperatorType().ifPresent(operatorType ->
                validateOperator(
                        operatorType,
                        scalarSignature.getReturnType(),
                        scalarSignature.getArgumentTypes()));

        return new ParametricScalar(scalarSignature, scalar.header(), implementations, columnarImplementations, partialEvaluators, partialEvaluations, deprecated);
    }

    private static void addPartialEvaluation(
            ParsedPartialEvaluation parsed,
            Signature canonicalSignature,
            FunctionNullability canonicalNullability,
            ParametricImplementationsGroup<ParametricScalarImplementation> canonicalImplementations,
            List<ParametricScalarPartialEvaluation> partialEvaluations,
            List<ParametricPartialEvaluator> partialEvaluators)
    {
        validateConstraintsAndDependencies(parsed, canonicalSignature, canonicalImplementations);
        partialEvaluations.add(new ParametricScalarPartialEvaluation(
                parsed.constantPositions(),
                parsed.perInstance(),
                parsed.neverFails(),
                parsed.implementations(),
                canonicalNullability));
        for (Method partialEvaluatorMethod : parsed.partialEvaluatorMethods()) {
            partialEvaluators.add(parsePartialEvaluator(partialEvaluatorMethod, canonicalSignature, canonicalNullability, canonicalImplementations));
        }
    }

    private static ParametricImplementationsGroup<ParametricScalarImplementation> parseImplementations(
            List<Method> methods,
            Optional<Constructor<?>> constructor,
            boolean partialEvaluation)
    {
        Map<SpecializedSignature, ParametricScalarImplementation.Builder> signatures = new HashMap<>();
        for (Method method : methods) {
            ParametricScalarImplementation.Parser implementation = new ParametricScalarImplementation.Parser(method, constructor, partialEvaluation);
            if (!signatures.containsKey(implementation.getSpecializedSignature())) {
                ParametricScalarImplementation.Builder builder = new ParametricScalarImplementation.Builder(
                        implementation.getSignature(),
                        implementation.getArgumentNativeContainerTypes(),
                        implementation.getSpecializedTypeParameters(),
                        implementation.getReturnNativeContainerType());
                signatures.put(implementation.getSpecializedSignature(), builder);
                builder.addChoice(implementation.getChoice());
            }
            else {
                ParametricScalarImplementation.Builder builder = signatures.get(implementation.getSpecializedSignature());
                builder.addChoice(implementation.getChoice());
            }
        }

        ParametricImplementationsGroup.Builder<ParametricScalarImplementation> implementationsBuilder = ParametricImplementationsGroup.builder();
        for (ParametricScalarImplementation.Builder implementation : signatures.values()) {
            implementationsBuilder.addImplementation(implementation.build());
        }
        return implementationsBuilder.build();
    }

    private static List<Method> findColumnarMethods(Class<?> annotated)
    {
        return FunctionsParserHelper.findPublicMethodsWithAnnotation(annotated, ColumnarScalar.class, ColumnarScalarSpecializer.class);
    }

    private static boolean isColumnarMethod(Method method)
    {
        return method.isAnnotationPresent(ColumnarScalar.class) || method.isAnnotationPresent(ColumnarScalarSpecializer.class);
    }

    private record ScalarHeaderAndMethods(ScalarHeader header, List<Method> methods, List<Method> columnarMethods)
    {
        private ScalarHeaderAndMethods
        {
            requireNonNull(header);
            requireNonNull(methods);
            requireNonNull(columnarMethods);
        }
    }
}
