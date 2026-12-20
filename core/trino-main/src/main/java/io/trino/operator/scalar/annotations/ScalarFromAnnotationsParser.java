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
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.ColumnarScalarSpecializer;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.ScalarOperator;
import io.trino.spi.function.Signature;
import io.trino.spi.function.SqlType;
import io.trino.spi.type.TypeTemplate;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.lang.reflect.Parameter;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static com.google.common.collect.Iterables.concat;
import static io.trino.operator.scalar.annotations.OperatorValidator.validateOperator;
import static io.trino.spi.StandardErrorCode.FUNCTION_IMPLEMENTATION_ERROR;
import static io.trino.util.Failures.checkCondition;
import static java.util.Objects.requireNonNull;

public final class ScalarFromAnnotationsParser
{
    private ScalarFromAnnotationsParser() {}

    public static List<SqlScalarFunction> parseFunctionDefinition(Class<?> clazz)
    {
        ImmutableList.Builder<SqlScalarFunction> builder = ImmutableList.builder();
        Optional<Constructor<?>> constructor = FunctionsParserHelper.findConstructor(clazz);
        for (ScalarHeaderAndImplementations scalar : findScalarsInFunctionDefinitionClass(clazz, constructor)) {
            Set<Method> matchedColumnarMethods = new HashSet<>();
            builder.add(parseParametricScalar(scalar, matchedColumnarMethods));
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
        List<Method> columnarMethods = findColumnarMethods(clazz);
        Set<Method> matchedColumnarMethods = new HashSet<>();
        Optional<Constructor<?>> constructor = FunctionsParserHelper.findConstructor(clazz);
        ImmutableList.Builder<SqlScalarFunction> builder = ImmutableList.builder();
        for (ScalarHeaderAndImplementations scalar : findScalarsInFunctionSetClass(clazz, constructor, columnarMethods)) {
            // Non-static function only makes sense in classes annotated with @ScalarFunction or @ScalarOperator.
            builder.add(parseParametricScalar(scalar, matchedColumnarMethods));
        }
        for (Method method : columnarMethods) {
            checkCondition(matchedColumnarMethods.contains(method),
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "Columnar method [%s] does not match a scalar overload",
                    method);
        }
        return builder.build();
    }

    private static List<ScalarHeaderAndImplementations> findScalarsInFunctionDefinitionClass(Class<?> annotated, Optional<Constructor<?>> constructor)
    {
        ImmutableList.Builder<ScalarHeaderAndImplementations> builder = ImmutableList.builder();
        List<ScalarHeader> classHeaders = ScalarHeader.fromAnnotatedElement(annotated);
        checkArgument(!classHeaders.isEmpty(), "Class [%s] that defines function must be annotated with @ScalarFunction or @ScalarOperator", annotated.getName());

        List<Method> methods = FunctionsParserHelper.findPublicMethodsWithAnnotation(annotated, SqlType.class, ScalarFunction.class, ScalarOperator.class).stream()
                .filter(method -> !isColumnarMethod(method))
                .toList();
        List<Method> columnarMethods = findColumnarMethods(annotated);
        checkCondition(!methods.isEmpty(), FUNCTION_IMPLEMENTATION_ERROR, "Parametric class [%s] does not have any annotated methods", annotated.getName());
        for (Method method : concat(methods, columnarMethods)) {
            checkArgument(method.getAnnotation(ScalarFunction.class) == null, "Parametric class method [%s] is annotated with @ScalarFunction", method);
            checkArgument(method.getAnnotation(ScalarOperator.class) == null, "Parametric class method [%s] is annotated with @ScalarOperator", method);
        }
        boolean deprecated = annotated.getAnnotationsByType(Deprecated.class).length > 0;
        List<ParametricScalarImplementation.Parser> implementations = methods.stream()
                .map(method -> new ParametricScalarImplementation.Parser(method, constructor))
                .collect(toImmutableList());
        for (ScalarHeader header : classHeaders) {
            builder.add(new ScalarHeaderAndImplementations(header, implementations, columnarMethods, deprecated));
        }

        return builder.build();
    }

    private static List<ScalarHeaderAndImplementations> findScalarsInFunctionSetClass(Class<?> annotated, Optional<Constructor<?>> constructor, List<Method> columnarMethods)
    {
        for (Method columnarMethod : columnarMethods) {
            checkCondition(columnarMethod.getAnnotation(ScalarFunction.class) != null || columnarMethod.getAnnotation(ScalarOperator.class) != null,
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "Columnar method [%s] in a function set is missing @ScalarFunction or @ScalarOperator",
                    columnarMethod);
        }

        List<Method> scalarMethods = FunctionsParserHelper.findPublicMethodsWithAnnotation(annotated, ScalarFunction.class, ScalarOperator.class, SqlType.class).stream()
                .filter(candidate -> !isColumnarMethod(candidate))
                .toList();

        List<Method> plainMethods = new ArrayList<>();
        List<Method> blockPositionMethods = new ArrayList<>();
        for (Method method : scalarMethods) {
            checkCondition((method.getAnnotation(ScalarFunction.class) != null) || (method.getAnnotation(ScalarOperator.class) != null),
                    FUNCTION_IMPLEMENTATION_ERROR,
                    "Method [%s] annotated with @SqlType is missing @ScalarFunction or @ScalarOperator",
                    method);
            if (hasBlockPositionParameter(method)) {
                blockPositionMethods.add(method);
            }
            else {
                plainMethods.add(method);
            }
        }

        if (blockPositionMethods.isEmpty()) {
            ImmutableList.Builder<ScalarHeaderAndImplementations> builder = ImmutableList.builder();
            for (Method method : plainMethods) {
                ParametricScalarImplementation.Parser implementation = new ParametricScalarImplementation.Parser(method, constructor);
                boolean deprecated = method.getAnnotationsByType(Deprecated.class).length > 0;
                for (ScalarHeader header : ScalarHeader.fromAnnotatedElement(method)) {
                    builder.add(new ScalarHeaderAndImplementations(header, ImmutableList.of(implementation), matchingColumnarMethods(columnarMethods, header), deprecated));
                }
            }
            List<ScalarHeaderAndImplementations> entries = builder.build();
            checkArgument(!entries.isEmpty(), "Class [%s] does not have any methods annotated with @ScalarFunction or @ScalarOperator", annotated.getName());
            return entries;
        }

        // Pair @BlockPosition overloads with their matching plain overload in two passes so a
        // function-set class can provide multiple calling conventions for the same scalar signature.
        // The plain overload's ScalarHeader (description, aliases, hidden, deterministic, neverFails,
        // @FunctionPreimage) and @Deprecated annotation win.
        List<ScalarHeaderAndImplementationsBuilder> entryBuilders = new ArrayList<>();
        Map<FunctionSignatureKey, List<ParametricScalarImplementation.Parser>> implementationsByKey = new HashMap<>();
        for (Method method : plainMethods) {
            ParametricScalarImplementation.Parser implementation = new ParametricScalarImplementation.Parser(method, constructor);
            boolean deprecated = method.getAnnotationsByType(Deprecated.class).length > 0;
            for (ScalarHeader header : ScalarHeader.fromAnnotatedElement(method)) {
                List<ParametricScalarImplementation.Parser> choiceImplementations = new ArrayList<>();
                choiceImplementations.add(implementation);
                FunctionSignatureKey key = FunctionSignatureKey.from(header, implementation.getSpecializedSignature());
                checkCondition(
                        implementationsByKey.putIfAbsent(key, choiceImplementations) == null,
                        FUNCTION_IMPLEMENTATION_ERROR,
                        "Duplicate scalar overload [%s] for function '%s' with signature %s",
                        method,
                        header.getName(),
                        implementation.getSignature());
                entryBuilders.add(new ScalarHeaderAndImplementationsBuilder(header, choiceImplementations, matchingColumnarMethods(columnarMethods, header), deprecated));
            }
        }

        for (Method method : blockPositionMethods) {
            ParametricScalarImplementation.Parser implementation = new ParametricScalarImplementation.Parser(method, constructor);
            for (ScalarHeader header : ScalarHeader.fromAnnotatedElement(method)) {
                List<ParametricScalarImplementation.Parser> choiceImplementations = implementationsByKey.get(FunctionSignatureKey.from(header, implementation.getSpecializedSignature()));
                checkCondition(
                        choiceImplementations != null,
                        FUNCTION_IMPLEMENTATION_ERROR,
                        "Block position method [%s] for function '%s' with signature %s does not match a scalar overload (check that @SqlType, nativeContainerType, and receiver match a plain overload)",
                        method,
                        header.getName(),
                        implementation.getSignature());
                choiceImplementations.add(implementation);
            }
        }

        return entryBuilders.stream()
                .map(entry -> new ScalarHeaderAndImplementations(entry.header(), ImmutableList.copyOf(entry.implementations()), entry.columnarMethods(), entry.deprecated()))
                .collect(toImmutableList());
    }

    private static List<Method> matchingColumnarMethods(List<Method> columnarMethods, ScalarHeader header)
    {
        return columnarMethods.stream()
                .filter(columnarMethod -> ScalarHeader.fromAnnotatedElement(columnarMethod).stream()
                        .anyMatch(columnarHeader -> columnarHeader.getName().equals(header.getName()) && columnarHeader.getOperatorType().equals(header.getOperatorType())))
                .toList();
    }

    private static boolean hasBlockPositionParameter(Method method)
    {
        for (Parameter parameter : method.getParameters()) {
            if (parameter.isAnnotationPresent(BlockPosition.class)) {
                return true;
            }
        }
        return false;
    }

    private record ScalarHeaderAndImplementationsBuilder(
            ScalarHeader header,
            List<ParametricScalarImplementation.Parser> implementations,
            List<Method> columnarMethods,
            boolean deprecated) {}

    private record FunctionSignatureKey(
            String name,
            Optional<OperatorType> operatorType,
            Optional<TypeTemplate> receiverType,
            boolean instanceMethod,
            SpecializedSignature specializedSignature)
    {
        private static FunctionSignatureKey from(ScalarHeader header, SpecializedSignature specializedSignature)
        {
            return new FunctionSignatureKey(
                    header.getName(),
                    header.getOperatorType(),
                    header.getReceiverType(),
                    header.isInstanceMethod(),
                    specializedSignature);
        }
    }

    private static SqlScalarFunction parseParametricScalar(
            ScalarHeaderAndImplementations scalar,
            Set<Method> matchedColumnarMethods)
    {
        Map<SpecializedSignature, ParametricScalarImplementation.Builder> signatures = new HashMap<>();
        for (ParametricScalarImplementation.Parser implementation : scalar.implementations()) {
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
        ParametricImplementationsGroup<ParametricScalarImplementation> implementations = implementationsBuilder.build();
        Signature scalarSignature = implementations.getSignature();
        Optional<ColumnarScalarParser.Implementations> columnarImplementations =
                ColumnarScalarParser.parse(scalar.columnarMethods(), scalarSignature, matchedColumnarMethods);

        scalar.header().getOperatorType().ifPresent(operatorType ->
                validateOperator(
                        operatorType,
                        scalarSignature.getReturnType(),
                        scalarSignature.getArgumentTypes()));

        return new ParametricScalar(scalarSignature, scalar.header(), implementations, columnarImplementations, scalar.deprecated());
    }

    private static List<Method> findColumnarMethods(Class<?> annotated)
    {
        return FunctionsParserHelper.findPublicMethodsWithAnnotation(annotated, ColumnarScalar.class, ColumnarScalarSpecializer.class);
    }

    private static boolean isColumnarMethod(Method method)
    {
        return method.isAnnotationPresent(ColumnarScalar.class) || method.isAnnotationPresent(ColumnarScalarSpecializer.class);
    }

    private record ScalarHeaderAndImplementations(
            ScalarHeader header,
            List<ParametricScalarImplementation.Parser> implementations,
            List<Method> columnarMethods,
            boolean deprecated)
    {
        private ScalarHeaderAndImplementations
        {
            requireNonNull(header);
            requireNonNull(implementations);
            requireNonNull(columnarMethods);
        }
    }
}
