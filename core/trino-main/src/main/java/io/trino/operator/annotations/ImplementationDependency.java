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
package io.trino.operator.annotations;

import com.google.common.collect.ImmutableSet;
import io.trino.metadata.FunctionBinding;
import io.trino.spi.function.CastDependency;
import io.trino.spi.function.Convention;
import io.trino.spi.function.FunctionDependencies;
import io.trino.spi.function.FunctionDependency;
import io.trino.spi.function.FunctionDependencyDeclaration.FunctionDependencyDeclarationBuilder;
import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.OperatorType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.TemplateParameter;
import io.trino.spi.type.TypeTemplate;

import java.lang.annotation.Annotation;
import java.lang.reflect.AnnotatedElement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.collect.ImmutableList.toImmutableList;
import static io.trino.metadata.GlobalFunctionCatalog.builtinFunctionName;
import static io.trino.operator.annotations.FunctionsParserHelper.containsImplementationDependencyAnnotation;
import static io.trino.sql.analyzer.TypeDescriptorTranslator.parseTypeTemplate;

public interface ImplementationDependency
{
    void declareDependencies(FunctionDependencyDeclarationBuilder builder);

    Object resolve(FunctionBinding functionBinding, FunctionDependencies functionDependencies);

    static boolean isImplementationDependencyAnnotation(Annotation annotation)
    {
        return annotation instanceof TypeParameter ||
                annotation instanceof LiteralParameter ||
                annotation instanceof FunctionDependency ||
                annotation instanceof OperatorDependency ||
                annotation instanceof CastDependency;
    }

    static Optional<Annotation> getImplementationDependencyAnnotation(AnnotatedElement element)
    {
        if (!containsImplementationDependencyAnnotation(element.getAnnotations())) {
            return Optional.empty();
        }
        Annotation[] annotations = element.getAnnotations();
        checkArgument(annotations.length == 1, "Meta parameters may only have a single annotation [%s]", element);
        return Optional.of(annotations[0]);
    }

    static void validateImplementationDependencyAnnotation(AnnotatedElement element, Annotation annotation, Set<String> typeParametersNames, Collection<String> literalParameters)
    {
        validateImplementationDependencyAnnotation(element, annotation, typeParametersNames, literalParameters, ImmutableSet.of());
    }

    /// As [#validateImplementationDependencyAnnotation(AnnotatedElement,Annotation,Set,Collection)],
    /// for a function whose signature declares collation variables, which an injected type may name,
    /// as in `@TypeParameter("varchar COLLATE c")`.
    static void validateImplementationDependencyAnnotation(AnnotatedElement element, Annotation annotation, Set<String> typeParametersNames, Collection<String> literalParameters, Set<String> collationParameters)
    {
        if (annotation instanceof TypeParameter typeParameter) {
            checkTypeParameters(parseTypeTemplate(typeParameter.value(), typeParametersNames, ImmutableSet.copyOf(literalParameters), collationParameters), typeParametersNames, element);
        }
        if (annotation instanceof LiteralParameter literalParameter) {
            checkArgument(literalParameters.contains(literalParameter.value()), "Parameter injected by @LiteralParameter must be declared with @LiteralParameters on the method [%s]", element);
        }
    }

    static void checkTypeParameters(TypeTemplate template, Set<String> typeParameterNames, AnnotatedElement element)
    {
        // Check recursively if the template contains something like `T(bigint)`: a bare reference to a
        // declared type parameter parses as a type variable, so an application whose base names one means
        // the type parameter was given parameters.
        switch (template) {
            case TypeTemplate.TypeVariable _ -> {}
            case TypeTemplate.TypeApplication(String base, List<TemplateParameter> parameters) -> {
                checkArgument(!typeParameterNames.contains(base), "Expected type parameter not to take parameters, but got '%s' on method [%s]", base, element);
                for (TemplateParameter parameter : parameters) {
                    if (parameter instanceof TemplateParameter.TypeArgument(_, TypeTemplate type)) {
                        checkTypeParameters(type, typeParameterNames, element);
                    }
                }
            }
        }
    }

    final class Factory
    {
        private Factory() {}

        public static ImplementationDependency createDependency(Annotation annotation, Set<String> typeParameters, Set<String> literalParameters, Class<?> type)
        {
            return createDependency(annotation, typeParameters, literalParameters, ImmutableSet.of(), type);
        }

        /// As [#createDependency(Annotation,Set,Set,Class)], for a function whose signature declares
        /// collation variables: an injected type that names one, as `@TypeParameter("varchar COLLATE c")`
        /// does, is the type with the collation the call binds.
        public static ImplementationDependency createDependency(Annotation annotation, Set<String> typeParameters, Set<String> literalParameters, Set<String> collationParameters, Class<?> type)
        {
            if (annotation instanceof TypeParameter typeParameter) {
                return new TypeImplementationDependency(parseTypeTemplate(typeParameter.value(), typeParameters, literalParameters, collationParameters));
            }
            if (annotation instanceof LiteralParameter literalParameter) {
                return new LiteralImplementationDependency(literalParameter.value(), type);
            }

            if (annotation instanceof FunctionDependency functionDependency) {
                return new FunctionImplementationDependency(
                        builtinFunctionName(functionDependency.name()),
                        Arrays.stream(functionDependency.argumentTypes())
                                .map(signature -> parseTypeTemplate(signature, typeParameters, literalParameters))
                                .collect(toImmutableList()),
                        toInvocationConvention(functionDependency.convention()),
                        type);
            }
            if (annotation instanceof OperatorDependency operatorDependency) {
                OperatorType operator = operatorDependency.operator();
                checkArgument(operator != OperatorType.CAST && operator != OperatorType.SATURATED_FLOOR_CAST, "%s not supported for OperatorDependency", operator);
                return new OperatorImplementationDependency(
                        operator,
                        Arrays.stream(operatorDependency.argumentTypes())
                                .map(signature -> parseTypeTemplate(signature, typeParameters, literalParameters))
                                .collect(toImmutableList()),
                        toInvocationConvention(operatorDependency.convention()),
                        type);
            }
            if (annotation instanceof CastDependency castDependency) {
                return new CastImplementationDependency(
                        parseTypeTemplate(castDependency.fromType(), typeParameters, literalParameters),
                        parseTypeTemplate(castDependency.toType(), typeParameters, literalParameters),
                        toInvocationConvention(castDependency.convention()),
                        type);
            }

            throw new IllegalArgumentException("Unsupported annotation " + annotation);
        }

        private static InvocationConvention toInvocationConvention(Convention convention)
        {
            List<InvocationConvention.InvocationArgumentConvention> argumentConventions = new ArrayList<>();
            Collections.addAll(argumentConventions, convention.arguments());
            return new InvocationConvention(argumentConventions, convention.result(), convention.session(), false);
        }
    }
}
