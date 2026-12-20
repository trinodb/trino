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
package io.trino.operator;

import com.google.common.collect.ImmutableList;
import io.trino.metadata.SqlScalarFunction;
import io.trino.operator.aggregation.ParametricAggregationImplementation;
import io.trino.operator.scalar.ParametricScalar;
import io.trino.operator.scalar.annotations.ParametricScalarImplementation;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.type.TypeTemplate;

import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

public final class AnnotationEngineAssertions
{
    private AnnotationEngineAssertions() {}

    public static void assertImplementationCount(ParametricScalar scalar, int exact, int specialized, int generic)
    {
        assertImplementationCount(scalar.getImplementations(), exact, specialized, generic);
    }

    public static void assertImplementationCount(ParametricImplementationsGroup<?> implementations, int exact, int specialized, int generic)
    {
        assertThat(implementations.getExactImplementations()).hasSize(exact);
        assertThat(implementations.getSpecializedImplementations()).hasSize(specialized);
        assertThat(implementations.getGenericImplementations()).hasSize(generic);
    }

    public static void assertDependencyCount(ParametricAggregationImplementation implementation, int input, int combine, int output)
    {
        assertThat(implementation.getInputDependencies()).hasSize(input);
        assertThat(implementation.getCombineDependencies()).hasSize(combine);
        assertThat(implementation.getOutputDependencies()).hasSize(output);
    }

    public static void assertHasNativeChoice(
            List<SqlScalarFunction> functions,
            String name,
            Optional<TypeTemplate> returnType,
            List<TypeTemplate> argumentTypes,
            List<InvocationArgumentConvention> expectedConventions)
    {
        List<ParametricScalarImplementation> implementations = functions.stream()
                .map(ParametricScalar.class::cast)
                .filter(scalar -> scalar.getFunctionMetadata().getCanonicalName().equals(name))
                .filter(scalar -> returnType.isEmpty() || scalar.getFunctionMetadata().getSignature().getReturnType().equals(returnType.get()))
                .filter(scalar -> scalar.getFunctionMetadata().getSignature().getArgumentTypes().equals(argumentTypes))
                .flatMap(scalar -> ImmutableList.<ParametricScalarImplementation>builder()
                        .addAll(scalar.getImplementations().getExactImplementations().values())
                        .addAll(scalar.getImplementations().getSpecializedImplementations())
                        .addAll(scalar.getImplementations().getGenericImplementations())
                        .build().stream())
                .toList();
        assertThat(implementations)
                .as("Expected implementation for %s(%s) -> %s", name, argumentTypes, returnType)
                .isNotEmpty();
        assertThat(implementations)
                .as("Expected native choice %s for all implementations of %s(%s) -> %s", expectedConventions, name, argumentTypes, returnType)
                .allMatch(implementation -> implementation.getChoices().stream()
                        .anyMatch(choice -> choice.getArgumentConventions().equals(expectedConventions)));
    }
}
