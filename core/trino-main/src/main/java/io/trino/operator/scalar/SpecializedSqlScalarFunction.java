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

import io.trino.spi.function.InvocationConvention;
import io.trino.spi.function.PartialEvaluationContext;
import io.trino.spi.function.PartialEvaluationResult;
import io.trino.spi.function.ScalarFunctionImplementation;

import java.util.Optional;
import java.util.Set;

public interface SpecializedSqlScalarFunction
{
    ScalarFunctionImplementation getScalarFunctionImplementation(InvocationConvention invocationConvention);

    default Optional<PartialEvaluationResult> partiallyEvaluate(PartialEvaluationContext context)
    {
        return Optional.empty();
    }

    default ScalarFunctionImplementation getPartiallyEvaluatedScalarFunctionImplementation(Set<Integer> constantPositions, InvocationConvention invocationConvention)
    {
        throw new UnsupportedOperationException("Function %s does not support partial evaluation for positions %s".formatted(getClass().getName(), constantPositions));
    }
}
