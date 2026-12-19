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
package io.trino.spi.function;

import io.trino.spi.Unstable;
import io.trino.spi.expression.Constant;
import io.trino.spi.function.InvocationConvention.InvocationArgumentConvention;
import io.trino.spi.type.Type;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static java.util.Objects.requireNonNull;

@Unstable
public record PartialEvaluationContext(List<Optional<Constant>> arguments)
{
    public PartialEvaluationContext
    {
        requireNonNull(arguments, "arguments is null");
        for (Optional<Constant> argument : arguments) {
            requireNonNull(argument, "argument is null");
        }
        arguments = List.copyOf(arguments);
    }

    public boolean isConstant(int position)
    {
        return arguments.get(position).isPresent();
    }

    public Optional<Constant> getConstant(int position)
    {
        return arguments.get(position);
    }

    public static BoundSignature remainingSignature(BoundSignature boundSignature, int... constantPositions)
    {
        requireNonNull(constantPositions, "constantPositions is null");
        return remainingSignature(boundSignature, Set.of(Arrays.stream(constantPositions).boxed().toArray(Integer[]::new)));
    }

    public static BoundSignature remainingSignature(BoundSignature boundSignature, Set<Integer> constantPositions)
    {
        requireNonNull(boundSignature, "boundSignature is null");
        requireNonNull(constantPositions, "constantPositions is null");
        List<Type> remainingArgumentTypes = filterNonConstant(boundSignature.getArgumentTypes(), constantPositions);
        return new BoundSignature(boundSignature.getName(), boundSignature.getReturnType(), remainingArgumentTypes);
    }

    public static InvocationConvention remainingConvention(InvocationConvention invocationConvention, Set<Integer> constantPositions)
    {
        requireNonNull(invocationConvention, "invocationConvention is null");
        requireNonNull(constantPositions, "constantPositions is null");
        List<InvocationArgumentConvention> remainingArgumentConventions = filterNonConstant(invocationConvention.getArgumentConventions(), constantPositions);
        return new InvocationConvention(
                remainingArgumentConventions,
                invocationConvention.getReturnConvention(),
                invocationConvention.supportsSession(),
                invocationConvention.supportsInstanceFactory());
    }

    private static <T> List<T> filterNonConstant(List<T> items, Set<Integer> constantPositions)
    {
        validateConstantPositions(constantPositions, items.size());
        List<T> remaining = new ArrayList<>(items.size() - constantPositions.size());
        for (int index = 0; index < items.size(); index++) {
            if (!constantPositions.contains(index)) {
                remaining.add(items.get(index));
            }
        }
        return remaining;
    }

    private static void validateConstantPositions(Set<Integer> constantPositions, int argumentCount)
    {
        if (constantPositions.isEmpty()) {
            throw new IllegalArgumentException("constantPositions is empty");
        }
        for (int position : constantPositions) {
            if (position < 0 || position >= argumentCount) {
                throw new IllegalArgumentException("Invalid constant argument index: " + position);
            }
        }
    }
}
