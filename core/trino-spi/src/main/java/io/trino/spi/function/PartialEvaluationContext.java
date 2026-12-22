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
import io.trino.spi.type.Type;

import java.util.ArrayList;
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

    public Optional<Constant> constant(int position)
    {
        return arguments.get(position);
    }

    public static BoundSignature remainingSignature(BoundSignature boundSignature, Set<Integer> constantPositions)
    {
        int arity = boundSignature.getArity();
        if (constantPositions.isEmpty()) {
            throw new IllegalArgumentException("constantPositions is empty");
        }
        for (int position : constantPositions) {
            if (position < 0 || position >= arity) {
                throw new IllegalArgumentException("Invalid constant argument index: " + position);
            }
        }
        List<Type> remainingArgumentTypes = new ArrayList<>(arity - constantPositions.size());
        for (int index = 0; index < arity; index++) {
            if (!constantPositions.contains(index)) {
                remainingArgumentTypes.add(boundSignature.getArgumentType(index));
            }
        }
        return new BoundSignature(boundSignature.getName(), boundSignature.getReturnType(), remainingArgumentTypes);
    }
}
