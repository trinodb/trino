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

import java.util.Set;

import static java.util.Objects.requireNonNull;

/**
 * The result of partially evaluating a scalar function call given constant values
 * for a subset of its arguments.
 */
@Unstable
public sealed interface PartialEvaluationResult
{
    /**
     * The call reduces to the input argument at {@code argumentIndex} unchanged
     * (for example, {@code date_add('day', 0, x) -> x} for a {@code date} or {@code timestamp} {@code x},
     * or {@code translate(x, '', '') -> x}).
     * <p>
     * The reduction must hold for all values of the remaining arguments, including {@code null}.
     */
    record Identity(int argumentIndex)
            implements PartialEvaluationResult
    {
        public Identity
        {
            if (argumentIndex < 0) {
                throw new IllegalArgumentException("argumentIndex must be non-negative: " + argumentIndex);
            }
        }
    }

    /**
     * The call is partially evaluated by precomputing {@code state} from the constant
     * arguments at {@code constantPositions}.
     *
     * @param constantPositions argument indices consumed by partial evaluation
     * @param state precomputed state passed to the partially evaluated implementation
     * @param neverFails whether the partially evaluated call cannot fail for any remaining input values
     */
    record PartiallyEvaluated(Set<Integer> constantPositions, Object state, boolean neverFails)
            implements PartialEvaluationResult
    {
        public PartiallyEvaluated
        {
            constantPositions = Set.copyOf(requireNonNull(constantPositions, "constantPositions is null"));
            if (constantPositions.isEmpty()) {
                throw new IllegalArgumentException("constantPositions is empty");
            }
            for (int position : constantPositions) {
                if (position < 0) {
                    throw new IllegalArgumentException("Invalid constant argument index: " + position);
                }
            }
            requireNonNull(state, "state is null");
        }
    }
}
