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
package io.trino.operator.window;

import io.trino.spi.function.WindowAccumulator;

/**
 * Describes when a removable window accumulator can be updated incrementally.
 */
public interface ReusableWindowAccumulator
        extends WindowAccumulator
{
    /**
     * Returns whether the accumulator state can continue to be updated incrementally without rebuilding
     * the frame in frame order.
     */
    default boolean hasReusableState()
    {
        return true;
    }

    /**
     * Returns whether {@link #removeInput} reverses {@link #addInput} without rounding while
     * {@link #hasReusableState()} is {@code true}. Floating-point accumulators return {@code false}
     * so {@code EXCLUDE} frames keep accumulating the contiguous frame before removing the excluded hole.
     */
    default boolean hasExactRemoval()
    {
        return false;
    }

    interface ExactRemoval
            extends ReusableWindowAccumulator
    {
        @Override
        default boolean hasExactRemoval()
        {
            return true;
        }
    }
}
