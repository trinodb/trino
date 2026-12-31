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
import io.trino.spi.function.WindowIndex;

/**
 * A window accumulator that can add the rows of another accumulator without reading them again.
 */
public interface CombinableWindowAccumulator
        extends WindowAccumulator
{
    /**
     * Add the rows of another accumulator, as if they followed the rows of this accumulator.
     * The other accumulator may be empty. It is not changed, and shares no mutable state with this accumulator.
     *
     * @param other an accumulator created by the same factory as this accumulator
     */
    void combine(CombinableWindowAccumulator other);

    /**
     * Returns false when {@link #addInput} already runs in constant time for {@code index}, so building a
     * {@link WindowSegmentTree} would do extra work and allocate unneeded nodes.
     */
    default boolean shouldCombine(WindowIndex index)
    {
        return true;
    }
}
