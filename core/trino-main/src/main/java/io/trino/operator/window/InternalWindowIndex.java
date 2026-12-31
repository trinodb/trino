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

import io.trino.annotation.UsedByGeneratedCode;
import io.trino.spi.block.Block;
import io.trino.spi.function.WindowIndex;

public interface InternalWindowIndex
        extends WindowIndex
{
    /**
     * Returns {@code false} only when {@code channel} contains no nulls anywhere in the underlying index
     * (not just the current partition). Returning {@code true} is always safe.
     */
    default boolean mayHaveNull(int channel)
    {
        return true;
    }

    static boolean mayHaveNull(WindowIndex index, int channel)
    {
        return !(index instanceof InternalWindowIndex internalIndex) || internalIndex.mayHaveNull(channel);
    }

    @UsedByGeneratedCode
    Block getRawBlock(int channel, int position);

    @UsedByGeneratedCode
    int getRawBlockPosition(int position);
}
