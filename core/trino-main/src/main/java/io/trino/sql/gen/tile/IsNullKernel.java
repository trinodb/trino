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
package io.trino.sql.gen.tile;

import java.util.Arrays;

import static io.trino.sql.gen.tile.NullMasks.intNullMask;

/// Tests whether a value of any type is null.
final class IsNullKernel
        implements TileKernel
{
    @Override
    public NullRule nullRule()
    {
        return NullRule.NEVER_NULL;
    }

    @Override
    public boolean evaluate(TileRegister left, TileRegister right, TileRegister output, int length)
    {
        int[] results = output.ints();
        if (left.validity() == null) {
            Arrays.fill(results, 0, length, 0);
            return false;
        }

        for (int start = 0; start < length; start += Integer.SIZE) {
            int end = Math.min(start + Integer.SIZE, length);
            int groupValidity = (int) left.validityBits(start, end - start);
            for (int row = start; row < end; row++) {
                results[row] = intNullMask(groupValidity, row);
            }
        }
        return false;
    }
}
