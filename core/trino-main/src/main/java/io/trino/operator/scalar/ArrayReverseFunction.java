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

import io.trino.spi.block.Block;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;

import static io.trino.operator.scalar.BlockProjectionUtil.permuteArrayElements;

@ScalarFunction(value = "reverse", neverFails = true)
@Description("Returns an array which has the reversed order of the given array.")
public final class ArrayReverseFunction
{
    private ArrayReverseFunction() {}

    @ColumnarScalar
    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block reverseColumnar(SelectedPositions selectedPositions, @SqlType("array(E)") Block arrayColumn)
    {
        return permuteArrayElements(selectedPositions, arrayColumn, (ids, outputOffset, sourceOffset, length) -> {
            for (int element = 0; element < length; element++) {
                ids[outputOffset + element] = sourceOffset + length - 1 - element;
            }
        });
    }

    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block reverse(@SqlType("array(E)") Block block)
    {
        int arrayLength = block.getPositionCount();

        if (arrayLength < 2) {
            return block;
        }

        int[] positions = new int[arrayLength];
        for (int i = 0; i < arrayLength; i++) {
            positions[i] = arrayLength - i - 1;
        }
        return block.copyPositions(positions, 0, arrayLength);
    }
}
