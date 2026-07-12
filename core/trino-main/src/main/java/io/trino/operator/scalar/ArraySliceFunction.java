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

import io.trino.operator.scalar.ArrayBlockProjection.Region;
import io.trino.spi.block.Block;
import io.trino.spi.function.ColumnarScalar;
import io.trino.spi.function.Description;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SelectedPositions;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.StandardTypes;
import io.trino.spi.type.Type;

import static com.google.common.math.LongMath.saturatedAdd;
import static io.trino.operator.scalar.ArrayBlockProjection.project;
import static io.trino.spi.StandardErrorCode.INVALID_FUNCTION_ARGUMENT;
import static io.trino.util.Failures.checkCondition;
import static java.lang.Math.toIntExact;

@ScalarFunction("slice")
@Description("Subsets an array given an offset (1-indexed) and length")
public final class ArraySliceFunction
{
    private ArraySliceFunction() {}

    @ColumnarScalar
    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block sliceColumnar(
            SelectedPositions selectedPositions,
            @SqlType("array(E)") Block arrayColumn,
            @SqlType(StandardTypes.BIGINT) Block fromIndexColumn,
            @SqlType(StandardTypes.BIGINT) Block lengthColumn)
    {
        return project(selectedPositions, arrayColumn, fromIndexColumn, lengthColumn, (arrayLength, fromIndex, length) -> {
            checkCondition(length >= 0, INVALID_FUNCTION_ARGUMENT, "length must be greater than or equal to 0");
            checkCondition(fromIndex != 0, INVALID_FUNCTION_ARGUMENT, "SQL array indices start at 1");

            if (arrayLength == 0) {
                return new Region(0, 0);
            }
            if (fromIndex < 0) {
                fromIndex = arrayLength + fromIndex + 1;
            }
            long toIndex = Math.min(saturatedAdd(fromIndex, length), arrayLength + 1L);
            if (fromIndex >= toIndex || fromIndex < 1) {
                return new Region(0, 0);
            }
            return new Region(toIntExact(fromIndex - 1), toIntExact(toIndex - fromIndex));
        });
    }

    @TypeParameter("E")
    @SqlType("array(E)")
    public static Block slice(
            @TypeParameter("E") Type type,
            @SqlType("array(E)") Block array,
            @SqlType(StandardTypes.BIGINT) long fromIndex,
            @SqlType(StandardTypes.BIGINT) long length)
    {
        checkCondition(length >= 0, INVALID_FUNCTION_ARGUMENT, "length must be greater than or equal to 0");
        checkCondition(fromIndex != 0, INVALID_FUNCTION_ARGUMENT, "SQL array indices start at 1");

        int size = array.getPositionCount();
        if (size == 0) {
            return array;
        }

        if (fromIndex < 0) {
            fromIndex = size + fromIndex + 1;
        }

        long toIndex = Math.min(saturatedAdd(fromIndex, length), size + 1L);

        if (fromIndex >= toIndex || fromIndex < 1) {
            return type.createBlockBuilder(null, 0).build();
        }

        return array.getRegion((int) (fromIndex - 1), (int) (toIndex - fromIndex));
    }
}
