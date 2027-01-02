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
import io.trino.spi.function.Convention;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.StandardTypes;

import java.lang.invoke.MethodHandle;

import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION_NOT_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.NEVER_NULL;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.COMPARISON_UNORDERED_LAST;
import static io.trino.util.Failures.internalError;

/// Tests a value against sorted, disjoint [low, high) ranges. A null first
/// or last bound denotes an unbounded end. The planner supplies the bounds.
@ScalarFunction(value = InHalfOpenRangesFunction.NAME, hidden = true, neverFails = true)
public final class InHalfOpenRangesFunction
{
    public static final String NAME = "$internal$in_half_open_ranges";

    private InHalfOpenRangesFunction() {}

    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    public static boolean contains(
            @OperatorDependency(
                    operator = COMPARISON_UNORDERED_LAST,
                    argumentTypes = {"T", "T"},
                    convention = @Convention(arguments = {BLOCK_POSITION_NOT_NULL, NEVER_NULL}, result = FAIL_ON_NULL))
            MethodHandle comparison,
            @SqlType("T") Object value,
            @SqlType("array(T)") Block bounds)
    {
        // Find the first bound greater than the value. Each bound crossed
        // alternates between entering and leaving the set.
        int low = 0;
        int high = bounds.getPositionCount();
        try {
            while (low < high) {
                int middle = (low + high) >>> 1;
                if (bounds.isNull(middle) ? middle == 0 : (long) comparison.invoke(bounds, middle, value) <= 0) {
                    low = middle + 1;
                }
                else {
                    high = middle;
                }
            }
        }
        catch (Throwable throwable) {
            throw internalError(throwable);
        }
        return (low & 1) != 0;
    }
}
