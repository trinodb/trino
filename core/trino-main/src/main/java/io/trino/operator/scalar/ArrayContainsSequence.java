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
import io.trino.spi.function.Description;
import io.trino.spi.function.OperatorDependency;
import io.trino.spi.function.ScalarFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.type.StandardTypes;
import io.trino.type.BlockTypeOperators.BlockPositionIsIdentical;

import static io.trino.spi.function.InvocationConvention.InvocationArgumentConvention.BLOCK_POSITION;
import static io.trino.spi.function.InvocationConvention.InvocationReturnConvention.FAIL_ON_NULL;
import static io.trino.spi.function.OperatorType.IDENTICAL;

@Description("Determines whether an array contains a sequence, with the values in the exact order")
@ScalarFunction(value = "contains_sequence", neverFails = true)
public final class ArrayContainsSequence
{
    static final int KMP_MIN_WASTED_COMPARISONS = 16;

    private ArrayContainsSequence() {}

    @TypeParameter("T")
    @SqlType(StandardTypes.BOOLEAN)
    @SqlNullable
    public static Boolean containsSequence(
            @OperatorDependency(
                    operator = IDENTICAL,
                    argumentTypes = {"T", "T"},
                    convention = @Convention(arguments = {BLOCK_POSITION, BLOCK_POSITION}, result = FAIL_ON_NULL))
            BlockPositionIsIdentical identical,
            @SqlType("array(T)") Block arrayBlock,
            @SqlType("array(T)") Block value)
    {
        int valueLength = value.getPositionCount();
        if (valueLength == 0) {
            return true;
        }
        int arrayLimit = arrayBlock.getPositionCount() - valueLength;
        if (arrayLimit < 0) {
            return false;
        }

        // Scan linearly until failed partial matches reach max(16, M - 1), then switch to KMP
        // at the mismatch position carrying the matched prefix length.
        int kmpBudget = Math.max(KMP_MIN_WASTED_COMPARISONS, valueLength - 1);
        for (int arrayPosition = 0; arrayPosition <= arrayLimit; arrayPosition++) {
            if (!identical.isIdentical(arrayBlock, arrayPosition, value, 0)) {
                continue;
            }
            int valuePosition = 1;
            while (valuePosition < valueLength && identical.isIdentical(arrayBlock, arrayPosition + valuePosition, value, valuePosition)) {
                valuePosition++;
            }
            if (valuePosition == valueLength) {
                return true;
            }
            if (valueLength > 2 && arrayPosition < arrayLimit) {
                kmpBudget -= valuePosition;
                if (kmpBudget <= 0) {
                    return containsSequenceKmp(identical, arrayBlock, value, arrayPosition + valuePosition, valuePosition);
                }
            }
        }
        return false;
    }

    private static boolean containsSequenceKmp(
            BlockPositionIsIdentical identical,
            Block arrayBlock,
            Block value,
            int arrayPosition,
            int matchedLength)
    {
        int valueLength = value.getPositionCount();
        int arrayLimit = arrayBlock.getPositionCount() - valueLength;
        // Full matches return immediately, so fallback only consults the first M - 1 entries.
        int[] longestPrefixSuffix = computePrefixTable(identical, value, valueLength - 1);
        int valuePosition = longestPrefixSuffix[matchedLength - 1];
        while (arrayPosition - valuePosition <= arrayLimit) {
            if (identical.isIdentical(arrayBlock, arrayPosition, value, valuePosition)) {
                valuePosition++;
                if (valuePosition == valueLength) {
                    return true;
                }
                arrayPosition++;
            }
            else if (valuePosition > 0) {
                valuePosition = longestPrefixSuffix[valuePosition - 1];
            }
            else {
                arrayPosition++;
            }
        }
        return false;
    }

    private static int[] computePrefixTable(BlockPositionIsIdentical identical, Block value, int length)
    {
        int[] longestPrefixSuffix = new int[length];
        int prefixLength = 0;
        int index = 1;
        while (index < length) {
            if (identical.isIdentical(value, index, value, prefixLength)) {
                prefixLength++;
                longestPrefixSuffix[index] = prefixLength;
                index++;
            }
            else if (prefixLength > 0) {
                prefixLength = longestPrefixSuffix[prefixLength - 1];
            }
            else {
                index++;
            }
        }
        return longestPrefixSuffix;
    }
}
