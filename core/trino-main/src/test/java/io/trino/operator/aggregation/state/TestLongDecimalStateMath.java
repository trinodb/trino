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
package io.trino.operator.aggregation.state;

import io.trino.spi.type.Int128Math;
import org.junit.jupiter.api.Test;

import static io.trino.operator.aggregation.state.LongDecimalStateMath.addHigh;
import static io.trino.operator.aggregation.state.LongDecimalStateMath.overflow;
import static java.lang.Long.MAX_VALUE;
import static java.lang.Long.MIN_VALUE;
import static org.assertj.core.api.Assertions.assertThat;

public class TestLongDecimalStateMath
{
    @Test
    public void testAddMatchesInt128Math()
    {
        // each row is leftHigh, leftLow, rightHigh, rightLow
        long[][] cases = {
                {0, 0, 0, 0},
                // low halves whose unsigned sum reaches or passes 2^64 carry into the high half
                {0, -1, 0, 1},
                {0, -1, 0, -1},
                {0, MIN_VALUE, 0, MIN_VALUE},
                // low halves that pass the signed range without an unsigned carry
                {0, MAX_VALUE, 0, 1},
                {0, MIN_VALUE, 0, MAX_VALUE},
                // sums past the largest value, the first pushed there only by the carry
                {MAX_VALUE, -1, 0, 1},
                {MAX_VALUE, -1, MAX_VALUE, -1},
                // high halves that wrap below the smallest value, and a carry that cancels the wrap
                {MIN_VALUE, 0, -1, 0},
                {MIN_VALUE, -1, -1, 1},
                {MIN_VALUE, 0, MIN_VALUE, 0},
                // addends of opposite signs never overflow
                {MAX_VALUE, -1, MIN_VALUE, 0},
                {-1, -1, 0, 1},
        };
        for (long[] addends : cases) {
            assertAdd(addends[0], addends[1], addends[2], addends[3]);
            assertAdd(addends[2], addends[3], addends[0], addends[1]);
        }
    }

    private static void assertAdd(long leftHigh, long leftLow, long rightHigh, long rightLow)
    {
        long[] expectedSum = new long[2];
        long expectedOverflow = Int128Math.addWithOverflow(leftHigh, leftLow, rightHigh, rightLow, expectedSum, 0);

        long sumHigh = addHigh(leftHigh, leftLow, rightHigh, rightLow);
        String addends = "(%s, %s) + (%s, %s)".formatted(leftHigh, leftLow, rightHigh, rightLow);
        assertThat(sumHigh).as("high half of %s", addends).isEqualTo(expectedSum[0]);
        assertThat(overflow(leftHigh, rightHigh, sumHigh)).as("overflow of %s", addends).isEqualTo(expectedOverflow);
    }
}
