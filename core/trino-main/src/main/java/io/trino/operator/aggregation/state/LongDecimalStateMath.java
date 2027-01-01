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

/**
 * The 128-bit arithmetic of the decimal states, on values rather than states. The states' default
 * methods write it out instead, see {@link LongDecimalWithOverflowState#addToDecimal}.
 * {@link LongDecimalWithOverflowState} and {@link LongDecimalWithOverflowAndLongState} each keep
 * their own default methods: a default shared through a common super-interface would see the
 * state classes of both at its accessor calls, which would turn megamorphic and stop inlining.
 */
final class LongDecimalStateMath
{
    private LongDecimalStateMath() {}

    /**
     * Returns the high half of the sum of two 128-bit values, wrapping around on overflow. The low
     * half of the sum is the sum of the low halves.
     */
    static long addHigh(long leftHigh, long leftLow, long rightHigh, long rightLow)
    {
        long sumLow = leftLow + rightLow;
        // carry out of the low halves without a branch, which random values would mispredict half the time
        long carry = ((leftLow & rightLow) | ((leftLow | rightLow) & ~sumLow)) >>> 63;
        return leftHigh + rightHigh + carry;
    }

    /**
     * Returns 1 if a 128-bit sum wrapped past the largest 128-bit value, -1 if past the smallest,
     * otherwise 0, from the high halves of the addends and of the sum.
     */
    static long overflow(long leftHigh, long rightHigh, long sumHigh)
    {
        // the sum wrapped when both addends have the same sign and the sum has the other; testing
        // the signs one by one would branch on the sign of each value, which random values mispredict
        if (((leftHigh ^ sumHigh) & (rightHigh ^ sumHigh)) < 0) {
            return leftHigh < 0 ? -1 : 1;
        }
        return 0;
    }
}
