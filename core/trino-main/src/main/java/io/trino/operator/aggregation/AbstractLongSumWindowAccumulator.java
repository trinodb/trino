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
package io.trino.operator.aggregation;

import io.trino.operator.window.ReusableWindowAccumulator.ExactRemoval;

// A window contains at most Integer.MAX_VALUE signed longs, so the sum fits in 128 bits.
abstract class AbstractLongSumWindowAccumulator
        implements ExactRemoval
{
    long count;
    long sumHigh;
    long sumLow;

    final void addSigned(long value)
    {
        long low = sumLow + value;
        long carry = ((sumLow & value) | ((sumLow | value) & ~low)) >>> 63;
        sumHigh += (value >> 63) + carry;
        sumLow = low;
    }

    final void subtractSigned(long value)
    {
        long low = sumLow - value;
        long borrow = ((~sumLow & value) | (~(sumLow ^ value) & low)) >>> 63;
        sumHigh -= (value >> 63) + borrow;
        sumLow = low;
    }
}
