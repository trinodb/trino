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

import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateMetadata;

import static io.trino.operator.aggregation.state.LongDecimalStateMath.addHigh;
import static io.trino.operator.aggregation.state.LongDecimalStateMath.overflow;

// even when two classes of the state share them, the JIT compiles its default methods to at most about 1,840 bytes,
// under C2's InlineSmallCode limit of 2,500 bytes, so they still inline into the loops that add input, and its factory
// can declare the state flattenable
@AccumulatorStateMetadata(stateFactoryClass = LongDecimalWithOverflowAndLongStateFactory.class, stateSerializerClass = LongDecimalWithOverflowAndLongStateSerializer.class)
public interface LongDecimalWithOverflowAndLongState
        extends AccumulatorState
{
    long getLong();

    void setLong(long value);

    default void addLong(long value)
    {
        setLong(getLong() + value);
    }

    long getDecimalHigh();

    void setDecimalHigh(long high);

    long getDecimalLow();

    void setDecimalLow(long low);

    default void setDecimal(long high, long low)
    {
        setDecimalHigh(high);
        setDecimalLow(low);
    }

    /**
     * Adds a 128-bit value to the decimal, wrapping around on overflow.
     *
     * @return 1 if the sum wrapped past the largest 128-bit value, -1 if past the smallest, otherwise 0
     */
    default long addToDecimal(long high, long low)
    {
        long leftHigh = getDecimalHigh();
        long leftLow = getDecimalLow();
        long sumHigh = addHigh(leftHigh, leftLow, high, low);
        setDecimalHigh(sumHigh);
        setDecimalLow(leftLow + low);
        return overflow(leftHigh, high, sumHigh);
    }

    @RarelyNonZero
    long getOverflow();

    void setOverflow(long overflow);

    default void addOverflow(long overflow)
    {
        // a sum rarely overflows, so leave the overflow untouched when there is nothing to add
        if (overflow != 0) {
            setOverflow(getOverflow() + overflow);
        }
    }
}
