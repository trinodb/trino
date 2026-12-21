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

import io.trino.array.LongBigArray;
import io.trino.spi.function.AccumulatorState;
import io.trino.spi.function.AccumulatorStateFactory;
import jakarta.annotation.Nullable;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.operator.aggregation.state.LongDecimalStateMath.addHigh;
import static io.trino.operator.aggregation.state.LongDecimalStateMath.overflow;
import static io.trino.spi.type.Int128Math.addWithOverflow;

public class LongDecimalWithOverflowAndLongStateFactory
        implements AccumulatorStateFactory<LongDecimalWithOverflowAndLongState>
{
    @Override
    public LongDecimalWithOverflowAndLongState createSingleState()
    {
        return new SingleLongDecimalWithOverflowAndLongState();
    }

    @Override
    public LongDecimalWithOverflowAndLongState createGroupedState()
    {
        return new GroupedLongDecimalWithOverflowAndLongState();
    }

    private static final class GroupedLongDecimalWithOverflowAndLongState
            extends AbstractGroupedAccumulatorState
            implements LongDecimalWithOverflowAndLongState
    {
        private static final int INSTANCE_SIZE = instanceSize(GroupedLongDecimalWithOverflowAndLongState.class);
        private final LongBigArray longs = new LongBigArray();
        /**
         * Stores 128-bit decimals as pairs of longs
         */
        private final LongBigArray unscaledDecimals = new LongBigArray();
        @Nullable
        private LongBigArray overflows; // lazily initialized on the first overflow

        @Override
        public void ensureCapacity(int size)
        {
            longs.ensureCapacity(size);
            unscaledDecimals.ensureCapacity(size * 2L);
            if (overflows != null) {
                overflows.ensureCapacity(size);
            }
        }

        @Override
        public long getLong()
        {
            return longs.get(getGroupId());
        }

        @Override
        public void setLong(long value)
        {
            longs.set(getGroupId(), value);
        }

        @Override
        public void addLong(long value)
        {
            longs.add(getGroupId(), value);
        }

        @Override
        public long getDecimalHigh()
        {
            return unscaledDecimals.get(getGroupId() * 2L);
        }

        @Override
        public void setDecimalHigh(long high)
        {
            unscaledDecimals.set(getGroupId() * 2L, high);
        }

        @Override
        public long getDecimalLow()
        {
            return unscaledDecimals.get(getGroupId() * 2L + 1);
        }

        @Override
        public void setDecimalLow(long low)
        {
            unscaledDecimals.set(getGroupId() * 2L + 1, low);
        }

        @Override
        public void setDecimal(long high, long low)
        {
            long index = getGroupId() * 2L;
            long[] decimal = unscaledDecimals.getSegment(index);
            int offset = unscaledDecimals.getOffset(index);
            decimal[offset] = high;
            decimal[offset + 1] = low;
        }

        @Override
        public long addToDecimal(long high, long low)
        {
            // the pair is adjacent in one segment, so update it in place
            long index = getGroupId() * 2L;
            long[] decimal = unscaledDecimals.getSegment(index);
            int offset = unscaledDecimals.getOffset(index);
            return addWithOverflow(decimal[offset], decimal[offset + 1], high, low, decimal, offset);
        }

        @Override
        public long getOverflow()
        {
            if (overflows == null) {
                return 0;
            }
            return overflows.get(getGroupId());
        }

        @Override
        public void setOverflow(long overflow)
        {
            // setOverflow(0) must overwrite any existing overflow value
            if (overflow == 0 && overflows == null) {
                return;
            }
            long groupId = getGroupId();
            if (overflows == null) {
                overflows = new LongBigArray();
                overflows.ensureCapacity(longs.getCapacity());
            }
            overflows.set(groupId, overflow);
        }

        @Override
        public void addOverflow(long overflow)
        {
            if (overflow != 0) {
                long groupId = getGroupId();
                if (overflows == null) {
                    overflows = new LongBigArray();
                    overflows.ensureCapacity(longs.getCapacity());
                }
                overflows.add(groupId, overflow);
            }
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE + longs.sizeOf() + unscaledDecimals.sizeOf() + (overflows == null ? 0 : overflows.sizeOf());
        }
    }

    private static final class SingleLongDecimalWithOverflowAndLongState
            implements LongDecimalWithOverflowAndLongState
    {
        private static final int INSTANCE_SIZE = instanceSize(SingleLongDecimalWithOverflowAndLongState.class);

        private long longValue;
        private long decimalHigh;
        private long decimalLow;
        private long overflow;

        public SingleLongDecimalWithOverflowAndLongState() {}

        // for copying
        private SingleLongDecimalWithOverflowAndLongState(long longValue, long decimalHigh, long decimalLow, long overflow)
        {
            this.longValue = longValue;
            this.decimalHigh = decimalHigh;
            this.decimalLow = decimalLow;
            this.overflow = overflow;
        }

        @Override
        public long getLong()
        {
            return longValue;
        }

        @Override
        public void setLong(long value)
        {
            this.longValue = value;
        }

        @Override
        public void addLong(long value)
        {
            longValue += value;
        }

        @Override
        public long getDecimalHigh()
        {
            return decimalHigh;
        }

        @Override
        public void setDecimalHigh(long high)
        {
            this.decimalHigh = high;
        }

        @Override
        public long getDecimalLow()
        {
            return decimalLow;
        }

        @Override
        public void setDecimalLow(long low)
        {
            this.decimalLow = low;
        }

        @Override
        public void setDecimal(long high, long low)
        {
            this.decimalHigh = high;
            this.decimalLow = low;
        }

        @Override
        public long addToDecimal(long high, long low)
        {
            long leftHigh = decimalHigh;
            long leftLow = decimalLow;
            decimalHigh = addHigh(leftHigh, leftLow, high, low);
            decimalLow = leftLow + low;
            return overflow(leftHigh, high, decimalHigh);
        }

        @Override
        public long getOverflow()
        {
            return overflow;
        }

        @Override
        public void setOverflow(long overflow)
        {
            this.overflow = overflow;
        }

        @Override
        public void addOverflow(long overflow)
        {
            this.overflow += overflow;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE;
        }

        @Override
        public AccumulatorState copy()
        {
            return new SingleLongDecimalWithOverflowAndLongState(longValue, decimalHigh, decimalLow, overflow);
        }
    }
}
