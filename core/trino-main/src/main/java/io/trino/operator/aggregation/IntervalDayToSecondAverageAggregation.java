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

import io.trino.annotation.UsedByGeneratedCode;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongState;
import io.trino.operator.window.CombinableWindowAccumulator;
import io.trino.operator.window.ReusableWindowAccumulator.ExactRemoval;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.LiteralParameter;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.function.WindowIndex;
import io.trino.spi.type.Int128;
import io.trino.type.IntervalDayTimeType;
import io.trino.type.LongInterval;

import java.math.BigInteger;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.operator.window.InternalWindowIndex.mayHaveNull;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.Decimals.bigIntegerTenToNth;
import static io.trino.spi.type.Int128Math.addWithOverflow;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.type.IntervalDayTimeType.MAX_FRACTIONAL_PRECISION;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;

// The average is a derived interval that keeps the input's fractional-seconds precision. The sum is
// accumulated as a 128-bit count of picoseconds so it neither overflows nor loses the sub-microsecond
// fraction, then divided by the row count at output.
@AggregationFunction(value = "avg", windowAccumulator = IntervalDayToSecondAverageAggregation.IntervalDayToSecondAverageWindowAccumulator.class)
public final class IntervalDayToSecondAverageAggregation
{
    private static final BigInteger PICOSECONDS_PER_MICROSECOND_BIG = BigInteger.valueOf(PICOSECONDS_PER_MICROSECOND);
    private static final BigInteger OVERFLOW_MULTIPLIER = BigInteger.TWO.pow(128);

    private IntervalDayToSecondAverageAggregation() {}

    @InputFunction
    @LiteralParameters("p")
    public static void averageShort(@AggregationState LongDecimalWithOverflowAndLongState state, @SqlType("interval day(9) to second(p)") long value)
    {
        addPicoseconds(state, value, 0);
    }

    @InputFunction
    @LiteralParameters("p")
    public static void averageLong(@AggregationState LongDecimalWithOverflowAndLongState state, @SqlType("interval day(9) to second(p)") LongInterval value)
    {
        addPicoseconds(state, value.getMicros(), value.getPicosOfMicro());
    }

    /// Adds an interval's `micros * 1_000_000 + picosOfMicro` total picoseconds to the 128-bit accumulator.
    private static void addPicoseconds(LongDecimalWithOverflowAndLongState state, long micros, long picosOfMicro)
    {
        long productLow = micros * PICOSECONDS_PER_MICROSECOND;
        long productHigh = Math.multiplyHigh(micros, PICOSECONDS_PER_MICROSECOND);
        long low = productLow + picosOfMicro;
        if (Long.compareUnsigned(low, productLow) < 0) {
            productHigh++;
        }

        long overflow = state.addToDecimal(productHigh, low);
        state.addOverflow(overflow);
        state.addLong(1);
    }

    @CombineFunction
    public static void combine(@AggregationState LongDecimalWithOverflowAndLongState state, @AggregationState LongDecimalWithOverflowAndLongState otherState)
    {
        // An empty state is zero, so adding to it needs no branch on whether the group has a value
        long overflow = state.addToDecimal(otherState.getDecimalHigh(), otherState.getDecimalLow());
        state.addOverflow(Math.addExact(overflow, otherState.getOverflow()));
        state.addLong(otherState.getLong());
    }

    @SqlNullable
    @OutputFunction("interval day(9) to second(p)")
    public static void output(@LiteralParameter("p") int precision, @AggregationState LongDecimalWithOverflowAndLongState state, BlockBuilder out)
    {
        if (state.getLong() == 0) {
            out.appendNull();
            return;
        }
        IntervalDayTimeType type = createIntervalDayTimeType(DAY, SECOND, IntervalDayTimeType.maxLeadingPrecision(DAY), precision);
        BigInteger quantum = bigIntegerTenToNth(MAX_FRACTIONAL_PRECISION - precision);
        writeAverage(type, quantum, state.getDecimalHigh(), state.getDecimalLow(), state.getOverflow(), state.getLong(), out);
    }

    private static void writeAverage(IntervalDayTimeType type, BigInteger quantum, long high, long low, long overflow, long count, BlockBuilder out)
    {
        BigInteger total = Int128.valueOf(high, low).toBigInteger();
        if (overflow != 0) {
            total = total.add(OVERFLOW_MULTIPLIER.multiply(BigInteger.valueOf(overflow)));
        }
        // Round the exact average once to the output precision, with ties toward positive infinity.
        // Rounding to picoseconds first can move a value below the final midpoint onto that midpoint.
        BigInteger divisor = BigInteger.valueOf(count).multiply(quantum);
        BigInteger[] quotientAndRemainder = total.divideAndRemainder(divisor);
        BigInteger units = quotientAndRemainder[0];
        int comparison = quotientAndRemainder[1].abs().shiftLeft(1).compareTo(divisor);
        if (comparison > 0 || (comparison == 0 && total.signum() > 0)) {
            units = units.add(BigInteger.valueOf(total.signum()));
        }
        BigInteger averagePicoseconds = units.multiply(quantum);

        // split the average into a microsecond count plus the picoseconds within the last microsecond
        BigInteger[] microsAndPicos = averagePicoseconds.divideAndRemainder(PICOSECONDS_PER_MICROSECOND_BIG);
        long micros;
        long picosOfMicro = microsAndPicos[1].longValue();
        try {
            micros = microsAndPicos[0].longValueExact();
            if (picosOfMicro < 0) {
                micros = Math.decrementExact(micros);
                picosOfMicro += PICOSECONDS_PER_MICROSECOND;
            }
        }
        catch (ArithmeticException e) {
            throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Interval day to second average overflow", e);
        }
        if (type.isShort()) {
            type.writeLong(out, micros);
        }
        else {
            type.writeObject(out, new LongInterval(micros, (int) picosOfMicro));
        }
    }

    public static class IntervalDayToSecondAverageWindowAccumulator
            implements CombinableWindowAccumulator, ExactRemoval
    {
        private static final int INSTANCE_SIZE = instanceSize(IntervalDayToSecondAverageWindowAccumulator.class);

        // sum[0] is the high 64 bits, sum[1] the low 64 bits of the running 128-bit picosecond sum
        private final long[] sum;
        private long overflow;
        private long count;
        private final IntervalDayTimeType outputType;
        private final BigInteger quantum;
        private final boolean shortInterval;

        @UsedByGeneratedCode
        public IntervalDayToSecondAverageWindowAccumulator(BoundSignature boundSignature)
        {
            IntervalDayTimeType type = (IntervalDayTimeType) boundSignature.getReturnType();
            this.sum = new long[2];
            this.outputType = type;
            this.quantum = bigIntegerTenToNth(MAX_FRACTIONAL_PRECISION - type.getFractionalPrecision());
            this.shortInterval = type.isShort();
        }

        private IntervalDayToSecondAverageWindowAccumulator(long[] sum, long overflow, long count, IntervalDayTimeType outputType, BigInteger quantum)
        {
            this.sum = sum;
            this.overflow = overflow;
            this.count = count;
            this.outputType = outputType;
            this.quantum = quantum;
            this.shortInterval = outputType.isShort();
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE + sizeOf(sum);
        }

        @Override
        public WindowAccumulator copy()
        {
            return new IntervalDayToSecondAverageWindowAccumulator(sum.clone(), overflow, count, outputType, quantum);
        }

        @Override
        public void addInput(WindowIndex index, int startPosition, int endPosition)
        {
            accumulate(index, startPosition, endPosition, false);
        }

        @Override
        public boolean removeInput(WindowIndex index, int startPosition, int endPosition)
        {
            // Modular 128-bit addition of negated picoseconds exactly reverses addInput, including overflow.
            accumulate(index, startPosition, endPosition, true);
            return true;
        }

        @Override
        public void combine(CombinableWindowAccumulator other)
        {
            IntervalDayToSecondAverageWindowAccumulator that = (IntervalDayToSecondAverageWindowAccumulator) other;
            overflow += addWithOverflow(sum[0], sum[1], that.sum[0], that.sum[1], sum, 0) + that.overflow;
            count += that.count;
        }

        private void accumulate(WindowIndex index, int startPosition, int endPosition, boolean subtract)
        {
            boolean checkNulls = mayHaveNull(index, 0);
            for (int i = startPosition; i <= endPosition; i++) {
                if (checkNulls && index.isNull(0, i)) {
                    continue;
                }

                long micros;
                long picosOfMicro;
                if (shortInterval) {
                    micros = index.getLong(0, i);
                    picosOfMicro = 0;
                }
                else {
                    LongInterval value = (LongInterval) index.getObject(0, i);
                    micros = value.getMicros();
                    picosOfMicro = value.getPicosOfMicro();
                }

                long productLow = micros * PICOSECONDS_PER_MICROSECOND;
                long productHigh = Math.multiplyHigh(micros, PICOSECONDS_PER_MICROSECOND);
                long low = productLow + picosOfMicro;
                if (Long.compareUnsigned(low, productLow) < 0) {
                    productHigh++;
                }

                if (subtract) {
                    long negatedHigh = ~productHigh;
                    if (low == 0) {
                        negatedHigh++;
                    }
                    productHigh = negatedHigh;
                    low = -low;
                    count--;
                }
                else {
                    count++;
                }

                overflow += addWithOverflow(sum[0], sum[1], productHigh, low, sum, 0);
            }
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            if (count == 0) {
                blockBuilder.appendNull();
                return;
            }
            writeAverage(outputType, quantum, sum[0], sum[1], overflow, count, blockBuilder);
        }
    }
}
