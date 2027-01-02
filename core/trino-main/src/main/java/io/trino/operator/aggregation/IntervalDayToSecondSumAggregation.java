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
import io.trino.operator.aggregation.state.LongIntervalState;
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
import io.trino.type.IntervalDayTimeType;
import io.trino.type.LongInterval;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.trino.operator.window.InternalWindowIndex.mayHaveNull;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;
import static io.trino.spi.type.IntervalField.DAY;
import static io.trino.spi.type.IntervalField.SECOND;
import static io.trino.spi.type.Timestamps.PICOSECONDS_PER_MICROSECOND;
import static io.trino.type.IntervalArithmetic.addMicros;
import static io.trino.type.IntervalDayTimeType.MAX_SHORT_FRACTIONAL_PRECISION;
import static io.trino.type.IntervalDayTimeType.createIntervalDayTimeType;

// The sum is a derived interval, so it carries the field-maximum leading precision and keeps the input's
// fractional-seconds precision (the canonical day-time interval that every operand widens to, and that
// the sum cannot spuriously overflow). A precision above 6 carries picoseconds, so the accumulator keeps
// a microsecond count plus the sub-microsecond fraction.
@AggregationFunction(value = "sum", windowAccumulator = IntervalDayToSecondSumAggregation.IntervalDayToSecondSumWindowAccumulator.class)
public final class IntervalDayToSecondSumAggregation
{
    private IntervalDayToSecondSumAggregation() {}

    @InputFunction
    @LiteralParameters("p")
    public static void sumShort(@AggregationState LongIntervalState state, @SqlType("interval day(9) to second(p)") long value)
    {
        state.setNull(false);
        state.setMicros(addMicros(state.getMicros(), value));
    }

    @InputFunction
    @LiteralParameters("p")
    public static void sumLong(@AggregationState LongIntervalState state, @SqlType("interval day(9) to second(p)") LongInterval value)
    {
        add(state, value.getMicros(), value.getPicosOfMicro());
    }

    @CombineFunction
    public static void combine(@LiteralParameter("p") int precision, @AggregationState LongIntervalState state, @AggregationState LongIntervalState otherState)
    {
        // This state is serialized as a row that is never null, so a null partial state gets here
        // TODO: add a serializer that writes a null state as null, and remove this check
        if (otherState.isNull()) {
            return;
        }

        // The fields of an empty state start at zero, so adding to it needs no check
        if (precision <= MAX_SHORT_FRACTIONAL_PRECISION) {
            // A short interval has no picoseconds. The precision is bound as a constant, so this is not a branch for each row.
            sumShort(state, otherState.getMicros());
            return;
        }
        add(state, otherState.getMicros(), otherState.getPicosOfMicro());
    }

    private static void add(LongIntervalState state, long micros, long picosOfMicro)
    {
        long resultPicos = state.getPicosOfMicro() + picosOfMicro;
        long resultMicros = addMicros(state.getMicros(), micros, resultPicos >= PICOSECONDS_PER_MICROSECOND);
        state.setNull(false);
        state.setMicros(resultMicros);
        state.setPicosOfMicro(resultPicos % PICOSECONDS_PER_MICROSECOND);
    }

    @SqlNullable
    @OutputFunction("interval day(9) to second(p)")
    public static void output(@LiteralParameter("p") int precision, @AggregationState LongIntervalState state, BlockBuilder out)
    {
        if (state.isNull()) {
            out.appendNull();
            return;
        }
        IntervalDayTimeType type = createIntervalDayTimeType(DAY, SECOND, IntervalDayTimeType.maxLeadingPrecision(DAY), precision);
        if (type.isShort()) {
            type.writeLong(out, state.getMicros());
        }
        else {
            type.writeObject(out, new LongInterval(state.getMicros(), (int) state.getPicosOfMicro()));
        }
    }

    public static class IntervalDayToSecondSumWindowAccumulator
            extends AbstractLongSumWindowAccumulator
    {
        private static final int INSTANCE_SIZE = instanceSize(IntervalDayToSecondSumWindowAccumulator.class);

        private final IntervalDayTimeType outputType;
        private final boolean shortInterval;
        private int picosOfMicro;

        @UsedByGeneratedCode
        public IntervalDayToSecondSumWindowAccumulator(BoundSignature boundSignature)
        {
            this((IntervalDayTimeType) boundSignature.getReturnType(), 0, 0, 0, 0);
        }

        private IntervalDayToSecondSumWindowAccumulator(IntervalDayTimeType outputType, long count, long sumHigh, long sumLow, int picosOfMicro)
        {
            this.outputType = outputType;
            this.shortInterval = outputType.isShort();
            this.count = count;
            this.sumHigh = sumHigh;
            this.sumLow = sumLow;
            this.picosOfMicro = picosOfMicro;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE;
        }

        @Override
        public WindowAccumulator copy()
        {
            return new IntervalDayToSecondSumWindowAccumulator(outputType, count, sumHigh, sumLow, picosOfMicro);
        }

        @Override
        public void addInput(WindowIndex index, int startPosition, int endPosition)
        {
            boolean checkNulls = mayHaveNull(index, 0);
            if (shortInterval) {
                for (int i = startPosition; i <= endPosition; i++) {
                    if (checkNulls && index.isNull(0, i)) {
                        continue;
                    }
                    addSigned(index.getLong(0, i));
                    count++;
                }
                return;
            }
            for (int i = startPosition; i <= endPosition; i++) {
                if (checkNulls && index.isNull(0, i)) {
                    continue;
                }
                LongInterval value = (LongInterval) index.getObject(0, i);
                addSigned(value.getMicros());
                int resultPicos = picosOfMicro + value.getPicosOfMicro();
                if (resultPicos >= PICOSECONDS_PER_MICROSECOND) {
                    resultPicos -= PICOSECONDS_PER_MICROSECOND;
                    addSigned(1);
                }
                picosOfMicro = resultPicos;
                count++;
            }
        }

        @Override
        public boolean removeInput(WindowIndex index, int startPosition, int endPosition)
        {
            // Modular 128-bit microsecond accumulation reverses addInput without intermediate overflow
            // when excluded or sliding rows temporarily push the running total past 64 bits.
            boolean checkNulls = mayHaveNull(index, 0);
            if (shortInterval) {
                for (int i = startPosition; i <= endPosition; i++) {
                    if (checkNulls && index.isNull(0, i)) {
                        continue;
                    }
                    subtractSigned(index.getLong(0, i));
                    count--;
                }
                return true;
            }
            for (int i = startPosition; i <= endPosition; i++) {
                if (checkNulls && index.isNull(0, i)) {
                    continue;
                }
                LongInterval value = (LongInterval) index.getObject(0, i);
                subtractSigned(value.getMicros());
                int resultPicos = picosOfMicro - value.getPicosOfMicro();
                if (resultPicos < 0) {
                    resultPicos += PICOSECONDS_PER_MICROSECOND;
                    subtractSigned(1);
                }
                picosOfMicro = resultPicos;
                count--;
            }
            return true;
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            if (count == 0) {
                blockBuilder.appendNull();
                return;
            }
            if (sumHigh != (sumLow >> 63)) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Interval day to second sum overflow");
            }
            if (shortInterval) {
                outputType.writeLong(blockBuilder, sumLow);
            }
            else {
                outputType.writeObject(blockBuilder, new LongInterval(sumLow, picosOfMicro));
            }
        }
    }
}
