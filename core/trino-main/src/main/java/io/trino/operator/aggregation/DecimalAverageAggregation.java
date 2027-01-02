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

import com.google.common.annotations.VisibleForTesting;
import io.trino.annotation.UsedByGeneratedCode;
import io.trino.operator.aggregation.state.LongDecimalWithOverflowAndLongState;
import io.trino.operator.window.CombinableWindowAccumulator;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.function.AggregationFunction;
import io.trino.spi.function.AggregationState;
import io.trino.spi.function.BlockIndex;
import io.trino.spi.function.BlockPosition;
import io.trino.spi.function.BoundSignature;
import io.trino.spi.function.CombineFunction;
import io.trino.spi.function.Description;
import io.trino.spi.function.InputFunction;
import io.trino.spi.function.LiteralParameters;
import io.trino.spi.function.OutputFunction;
import io.trino.spi.function.SqlNullable;
import io.trino.spi.function.SqlType;
import io.trino.spi.function.TypeParameter;
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;
import io.trino.spi.type.Type;

import java.math.BigDecimal;
import java.math.BigInteger;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.type.Decimals.overflows;
import static io.trino.spi.type.Decimals.writeShortDecimal;
import static io.trino.spi.type.Int128Math.addWithOverflow;
import static io.trino.spi.type.Int128Math.divideRoundUp;
import static java.math.RoundingMode.HALF_UP;

@AggregationFunction(value = "avg", windowAccumulator = DecimalAverageAggregation.DecimalAverageWindowAccumulator.class)
@Description("Calculates the average value")
public final class DecimalAverageAggregation
{
    private static final BigInteger TWO = new BigInteger("2");
    private static final BigInteger OVERFLOW_MULTIPLIER = TWO.pow(128);

    private DecimalAverageAggregation() {}

    @InputFunction
    @LiteralParameters({"p", "s"})
    public static void inputShortDecimal(
            @AggregationState LongDecimalWithOverflowAndLongState state,
            @SqlType("decimal(p,s)") long rightLow)
    {
        state.addLong(1); // row counter

        long overflow = state.addToDecimal(rightLow >> 63, rightLow);
        state.addOverflow(overflow);
    }

    @InputFunction
    @LiteralParameters({"p", "s"})
    public static void inputLongDecimal(
            @AggregationState LongDecimalWithOverflowAndLongState state,
            @BlockPosition @SqlType(value = "decimal(p, s)", nativeContainerType = Int128.class) Int128ArrayBlock block,
            @BlockIndex int position)
    {
        state.addLong(1); // row counter

        long overflow = state.addToDecimal(block.getInt128High(position), block.getInt128Low(position));
        state.addOverflow(overflow);
    }

    @CombineFunction
    public static void combine(@AggregationState LongDecimalWithOverflowAndLongState state, @AggregationState LongDecimalWithOverflowAndLongState otherState)
    {
        // An empty state is zero, so adding to it needs no branch on whether the group has a value
        long overflow = state.addToDecimal(otherState.getDecimalHigh(), otherState.getDecimalLow());
        state.addOverflow(overflow + otherState.getOverflow());

        state.addLong(otherState.getLong()); // row counter
    }

    @SqlNullable
    @OutputFunction("decimal(p,s)")
    public static void outputDecimal(
            @TypeParameter("decimal(p,s)") Type type,
            @AggregationState LongDecimalWithOverflowAndLongState state,
            BlockBuilder out)
    {
        DecimalType decimalType = (DecimalType) type;
        if (state.getLong() == 0) {
            out.appendNull();
            return;
        }
        writeAverage(decimalType, average(state, decimalType), out);
    }

    @VisibleForTesting
    public static Int128 average(LongDecimalWithOverflowAndLongState state, DecimalType type)
    {
        return average(state.getDecimalHigh(), state.getDecimalLow(), state.getOverflow(), state.getLong(), type);
    }

    private static Int128 average(long high, long low, long overflow, long count, DecimalType type)
    {
        if (overflow != 0) {
            BigDecimal sum = new BigDecimal(Int128.valueOf(high, low).toBigInteger(), type.getScale());
            sum = sum.add(new BigDecimal(OVERFLOW_MULTIPLIER.multiply(BigInteger.valueOf(overflow)), type.getScale()));

            return Decimals.encodeScaledValue(sum.divide(BigDecimal.valueOf(count), type.getScale(), HALF_UP), type.getScale());
        }

        Int128 result = divideRoundUp(high, low, 0, 0, count, 0);
        if (overflows(result)) {
            throw new ArithmeticException("Decimal overflow");
        }
        return result;
    }

    private static void writeAverage(DecimalType decimalType, Int128 average, BlockBuilder out)
    {
        if (decimalType.isShort()) {
            writeShortDecimal(out, average.toLongExact());
        }
        else {
            decimalType.writeObject(out, average);
        }
    }

    public static class DecimalAverageWindowAccumulator
            extends AbstractDecimalWindowAccumulator
            implements CombinableWindowAccumulator
    {
        private static final int INSTANCE_SIZE = instanceSize(DecimalAverageWindowAccumulator.class);

        private final DecimalType outputType;

        @UsedByGeneratedCode
        public DecimalAverageWindowAccumulator(BoundSignature boundSignature)
        {
            this(new long[2],
                    0,
                    0,
                    !((DecimalType) boundSignature.getArgumentType(0)).isShort(),
                    (DecimalType) boundSignature.getReturnType());
        }

        private DecimalAverageWindowAccumulator(long[] sum, long overflow, long count, boolean longDecimal, DecimalType outputType)
        {
            super(sum, overflow, count, longDecimal);
            this.outputType = outputType;
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE + sizeOf(sum);
        }

        @Override
        public WindowAccumulator copy()
        {
            return new DecimalAverageWindowAccumulator(sum.clone(), overflow, count, longDecimal, outputType);
        }

        @Override
        public void combine(CombinableWindowAccumulator other)
        {
            DecimalAverageWindowAccumulator that = (DecimalAverageWindowAccumulator) other;
            overflow += addWithOverflow(sum[0], sum[1], that.sum[0], that.sum[1], sum, 0) + that.overflow;
            count += that.count;
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            if (count == 0) {
                blockBuilder.appendNull();
                return;
            }
            writeAverage(outputType, average(sum[0], sum[1], overflow, count, outputType), blockBuilder);
        }
    }
}
