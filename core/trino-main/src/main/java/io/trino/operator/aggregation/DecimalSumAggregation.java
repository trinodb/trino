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
import io.trino.operator.aggregation.state.LongDecimalWithOverflowState;
import io.trino.spi.TrinoException;
import io.trino.spi.block.BlockBuilder;
import io.trino.spi.block.Int128ArrayBlock;
import io.trino.spi.block.Int128ArrayBlockBuilder;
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
import io.trino.spi.function.WindowAccumulator;
import io.trino.spi.type.DecimalType;
import io.trino.spi.type.Decimals;
import io.trino.spi.type.Int128;

import static io.airlift.slice.SizeOf.instanceSize;
import static io.airlift.slice.SizeOf.sizeOf;
import static io.trino.spi.StandardErrorCode.NUMERIC_VALUE_OUT_OF_RANGE;

@AggregationFunction(value = "sum", windowAccumulator = DecimalSumAggregation.DecimalSumWindowAccumulator.class)
@Description("Calculates the sum over the input values")
public final class DecimalSumAggregation
{
    private DecimalSumAggregation() {}

    @InputFunction
    @LiteralParameters({"p", "s"})
    public static void inputShortDecimal(
            @AggregationState LongDecimalWithOverflowState state,
            @SqlType("decimal(p,s)") long rightLow)
    {
        state.setNotNull(true);

        long overflow = state.addToDecimal(rightLow >> 63, rightLow);
        state.addOverflow(overflow);
    }

    @InputFunction
    @LiteralParameters({"p", "s"})
    public static void inputLongDecimal(
            @AggregationState LongDecimalWithOverflowState state,
            @BlockPosition @SqlType(value = "decimal(p,s)", nativeContainerType = Int128.class) Int128ArrayBlock block,
            @BlockIndex int position)
    {
        state.setNotNull(true);

        long overflow = state.addToDecimal(block.getInt128High(position), block.getInt128Low(position));
        state.addOverflow(overflow);
    }

    @CombineFunction
    public static void combine(@AggregationState LongDecimalWithOverflowState state, @AggregationState LongDecimalWithOverflowState otherState)
    {
        // An empty state is zero, so adding to it needs no branch on whether the group has a value
        state.setNotNull(true);
        long overflow = state.addToDecimal(otherState.getDecimalHigh(), otherState.getDecimalLow());
        state.addOverflow(Math.addExact(overflow, otherState.getOverflow()));
    }

    @SqlNullable
    @OutputFunction("decimal(38,s)")
    public static void outputDecimal(@AggregationState LongDecimalWithOverflowState state, BlockBuilder out)
    {
        if (state.isNotNull()) {
            if (state.getOverflow() != 0) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Decimal overflow");
            }

            long rawHigh = state.getDecimalHigh();
            long rawLow = state.getDecimalLow();
            if (Decimals.overflows(rawHigh, rawLow)) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Decimal overflow");
            }
            ((Int128ArrayBlockBuilder) out).writeInt128(rawHigh, rawLow);
        }
        else {
            out.appendNull();
        }
    }

    public static class DecimalSumWindowAccumulator
            extends AbstractDecimalWindowAccumulator
    {
        private static final int INSTANCE_SIZE = instanceSize(DecimalSumWindowAccumulator.class);

        @UsedByGeneratedCode
        public DecimalSumWindowAccumulator(BoundSignature boundSignature)
        {
            this(new long[2], 0, 0, !((DecimalType) boundSignature.getArgumentType(0)).isShort());
        }

        private DecimalSumWindowAccumulator(long[] sum, long overflow, long count, boolean longDecimal)
        {
            super(sum, overflow, count, longDecimal);
        }

        @Override
        public long getEstimatedSize()
        {
            return INSTANCE_SIZE + sizeOf(sum);
        }

        @Override
        public WindowAccumulator copy()
        {
            return new DecimalSumWindowAccumulator(sum.clone(), overflow, count, longDecimal);
        }

        @Override
        public void output(BlockBuilder blockBuilder)
        {
            if (count == 0) {
                blockBuilder.appendNull();
                return;
            }
            if (overflow != 0 || Decimals.overflows(sum[0], sum[1])) {
                throw new TrinoException(NUMERIC_VALUE_OUT_OF_RANGE, "Decimal overflow");
            }
            ((Int128ArrayBlockBuilder) blockBuilder).writeInt128(sum[0], sum[1]);
        }
    }
}
